package org.openivm.spark.parity

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.commands.FabricLakehouseCatalog
import org.openivm.spark.common.LakehouseRoots
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import java.security.MessageDigest

/** `EXPLAIN CREATE MATERIALIZED VIEW` compiles a view without creating it, and never creates, drops or rewrites
  * anything in the catalog or its storage (#356), with or without `spark.openivm.explain.standIns`. A table that already
  * has the view's name keeps every byte, and what EXPLAIN reports over it stays the same. A stand-in for a view that
  * was only explained is read by later dry runs alone.
  */
abstract class ExplainStandInScenarios extends IvmParitySpecBase("explain-stand-in") {
  self: IvmParityMode =>

  private def withStandIns[T](enabled: Boolean)(body: => T): T = {
    spark.conf.set("spark.openivm.explain.standIns", enabled.toString)
    try body
    finally spark.conf.unset("spark.openivm.explain.standIns")
  }

  private def explain(statement: String): Seq[String] = spark.sql(statement).collect().map(_.mkString("\n")).toSeq

  private def fs = new Path(warehouseDir).getFileSystem(spark.sessionState.newHadoopConf())

  /** Every database and table in the catalog, with how and where each table is stored and when it was created. */
  private def catalog: Seq[String] = {
    val external = spark.sharedState.externalCatalog
    external.listDatabases().sorted.flatMap { db =>
      db +: external.listTables(db).sorted.map { name =>
        val table = external.getTable(db, name)
        Seq(db, name, table.tableType.name, table.provider, table.storage.locationUri, table.createTime).mkString(" ")
      }
    }
  }

  /** Each file under `root`, by its path relative to `root`, with the SHA-256 of its bytes. */
  private def files(root: Path, keep: String => Boolean = _ => true): Seq[(String, String)] = {
    val base    = fs.makeQualified(root).toUri
    val listing = fs.listFiles(root, true)
    Iterator
      .continually(listing)
      .takeWhile(_.hasNext)
      .map(_.next().getPath)
      .map(path => base.relativize(path.toUri).getPath -> path)
      .filter { case (relative, _) => keep(relative) }
      .map { case (relative, path) =>
        val in = fs.open(path)
        val bytes =
          try org.apache.commons.io.IOUtils.toByteArray(in)
          finally in.close()
        relative -> MessageDigest.getInstance("SHA-256").digest(bytes).map("%02x".format(_)).mkString
      }
      .toSeq
      .sorted
  }

  // The warehouse holds the default database's tables; OpenIVM's own state and data live in its `_` folders.
  private def warehouse: Seq[(String, String)] = files(new Path(warehouseDir), !_.startsWith("_"))

  it("leaves a table that already has the view's name byte-for-byte as it is, and reports the same over it") {
    sql("CREATE TABLE eis_live_src (k INT, v INT) USING DELTA")
    sql("INSERT INTO eis_live_src VALUES (1, 10), (2, 20)")
    sql("CREATE TABLE eis_live (k INT, s BIGINT) USING DELTA")
    sql("INSERT INTO eis_live VALUES (7, 70)")
    val location = new Path(spark.sessionState.catalog.getTableMetadata(TableIdentifier("eis_live")).location)
    val reader   = "EXPLAIN CREATE MATERIALIZED VIEW eis_live_reader AS SELECT k, s FROM eis_live"
    def state    = (catalog, files(location), spark.table("eis_live").collect().toSeq, explain(reader))
    val before   = state
    Seq(false, true).foreach { enabled =>
      withStandIns(enabled) {
        explain("EXPLAIN CREATE MATERIALIZED VIEW eis_live AS SELECT k, SUM(v) AS s FROM eis_live_src GROUP BY k")
      }
      withClue(s"standIns=$enabled: ")(state shouldBe before)
    }
  }

  it("reads a stand-in only in later dry runs, and creates nothing in the catalog or the warehouse") {
    sql("CREATE TABLE eis_base (k INT, v INT) USING DELTA")
    sql("INSERT INTO eis_base VALUES (1, 100), (2, 200)")
    val before = (catalog, warehouse)
    val down = withStandIns(enabled = true) {
      explain("EXPLAIN CREATE MATERIALIZED VIEW eis_up AS SELECT k, SUM(v) AS s FROM eis_base GROUP BY k")
      explain("EXPLAIN CREATE MATERIALIZED VIEW eis_down AS SELECT k, s FROM eis_up").mkString
    }
    down should include("default.eis_up")
    (catalog, warehouse) shouldBe before
    intercept[AnalysisException](spark.sql("SELECT * FROM eis_up").collect())
  }

  // A lakehouse session reports its current schema by an internal name, while a dbt model spells lakehouse and schema.
  it("reads a stand-in registered in a lakehouse schema by any spelling of that schema") {
    val schema   = s"eis_lake_${spark.conf.get("spark.openivm.changeFeed.mode", "x").toLowerCase}"
    val internal = FabricLakehouseCatalog.schema(spark, schema)
    sql(s"CREATE TABLE $schema.eis_lh_base (k INT, v INT) USING DELTA")
    val current = spark.catalog.currentDatabase
    try
      Seq(internal, schema).zipWithIndex.foreach { case (database, i) =>
        spark.catalog.setCurrentDatabase(database)
        withStandIns(enabled = true) {
          explain(
            s"EXPLAIN CREATE MATERIALIZED VIEW eis_lh_up$i AS SELECT k, SUM(v) AS s FROM $schema.eis_lh_base GROUP BY k"
          )
          Seq(s"eis_lh_up$i", s"$schema.eis_lh_up$i").foreach { up =>
            withClue(s"$up in $database: ") {
              explain(s"EXPLAIN CREATE MATERIALIZED VIEW eis_lh_down$i AS SELECT k, s FROM $up").mkString should
                include(s"eis_lh_up$i")
            }
          }
          intercept[AnalysisException](
            explain(s"EXPLAIN CREATE MATERIALIZED VIEW eis_lh_other$i AS SELECT k FROM elsewhere.eis_lh_up$i")
          ).getMessage should include("TABLE_OR_VIEW_NOT_FOUND")
        }
      }
    finally spark.catalog.setCurrentDatabase(current)

    // Spark's own session catalog refuses a lakehouse before the schema, so these names are only compared.
    def same(a: Seq[String], b: Seq[String]) = {
      val both = Seq(LakehouseRoots.sameLakehouseSchema(spark, a, b), LakehouseRoots.sameLakehouseSchema(spark, b, a))
      both.distinct should have size 1
      both.head
    }
    val written = Seq("lakehouse", schema)
    Seq(Seq("spark_catalog", internal), Seq("spark_catalog", schema), Seq("spark_catalog", s"lakehouse.$schema"))
      .map(same(written, _)) shouldBe Seq(true, true, true)
    Seq(Seq("spark_catalog", internal), Seq("spark_catalog", s"lakehouse.$schema"))
      .map(same(Seq("other", schema), _)) shouldBe Seq(false, false)
    same(Seq("lakehouse", "elsewhere"), Seq("spark_catalog", internal)) shouldBe false
  }
}

class ExplainStandInSpec    extends ExplainStandInScenarios with InterceptMode
class ExplainStandInCdfSpec extends ExplainStandInScenarios with CdfMode
