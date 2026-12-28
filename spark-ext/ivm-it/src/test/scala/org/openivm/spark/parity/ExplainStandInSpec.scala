package org.openivm.spark.parity

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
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
}

class ExplainStandInSpec    extends ExplainStandInScenarios with InterceptMode
class ExplainStandInCdfSpec extends ExplainStandInScenarios with CdfMode
