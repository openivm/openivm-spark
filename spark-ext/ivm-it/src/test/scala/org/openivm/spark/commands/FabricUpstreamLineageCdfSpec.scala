package org.openivm.spark.commands

import java.io.File

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A view records each view it reads under the database that view's relation reports, which in a Fabric lakehouse is
  * the schema's internal one, while the read view's catalog row keeps the schema's name. A reader of a view kept in a
  * backing table reads that table's rows at the version it last read. Once log cleanup removed that version, its
  * INCREMENTAL STRICT refresh refuses, and a same-SQL CREATE OR REPLACE, as dbt's --full-refresh issues, finds the read
  * view under either name and recomputes the reader in place.
  */
class FabricUpstreamLineageCdfSpec extends IvmParitySpecBase("fabric-upstream-lineage") with CdfMode {

  // The lakehouse's Tables folder, by URI, as Fabric gives it.
  private def tables = new File(warehouseDir, "Tables").toURI.toString.stripSuffix("/")

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"         -> "UTC",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.openivm.managedTablesRoot"    -> tables,
    // One state location for the views in the lakehouse and in `default`, which #473 otherwise keeps apart.
    FeatureGate.StateSyncUriKey -> new File(warehouseDir, "remote").toURI.toString
  )

  // Schema `dbo` of a lakehouse, which refuses a direct lookup by its own name, as Fabric does.
  private lazy val lakehouse: Unit = {
    FabricLakehouseCatalog.schema(spark, "dbo", Some(tables))
    ()
  }

  private val hash = "0123456789abcdef0123456789abcdef"

  private def meta(view: String): MvMetadata =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  private def version(view: String): Long = DeltaLog.forTable(spark, new Path(meta(view).location)).update().version

  private def create(view: String, query: String, strict: Boolean = false, orReplace: Boolean = false): Unit =
    sql(
      s"CREATE ${if (orReplace) "OR REPLACE " else ""}MATERIALIZED VIEW $view " +
        s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        (if (strict) "REFRESH POLICY INCREMENTAL STRICT " else "") + s"AS $query"
    )

  private def refresh(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def logDir(view: String) = new File(new Path(meta(view).location).toUri.getPath, "_delta_log")

  private def commits(view: String): Seq[Long] =
    logDir(view)
      .listFiles()
      .toSeq
      .map(_.getName)
      .collect {
        case n if n.matches("\\d{20}\\.json") => n.take(20).toLong
      }
      .sorted

  // With in-commit timestamps off, Delta dates a commit by its log files. Date those through `through` a month back.
  private def age(view: String, through: Long): Unit = {
    val month = System.currentTimeMillis() - 31L * 24 * 3600 * 1000
    logDir(view)
      .listFiles()
      .filter(f => f.isFile && f.getName.matches("\\d{20}\\..*") && f.getName.take(20).toLong <= through)
      .foreach(f => f.setLastModified(month) shouldBe true)
    DeltaLog.clearCache()
  }

  Seq("dbo" -> "ful", "default" -> "fud").foreach { case (db, prefix) =>
    it(s"recomputes in place a reader whose view's table no longer rebuilds the version it last read, in `$db`") {
      if (db == "dbo") lakehouse
      val p = s"$db.$prefix"
      sql(s"CREATE TABLE ${p}_src (id INT, g INT, v INT) USING DELTA")
      sql(s"INSERT INTO ${p}_src VALUES (1, 1, 10), (2, 2, 20), (3, 1, 30), (4, 3, 5)")
      val sums = s"${p}_sums"
      // Every commit to its table writes a checkpoint, so log cleanup can follow any commit.
      spark.conf.set("spark.databricks.delta.properties.defaults.checkpointInterval", "1")
      try create(sums, s"SELECT g, SUM(v) AS s FROM ${p}_src GROUP BY g")
      finally spark.conf.unset("spark.databricks.delta.properties.defaults.checkpointInterval")
      withClue(s"$sums keeps its rows in a backing table: ")(meta(sums).usesBackingDataTable shouldBe true)
      val reader = s"${p}_read"
      val query  = s"SELECT g, s FROM $sums WHERE s > 8"
      create(reader, query, strict = true)
      sql(s"INSERT INTO ${p}_src VALUES (5, 2, 1)")
      refresh(sums) shouldBe "incremental_executed"
      refresh(reader) shouldBe "incremental_executed"
      val read = version(sums)
      sql(s"UPDATE ${p}_src SET v = v + 10 WHERE id = 4")
      refresh(sums) shouldBe "incremental_executed"
      // A month later, VACUUM commits to the view's table, and log cleanup at its checkpoint removes the commits
      // through the one the reader last read.
      age(sums, read)
      sql(s"VACUUM delta.`${meta(sums).location}` RETAIN 168 HOURS")
      commits(sums).head shouldBe read + 1
      val before = version(reader)
      intercept[Exception](refresh(reader)).getMessage should include("INCREMENTAL STRICT refuses a full refresh")
      version(reader) shouldBe before
      create(reader, query, strict = true, orReplace = true)
      assertMvCorrect(reader, query)
      sql(s"INSERT INTO ${p}_src VALUES (6, 4, 40)")
      refresh(sums) shouldBe "incremental_executed"
      refresh(reader) shouldBe "incremental_executed"
      assertMvCorrect(reader, query)
    }
  }
}
