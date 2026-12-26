package org.openivm.spark.common.rocksdb

import java.io.{File, IOException}
import java.time.Instant

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.EvaluationClock
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** The REFRESH that recovers a stopped refresh, one whose write committed and whose state publication was lost, in the
  * next application. Between the two runs, as between any two of the product's daily runs, the inputs gained commits
  * and the clock moved. Like any REFRESH that succeeds, the recovering one must leave the view equal to its query over
  * the inputs' accepted rows as they are now, at its own clock: dbt runs nothing more for the view until the next day.
  */
class StoppedRefreshFreshnessSpec extends IvmParitySpecBase("stopped-refresh-freshness") with CdfMode {
  private val Land = "srfr_land"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                          -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> Land,
    "spark.databricks.delta.vacuum.logging.enabled"      -> "true",
    "spark.sql.session.timeZone"                         -> "UTC",
    "spark.sql.catalogImplementation"                    -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  private val T = Instant.parse("2027-01-10T02:00:00Z")

  private def on[A](day: Int)(body: => A): A = EvaluationClock.withFixedClock(T.plusSeconds(86400L * day))(body)

  /** dbt's statements for a model in a run. */
  private def run(view: String, query: String): Unit = {
    sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    refreshMv(view)
  }

  // The refresh commits its target rows, then its synchronous publication fails before the snapshot marker.
  private def losePublication(view: String): Unit = {
    val failure = new IOException("injected publication failure")
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw failure)
    try {
      val error = intercept[Exception](refreshMv(view))
      Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toList should contain(failure)
    } finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
  }

  // A new application with an empty local root restores the last committed snapshot.
  private def coldStart(): Unit = {
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    DeltaLog.clearCache()
    deleteDir(new File(warehouseDir, "_openivm"))
    startSpark(extraSparkConf)
  }

  private def table(name: String, skipping: Boolean): String = {
    val database = if (skipping) Land else "default"
    spark.sql(s"CREATE DATABASE IF NOT EXISTS $database").collect()
    val qualified = s"$database.$name"
    sql(s"CREATE TABLE $qualified (k INT, v INT, d DATE) USING DELTA")
    qualified
  }

  it("applies the rows that arrived after a skip-listed projection's stopped refresh") {
    val src   = table("srfr_a_src", skipping = true)
    val query = s"SELECT k, v FROM $src"
    sql(s"INSERT INTO $src VALUES (1, 10, DATE'2027-01-01')")
    run("srfr_a_mv", query)
    sql(s"INSERT INTO $src VALUES (2, 20, DATE'2027-01-02')")
    losePublication("srfr_a_mv")
    sql(s"INSERT INTO $src VALUES (3, 30, DATE'2027-01-03')")
    coldStart()
    run("srfr_a_mv", query)
    assertMvCorrect("srfr_a_mv", query)
  }

  it("applies the rows that arrived after a skip-listed aggregate's stopped refresh") {
    val src   = table("srfr_b_src", skipping = true)
    val query = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $src GROUP BY k"
    sql(s"INSERT INTO $src VALUES (1, 10, DATE'2027-01-01'), (2, 5, DATE'2027-01-01')")
    run("srfr_b_mv", query)
    sql(s"INSERT INTO $src VALUES (1, 7, DATE'2027-01-02')")
    losePublication("srfr_b_mv")
    sql(s"INSERT INTO $src VALUES (3, 1, DATE'2027-01-03'), (1, 2, DATE'2027-01-03')")
    coldStart()
    run("srfr_b_mv", query)
    assertMvCorrect("srfr_b_mv", query)
  }

  it("evaluates a skip-listed clock-window view at the recovering run's clock") {
    val src   = table("srfr_c_src", skipping = true)
    val query = s"SELECT k, v, d FROM $src WHERE d >= date_sub(current_date(), 7)"
    sql(s"INSERT INTO $src VALUES (1, 10, DATE'2027-01-03'), (2, 20, DATE'2027-01-08')")
    on(0)(run("srfr_c_mv", query))
    sql(s"INSERT INTO $src VALUES (3, 30, DATE'2027-01-09')")
    on(0)(losePublication("srfr_c_mv"))
    sql(s"INSERT INTO $src VALUES (4, 40, DATE'2027-01-10')")
    coldStart()
    // A day later, the window has passed k = 1.
    on(1)(run("srfr_c_mv", query))
    assertMvCorrect("srfr_c_mv", s"SELECT k, v, d FROM $src WHERE d >= date_sub(DATE'2027-01-11', 7)")
  }

  it("applies the rows and skipped DELETEs that came after a clock-window recompute's stopped refresh") {
    // Two skip-listed feeds under a UNION ALL and a lookup: the view reads them from their snapshots and keeps the
    // net of their skipped commits. Each feed's ledger holds its accepted rows.
    val feeds   = Seq(table("srfr_d_f0", skipping = true), table("srfr_d_f1", skipping = true))
    val ledgers = Seq(table("srfr_d_l0", skipping = false), table("srfr_d_l1", skipping = false))
    sql("CREATE TABLE default.srfr_d_dim (k INT) USING DELTA")
    sql("INSERT INTO default.srfr_d_dim VALUES (1), (3)")
    def body(tables: Seq[String], date: String): String = {
      val branches = tables.zipWithIndex.map { case (t, i) => s"SELECT $i AS feed, k, v, d FROM $t" }
      s"""WITH source_rows AS (${branches.mkString(" UNION ALL ")}),
         |recent AS (SELECT * FROM source_rows WHERE d >= date_sub($date, 7) AND d <= $date)
         |SELECT r.feed, r.k, r.v, r.d, CASE WHEN m.k IS NULL THEN 'other' ELSE 'known' END AS kind
         |FROM recent AS r LEFT JOIN default.srfr_d_dim AS m ON r.k = m.k""".stripMargin
    }
    def append(i: Int, values: String): Unit =
      Seq(feeds(i), ledgers(i)).foreach(t => sql(s"INSERT INTO $t VALUES $values"))
    append(0, "(1, 10, DATE'2027-01-05'), (2, 20, DATE'2027-01-08')")
    append(1, "(3, 30, DATE'2027-01-09')")
    on(0)(run("srfr_d_mv", body(feeds, "current_date()")))
    withClue("the view recomputes its clock window: ") {
      MvCatalog.lookup(spark, TableIdentifier("srfr_d_mv")).get.refreshTypeName shouldBe
        RefreshTypeCode.ClockWindowRecomputeName
    }
    // The stopped refresh writes a compensation for a skipped DELETE.
    sql(s"DELETE FROM ${feeds(0)} WHERE k = 2")
    append(1, "(4, 40, DATE'2027-01-09')")
    on(0)(losePublication("srfr_d_mv"))
    sql(s"DELETE FROM ${feeds(1)} WHERE k = 3")
    append(0, "(5, 50, DATE'2027-01-10')")
    coldStart()
    on(1)(run("srfr_d_mv", body(feeds, "current_date()")))
    assertMvCorrect("srfr_d_mv", body(ledgers, "DATE'2027-01-11'"))
  }

  it("applies the rows that arrived after a STRICT refresh stopped and maintenance ran on the view's table") {
    val src   = table("srfr_e_src", skipping = false)
    val query = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $src GROUP BY k"
    sql(s"INSERT INTO $src VALUES (1, 10, DATE'2027-01-01')")
    run("srfr_e_mv", query)
    sql(s"INSERT INTO $src VALUES (1, 5, DATE'2027-01-02'), (2, 7, DATE'2027-01-02')")
    losePublication("srfr_e_mv")
    val location = MvCatalog.lookup(spark, TableIdentifier("srfr_e_mv")).get.location
    spark.sql(s"OPTIMIZE delta.`$location`").collect()
    spark.sql(s"VACUUM delta.`$location` RETAIN 168 HOURS").collect()
    sql(s"INSERT INTO $src VALUES (2, 1, DATE'2027-01-03'), (3, 3, DATE'2027-01-03')")
    coldStart()
    run("srfr_e_mv", query)
    assertMvCorrect("srfr_e_mv", query)
  }
}
