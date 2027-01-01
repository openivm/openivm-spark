package org.openivm.spark.common.rocksdb

import java.io.{File, IOException}
import java.time.Instant

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.{CommandConcurrencyInjection, EvaluationClock}
import org.openivm.spark.common.{
  ChangeWatermark,
  DeltaCommitClassifier,
  FeatureGate,
  MvCatalog,
  RefreshTypeCode,
  RetainedDeltaRows
}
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

  Seq("projection", "clock", "retry").foreach { shape =>
    it(s"catches up in the same refresh when the written intent survives ($shape)") {
      val src     = table(s"srfr_${shape}_src", skipping = true)
      val view    = s"srfr_${shape}_mv"
      val query   = s"SELECT k, v FROM $src"
      val window  = if (shape == "clock") " WHERE d >= date_sub(current_date(), 7)" else ""
      val options = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
      sql(s"INSERT INTO $src VALUES (1, 10, DATE'2027-01-03'), (1, 10, DATE'2027-01-03')")
      on(0)(run(view, s"$query $options$window"))
      sql(s"INSERT INTO $src VALUES (2, 20, DATE'2027-01-08')")
      on(0) {
        intercept[IllegalStateException] {
          CommandConcurrencyInjection.withBeforeRefreshFinalize(
            throw new IllegalStateException("stopped after write")
          ) {
            refreshMv(view)
          }
        }.getMessage should include("stopped after write")
      }
      RetainedDeltaRows.pending(spark, view) should not be empty
      val stoppedVersion = DeltaCommitClassifier.latestVersion(spark, src)
      val stoppedTarget  = mvDataVersion(view)
      sql(s"INSERT INTO $src VALUES (3, 30, DATE'2027-01-09')")

      def assertCursor(version: Long): Unit = {
        val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
        meta.changeWatermarks(meta.sourceTables.head) shouldBe ChangeWatermark.DeltaVersion(version)
      }
      if (shape == "retry") {
        var captures = 0
        intercept[IllegalStateException] {
          CommandConcurrencyInjection.withBeforeRefreshCapture {
            captures += 1
            if (captures == 2) throw new IllegalStateException("stopped before catch-up")
          }(refreshMv(view))
        }.getMessage should include("stopped before catch-up")
        mvDataVersion(view) shouldBe stoppedTarget
        assertCursor(stoppedVersion)
        assertMvCorrect(view, s"$query VERSION AS OF $stoppedVersion")
      }

      on(1)(refreshMv(view))
      assertCursor(DeltaCommitClassifier.latestVersion(spark, src))
      val oracle = if (shape == "clock") s"$query WHERE d >= date_sub(DATE'2027-01-11', 7)" else query
      assertMvCorrect(view, oracle)
    }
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
    // Two skip-listed feeds under a UNION ALL and a lookup, as a staging view over feeds: the view reads them from
    // their snapshots and keeps the net of their skipped commits. Each feed's ledger holds its accepted rows.
    def feed(name: String, skipping: Boolean): String = {
      val database = if (skipping) Land else "default"
      spark.sql(s"CREATE DATABASE IF NOT EXISTS $database").collect()
      val qualified = s"$database.$name"
      sql(
        s"CREATE TABLE $qualified (id STRING, logged_at STRING, region STRING, event_month STRING) USING DELTA " +
          "PARTITIONED BY (event_month)"
      )
      qualified
    }
    val feeds   = Seq(feed("srfr_d_f0", skipping = true), feed("srfr_d_f1", skipping = true))
    val ledgers = Seq(feed("srfr_d_l0", skipping = false), feed("srfr_d_l1", skipping = false))
    sql("CREATE TABLE default.srfr_d_dim (feed_name STRING) USING DELTA")
    sql("INSERT INTO default.srfr_d_dim VALUES ('f0')")
    def body(tables: Seq[String], clock: String): String = {
      val months = s"s.event_month BETWEEN date_format(CAST(date_sub(to_date($clock), 9) AS TIMESTAMP), 'yyyyMM') " +
        s"AND date_format($clock, 'yyyyMM')"
      val branches = tables.zipWithIndex.map { case (t, i) =>
        s"""SELECT 'f$i' AS feed_name, CAST(s.id AS STRING) AS message_id,
           |  TRY_CAST(s.logged_at AS TIMESTAMP) AS event_time, CAST(s.region AS STRING) AS source_region
           |FROM $t AS s
           |WHERE $months AND s.region IN ('eastus', 'westus')""".stripMargin
      }
      s"""WITH source_rows AS (
         |${branches.mkString("\nUNION ALL\n")}
         |), staged AS (
         |  SELECT r.feed_name, r.message_id, r.event_time, r.source_region
         |  FROM source_rows AS r
         |  WHERE r.event_time >= DATE_TRUNC('HOUR', $clock) - INTERVAL 197 HOURS AND r.event_time <= $clock
         |)
         |SELECT r.feed_name, r.message_id, r.event_time, r.source_region,
         |  CASE WHEN d.feed_name IS NULL THEN 'unmatched_feed' ELSE 'staged' END AS outcome
         |FROM staged AS r
         |LEFT JOIN default.srfr_d_dim AS d ON r.feed_name = d.feed_name""".stripMargin
    }
    def row(id: String, logged: String): String = s"('$id', '$logged', 'eastus', '${logged.take(7).replace("-", "")}')"
    def append(i: Int, rows: String*): Unit =
      Seq(feeds(i), ledgers(i)).foreach(t => sql(s"INSERT INTO $t VALUES ${rows.mkString(", ")}"))
    append(0, row("a1", "2027-01-05 10:00:00"), row("a2", "2027-01-08 10:00:00"))
    append(1, row("b1", "2027-01-09 10:00:00"))
    on(0)(run("srfr_d_mv", body(feeds, "current_timestamp()")))
    withClue("the view recomputes its clock window: ") {
      MvCatalog.lookup(spark, TableIdentifier("srfr_d_mv")).get.refreshTypeName shouldBe
        RefreshTypeCode.ClockWindowRecomputeName
    }
    // The stopped refresh writes a compensation for a skipped DELETE.
    sql(s"DELETE FROM ${feeds(0)} WHERE id = 'a2'")
    append(1, row("b2", "2027-01-09 20:00:00"))
    on(0)(losePublication("srfr_d_mv"))
    sql(s"DELETE FROM ${feeds(1)} WHERE id = 'b1'")
    append(0, row("a3", "2027-01-10 12:00:00"))
    coldStart()
    on(1)(run("srfr_d_mv", body(feeds, "current_timestamp()")))
    assertMvCorrect("srfr_d_mv", body(ledgers, "TIMESTAMP'2027-01-11 02:00:00'"))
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
