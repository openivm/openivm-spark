package org.openivm.spark.common.rocksdb

import java.io.{File, IOException}
import java.time.Instant

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.{DeltaInputPlan, EvaluationClock, MaterializedViewLifecycle}
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** The REFRESH that recovers a stopped refresh, one whose write committed and whose state publication was lost, in the
  * next application, dispatched as the adapter does when every statement that reads a Delta input needs its own
  * approval (`spark.openivm.retention.requireScope`). One approved dispatch must leave the view equal to its query over
  * the inputs' accepted rows as they are now, at its own clock, and the adapter's retry of a dispatch whose final state
  * publication failed must republish that dispatch's cut.
  */
class ApprovedStoppedRefreshSpec extends IvmParitySpecBase("approved-stopped-refresh") with CdfMode {
  private val Land = "asr_land"

  override protected def extraSparkConf: Map[String, String] = Map(
    DeltaInputPlan.RequireScope                          -> "true",
    FeatureGate.StateSyncUriKey                          -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> Land,
    "spark.sql.session.timeZone"                         -> "UTC",
    "spark.sql.catalogImplementation"                    -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  private val T    = Instant.parse("2027-01-10T02:00:00Z")
  private val Hash = "5d0c1b2a3e4f60718293a4b5c6d7e8f9"
  private val json = new ObjectMapper()

  private def on[A](day: Int)(body: => A): A = EvaluationClock.withFixedClock(T.plusSeconds(86400L * day))(body)

  /** Runs `body` under the approval of `statement`'s Delta input scope, as the adapter dispatches it. */
  private def approved[A](statement: String)(body: => A): A = {
    val plan = json.readTree(DeltaInputPlan.explain(spark, statement))
    val id   = DeltaInputPlan.approve(spark, statement, plan.get("approval_sha256").asText())
    try body
    finally DeltaInputPlan.release(spark, id)
  }

  private def refreshStatement(view: String): String =
    s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$Hash' IF EXISTS"

  /** dbt's CREATE IF NOT EXISTS for a model, in its own approved dispatch. */
  private def create(view: String, query: String): Unit = {
    val create = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES " +
      s"('${MaterializedViewLifecycle.QueryHashKey}' = '$Hash') REFRESH POLICY INCREMENTAL STRICT AS $query"
    approved(create)(spark.sql(create).collect())
  }

  /** dbt's statements for a model in a run, each in its own approved dispatch; the REFRESH's outcome. */
  private def run(view: String, query: String): String = {
    create(view, query)
    val refresh = refreshStatement(view)
    approved(refresh)(spark.sql(refresh).head().getAs[String]("outcome"))
  }

  /** Dispatches the view's REFRESH, failing the `nth` synchronous state publication it makes after its writes. */
  private def failPublication(view: String, nth: Int)(retry: => Unit): Unit = {
    val refresh   = refreshStatement(view)
    val failure   = new IOException("injected publication failure")
    var published = 0
    approved(refresh) {
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting { () =>
        published += 1
        if (published == nth) throw failure
      }
      try {
        val error = intercept[Exception](spark.sql(refresh).collect())
        Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toList should contain(failure)
      } finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
      retry
    }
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

  private def table(name: String): String = {
    spark.sql(s"CREATE DATABASE IF NOT EXISTS $Land").collect()
    val qualified = s"$Land.$name"
    sql(s"CREATE TABLE $qualified (k INT, v INT, d DATE) USING DELTA")
    qualified
  }

  /** Two skip-listed feeds under a UNION ALL and a lookup, which the view recomputes in its clock window from their
    * snapshots. Each feed's ledger holds its accepted rows. A refresh stops after it writes the compensation of a
    * skipped DELETE; then a feed skips another DELETE and gains a row, and the next application starts. Returns the
    * view's query over the feeds and its oracle over the ledgers at the recovering run's clock.
    */
  private def stoppedRecompute(view: String): (String, String) = {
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
    val feeds   = Seq(feed(s"${view}_f0", skipping = true), feed(s"${view}_f1", skipping = true))
    val ledgers = Seq(feed(s"${view}_l0", skipping = false), feed(s"${view}_l1", skipping = false))
    val dim     = s"default.${view}_dim"
    sql(s"CREATE TABLE $dim (feed_name STRING) USING DELTA")
    sql(s"INSERT INTO $dim VALUES ('f0')")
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
         |LEFT JOIN $dim AS d ON r.feed_name = d.feed_name""".stripMargin
    }
    def row(id: String, logged: String): String = s"('$id', '$logged', 'eastus', '${logged.take(7).replace("-", "")}')"
    def append(i: Int, rows: String*): Unit =
      Seq(feeds(i), ledgers(i)).foreach(t => sql(s"INSERT INTO $t VALUES ${rows.mkString(", ")}"))
    val query = body(feeds, "current_timestamp()")
    append(0, row("a1", "2027-01-05 10:00:00"), row("a2", "2027-01-08 10:00:00"))
    append(1, row("b1", "2027-01-09 10:00:00"))
    on(0)(run(view, query))
    withClue("the view recomputes its clock window: ") {
      MvCatalog.lookup(spark, TableIdentifier(view)).get.refreshTypeName shouldBe
        RefreshTypeCode.ClockWindowRecomputeName
    }
    sql(s"DELETE FROM ${feeds(0)} WHERE id = 'a2'")
    append(1, row("b2", "2027-01-09 20:00:00"))
    on(0)(failPublication(view, nth = 1)(()))
    sql(s"DELETE FROM ${feeds(1)} WHERE id = 'b1'")
    append(0, row("a3", "2027-01-10 12:00:00"))
    coldStart()
    query -> body(ledgers, "TIMESTAMP'2027-01-11 02:00:00'")
  }

  it("applies the rows that arrived after a skip-listed projection's stopped refresh in one approved dispatch") {
    val src   = table("asr_a_src")
    val query = s"SELECT k, v FROM $src"
    sql(s"INSERT INTO $src VALUES (1, 10, DATE'2027-01-01')")
    run("asr_a_mv", query)
    sql(s"INSERT INTO $src VALUES (2, 20, DATE'2027-01-02')")
    failPublication("asr_a_mv", nth = 1)(())
    sql(s"INSERT INTO $src VALUES (3, 30, DATE'2027-01-03')")
    coldStart()
    run("asr_a_mv", query)
    assertMvCorrect("asr_a_mv", query)
    val written = mvDataVersion("asr_a_mv")
    run("asr_a_mv", query) shouldBe "no_pending_deltas"
    mvDataVersion("asr_a_mv") shouldBe written
  }

  it("evaluates a skip-listed clock-window view at the recovering approved dispatch's clock") {
    val src   = table("asr_c_src")
    val query = s"SELECT k, v, d FROM $src WHERE d >= date_sub(current_date(), 7)"
    sql(s"INSERT INTO $src VALUES (1, 10, DATE'2027-01-03'), (2, 20, DATE'2027-01-08')")
    on(0)(run("asr_c_mv", query))
    sql(s"INSERT INTO $src VALUES (3, 30, DATE'2027-01-09')")
    on(0)(failPublication("asr_c_mv", nth = 1)(()))
    sql(s"INSERT INTO $src VALUES (4, 40, DATE'2027-01-10')")
    coldStart()
    // A day later, the window has passed k = 1.
    on(1)(run("asr_c_mv", query))
    assertMvCorrect("asr_c_mv", s"SELECT k, v, d FROM $src WHERE d >= date_sub(DATE'2027-01-11', 7)")
  }

  it("applies the rows and skipped DELETEs after a clock-window recompute's stopped refresh in one approved dispatch") {
    val (query, oracle) = stoppedRecompute("asr_d_mv")
    on(1)(run("asr_d_mv", query))
    assertMvCorrect("asr_d_mv", oracle)
    val written = mvDataVersion("asr_d_mv")
    on(1)(run("asr_d_mv", query)) shouldBe "no_pending_deltas"
    mvDataVersion("asr_d_mv") shouldBe written
  }

  it("republishes the recovering dispatch's cut when the adapter retries it after its final publication failed") {
    val (query, oracle) = stoppedRecompute("asr_e_mv")
    on(1) {
      create("asr_e_mv", query)
      // The REFRESH publishes the stopped refresh, then applies the commits after it and fails to publish that. The
      // adapter retries the same approved statement, which publishes the state again without writing.
      failPublication("asr_e_mv", nth = 2) {
        val written = mvDataVersion("asr_e_mv")
        spark.sql(refreshStatement("asr_e_mv")).collect()
        mvDataVersion("asr_e_mv") shouldBe written
      }
    }
    assertMvCorrect("asr_e_mv", oracle)
  }
}
