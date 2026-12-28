package org.openivm.spark.common.rocksdb

import java.io.File
import java.time.Instant

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.sql.Row
import org.openivm.spark.commands.{EvaluationClock, RefreshEvidence}
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** With the query log enabled and the refresh profile off, as production runs, each CREATE and REFRESH still records
  * the `refresh_evidence` row profiling records, and no other profile row. `SHOW OPENIVM REFRESH PROFILE` lists it as
  * soon as the statement returns, and state sync restores it in a later application. The profile keeps each view's
  * latest evidence past its retention.
  */
class RefreshEvidenceQueryLogSpec extends IvmParitySpecBase("refresh-evidence-query-log") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey              -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.QueryLogEnabledKey           -> "true",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    "spark.sql.session.timeZone"             -> "UTC"
  )

  private val json = new ObjectMapper()
  private val T0   = Instant.parse("2026-03-10T10:30:00Z")

  private def profile(view: String): Seq[Row] =
    sql("SHOW OPENIVM REFRESH PROFILE").collect().toSeq.filter(_.getAs[String]("view_name").split('.').last == view)

  /** The evidence of each operation on `view`, in order, after checking that the profile lists nothing else for it. */
  private def evidence(view: String): Seq[JsonNode] = {
    val rows = profile(view)
    rows.map(_.getAs[String]("step_name")).distinct shouldBe Seq(RefreshEvidence.StepName)
    rows.map { row =>
      val detail = json.readTree(row.getAs[String]("detail"))
      detail.get("refresh_id").asText() shouldBe row.getAs[String]("refresh_id")
      detail
    }
  }

  private def verified(view: String, refreshId: String): String =
    sql(s"VERIFY MATERIALIZED VIEW $view AT REFRESH '$refreshId'").head().getAs[String]("status")

  private def verifiedReason(view: String, refreshId: String): (String, String) = {
    val row = sql(s"VERIFY MATERIALIZED VIEW $view AT REFRESH '$refreshId'").head()
    row.getAs[String]("status") -> row.getAs[String]("reason")
  }

  private def usage(table: String): Unit = {
    sql(s"CREATE TABLE $table (event_ts TIMESTAMP, unit_class STRING, units INT) USING DELTA")
    sql(s"""INSERT INTO $table VALUES
           |  (TIMESTAMP '2026-03-01 08:00:00', 'pool', 3), (TIMESTAMP '2026-03-08 21:00:00', 'pooled_item', 5),
           |  (TIMESTAMP '2026-03-09 06:00:00', 'single', 7), (NULL, 'pool', 1)""".stripMargin)
  }

  private def createAggregate(prefix: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${prefix}_mv REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT k, SUM(v) AS total, COUNT(*) AS n FROM ${prefix}_src GROUP BY k"
    ).collect()

  /** CREATE, an incremental REFRESH and a REFRESH with nothing to apply of an aggregate over `<prefix>_src`. */
  private def aggregateOperations(prefix: String)(afterEach: Int => Unit): Unit = {
    val src = s"${prefix}_src"
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 20)")
    createAggregate(prefix)
    afterEach(1)
    sql(s"INSERT INTO $src VALUES (1, 1), (3, 30)")
    refreshMv(s"${prefix}_mv")
    afterEach(2)
    refreshMv(s"${prefix}_mv")
    afterEach(3)
  }

  it("records each CREATE and REFRESH's evidence without the refresh profile, and keeps it for a later application") {
    val mv = "rqe_mv"
    aggregateOperations("rqe")(operations => profile(mv).size shouldBe operations)
    createAggregate("rqe")
    profile(mv).size shouldBe 3

    val rows = evidence(mv)
    rows.map(_.get("operation").asText()) shouldBe Seq("create", "refresh", "refresh")
    rows.take(2).map(_.get("outcome").asText()) shouldBe Seq("create_executed", "incremental_executed")
    rows(2).get("mv_version").asLong() shouldBe rows(1).get("mv_version").asLong()
    rows.foreach { row =>
      row.get("views_sha256").isTextual shouldBe true
      row.get("nondeterministic").isBoolean shouldBe true
      verified(mv, row.get("refresh_id").asText()) shouldBe "PASS"
    }

    val recorded = profile(mv)
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()
    startSpark(extraSparkConf)
    profile(mv) shouldBe recorded
  }

  it("carries a clock-window view's maintained reads into its evidence without the refresh profile") {
    usage("rqe_cw_a")
    usage("rqe_cw_b")
    sql("CREATE TABLE rqe_cw_m (d DATE, k STRING, total_items INT, units INT) USING DELTA")
    sql("INSERT INTO rqe_cw_m VALUES (DATE '2026-03-09', 'a', 3, 0), (DATE '2026-03-01', 'b', 0, 2)")
    val view = "rqe_cw_v"
    val query =
      """WITH coverage_parts AS (
        |  SELECT MAX(CAST(event_ts AS DATE)) AS latest_date FROM rqe_cw_a WHERE event_ts IS NOT NULL
        |  UNION ALL
        |  SELECT MAX(CAST(event_ts AS DATE)) FROM rqe_cw_b
        |  WHERE event_ts IS NOT NULL AND unit_class IN ('pool', 'pooled_item')
        |),
        |usage_coverage AS (SELECT MIN(latest_date) AS latest_date FROM coverage_parts),
        |coverage AS (
        |  SELECT CASE WHEN latest_date IS NULL THEN CAST(NULL AS DATE)
        |              ELSE LEAST(latest_date, DATE_SUB(CURRENT_DATE(), 1)) END AS usage_through_date
        |  FROM usage_coverage
        |)
        |SELECT m.d, m.k, m.total_items, c.usage_through_date
        |FROM rqe_cw_m m CROSS JOIN coverage c
        |WHERE m.d >= DATE_SUB(CURRENT_DATE(), 30) AND (m.total_items > 0 OR m.units <> 0)""".stripMargin
    EvaluationClock.withFixedClock(T0) {
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    }
    sql("INSERT INTO rqe_cw_a VALUES (TIMESTAMP '2026-03-10 05:00:00', 'single', 2)")
    EvaluationClock.withFixedClock(T0.plusSeconds(86400L))(refreshMv(view))

    val reads = evidence(view).last.path("maintained_reads")
    (0 until reads.size()).map { i =>
      val read = reads.get(i)
      read.get("input").asText().split('.').last -> s"${read.get("outcome").asText()}:${read.get("reason").asText()}"
    }.toMap shouldBe Map("rqe_cw_a" -> "rebuilt:no_state", "rqe_cw_b" -> "rebuilt:no_state")
  }

  it("records the same detail as the refresh profile for the same operations") {
    // The two runs name their own tables, so their query digests differ, as do the identities each one generates.
    def recorded(prefix: String): Seq[String] = {
      aggregateOperations(prefix)(_ => ())
      RefreshProfileCatalog
        .scanAll(spark)
        .filter(row => row.stepName == RefreshEvidence.StepName && row.viewName.split('.').last == s"${prefix}_mv")
        .map { row =>
          val detail = json.readTree(row.detail).asInstanceOf[ObjectNode]
          Seq("refresh_id", "mv_table_id", "query_sha256").foreach(field => detail.remove(field))
          val sources = detail.get("sources")
          (0 until sources.size()).foreach(i => sources.get(i).asInstanceOf[ObjectNode].remove("table_id"))
          json.writeValueAsString(detail).replace(prefix, "rqe_same")
        }
    }
    val withQueryLog = recorded("rqe_qlog")
    try {
      restartSpark(extraSparkConf + (FeatureGate.ProfileRefreshKey -> "true"))
      val withProfile = recorded("rqe_prof")
      withProfile should have size 3
      withQueryLog shouldBe withProfile
    } finally restartSpark(extraSparkConf)
  }

  it("keeps a view's latest evidence past the retention, types an expired refresh, and forgets a dropped view's") {
    aggregateOperations("rqe_ret")(_ => ())
    val mv                     = "rqe_ret_mv"
    val Seq(create, inc, noOp) = evidence(mv)
    val view                   = noOp.get("view").asText()
    Thread.sleep(1500L)
    try {
      spark.conf.set(FeatureGate.ProfileRetentionKey, "1s")
      RefreshProfileCatalog.resetExpiryForTesting()
      // Any later profile write drops what the retention no longer keeps.
      aggregateOperations("rqe_ret_next")(_ => ())

      evidence(mv) shouldBe Seq(noOp)
      sql(s"VERIFY MATERIALIZED VIEW $mv").head().getAs[String]("status") shouldBe "PASS"
      Seq(create, inc).foreach { dropped =>
        verifiedReason(mv, dropped.get("refresh_id").asText()) shouldBe (("UNAVAILABLE", "REFRESH_EVIDENCE_EXPIRED"))
      }
      verified(mv, noOp.get("refresh_id").asText()) shouldBe "PASS"

      sql(s"DROP MATERIALIZED VIEW $mv")
      RefreshProfileCatalog.latestEvidence(spark, view) shouldBe None
    } finally spark.conf.unset(FeatureGate.ProfileRetentionKey)
  }
}
