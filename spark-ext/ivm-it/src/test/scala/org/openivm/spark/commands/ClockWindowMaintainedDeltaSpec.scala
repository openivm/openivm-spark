package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter

/** A clock-window view that keeps a grouped aggregate of a whole read as state writes the groups each refresh changes
  * as a delta on the state's earlier generations, and writes every group again only once the deltas pass their bounds
  * (#529).
  */
class ClockWindowMaintainedDeltaSpec extends IvmParitySpecBase("clock-window-maintained-delta") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                   -> "true",
    FeatureGate.StateSyncAsyncEnabledKey            -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey        -> "1",
    "spark.databricks.delta.history.metricsEnabled" -> "true",
    "spark.sql.files.maxPartitionBytes"             -> "1024",
    "spark.sql.files.openCostInBytes"               -> "1024",
    "spark.sql.session.timeZone"                    -> "UTC"
  )

  private val json      = new ObjectMapper()
  private val hash      = "4b6d8f0a2c4e6a8c0e2a4c6e8a0c2e4a"
  private val timestamp = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0        = Instant.parse("2026-03-10T10:30:00Z")

  private def days(n: Long): Instant = T0.plusSeconds(n * 86400L)

  private def frozen(query: String, at: Instant): String =
    query.replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${timestamp.format(at)}'")

  private def location(view: String): String =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get.location

  private def created(view: String, query: String): Unit = {
    EvaluationClock.withFixedClock(T0) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .get
      .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(query, T0))
  }

  private def refresh(view: String, at: Instant): JsonNode =
    EvaluationClock.withFixedClock(at) {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
    }

  /** How the refresh brought and wrote each input's state: its outcome, then `delta:<rows>@<depth>`, `compacted`, or
    * `whole` for a state it did not write as a delta.
    */
  private def written(evidence: JsonNode): Map[String, String] = {
    val reads = evidence.path("maintained_reads")
    (0 until reads.size())
      .map(reads.get)
      .map { read =>
        val reason  = read.path("reason")
        val outcome = read.get("outcome").asText() + (if (reason.isTextual) s":${reason.asText()}" else "")
        val how =
          if (read.has("delta_rows")) s"delta:${read.get("delta_rows").asLong()}@${read.get("delta_depth").asLong()}"
          else if (read.has("compacted")) "compacted"
          else "whole"
        read.get("input").asText().split('.').last -> s"$outcome $how"
      }
      .toMap
  }

  /** Refreshes `view` at `at`, checks that it equals its query there, and returns how it wrote each state. */
  private def refreshed(view: String, query: String, at: Instant): Map[String, String] = {
    val evidence = refresh(view, at)
    assertMvCorrect(view, frozen(query, at))
    written(evidence)
  }

  /** The generations of the state `view` keeps, oldest first: `v` for a whole state or `d` for a delta, with its rows.
    */
  private def held(view: String): Seq[(Char, Long)] = {
    val root = MaintainedReads.rootOf(spark, location(view))
    val fs   = root.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(root)) Nil
    else
      fs.listStatus(root)
        .toSeq
        .filter(_.isDirectory)
        .flatMap(folder => fs.listStatus(folder.getPath).toSeq.filter(_.isDirectory).map(_.getPath))
        .sortBy(_.getName.substring(1, 21))
        .map(path => path.getName.head -> spark.read.format("delta").load(path.toString).count())
  }

  private def counts(table: String, keys: Int, rows: Int): Unit = {
    sql(s"CREATE TABLE $table (k STRING, x BIGINT) USING DELTA")
    sql(s"INSERT INTO $table SELECT concat('k', CAST(id % $keys AS STRING)), id FROM range(0, $rows)")
  }

  private def totals(table: String, more: String = ""): String =
    s"""WITH parameters AS (SELECT current_timestamp() AS as_of),
       |totals AS (SELECT k, COUNT(*) AS n, SUM(x) AS total$more FROM $table GROUP BY k)
       |SELECT t.*, p.as_of FROM totals t CROSS JOIN parameters p""".stripMargin

  it("writes only the groups each refresh changes, through inserts, updates and the delete of a group's last rows") {
    counts("cwmd_rows_t", 40, 120)
    val query = totals("cwmd_rows_t")
    created("cwmd_rows_v", query)
    refreshed("cwmd_rows_v", query, days(1)) shouldBe Map("cwmd_rows_t" -> "rebuilt:no_state whole")
    sql("INSERT INTO cwmd_rows_t VALUES ('k1', 1000), ('k2', 1001), ('k2', 1002)")
    refreshed("cwmd_rows_v", query, days(2)) shouldBe Map("cwmd_rows_t" -> "updated delta:2@1")
    // A group no row is left in leaves the view, and its delta keeps a row that counts none.
    sql("DELETE FROM cwmd_rows_t WHERE k = 'k3'")
    refreshed("cwmd_rows_v", query, days(3)) shouldBe Map("cwmd_rows_t" -> "updated delta:1@2")
    sql("UPDATE cwmd_rows_t SET x = x + 1 WHERE k = 'k4'")
    refreshed("cwmd_rows_v", query, days(4)) shouldBe Map("cwmd_rows_t" -> "updated delta:1@3")
    sql("INSERT INTO cwmd_rows_t VALUES ('k3', 7), ('k40', 8)")
    refreshed("cwmd_rows_v", query, days(5)) shouldBe Map("cwmd_rows_t" -> "updated delta:2@4")
    held("cwmd_rows_v") shouldBe Seq('v' -> 40L, 'd' -> 2L, 'd' -> 1L, 'd' -> 1L, 'd' -> 2L)
    // No change since: the same state, read again.
    refreshed("cwmd_rows_v", query, days(6)) shouldBe Map("cwmd_rows_t" -> "reused whole")
  }

  it("continues from the state an engine that signed the exact Spark build kept") {
    counts("cwmd_build_t", 40, 80)
    val query = totals("cwmd_build_t")
    created("cwmd_build_v", query)
    MaintainedReads.exactBuildForTesting = true
    try refreshed("cwmd_build_v", query, days(1)) shouldBe Map("cwmd_build_t" -> "rebuilt:no_state whole")
    finally MaintainedReads.exactBuildForTesting = false
    (1 to 2).foreach { i =>
      sql(s"INSERT INTO cwmd_build_t VALUES ('k$i', 900)")
      refreshed("cwmd_build_v", query, days(1L + i)) shouldBe Map("cwmd_build_t" -> s"updated delta:1@$i")
    }
  }

  it("writes every group again once a chain would pass eight deltas with rows") {
    counts("cwmd_deep_t", 40, 80)
    val query = totals("cwmd_deep_t")
    created("cwmd_deep_v", query)
    refreshed("cwmd_deep_v", query, days(1))
    (1 to 8).foreach { i =>
      sql(s"INSERT INTO cwmd_deep_t VALUES ('k$i', ${1000 + i})")
      refreshed("cwmd_deep_v", query, days(1).plusSeconds(i * 3600L)) shouldBe
        Map("cwmd_deep_t" -> s"updated delta:1@$i")
    }
    sql("INSERT INTO cwmd_deep_t VALUES ('k9', 2000)")
    refreshed("cwmd_deep_v", query, days(2)) shouldBe Map("cwmd_deep_t" -> "updated compacted")
    // The next change starts a chain on the new base, and the old chain is gone.
    sql("INSERT INTO cwmd_deep_t VALUES ('k10', 2001)")
    refreshed("cwmd_deep_v", query, days(3)) shouldBe Map("cwmd_deep_t" -> "updated delta:1@1")
    held("cwmd_deep_v") shouldBe Seq('v' -> 40L, 'd' -> 1L)
  }

  it("writes every group again once its deltas would hold a quarter of its groups") {
    counts("cwmd_share_t", 40, 80)
    val query = totals("cwmd_share_t")
    created("cwmd_share_v", query)
    refreshed("cwmd_share_v", query, days(1))
    sql("INSERT INTO cwmd_share_t SELECT concat('k', CAST(id AS STRING)), id FROM range(0, 6)")
    refreshed("cwmd_share_v", query, days(2)) shouldBe Map("cwmd_share_t" -> "updated delta:6@1")
    sql("INSERT INTO cwmd_share_t SELECT concat('k', CAST(id AS STRING)), id FROM range(6, 11)")
    refreshed("cwmd_share_v", query, days(3)) shouldBe Map("cwmd_share_t" -> "updated compacted")
    // Dense replacements compact even without net group growth, then a sparse refresh starts a new chain.
    sql("UPDATE cwmd_share_t SET x = x + 1")
    refreshed("cwmd_share_v", query, days(4)) shouldBe Map("cwmd_share_t" -> "updated compacted")
    sql("INSERT INTO cwmd_share_t VALUES ('k1', 1000)")
    refreshed("cwmd_share_v", query, days(5)) shouldBe Map("cwmd_share_t" -> "updated delta:1@1")
    held("cwmd_share_v") shouldBe Seq('v' -> 40L, 'd' -> 1L)
  }

  it("rebuilds its state for a deleted extremum, then writes deltas on the rebuilt one") {
    counts("cwmd_max_t", 40, 120)
    val query = totals("cwmd_max_t", ", MAX(x) AS top")
    created("cwmd_max_v", query)
    refreshed("cwmd_max_v", query, days(1))
    sql("INSERT INTO cwmd_max_t VALUES ('k1', 5000)")
    refreshed("cwmd_max_v", query, days(2)) shouldBe Map("cwmd_max_t" -> "updated delta:1@1")
    sql("DELETE FROM cwmd_max_t WHERE x = 5000")
    refreshed("cwmd_max_v", query, days(3)) shouldBe Map("cwmd_max_t" -> "rebuilt:extremum_deleted whole")
    sql("INSERT INTO cwmd_max_t VALUES ('k2', 6000)")
    refreshed("cwmd_max_v", query, days(4)) shouldBe Map("cwmd_max_t" -> "updated delta:1@1")
  }

  it("stays exact after a refresh stops between writing a delta and publishing the view") {
    counts("cwmd_stop_t", 40, 80)
    val query = totals("cwmd_stop_t")
    created("cwmd_stop_v", query)
    refreshed("cwmd_stop_v", query, days(1))
    sql("INSERT INTO cwmd_stop_t VALUES ('k1', 900)")
    val stopped = intercept[Exception] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("stopped")) {
        refresh("cwmd_stop_v", days(2))
      }
    }
    Iterator.iterate[Throwable](stopped)(_.getCause).takeWhile(_ != null).map(_.getMessage).toList should
      contain("stopped")
    // The retry reads the delta the stopped refresh wrote.
    refreshed("cwmd_stop_v", query, days(2)) shouldBe Map("cwmd_stop_t" -> "reused whole")
    sql("INSERT INTO cwmd_stop_t VALUES ('k2', 901)")
    refreshed("cwmd_stop_v", query, days(3)) shouldBe Map("cwmd_stop_t" -> "updated delta:1@2")
  }

  it("replays the changes since its newest whole state while deltas are off, as an engine without them does") {
    counts("cwmd_off_t", 40, 80)
    val query = totals("cwmd_off_t")
    created("cwmd_off_v", query)
    refreshed("cwmd_off_v", query, days(1))
    sql("INSERT INTO cwmd_off_t VALUES ('k1', 900)")
    refreshed("cwmd_off_v", query, days(2)) shouldBe Map("cwmd_off_t" -> "updated delta:1@1")
    sql("INSERT INTO cwmd_off_t VALUES ('k2', 901)")
    refreshed("cwmd_off_v", query, days(3)) shouldBe Map("cwmd_off_t" -> "updated delta:1@2")
    val root = MaintainedReads.rootOf(spark, location("cwmd_off_v"))
    val fs   = root.getFileSystem(spark.sessionState.newHadoopConf())
    val base = fs
      .listStatus(root)
      .toSeq
      .flatMap(folder => fs.listStatus(folder.getPath).toSeq.map(_.getPath.getName))
      .filter(_.startsWith("v"))
      .map(_.substring(1, 21).toLong)
    base should have size 1
    spark.conf.set(FeatureGate.MaintainedDeltasEnabledKey, "false")
    try {
      sql("INSERT INTO cwmd_off_t VALUES ('k3', 902)")
      val off = refresh("cwmd_off_v", days(4))
      assertMvCorrect("cwmd_off_v", frozen(query, days(4)))
      written(off) shouldBe Map("cwmd_off_t" -> "updated whole")
      off.path("maintained_reads").get(0).path("from_version").asLong() shouldBe base.head
    } finally spark.conf.unset(FeatureGate.MaintainedDeltasEnabledKey)
    sql("INSERT INTO cwmd_off_t VALUES ('k4', 903)")
    refreshed("cwmd_off_v", query, days(5)) shouldBe Map("cwmd_off_t" -> "updated delta:1@1")
    // Only the whole state written without deltas, and the delta on it, are left.
    held("cwmd_off_v") shouldBe Seq('v' -> 40L, 'd' -> 1L)
  }

  it("reads one state, deltas and all, for every copy of the aggregate") {
    counts("cwmd_copy_t", 40, 80)
    val query =
      """WITH parameters AS (SELECT current_timestamp() AS as_of),
        |totals AS (SELECT k, COUNT(*) AS n, SUM(x) AS total FROM cwmd_copy_t GROUP BY k)
        |SELECT a.k, a.n, b.total, p.as_of
        |FROM totals a JOIN totals b ON a.k = b.k CROSS JOIN parameters p""".stripMargin
    created("cwmd_copy_v", query)
    refreshed("cwmd_copy_v", query, days(1)) shouldBe Map("cwmd_copy_t" -> "rebuilt:no_state whole")
    sql("INSERT INTO cwmd_copy_t VALUES ('k1', 900), ('k2', 901)")
    refreshed("cwmd_copy_v", query, days(2)) shouldBe Map("cwmd_copy_t" -> "updated delta:2@1")
    sql("DELETE FROM cwmd_copy_t WHERE k = 'k3'")
    refreshed("cwmd_copy_v", query, days(3)) shouldBe Map("cwmd_copy_t" -> "updated delta:1@2")
  }
}
