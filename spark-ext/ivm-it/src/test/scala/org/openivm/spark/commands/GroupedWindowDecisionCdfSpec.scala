package org.openivm.spark.commands

import com.codahale.metrics.Counter
import org.apache.spark.sql.DataFrame
import org.openivm.spark.common.{FeatureGate, GroupedDistinctState, MvCatalog, MvMetadata}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.openivm.spark.telemetry.metrics.OpenIvmMetrics

class GroupedWindowDecisionCdfSpec extends IvmParitySpecBase("grouped-window-decisions") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.WindowSinglePassReplaceEnabledKey -> "true",
    FeatureGate.GroupedWindowStateEnabledKey      -> "true"
  )

  private val view = "gwd_rank"
  private val query = "WITH grouped AS (SELECT k,COUNT(*) AS n,COUNT(DISTINCT v) AS d,SUM(v) AS s " +
    "FROM gwd_input GROUP BY k) SELECT k,n,d,s,RANK() OVER(ORDER BY n DESC) AS rank FROM grouped"
  private val refreshPrefix = "refresh.grouped_window."

  override def beforeAll(): Unit = {
    super.beforeAll()
    sql("CREATE TABLE gwd_input(k BIGINT,v BIGINT) USING DELTA")
    sql("INSERT INTO gwd_input VALUES(1,7),(1,7),(2,8)")
    sql(s"CREATE MATERIALIZED VIEW $view AS $query")
    GroupedDistinctState.checkpoint(spark, view) should not be empty
  }

  private def meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
  private def load(m: MvMetadata) =
    GroupedWindowStatePlan.load(spark, view, m, m.sourceTables.map(n => n -> spark.table(n).schema).toMap)

  private def changes(prefix: String)(body: => Unit): Map[String, Long] = {
    OpenIvmMetrics.enabled shouldBe true
    def counts = OpenIvmMetrics.snapshot(prefix).map {
      case (name, c: Counter) => name -> c.getCount
      case (name, _)          => fail(s"Expected a counter at $prefix$name")
    }
    val before = counts
    body
    val after = counts
    before.keySet.subsetOf(after.keySet) shouldBe true
    after.map { case (key, count) => key -> (count - before.getOrElse(key, 0L)) }.filter(_._2 != 0L)
  }

  it("distinguishes an absent grouped program from an attempted load that rejects its input") {
    val m        = meta
    val absent   = changes(refreshPrefix) { load(m.copy(properties = Map.empty)) shouldBe None }
    val rejected = changes(refreshPrefix) { load(m.copy(querySql = "SELECT 1")) shouldBe None }
    (absent, rejected) shouldBe (
      Map("load.no_program" -> 1L),
      Map("load.entered"    -> 1L, "load.rejected.argument" -> 1L)
    )
  }

  it("returns None and accounts for a stale cache generation at both the cache-size and refresh sites") {
    val m        = meta
    val plan     = load(m).get
    val tz       = "spark.sql.session.timeZone"
    val original = spark.conf.getOption(tz)
    spark.conf.set(tz, if (spark.conf.get(tz) == "Asia/Tokyo") "UTC" else "Asia/Tokyo")
    try {
      changes(refreshPrefix) { plan.refresh(m, Nil, Map.empty) shouldBe None } shouldBe Map(
        "entered"                      -> 1L,
        "cache_read.entered"           -> 1L,
        "cache_read.ok"                -> 1L,
        "cache_size.entered"           -> 1L,
        "cache_size.rejected.argument" -> 1L,
        "rejected.cache_size"          -> 1L
      )
    } finally original.fold(spark.conf.unset(tz))(value => spark.conf.set(tz, value))
  }

  it("rethrows the original delta-frame lookup failure without reporting a selected result") {
    val m       = meta
    val plan    = load(m).get
    val failure = new IllegalStateException("failed to supply grouped delta frame")
    val deltas  = Map.empty[String, DataFrame].withDefault(_ => throw failure)
    changes(refreshPrefix) {
      val thrown = intercept[IllegalStateException] { plan.refresh(m, Nil, deltas) }
      thrown should be theSameInstanceAs failure
    } shouldBe Map(
      "entered"            -> 1L,
      "cache_read.entered" -> 1L,
      "cache_read.ok"      -> 1L,
      "cache_size.entered" -> 1L,
      "cache_size.ok"      -> 1L,
      "failed"             -> 1L
    )
  }

  it("records one selection for a successful grouped refresh and no grouped decision with G disabled") {
    val writable   = "gwd_writable"
    val created    = changes("create.grouped_window.") { sql(s"CREATE MATERIALIZED VIEW $writable AS $query") }
    def checkpoint = GroupedDistinctState.checkpoint(spark, writable).get.toVector
    val initial    = checkpoint
    sql("INSERT INTO gwd_input VALUES(2,9)")
    val selected = changes(refreshPrefix) { refreshMv(writable) }
    assertMvCorrect(writable, query)
    checkpoint should not equal initial
    sql("INSERT INTO gwd_input VALUES(3,10)")
    spark.conf.set(FeatureGate.GroupedWindowStateEnabledKey, "false")
    val disabled =
      try changes(refreshPrefix) { refreshMv(writable) }
      finally spark.conf.set(FeatureGate.GroupedWindowStateEnabledKey, "true")
    assertMvCorrect(writable, query)
    disabled shouldBe empty
    selected shouldBe Map(
      "load.entered"       -> 1L,
      "load.ok"            -> 1L,
      "entered"            -> 1L,
      "selected"           -> 1L,
      "cache_read.entered" -> 1L,
      "cache_read.ok"      -> 1L,
      "cache_size.entered" -> 1L,
      "cache_size.ok"      -> 1L
    )
    created shouldBe Map("plan.entered" -> 1L, "plan.ok" -> 1L, "initial.entered" -> 1L, "initial.ok" -> 1L)
  }
}
