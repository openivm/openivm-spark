package org.openivm.spark.commands

import com.codahale.metrics.Counter
import org.apache.spark.sql.DataFrame
import org.openivm.spark.common.{
  CdfChangeBatch,
  DeltaTableVersion,
  FeatureGate,
  GroupedDistinctState,
  MvCatalog,
  MvMetadata
}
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

  it("keeps selecting the grouped state across source edits that no group reads") {
    val mapped = "'delta.columnMapping.mode'='name', 'delta.minReaderVersion'='2', 'delta.minWriterVersion'='5'"
    val edits = Seq(
      "CHANGE COLUMN v COMMENT 'documented by persist_docs'",
      "ADD COLUMNS (extra INT)",
      "RENAME COLUMN note TO note_renamed",
      "DROP COLUMN note"
    )
    for ((edit, i) <- edits.zipWithIndex; policy <- Seq("AUTO", "INCREMENTAL STRICT")) {
      val src   = s"gwd_drift_src_${i}_${policy.length}"
      val name  = s"gwd_drift_${i}_${policy.length}"
      val query = this.query.replace("gwd_input", src)
      sql(s"CREATE TABLE $src (k BIGINT, v BIGINT, note STRING) USING DELTA TBLPROPERTIES ($mapped)")
      sql(s"INSERT INTO $src VALUES (1,7,'x'),(1,7,'y'),(2,8,'z')")
      sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY $policy AS $query")
      sql(s"INSERT INTO $src (k, v) VALUES (2, 9)")
      refreshMv(name)
      sql(s"ALTER TABLE $src $edit")
      sql(s"INSERT INTO $src (k, v) VALUES (3, 10)")
      withClue(s"$policy $edit") {
        val decisions = changes(refreshPrefix) { refreshMv(name) }
        withClue(decisions) { decisions.get("selected") shouldBe Some(1L) }
        assertMvCorrect(name, query)
      }
    }
  }

  it("rejects the grouped state when a read column is dropped and added again") {
    val mapped = "'delta.columnMapping.mode'='name', 'delta.minReaderVersion'='2', 'delta.minWriterVersion'='5'"
    val src    = "gwd_readd_src"
    val name   = "gwd_readd"
    // The read column is last, so the re-added column restores the exact catalog schema.
    sql(s"CREATE TABLE $src (k BIGINT, note STRING, v BIGINT) USING DELTA TBLPROPERTIES ($mapped)")
    sql(s"INSERT INTO $src VALUES (1,'x',7),(1,'y',7),(2,'z',8)")
    sql(s"CREATE MATERIALIZED VIEW $name AS ${query.replace("gwd_input", src)}")
    val m      = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(name)).get
    val source = m.sourceTables.head
    val start  = m.changeWatermarks(source).encode.stripPrefix("v:").toLong
    sql(s"ALTER TABLE $src DROP COLUMN v")
    sql(s"ALTER TABLE $src ADD COLUMNS (v BIGINT)")
    sql(s"INSERT INTO $src VALUES (3,'w',10)")
    val end  = DeltaTableVersion.deltaLogOption(spark, source).get.update().version
    val plan = GroupedWindowStatePlan.load(spark, name, m, Map(source -> spark.table(source).schema)).get
    val decisions = changes(refreshPrefix) {
      plan.refresh(m, Seq(CdfChangeBatch(source, start, end)), Map(source -> spark.table(source))) shouldBe None
    }
    decisions.get("rejected.source_changed") shouldBe Some(1L)
  }
}
