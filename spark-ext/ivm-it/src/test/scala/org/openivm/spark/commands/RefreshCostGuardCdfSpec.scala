package org.openivm.spark.commands

import java.time.Instant
import java.util.concurrent.atomic.AtomicLong

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class RefreshCostGuardCdfSpec extends IvmParitySpecBase("refresh-cost-guard") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    "spark.sql.session.timeZone"         -> "UTC",
    "spark.sql.shuffle.partitions"       -> "3",
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private def reads(body: => Unit): Long = {
    val count = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(end: SparkListenerTaskEnd): Unit = if (end.taskMetrics != null) {
        count.addAndGet(end.taskMetrics.inputMetrics.recordsRead)
        ()
      }
    }
    val sc = spark.sparkContext
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    try {
      body
      OpenIvmCostCountBus.drain(sc)
      count.get()
    } finally sc.removeSparkListener(listener)
  }

  private def check(view: String, query: String, newDay: Boolean = false): Unit = {
    val path   = mvDataLocation(view)
    val log    = DeltaLog.forTable(spark, path)
    val before = log.update()
    val refreshed = MvCommandHelper.withSessionConf(spark, Map(RefreshCostGuard.RatioKey -> "1")) {
      reads { refreshMv(view) }
    }
    val created   = reads { sql(s"CREATE TABLE ${view}_ref USING DELTA AS $query").collect(); () }
    val steps     = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(view))
    val decisions = steps.filter(_.stepName == RefreshCostGuard.Reason).map(_.detail)
    withClue(s"$view refresh=$refreshed CTAS=$created decisions=$decisions") {
      if (newDay) {
        steps.map(_.stepName) should contain("calendar_window_new_day")
        decisions shouldBe empty
      } else decisions.exists(_.startsWith("path=full;incremental_bytes=")) shouldBe true
      created should be > 0L
      refreshed should be <= (created * 101 / 100)
    }
    val after = log.update()
    after.version shouldBe before.version + 1
    after.metadata.id shouldBe before.metadata.id
    after.metadata.schema shouldBe before.metadata.schema
    after.metadata.configuration shouldBe before.metadata.configuration
    assertMvCorrect(view, s"SELECT * FROM ${view}_ref")
    val columns                = spark.table(view).columns.toSeq
    def pick(frame: DataFrame) = frame.selectExpr(columns: _*)
    val old                    = spark.read.format("delta").option("versionAsOf", before.version).load(path)
    val feed =
      spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", after.version).load(path)
    val left  = pick(old).unionAll(pick(feed.where("_change_type IN ('insert','update_postimage')")))
    val right = spark.table(view).unionAll(pick(feed.where("_change_type IN ('delete','update_preimage')")))
    left.exceptAll(right).count() shouldBe 0L
    right.exceptAll(left).count() shouldBe 0L
  }

  it("preserves the insert-only feed of a new window partition for a downstream projection") {
    sql("CREATE TABLE rcg_parent_rows USING DELTA AS SELECT id,id%100 AS k FROM range(60000)")
    val query = "SELECT id,k,row_number() OVER (PARTITION BY k ORDER BY id) AS rn FROM rcg_parent_rows"
    sql(s"CREATE MATERIALIZED VIEW rcg_parent REFRESH POLICY AUTO AS $query")
    sql("CREATE MATERIALIZED VIEW rcg_child AS SELECT k, id FROM rcg_parent WHERE rn=1")
    val before = mvDataVersion("rcg_parent")
    sql("INSERT INTO rcg_parent_rows VALUES (60001,101)")
    MvCommandHelper.withSessionConf(spark, Map(RefreshCostGuard.RatioKey -> "0.001")) { refreshMv("rcg_parent") }
    RefreshProfileCatalog
      .scanAll(spark)
      .exists(s =>
        s.viewName.endsWith("rcg_parent") &&
          s.stepName == RefreshCostGuard.Reason && s.detail.startsWith("path=incremental;") && s.detail
            .endsWith("allowed=false")
      ) shouldBe true
    assertMvCorrect("rcg_parent", query)
    val feed = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", before + 1)
      .load(mvDataLocation("rcg_parent"))
      .selectExpr("id", "k", "rn", "_change_type")
    val expected = sql("SELECT 60001L AS id,101L AS k,1 AS rn,'insert' AS _change_type")
    feed.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(feed).count() shouldBe 0L
    val childRead = reads { refreshMv("rcg_child") }
    childRead should be < 6000L
    assertMvCorrect("rcg_child", s"SELECT k,id FROM ($query) q WHERE rn=1")
  }

  it("bounds a ranked refresh without changing the target or consuming the next batch") {
    sql("CREATE TABLE rcg_events USING DELTA AS SELECT id, id % 1000 AS k FROM range(60000)")
    val query = "SELECT id,k,row_number() OVER (PARTITION BY k ORDER BY id DESC) AS rn FROM rcg_events"
    sql(s"CREATE MATERIALIZED VIEW rcg_r REFRESH POLICY AUTO AS $query")
    sql("INSERT INTO rcg_events VALUES (60001,1)")
    check("rcg_r", query)
    sql("INSERT INTO rcg_events VALUES (60002,2)")
    MvCommandHelper.withSessionConf(spark, Map(RefreshCostGuard.RatioKey -> "10000")) { refreshMv("rcg_r") }
    RefreshProfileCatalog
      .scanAll(spark)
      .exists(s =>
        s.viewName.endsWith("rcg_r") &&
          s.stepName == RefreshCostGuard.Reason && s.detail.startsWith("path=incremental;")
      ) shouldBe true
    assertMvCorrect("rcg_r", query)
  }

  it("bounds a lookup correction while preserving duplicate and unmatched owners") {
    sql("CREATE TABLE rcg_f USING DELTA AS SELECT id % 2000 AS k FROM range(60000)")
    sql("CREATE TABLE rcg_d USING DELTA AS SELECT id AS k, id AS v FROM range(1000)")
    val query = "SELECT f.k, d.v FROM rcg_f f LEFT JOIN rcg_d d ON f.k=d.k"
    sql(s"CREATE MATERIALIZED VIEW rcg_l REFRESH POLICY AUTO AS $query")
    sql("UPDATE rcg_d SET v = -1 WHERE k=1")
    check("rcg_l", query)
  }

  it("expires a calendar partition from accepted rows, not the skipped delete's snapshot") {
    def at[A](day: Int)(body: => A): A =
      EvaluationClock.withFixedClock(Instant.parse(f"2026-03-$day%02dT00:00:00Z"))(body)
    def query(src: String, day: String) =
      s"SELECT d,k,id,rank() OVER (PARTITION BY d,k ORDER BY id) AS r FROM $src WHERE d >= date_sub($day,1)"
    sql(
      "CREATE TABLE rcg_days USING DELTA AS SELECT date_add(DATE '2026-03-01', CAST(id%2 AS INT)) AS d,id%200 AS k,id FROM range(60000)"
    )
    at(2) {
      sql(
        s"CREATE MATERIALIZED VIEW rcg_c REFRESH POLICY AUTO AS ${query("rcg_days WITH ('changeFeedMode'='log','skipChangeCommits'='true')", "current_date()")}"
      )
    }
    sql("INSERT INTO rcg_days VALUES (DATE '2026-03-03',1,60001)")
    at(3) {
      check("rcg_c", query("rcg_days", "DATE '2026-03-03'"), newDay = true)
      sql("DELETE FROM rcg_days WHERE id=1")
      sql("INSERT INTO rcg_days VALUES (DATE '2026-03-03',2,60002)")
      MvCommandHelper.withSessionConf(spark, Map(RefreshCostGuard.RatioKey -> "1")) { refreshMv("rcg_c") }
      assertMvCorrect(
        "rcg_c",
        query("(SELECT * FROM rcg_days UNION ALL SELECT DATE '2026-03-02',1L,1L) q", "DATE '2026-03-03'")
      )
      RefreshProfileCatalog
        .scanAll(spark)
        .count(s =>
          s.viewName.endsWith("rcg_c") &&
            s.stepName == RefreshCostGuard.Reason && s.detail.startsWith("path=full;")
        ) shouldBe 1
    }
  }
}
