package org.openivm.spark.commands

import java.time.Instant
import java.util.concurrent.atomic.AtomicLong

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.DataFrame
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class CalendarRelationalCostSpec extends IvmParitySpecBase("calendar-relational-cost") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"           -> "UTC",
    "spark.sql.shuffle.partitions"         -> "48",
    "spark.sql.autoBroadcastJoinThreshold" -> "25MB",
    FeatureGate.StateSyncAsyncEnabledKey   -> "false",
    FeatureGate.ProfileRefreshKey          -> "true"
  )

  private def shuffledRows(run: => Unit): Long = {
    val shuffle = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(end: SparkListenerTaskEnd): Unit =
        Option(end.taskMetrics).foreach(m => shuffle.addAndGet(m.shuffleWriteMetrics.recordsWritten))
    }
    val sc = spark.sparkContext
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    try {
      run
      OpenIvmCostCountBus.drain(sc)
      shuffle.get()
    } finally sc.removeSparkListener(listener)
  }

  it("repairs an existing day with exact relational keys and exact CDF") {
    val src               = "crcs_source"
    val mv                = "crcs_mv"
    val instant           = Instant.parse("2026-03-03T00:00:00Z")
    def at[A](f: => A): A = EvaluationClock.withFixedClock(instant)(f)
    def query(from: String, day: String): String =
      s"SELECT d, k, id, rank() OVER (PARTITION BY d,k ORDER BY id) AS r FROM $from WHERE d >= date_sub($day,1)"
    sql(s"CREATE TABLE $src(d DATE,k BIGINT,id BIGINT) USING DELTA")
    sql(s"INSERT INTO $src SELECT DATE '2026-03-03', IF(id=0,NULL,id % 200000), id FROM range(400000)")
    val log = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    at(
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS ${query(s"$src $log", "current_date()")}")
        .collect()
    )
    val before = mvDataVersion(mv)
    sql(s"INSERT INTO $src SELECT DATE '2026-03-03', IF(id=0,NULL,id), id-100000 FROM range(100000)")
    val refreshed = shuffledRows(at(refreshMv(mv)))
    val ctas = shuffledRows {
      sql(s"CREATE TABLE crcs_full USING DELTA AS ${query(src, "DATE '2026-03-03'")}").collect(); ()
    }
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(mv)).map(_.stepName).toSet
    steps should contain("calendar_window_partitions")
    val after = mvDataVersion(mv)
    after shouldBe before + 1L
    val path                                 = mvDataLocation(mv)
    def visible(frame: DataFrame): DataFrame = frame.selectExpr("d", "k", "id", "r")
    val prior = visible(spark.read.format("delta").option("versionAsOf", before).load(path))
    val full  = visible(spark.table("crcs_full"))
    val cdf   = spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", after).load(path)
    val inserts = visible(cdf.where("_change_type IN ('insert','update_postimage')"))
    val deletes = visible(cdf.where("_change_type IN ('delete','update_preimage')"))
    def same(a: DataFrame, b: DataFrame): Unit = {
      a.exceptAll(b).count() shouldBe 0L
      b.exceptAll(a).count() shouldBe 0L
    }
    same(visible(spark.table(mv)), full)
    same(inserts, full.exceptAll(prior))
    same(deletes, prior.exceptAll(full))
    refreshed should be < ctas * 4L
  }
}
