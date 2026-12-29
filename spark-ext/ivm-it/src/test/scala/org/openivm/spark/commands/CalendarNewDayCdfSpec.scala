package org.openivm.spark.commands

import java.time.Instant

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class CalendarNewDayCdfSpec extends IvmParitySpecBase("calendar-new-day") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(
      "spark.sql.session.timeZone"                                  -> "UTC",
      FeatureGate.ProfileRefreshKey                                 -> "true",
      "spark.databricks.delta.replaceWhere.constraintCheck.enabled" -> "true"
    )

  it("expires whole ranking partitions, keeps skipped rows and repairs existing days by key") {
    val src    = "cnd_events"
    val ledger = "cnd_ledger"
    val mv     = "cnd_latest"
    val log    = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    def at[A](day: Int)(f: => A): A =
      EvaluationClock.withFixedClock(Instant.parse(f"2026-03-$day%02dT00:00:00Z"))(f)
    def query(from: String, day: String): String =
      s"""SELECT d AS batch, k, id, rank() OVER (PARTITION BY d, k ORDER BY id) AS r
         |FROM $from WHERE d >= date_sub($day,1)""".stripMargin
    Seq(src, ledger).foreach { t =>
      sql(s"CREATE TABLE $t(d DATE,k INT,id INT) USING DELTA")
      sql(s"INSERT INTO $t VALUES (DATE '2026-03-01',1,1),(DATE '2026-03-02',NULL,2)")
    }
    at(2)(
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS ${query(s"$src $log", "current_date()")}")
        .collect()
    )
    val start = mvDataVersion(mv)
    Seq(src, ledger).foreach(t => sql(s"INSERT INTO $t VALUES (DATE '2026-03-03',NULL,3),(DATE '2026-03-03',NULL,3)"))
    at(3)(refreshMv(mv))
    assertMvCorrect(mv, query(ledger, "DATE '2026-03-03'"))
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(mv)).map(_.stepName)
    steps should contain("calendar_window_new_day")
    val feed = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start + 1)
      .load(mvDataLocation(mv))
      .selectExpr("id", "_change_type")
    val expected = sql("SELECT * FROM VALUES (1,'delete'),(3,'insert'),(3,'insert') AS d(id,op)")
    feed.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(feed).count() shouldBe 0L
    sql(s"DELETE FROM $src WHERE id=3")
    Seq(src, ledger).foreach(t => sql(s"INSERT INTO $t VALUES (DATE '2026-03-03',NULL,1)"))
    at(4)(refreshMv(mv))
    assertMvCorrect(mv, query(ledger, "DATE '2026-03-04'"))
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(mv) && r.stepName == "calendar_window_new_day") shouldBe 1
  }
}
