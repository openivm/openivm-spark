package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter

/** Clock windows over inputs read with change-feed options (`WITH ('changeFeedMode' = 'log', ...)`), including a
  * window above a UNION ALL of such reads.
  */
class ClockWindowDeltaInputSpec extends IvmParitySpecBase("clock-window-delta-input") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val log       = "WITH ('changeFeedMode' = 'log', 'skipChangeCommits' = 'true')"
  private val timestamp = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0        = Instant.parse("2026-03-10T10:30:00Z")

  // Only appends reach these inputs, so the accepted rows equal the tables.
  private def frozen(query: String, at: Instant): String =
    query
      .replace(log, "")
      .replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${timestamp.format(at)}'")
      .replaceAll("(?i)current_date\\(\\)", s"DATE '${at.atOffset(ZoneOffset.UTC).toLocalDate}'")

  private def strategy(view: String): String =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get.refreshTypeName

  private def refreshAt(view: String, query: String, at: Instant): Unit = {
    EvaluationClock.withFixedClock(at)(refreshMv(view))
    assertMvCorrect(view, frozen(query, at))
  }

  private def unionOf(left: String, right: String, outer: String): String = {
    val months =
      "ym BETWEEN DATE_FORMAT(DATE_SUB(current_date(), 9), 'yyyyMM') AND DATE_FORMAT(current_date(), 'yyyyMM')"
    s"""SELECT * FROM (
       |  SELECT k, t, v FROM $left $log WHERE $months
       |  UNION ALL
       |  SELECT k, t, v FROM $right $log WHERE $months
       |) u WHERE $outer""".stripMargin
  }

  private def seed(tables: String*): Unit = tables.foreach { table =>
    sql(s"CREATE TABLE $table (k INT, t TIMESTAMP, v STRING, ym STRING) USING DELTA")
    sql(s"""INSERT INTO $table VALUES
           |  (1, TIMESTAMP '2026-03-01 08:00:00', 'old', '202603'),
           |  (2, TIMESTAMP '2026-03-09 23:00:00', 'yesterday', '202603'),
           |  (3, TIMESTAMP '2026-03-10 09:00:00', 'today', '202603'),
           |  (4, TIMESTAMP '2026-02-28 09:00:00', 'last_month', '202602')""".stripMargin)
  }

  it("keeps a day window above a UNION ALL of log-mode reads with their own month windows STRICT") {
    val (left, right, view) = ("cwd_raw", "cwd_raw2", "cwd_union_days")
    seed(left, right)
    val query = unionOf(left, right, "t >= date_sub(current_date(), 7)")
    EvaluationClock.withFixedClock(T0) {
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    }
    strategy(view) should not be RefreshTypeCode.FullRefreshName
    assertMvCorrect(view, frozen(query, T0))
    sql(s"INSERT INTO $left VALUES (5, TIMESTAMP '2026-03-11 06:00:00', 'tomorrow', '202603')")
    refreshAt(view, query, T0.plusSeconds(86400L))
    sql(s"INSERT INTO $right VALUES (6, TIMESTAMP '2026-03-17 12:00:00', 'next_week', '202603')")
    refreshAt(view, query, T0.plusSeconds(8L * 86400L))
  }

  it("binds an hour-exact CURRENT_TIMESTAMP window above a UNION ALL of log-mode reads") {
    val (left, right, view) = ("cwd_hour_raw", "cwd_hour_raw2", "cwd_union_hours")
    seed(left, right)
    val query = unionOf(left, right, "t >= current_timestamp() - INTERVAL 12 HOURS")
    EvaluationClock.withFixedClock(T0) {
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    }
    strategy(view) shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(query, T0))
    refreshAt(view, query, T0.plusSeconds(3600L))
    sql(s"INSERT INTO $right VALUES (7, TIMESTAMP '2026-03-10 11:00:00', 'fresh', '202603')")
    refreshAt(view, query, T0.plusSeconds(4L * 3600L))
    refreshAt(view, query, T0.plusSeconds(30L * 3600L))
  }
}
