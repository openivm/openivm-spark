package org.openivm.spark.commands

import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog, RefreshTypeCode}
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

  it("expires duplicate images and admits late and formerly future rows in one clock commit") {
    val (left, right, view) = ("cwd_exp_l", "cwd_exp_r", "cwd_exp_mv")
    seed(left, right)
    sql(s"INSERT INTO $left VALUES (5, TIMESTAMP '2026-03-10 12:00:00', 'future', '202603')")
    sql("CREATE TABLE cwd_labels (label INT) USING DELTA")
    sql("INSERT INTO cwd_labels VALUES (3)")
    val events = unionOf(
      left,
      right,
      "t >= date_trunc('HOUR', current_timestamp()) - INTERVAL 12 HOURS AND t <= current_timestamp()"
    )
    val query = s"SELECT e.k, e.t AS event_time, d.label FROM ($events) e LEFT JOIN cwd_labels $log AS d ON e.k=d.label"
    EvaluationClock.withFixedClock(T0) {
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    }
    val start = mvDataVersion(view)
    sql(s"""INSERT INTO $right VALUES (6, TIMESTAMP '2026-03-10 10:30:00', 'late', '202603'),
           |(6, TIMESTAMP '2026-03-10 10:30:00', 'late', '202603'),
           |(7, TIMESTAMP '2026-03-10 13:30:00', 'fresh', '202603'),
           |(8, TIMESTAMP '2026-03-10 01:59:59', 'expired', '202603'), (9, NULL, 'null', '202603'),
           |(10, TIMESTAMP '2026-03-10 02:00:00', 'floor', '202603')""".stripMargin)
    refreshAt(view, query, T0.plusSeconds(4L * 3600L))
    mvDataVersion(view) shouldBe start + 1
    val feed = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start + 1)
      .load(mvDataLocation(view))
      .select("k", "_change_type")
    val expected = sql(
      "SELECT * FROM VALUES (2,'delete'),(2,'delete'),(5,'insert'),(6,'insert'),(6,'insert'),(7,'insert'),(10,'insert') AS c(k,op)"
    )
    feed.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(feed).count() shouldBe 0L
    def expiries = RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(view) && r.stepName == "clock_window_range_expiry")
    expiries shouldBe 1
    sql("INSERT INTO cwd_labels VALUES (6)")
    refreshAt(view, query, T0.plusSeconds(5L * 3600L))
    refreshAt(view, query, T0)
    expiries shouldBe 1
    val beforeRetry = mvDataVersion(view)
    val at          = T0.plusSeconds(14L * 3600L)
    intercept[IllegalStateException] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("after range commit")) {
        EvaluationClock.withFixedClock(at)(refreshMv(view))
      }
    }.getMessage should include("after range commit")
    mvDataVersion(view) shouldBe beforeRetry + 1
    refreshAt(view, query, at)
    mvDataVersion(view) shouldBe beforeRetry + 1
  }

  it("keeps plain Delta change feeds readable when two clock cuts expire scattered rows of one file") {
    val source = "cwd_scattered"
    val view   = "cwd_scattered_mv"
    val child  = "cwd_scattered_copy"
    sql(s"CREATE TABLE $source (k BIGINT, t TIMESTAMP) USING DELTA")
    // Each hour expires every third row across sixteen bitmap containers, too large for writeUTF.
    sql(s"""INSERT INTO $source SELECT id, timestamp_seconds(unix_seconds(TIMESTAMP '2026-03-09 23:00:00')
           | + (id % 3) * 3600) FROM range(0, 1048576, 1, 1)""".stripMargin)
    val query = s"SELECT k, t FROM $source $log WHERE t >= current_timestamp() - INTERVAL 12 HOURS"
    val copy  = s"SELECT k FROM $view"
    EvaluationClock.withFixedClock(T0) {
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
      sql(s"CREATE MATERIALIZED VIEW $child REFRESH POLICY INCREMENTAL STRICT AS $copy").collect()
    }
    val target = DeltaLog.forTable(spark, mvDataLocation(view))
    val file   = target.update().allFiles.collect().toSeq
    file.size shouldBe 1
    (1 to 2).foreach { hour =>
      val version = mvDataVersion(view) + 1
      sql(s"INSERT INTO $source VALUES (-$hour, TIMESTAMP '2026-03-10 08:00:00')")
      refreshAt(view, query, T0.plusSeconds(hour * 3600L))
      mvDataVersion(view) shouldBe version
      if (hour == 1) {
        target
          .update()
          .allFiles
          .collect()
          .exists(f => f.path == file.head.path && f.deletionVector != null) shouldBe true
      }
      val feed = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", version)
        .option("endingVersion", version)
        .load(mvDataLocation(view))
        .select("k", "_change_type")
      val expected = sql(s"""SELECT id AS k, 'delete' AS op FROM range(1048576) WHERE id % 3 = ${hour - 1}
                            |UNION ALL SELECT CAST(-$hour AS BIGINT), 'insert'""".stripMargin)
      feed.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(feed).count() shouldBe 0L
      refreshMv(child)
      assertMvCorrect(child, copy)
    }
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith(view) && r.stepName == "clock_window_range_expiry") shouldBe 2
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
