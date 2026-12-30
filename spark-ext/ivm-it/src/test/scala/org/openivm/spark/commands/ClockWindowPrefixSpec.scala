package org.openivm.spark.commands

import java.time.Instant

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ClockWindowPrefixSpec extends IvmParitySpecBase("clock-window-prefix") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    "spark.sql.session.timeZone"             -> "UTC"
  )

  private val hash  = "33b512a45cde678f90123456789abcde"
  private val start = Instant.parse("2026-03-10T10:30:00Z")

  private def query(source: String, floor: String = "DATE '2026-03-01'", frame: String = "CURRENT ROW"): String =
    s"""WITH counts AS (SELECT event_day, COUNT(*) AS n FROM $source GROUP BY event_day),
       |days AS (SELECT EXPLODE(SEQUENCE($floor, current_date(), INTERVAL 1 DAY)) AS day),
       |grid AS (SELECT day, COALESCE(n, 0L) AS n FROM days
       |LEFT JOIN counts ON day = event_day)
       |SELECT day, SUM(n) OVER (ORDER BY day RANGE BETWEEN UNBOUNDED PRECEDING AND $frame) AS running
       |FROM grid""".stripMargin

  private def create(view: String, definition: String): Unit =
    EvaluationClock.withFixedClock(start) {
      sql(s"""CREATE MATERIALIZED VIEW $view USING DELTA
         |TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')
         |PARTITIONED BY (day) REFRESH POLICY INCREMENTAL STRICT AS $definition""".stripMargin).collect()
    }

  private def refresh(view: String, definition: String, days: Long): Map[String, String] = {
    val at = start.plusSeconds(days * 86400L)
    val id = EvaluationClock.withFixedClock(at) {
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getString(4)
    }
    assertMvCorrect(view, definition.replace("current_date()", s"DATE '${at.toString.take(10)}'"))
    RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == id).map(s => s.stepName -> s.detail).toMap
  }

  it("publishes only the new prefix days and retains earlier input to the running sum") {
    sql("CREATE TABLE cwpre_fixed (event_day DATE) USING DELTA")
    sql("""INSERT INTO cwpre_fixed VALUES (DATE '2026-03-01'), (DATE '2026-03-01'),
        |(DATE '2026-03-05'), (DATE '2026-03-11'), (DATE '2026-03-11')""".stripMargin)
    val definition = query("cwpre_fixed")
    create("cwpre_fixed_mv", definition)
    val next = refresh("cwpre_fixed_mv", definition, 1)
    next("clock_window_region") should include("prefix_window=true")
    next("clock_window_merged") shouldBe "removed_rows=0;appended_rows=1"
    next.keySet should not contain "clock_window_region_generator"
    val later = refresh("cwpre_fixed_mv", definition, 3)
    later("clock_window_region") should include("prefix_window=true")
    later("clock_window_merged") shouldBe "removed_rows=0;appended_rows=2"
    sql("INSERT INTO cwpre_fixed VALUES (DATE '2026-03-03')")
    val changed = refresh("cwpre_fixed_mv", definition, 4)
    changed("clock_window_region_skipped") should include("cumulative prefix input changed")
    refresh("cwpre_fixed_mv", definition, 5)("clock_window_region") should include("prefix_window=true")
    val stoppedAt = start.plusSeconds(6 * 86400L)
    intercept[IllegalStateException] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("prefix stopped")) {
        EvaluationClock.withFixedClock(stoppedAt) {
          sql(s"REFRESH MATERIALIZED VIEW cwpre_fixed_mv EXPECT QUERY HASH '$hash' IF EXISTS").collect()
        }
      }
    }
    EvaluationClock.withFixedClock(stoppedAt) {
      spark.newSession().sql(s"REFRESH MATERIALIZED VIEW cwpre_fixed_mv EXPECT QUERY HASH '$hash' IF EXISTS").collect()
    }
    assertMvCorrect("cwpre_fixed_mv", definition.replace("current_date()", "DATE '2026-03-16'"))
  }

  it("does not bound a moving floor that changes every retained cumulative total") {
    sql("CREATE TABLE cwpre_moving (event_day DATE) USING DELTA")
    sql("""INSERT INTO cwpre_moving VALUES (DATE '2026-03-08'), (DATE '2026-03-09'),
        |(DATE '2026-03-10'), (DATE '2026-03-11')""".stripMargin)
    val definition = query("cwpre_moving", "current_date() - INTERVAL 2 DAYS")
    create("cwpre_moving_mv", definition)
    val before = spark.table("cwpre_moving_mv").select("day", "running").collect().toSeq
    val steps  = refresh("cwpre_moving_mv", definition, 1)
    steps.keySet should not contain "clock_window_region"
    val after    = spark.table("cwpre_moving_mv").select("day", "running").collect().toSeq
    val retained = before.filter(row => after.exists(_.getDate(0) == row.getDate(0)))
    retained.size shouldBe 2
    retained.foreach { row =>
      after.find(_.getDate(0) == row.getDate(0)).get.getLong(1) should not be row.getLong(1)
    }
  }

  it("does not bound a following frame whose existing rows depend on newly generated days") {
    sql("CREATE TABLE cwpre_follow (event_day DATE) USING DELTA")
    sql("INSERT INTO cwpre_follow VALUES (DATE '2026-03-01'), (DATE '2026-03-11')")
    val definition = query("cwpre_follow", frame = "UNBOUNDED FOLLOWING")
    create("cwpre_follow_mv", definition)
    refresh("cwpre_follow_mv", definition, 1).keySet should not contain "clock_window_region"
  }

  it("refuses automatic descending spines and fixed future rows outside the clock ceiling") {
    sql("CREATE TABLE cwpre_future (event_day DATE) USING DELTA")
    sql("INSERT INTO cwpre_future VALUES (DATE '2026-03-10'), (DATE '2026-03-11'), (DATE '2026-03-12')")
    val reversed = query("cwpre_future", "DATE '2026-03-12'").replace(", INTERVAL 1 DAY", "")
    create("cwpre_reverse_mv", reversed)
    refresh("cwpre_reverse_mv", reversed, 1).keySet should not contain "clock_window_region"
    val future = query("cwpre_future").replace(
      "FROM grid",
      "FROM (SELECT * FROM grid UNION ALL SELECT DATE '2026-03-20' AS day, 1L AS n) u"
    )
    create("cwpre_future_mv", future)
    refresh("cwpre_future_mv", future, 1).keySet should not contain "clock_window_region"
  }
}
