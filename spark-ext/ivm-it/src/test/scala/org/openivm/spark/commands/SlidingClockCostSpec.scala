package org.openivm.spark.commands

import java.time.Instant

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class SlidingClockCostSpec extends IvmParitySpecBase("sliding-clock-cost") with CdfMode with ClockRefreshCost {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"         -> "UTC",
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  it("reads only boundary partitions for a clock-only projection instead of its long window") {
    val source = "slcost_source"
    val policy = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    val clock  = "current_timestamp()"
    val hash   = "4b692b649ba7489c57211529d35ce04c"
    val query = s"""SELECT id,stamp FROM $source $policy
      |WHERE ym BETWEEN date_format($clock - INTERVAL 89 DAYS,'yyyyMM') AND date_format($clock,'yyyyMM')
      |AND stamp BETWEEN $clock - INTERVAL 89 DAYS AND $clock""".stripMargin
    sql(s"""CREATE TABLE $source USING DELTA PARTITIONED BY (ym,stamp) AS
      |SELECT id,cast(date_add(DATE '2026-01-01',cast(id % 92 AS INT)) AS TIMESTAMP) AS stamp,
      |date_format(date_add(DATE '2026-01-01',cast(id % 92 AS INT)),'yyyyMM') AS ym FROM range(92000)""".stripMargin)
    val views = Seq("slcost_compare", "slcost_slide")
    views.foreach { view =>
      EvaluationClock.withFixedClock(Instant.parse("2026-03-31T00:00:00Z")) {
        sql(s"""CREATE MATERIALIZED VIEW $view USING DELTA
          |TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')
          |PARTITIONED BY (stamp)
          |REFRESH POLICY INCREMENTAL STRICT AS $query""".stripMargin).collect()
      }
    }
    val measurements = views.zipWithIndex.map { case (view, index) =>
      val result = measure(view) {
        MvCommandHelper.withSessionConf(
          spark,
          Map(FeatureGate.ClockWindowClockDeltaEnabledKey -> (index == 1).toString)
        ) {
          EvaluationClock.withFixedClock(Instant.parse("2026-04-01T00:00:00Z")) {
            sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").collect()
          }
        }
      }
      assertMvCorrect(view, query.replace(policy, "").replace(clock, "TIMESTAMP '2026-04-01 00:00:00'"))
      result
    }
    writeCostReport("sliding-clock-cost", measurements)
    val before = measurements.head.rowsRead
    val after  = measurements.last.rowsRead
    val steps = RefreshProfileCatalog
      .scanAll(spark)
      .filter(r =>
        r.viewName
          .endsWith("slcost_slide") && (r.stepName.startsWith("clock_window") || r.stepName == "stored_rows_proof")
      )
      .map(r => r.stepName -> r.detail)
    withClue((measurements.map(_.tsv), steps)) { after should be < before / 4L }
  }
}
