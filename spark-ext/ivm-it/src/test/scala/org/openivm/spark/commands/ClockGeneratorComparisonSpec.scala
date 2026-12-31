package org.openivm.spark.commands

import java.time.Instant

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ClockGeneratorComparisonSpec
    extends IvmParitySpecBase("clock-generator-comparison")
    with CdfMode
    with ClockRefreshCost {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"         -> "UTC",
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  Seq("stack", "window").foreach { shape =>
    it(s"measures a warmed clock-only $shape refresh against its exact lookup path") {
      val source = s"cgcost_${shape}_source"
      val clock  = "current_timestamp()"
      val hash   = "4b692b649ba7489c57211529d35ce04c"
      val gate   = FeatureGate.ClockWindowMaintainedReadsEnabledKey
      val from =
        if (shape == "stack") source
        else
          s"(SELECT a, MAX(b) OVER (PARTITION BY a ORDER BY b,id ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS b FROM $source) input"
      val query = s"""WITH counts AS (SELECT val, COUNT(*) AS n FROM $from
      |LATERAL VIEW STACK(2, a, b) s AS val GROUP BY val)
      |SELECT val,n,p.as_of,CASE WHEN p.as_of < TIMESTAMP '2026-03-31' THEN n ELSE -n END AS balance
      |FROM counts CROSS JOIN (SELECT $clock AS as_of) p""".stripMargin
      sql(
        s"CREATE TABLE $source USING DELTA AS SELECT id, cast(id % 16 as INT) AS a, cast(id % 23 as INT) AS b FROM range(92000)"
      )
      val views = Seq(s"cgcost_${shape}_lookup", s"cgcost_${shape}_core")
      views.zipWithIndex.foreach { case (view, i) =>
        MvCommandHelper.withSessionConf(spark, Map(gate -> (i == 1).toString)) {
          EvaluationClock.withFixedClock(Instant.parse("2026-03-30T00:00:00Z")) {
            sql(s"""CREATE MATERIALIZED VIEW $view USING DELTA
            |TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')
            |REFRESH POLICY INCREMENTAL STRICT AS $query""".stripMargin).collect()
          }
          EvaluationClock.withFixedClock(Instant.parse("2026-03-31T00:00:00Z")) {
            sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").collect()
          }
        }
      }
      val measurements = views.zipWithIndex.map { case (view, index) =>
        val result = measure(view) {
          MvCommandHelper.withSessionConf(
            spark,
            Map(gate -> (index == 1).toString)
          ) {
            EvaluationClock.withFixedClock(Instant.parse("2026-04-01T00:00:00Z")) {
              sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").collect()
            }
          }
        }
        assertMvCorrect(view, query.replace(clock, "TIMESTAMP '2026-04-01 00:00:00'"))
        result
      }
      writeCostReport(s"clock-generator-comparison-$shape", measurements)
      val before = measurements.head.rowsRead
      val after  = measurements.last.rowsRead
      withClue(measurements.map(_.tsv)) { after should be < before / 4L }
    }
  }
}
