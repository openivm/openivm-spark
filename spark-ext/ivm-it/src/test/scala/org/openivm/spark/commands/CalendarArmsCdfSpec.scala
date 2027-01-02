package org.openivm.spark.commands

import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.expressions.{And, Expression, XxHash64}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Join, LogicalPlan, Union}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.Instant

/** A calendar history repairs its changed dates for every entity OR its changed entities for every date. One filter of
  * that disjunction stops above every join whose inputs each hold one axis, as the SLA verdict's history crosses its
  * snapshots, and the whole history of every snapshot is computed (#810). Disjoint arms select the same rows once each,
  * and each arm tests the inputs of its own axes.
  */
class CalendarArmsCdfSpec extends IvmParitySpecBase("calendar-arms") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey        -> "true",
    "spark.sql.session.timeZone"         -> "UTC",
    "spark.sql.extensions" ->
      ("io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions," +
        classOf[CalendarArmsProbe].getName)
  )

  private def atInstant(query: String, instant: Instant): String =
    query.replace("current_timestamp()", s"timestamp_micros(${DateTimeUtils.instantToMicros(instant)})")

  it("repairs changed dates for every entity and changed entities for every date in disjoint arms") {
    val mv   = "arms_history"
    val hash = "0123456789abcdef0123456789abcdef"
    sql("CREATE TABLE arms_moments (subject STRING, day INT, stamp TIMESTAMP, metric INT) USING DELTA")
    sql(
      """INSERT INTO arms_moments VALUES ('a', 20200101, TIMESTAMP '2020-01-01', 2),
        |('b', 20200101, TIMESTAMP '2020-01-01', 3), ('b', 20200102, TIMESTAMP '2020-01-02', 4),
        |('c', 20200102, TIMESTAMP '2020-01-02', 5), ('a', 20200103, TIMESTAMP '2020-01-03', 6),
        |(NULL, 20200103, TIMESTAMP '2020-01-03', 1)""".stripMargin
    )
    val query =
      """WITH ticks AS (
        | SELECT day, MAX(stamp) AS stamp FROM arms_moments GROUP BY day
        |), reading AS (SELECT current_timestamp() AS ts), bounds AS (
        | SELECT t.day AS ref, to_date(CAST(t.day AS STRING), 'yyyyMMdd') AS d, t.stamp,
        | CASE WHEN t.day = MAX(t.day) OVER () THEN r.ts ELSE t.stamp END AS checked
        | FROM ticks t CROSS JOIN reading r
        |), observed AS (
        | SELECT m.subject, b.ref, MAX(m.metric) AS value, COUNT(*) AS n
        | FROM arms_moments m CROSS JOIN bounds b WHERE m.day <= b.ref GROUP BY m.subject, b.ref
        |)
        |SELECT o.subject, b.d, o.value, o.n, year(b.checked) AS y
        |FROM observed o JOIN bounds b ON o.ref = b.ref""".stripMargin
    val created = Instant.parse("2024-06-01T00:00:00Z")
    EvaluationClock.withFixedClock(created) {
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
    }
    // A new day for 'a' changes the calendar and 'a'; an old day's row changes 'b': both arms, overlapping at 'a'.
    sql("INSERT INTO arms_moments VALUES ('a', 20200104, TIMESTAMP '2020-01-04', 7)")
    sql("INSERT INTO arms_moments VALUES ('b', 20200101, TIMESTAMP '2020-01-01', 9)")
    val refreshed = Instant.parse("2024-06-02T00:00:00Z")
    CalendarArmsProbe.sawArms = false
    val receipt = EvaluationClock.withFixedClock(refreshed) {
      sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
    }
    receipt.getAs[String]("outcome") shouldBe "incremental_executed"
    val id = receipt.getAs[String]("refresh_id")
    RefreshProfileCatalog
      .scanAll(spark)
      .exists(r => r.refreshId == id && r.stepName == "clocked_slice_replace") shouldBe true
    CalendarArmsProbe.sawArms shouldBe true
    assertMvCorrect(mv, atInstant(query, refreshed))
  }
}

private object CalendarArmsProbe {
  @volatile var sawArms = false
}

/** Sees a union whose every arm tests an input of a join by one column's hash. */
class CalendarArmsProbe extends (SparkSessionExtensions => Unit) {
  private def conjuncts(condition: Expression): Seq[Expression] = condition match {
    case And(left, right) => conjuncts(left) ++ conjuncts(right)
    case other            => Seq(other)
  }

  private def keyTested(plan: LogicalPlan): Boolean = plan.exists {
    case j: Join =>
      j.children.exists(_.exists {
        case f: Filter =>
          conjuncts(f.condition).exists(c => c.references.size == 1 && c.exists(_.isInstanceOf[XxHash64]))
        case _ => false
      })
    case _ => false
  }

  override def apply(extensions: SparkSessionExtensions): Unit =
    extensions.injectOptimizerRule(_ =>
      new Rule[LogicalPlan] {
        override def apply(plan: LogicalPlan): LogicalPlan = {
          if (
            plan.exists {
              case u: Union => u.children.size > 1 && u.children.forall(keyTested)
              case _        => false
            }
          )
            CalendarArmsProbe.sawArms = true
          plan
        }
      }
    )
}
