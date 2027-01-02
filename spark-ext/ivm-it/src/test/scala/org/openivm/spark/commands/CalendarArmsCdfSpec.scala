package org.openivm.spark.commands

import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.expressions.{And, Expression, Not, XxHash64}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Join, LogicalPlan, Union}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.types.{DataType, DateType, StringType}
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.Instant

/** A calendar history repairs its changed dates for every entity OR its changed entities for every date. One filter of
  * that disjunction stops above every join whose inputs each hold one axis, as the SLA verdict's history crosses its
  * snapshots, and every snapshot's history is computed (#810). Disjoint arms select the same rows once each, and each
  * arm tests the inputs of its own axes.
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
    sql("CREATE TABLE arms_days (day INT, stamp TIMESTAMP) USING DELTA")
    sql("CREATE TABLE arms_moments (subject STRING, day INT, metric INT) USING DELTA")
    sql(
      """INSERT INTO arms_days VALUES (20200101, TIMESTAMP '2020-01-01'), (20200102, TIMESTAMP '2020-01-02'),
        |(20200103, TIMESTAMP '2020-01-03')""".stripMargin
    )
    sql(
      """INSERT INTO arms_moments VALUES ('a', 20200101, 2), ('b', 20200101, 3), ('b', 20200102, 4),
        |('c', 20200102, 5), ('a', 20200103, 6), (NULL, 20200103, 1)""".stripMargin
    )
    val query =
      """WITH reading AS (SELECT current_timestamp() AS ts), bounds AS (
        | SELECT t.day AS ref, to_date(CAST(t.day AS STRING), 'yyyyMMdd') AS d, t.stamp,
        | CASE WHEN t.day = MAX(t.day) OVER () THEN r.ts ELSE t.stamp END AS checked
        | FROM arms_days t CROSS JOIN reading r
        |), observed AS (
        | SELECT m.subject, b.ref, MAX(m.metric) AS value, COUNT(*) AS n
        | FROM arms_moments m CROSS JOIN bounds b WHERE m.day <= b.ref GROUP BY m.subject, b.ref
        |), detail AS (
        | SELECT subject, ref, value, n, rank() OVER (PARTITION BY subject, ref ORDER BY value DESC) AS r FROM observed
        |)
        |SELECT o.subject, b.d, o.value, o.n, o.r, year(b.checked) AS y
        |FROM detail o JOIN bounds b ON o.ref = b.ref""".stripMargin
    val created = Instant.parse("2024-06-01T00:00:00Z")
    EvaluationClock.withFixedClock(created) {
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
    }
    // A new day changes the calendar; 'a' gains a row on it and 'b' on an old day: both arms, overlapping at 'a'.
    sql("INSERT INTO arms_days VALUES (20200104, TIMESTAMP '2020-01-04')")
    sql("INSERT INTO arms_moments VALUES ('a', 20200104, 7), ('b', 20200101, 9)")
    val refreshed = Instant.parse("2024-06-02T00:00:00Z")
    CalendarArmsProbe.sawDateArm = false
    CalendarArmsProbe.sawEntityArm = false
    val receipt = EvaluationClock.withFixedClock(refreshed) {
      sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
    }
    receipt.getAs[String]("outcome") shouldBe "incremental_executed"
    val id    = receipt.getAs[String]("refresh_id")
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == id).map(_.stepName).toSet
    withClue(steps.toSeq.sorted.mkString(", ")) {
      steps should contain allOf ("clocked_group_period", "clocked_slice_replace")
    }
    CalendarArmsProbe.sawDateArm shouldBe true
    CalendarArmsProbe.sawEntityArm shouldBe true
    assertMvCorrect(mv, atInstant(query, refreshed))
  }
}

private object CalendarArmsProbe {
  @volatile var sawDateArm   = false
  @volatile var sawEntityArm = false
}

/** Sees each arm's tests below a join of its two axes: the date arm tests the calendar's dates and keeps every entity,
  * the entity arm tests the fact's entities and rejects the changed dates of the calendar.
  */
class CalendarArmsProbe extends (SparkSessionExtensions => Unit) {
  private def conjuncts(condition: Expression): Seq[Expression] = condition match {
    case And(left, right) => conjuncts(left) ++ conjuncts(right)
    case other            => Seq(other)
  }

  // The tests of one column's hash in `plan`, below any join it holds.
  private def keyTests(plan: LogicalPlan): Seq[Expression] = plan.collect { case f: Filter =>
    conjuncts(f.condition).filter(c => c.references.size == 1 && c.exists(_.isInstanceOf[XxHash64]))
  }.flatten

  // Whether `plan` tests a value of `dataType` by its hash, rejecting it if `negated`: a date or an entity name.
  private def tests(plan: LogicalPlan, dataType: DataType, negated: Boolean): Boolean = keyTests(plan).exists { c =>
    c.isInstanceOf[Not] == negated && c.exists {
      case h: XxHash64 => h.children.forall(_.dataType == dataType)
      case _           => false
    }
  }

  override def apply(extensions: SparkSessionExtensions): Unit =
    extensions.injectOptimizerRule(_ =>
      new Rule[LogicalPlan] {
        override def apply(plan: LogicalPlan): LogicalPlan = {
          // The arms of a slice meet as the children of one union, or alone where each is staged.
          (plan +: plan.collect { case u: Union => u.children }.flatten).foreach { arm =>
            arm.foreach {
              case j: Join =>
                val sides = j.children
                // The date arm keeps every entity: its fact input carries no key test at all.
                if (sides.exists(tests(_, DateType, negated = false)) && sides.exists(keyTests(_).isEmpty))
                  CalendarArmsProbe.sawDateArm = true
                if (
                  sides.exists(tests(_, StringType, negated = false)) && sides
                    .exists(tests(_, DateType, negated = true))
                )
                  CalendarArmsProbe.sawEntityArm = true
              case _ => ()
            }
          }
          plan
        }
      }
    )
}
