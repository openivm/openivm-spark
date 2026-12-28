package org.openivm.spark.commands

import java.time.{Instant, LocalDateTime, ZoneId}

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{
  CurrentDate,
  CurrentTimeZone,
  CurrentTimestamp,
  Expression,
  Literal,
  LocalTimestamp,
  Now
}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{DateType, StringType, TimestampNTZType, TimestampType}

/** The statement clock one OpenIVM write evaluated.
  *
  * @param dependent whether the evaluated query reads the clock or session time zone
  * @param micros    instant bound into the query, in microseconds since the epoch
  * @param binding   `bound`, `unbound` (clock read but not recorded) or `not_evaluated`
  */
private[spark] final case class EvaluationClock(dependent: Boolean, micros: Option[Long], binding: String)

private[spark] object EvaluationClock {
  val Bound        = "bound"
  val Unbound      = "unbound"
  val NotEvaluated = EvaluationClock(dependent = false, micros = None, binding = "not_evaluated")
  val UnboundClock = EvaluationClock(dependent = true, micros = None, binding = Unbound)

  @volatile private var fixedClock: Option[Instant] = None

  /** Runs `body` with the clock of every CREATE and REFRESH fixed at `instant`. For tests. */
  def withFixedClock[A](instant: Instant)(body: => A): A = synchronized {
    val previous = fixedClock
    fixedClock = Some(instant)
    try body
    finally fixedClock = previous
  }

  /** The instant a CREATE or REFRESH evaluates its clock at. */
  def instant(): Instant = fixedClock.getOrElse(Instant.now())

  def now(): Long = DateTimeUtils.instantToMicros(instant())

  def dependsOn(plan: LogicalPlan): Boolean =
    plan
      .collectWithSubqueries { case node => node.expressions.exists(_.exists(MvDeterminism.isTimeDependent)) }
      .contains(true)

  /** `plan` with each clock read replaced by its value at `micros`, as Spark's `ComputeCurrentTime`
    * does for one statement; `None` when a clock read has no replay rule.
    */
  def bind(spark: SparkSession, plan: LogicalPlan, micros: Long): Option[LogicalPlan] = {
    val clock = values(spark.sessionState.conf.sessionLocalTimeZone, micros)
    val bound = plan.transformDownWithSubqueries { case node => node.transformExpressionsDown(clock) }
    if (dependsOn(bound)) None else Some(bound)
  }

  /** `expression` with each clock read replaced by its value at `micros`. */
  def bind(expression: Expression, sessionZone: String, micros: Long): Expression =
    expression.transformDown(values(sessionZone, micros))

  private def values(sessionZone: String, micros: Long): PartialFunction[Expression, Expression] = {
    val instant                          = DateTimeUtils.microsToInstant(micros)
    def zone(id: Option[String]): ZoneId = DateTimeUtils.getZoneId(id.getOrElse(sessionZone))

    {
      case date: CurrentDate => Literal.create(DateTimeUtils.microsToDays(micros, zone(date.timeZoneId)), DateType)
      case CurrentTimestamp() | Now() => Literal.create(micros, TimestampType)
      case CurrentTimeZone()          => Literal.create(sessionZone, StringType)
      case local: LocalTimestamp =>
        Literal.create(
          DateTimeUtils.localDateTimeToMicros(LocalDateTime.ofInstant(instant, zone(local.timeZoneId))),
          TimestampNTZType
        )
    }
  }

  /** `plan` evaluated at `micros`, with the clock record for its refresh evidence. */
  def bindPlan(spark: SparkSession, plan: LogicalPlan, micros: Long): (LogicalPlan, EvaluationClock) =
    if (!dependsOn(plan)) (plan, NotEvaluated)
    else
      bind(spark, plan, micros) match {
        case Some(bound) => (bound, EvaluationClock(dependent = true, micros = Some(micros), binding = Bound))
        case None        => (plan, UnboundClock)
      }

  /** `frame` evaluated at `micros`, with the clock record for its refresh evidence. */
  def bindFrame(spark: SparkSession, frame: DataFrame, micros: Long): (DataFrame, EvaluationClock) = {
    val plan           = frame.queryExecution.analyzed
    val (bound, clock) = bindPlan(spark, plan, micros)
    (if (bound eq plan) frame else StreamingDatasetAccess.ofRows(spark, bound), clock)
  }
}
