package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.sql.{functions, AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.{FunctionIdentifier, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.{
  CTESubstitution,
  FunctionRegistry,
  ResolvedInlineTable,
  UnresolvedFunction
}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.optimizer.{InlineCTE, ReplaceDistinctWithAggregate}
import org.apache.spark.sql.catalyst.plans.{
  Cross,
  ExistenceJoin,
  FullOuter,
  Inner,
  LeftAnti,
  LeftOuter,
  LeftSemi,
  RightOuter
}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{
  BooleanType,
  ByteType,
  DataType,
  DateType,
  DecimalType,
  IntegerType,
  LongType,
  ShortType,
  StringType,
  TimestampNTZType,
  TimestampType
}
import org.openivm.spark.common.{
  DeltaCommitClassifier,
  DeltaSourcePolicy,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  RefreshPolicy,
  RefreshTypeCode,
  RewriteLineage,
  StatementSnapshots
}

import java.time.Instant
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Try
import scala.util.control.NonFatal

/** Decides whether a view that reads the clock can be refreshed by recomputing it at one recorded instant without
  * reading the history of its inputs (CLOCK_WINDOW_RECOMPUTE).
  *
  * An input is bounded when its rows reach the result only through a lower-bound clock window: a predicate
  * `row >= floor` (or `>`, `= floor`, `BETWEEN floor AND ...`) whose `floor` reads only the clock and never decreases
  * as the clock advances, such as `t >= current_timestamp() - INTERVAL 168 HOURS`, the same bound beside
  * `row IS NULL`, which also keeps the rows without a value, such as intervals that have not ended, or a disjunction of
  * such bounds on different rows, such as `day >= floor OR seen_at >= floor_ts`. Clock values a one-row CTE defines
  * and a join brings in count as clock values. The proof follows each window down to the scans whose rows it
  * restricts: through projections, filters, UNION ALL branches, joins, GROUP BY keys, window partition keys, windows
  * that only read later rows of their ordering, and inequality join conditions (`i.t >= L AND i.t <= d.t` bounds `d`),
  * also through a lookback that never decreases (`e.t >= CAST(d.day AS TIMESTAMP) - INTERVAL 28 DAYS` bounds `e`
  * when a window bounds `d.day`). A window that keeps null rows moves below neither the null-extended side of an outer
  * join nor a window ordered by its row. A refresh reads each bounded scan through its window, so Delta skips the files
  * outside it.
  *
  * An input that no window bounds is a lookup, read whole at each refresh. CREATE refuses one larger than the view's
  * [[LookupLimitProperty]] or else [[FeatureGate.ClockWindowMaxLookupBytesKey]]; a refresh always runs and records a
  * lookup that outgrew it. A lookup whose rows reach the result only by matching keys is a probe: it is equi-joined to
  * a side whose keys are bounded, because a clock window bounds every row of that side or it reads no input whole, as
  * an inner join, the optional side of an outer join or a semi or anti join, or a filter keeps only constant keys of
  * it. Its keys pass through projections, filters, UNION ALL branches, and GROUP BY, window partition and
  * deduplication keys. A refresh still scans a probe, so its limit is its own: [[ProbeLimitProperty]] or else
  * [[FeatureGate.ClockWindowMaxProbeBytesKey]]; a refresh stops before scanning one that has outgrown it.
  */
private[commands] object ClockWindow extends PredicateHelper {
  val Reason         = "clock_window_recompute"
  val Property       = "_ivm_clock_window_v1"
  val UnboundedInput = "CLOCK_WINDOW_LOOKUP_TOO_LARGE"
  val ProbeTooLarge  = "CLOCK_WINDOW_PROBE_TOO_LARGE"
  val Unsupported    = "CLOCK_WINDOW_UNSUPPORTED"

  /** Row property: whether a clock window bounds every row of the view, in terms of the inputs its row names, as CREATE
    * proved it from the definition it analyzed. A view that reads this one takes the proof from here instead of
    * analyzing this definition, and those of the views this one reads, again in every statement.
    */
  val OutputWindowProperty = "_ivm_output_window_v1"

  /** The reason a refresh that rewrote stored rows its region did not reach reports with `correctness_repair_executed`:
    * rows a defect or a write OpenIVM did not make left wrong (#597).
    */
  val RepairedReason = "stored_rows_repaired"

  private val Unproven = "the stored rows are not proven"

  /** A view's own lookup limit in its TBLPROPERTIES, which CREATE, EXPLAIN and each refresh read before the session's
    * [[FeatureGate.ClockWindowMaxLookupBytesKey]].
    */
  val LookupLimitProperty = "openivm.clockWindow.maxLookupBytes"

  /** A view's own probe limit in its TBLPROPERTIES, read before the session's
    * [[FeatureGate.ClockWindowMaxProbeBytesKey]].
    */
  val ProbeLimitProperty = "openivm.clockWindow.maxProbeBytes"

  private val json = new ObjectMapper()

  /** A proven floor of one read of `input`: its rows whose `row` is below `floor` cannot affect the result. With
    * `nulls`, a row whose `row` is null, such as an interval that has not ended, can. With `alternatives`, so can a row
    * that one of them admits.
    */
  final case class Bound(
      input: String,
      row: Expression,
      floor: Expression,
      strict: Boolean,
      nulls: Boolean = false,
      alternatives: Seq[Bound] = Nil
  ) {
    def sql: String = (copy(alternatives = Nil) +: alternatives)
      .map { b =>
        val bound = s"${render(b.row)} ${if (b.strict) ">" else ">="} ${render(b.floor)}"
        if (b.nulls) s"${render(b.row)} IS NULL OR $bound" else bound
      }
      .mkString(" OR ")
  }

  private def bound(input: String, d: Demand): Bound =
    Bound(input, d.row, d.floor, d.strict, d.nulls, d.alternatives.map(bound(input, _)))

  /** An input that no clock window bounds, with the bytes of its current Delta snapshot and, where a refresh keeps
    * aggregates of such inputs as state, why it keeps none of this one ([[MaintainedReads.blocker]]).
    */
  final case class Lookup(input: String, bytes: Long, unmaintained: Option[String] = None)

  /** An input that no clock window bounds and whose rows reach the result only by matching `keys`, with the bytes of
    * its current Delta snapshot.
    */
  final case class Probe(input: String, keys: Seq[String], bytes: Long)

  final case class Refusal(code: String, detail: String) {
    def message: String = s"$code: $detail"

    /** Whether the strategy would maintain the view, clock and all, but for the size of an input it reads. */
    def capacity: Boolean = code == UnboundedInput || code == ProbeTooLarge
  }

  /** How CREATE classifies a view it maintains as CLOCK_WINDOW_RECOMPUTE. */
  val classification: MvCommandHelper.EffectiveClassification = MvCommandHelper.EffectiveClassification(
    RefreshTypeCode.ClockWindowRecomputeName,
    RefreshTypeCode.ClockWindowRecompute,
    RefreshTypeCode.ClockWindowRecomputeName,
    Reason,
    emitsCascadeViewDelta = true
  )

  /** The refusal CREATE gives an admission whose lookup or probe exceeds its size limit. */
  def oversizedRefusal(admission: Admission): Option[Refusal] =
    admission.oversized.headOption
      .map { large =>
        Refusal(
          UnboundedInput,
          s"input ${large.input} is not bounded by a lower-bound clock window such as " +
            "`event_time >= current_timestamp() - INTERVAL 168 HOURS`, so each refresh would read it whole, and its " +
            s"${large.bytes} bytes (${human(large.bytes)}) exceed ${admission.limitSetting} " +
            s"(${human(admission.limit)}, limit in bytes: ${admission.limit}). " +
            large.unmaintained.fold("")(why => s"It isn't kept as aggregate state instead because $why. ") +
            "Bound its rows by such a window, read it through a smaller view, or raise the limit with " +
            s"the per-view TBLPROPERTIES setting '$LookupLimitProperty'."
        )
      }
      .orElse(admission.oversizedProbes.headOption.map { large =>
        Refusal(
          ProbeTooLarge,
          s"input ${large.input} reaches the result only through its keys ${large.keys.mkString(", ")}, but each " +
            s"refresh still scans it, and its ${human(large.bytes)} exceed ${admission.probeLimitSetting} " +
            s"(${human(admission.probeLimit)}). Bound its rows by a clock window, read it through a smaller view, or " +
            "raise the limit."
        )
      })

  /** The error that stops a refresh of `view` before it scans a probe that has outgrown its limit since CREATE, naming
    * the input, its size and the setting to raise, so a larger scan than the view allows never runs unnoticed.
    */
  def probeRefusal(view: TableIdentifier, admission: Admission): Option[AnalysisException] =
    admission.oversizedProbes.headOption.map { large =>
      new AnalysisException(
        "_LEGACY_ERROR_TEMP_2273",
        Map(
          "message" -> (s"$ProbeTooLarge: ${MvCommandHelper.sqlIdent(view)} cannot refresh: input ${large.input} " +
            s"reaches the result only through its keys ${large.keys.mkString(", ")}, and each refresh scans it, but " +
            s"its ${human(large.bytes)} (${large.bytes} bytes) now exceed ${admission.probeLimitSetting} " +
            s"(${human(admission.probeLimit)}). Raise ${admission.probeLimitSetting} above that size, or bound the " +
            "input's rows by a clock window. The refresh stopped before scanning it and left the view unchanged.")
        )
      )
    }

  /** Throws the [[probeRefusal]] of a clocked `plan` of `view` that recomputes a clock window. Each refresh path that
    * reads its inputs checks it first: an incremental write, a full recompute or a recovery.
    */
  def requireProbesWithinLimit(view: TableIdentifier, plan: ClockedCdf.Plan): Unit = plan match {
    case window: Recompute => probeRefusal(view, window.admission).foreach(refused => throw refused)
    case _                 =>
  }

  /** Why CREATE would not choose this strategy, given a verdict computed without refusing oversized lookups. */
  def refusal(verdict: Either[Refusal, Admission]): Option[Refusal] = verdict.fold(Some(_), oversizedRefusal)

  /** `findings` with `refusal` as a reason of its own, right after the first clock reason or else last. A refusal only
    * for an input's size leaves clock reasons saying the clock can stay ([[Incrementalization.boundedClock]]).
    */
  def withFinding(findings: Seq[Finding], refusal: Option[Refusal]): Seq[Finding] =
    refusal.fold(findings) { r =>
      val worded = if (r.capacity) findings.map(Incrementalization.boundedClock(_, r.code)) else findings
      val (before, after) = worded.splitAt(worded.indexWhere(_.clock) + 1 match {
        case 0  => worded.size
        case at => at
      })
      (before :+ Finding(r.code, r.detail)) ++ after
    }

  /** `plan` is the query with each proven window applied directly above the scan it bounds. `views` are inputs read
    * whole without a size limit because they are materialized views whose own clock window bounds every row.
    * `limitSetting` names the setting that set `limit`. `windows` holds, for each input that a window bounds at every
    * read, the disjunction of those windows: a row of the input that fails it at some instant affects no result from
    * that instant on. `probes` are read like lookups under `probeLimit`, the larger of the probe and lookup limits,
    * which `probeLimitSetting` set. `maintained` summarizes inputs that would otherwise be read whole, a lookup or a
    * windowed view, by aggregates the refresh keeps as state; no limit applies to them.
    */
  final case class Admission(
      plan: LogicalPlan,
      bounds: Seq[Bound],
      lookups: Seq[Lookup],
      limit: Long,
      views: Seq[String] = Nil,
      limitSetting: String = FeatureGate.ClockWindowMaxLookupBytesKey,
      windows: Map[String, Expression] = Map.empty,
      probes: Seq[Probe] = Nil,
      probeLimit: Long = FeatureGate.ClockWindowMaxProbeBytesDefault,
      probeLimitSetting: String = FeatureGate.ClockWindowMaxProbeBytesKey,
      maintained: Seq[MaintainedReads.Summary] = Nil,
      delta: Either[String, ClockDelta.Shape] = scala.util.Left("not analyzed"),
      slidingAggregate: Option[SlidingClockAggregate.Shape] = None,
      groupedAggregate: Option[GroupedClockAggregate.Shape] = None
  ) {
    def oversized: Seq[Lookup]      = lookups.filter(_.bytes > limit)
    def oversizedProbes: Seq[Probe] = probes.filter(_.bytes > probeLimit)

    def report: ObjectNode = {
      val node = json.createObjectNode()
      node.put("strategy", RefreshTypeCode.ClockWindowRecomputeName)
      val windows = node.putArray("bounds")
      bounds.map(b => b.input -> b.sql).distinct.foreach { case (input, sql) =>
        windows.addObject().put("input", input).put("bound", sql)
      }
      val windowed = node.putArray("windowed_views")
      views.foreach(windowed.add)
      val reads = node.putArray("lookups")
      lookups.foreach { lookup =>
        val entry = reads
          .addObject()
          .put("input", lookup.input)
          .put("lookup_bytes", lookup.bytes)
          .put("max_lookup_bytes", limit)
          .put("oversized", lookup.bytes > limit)
        lookup.unmaintained.foreach(entry.put("not_maintained_because", _))
      }
      val keyed = node.putArray("probes")
      probes.foreach { probe =>
        val entry = keyed.addObject().put("input", probe.input)
        val keys  = entry.putArray("keys")
        probe.keys.foreach(keys.add)
        entry
          .put("probe_bytes", probe.bytes)
          .put("max_probe_bytes", probeLimit)
          .put("oversized", probe.bytes > probeLimit)
      }
      if (maintained.nonEmpty) MaintainedReads.report(maintained, node.putArray("maintained"))
      node
    }

    def describe: String = json.writeValueAsString(report)
  }

  /** Every row of a plan satisfies `row >= floor` (`>` when `strict`), or `row` is null when `nulls`, or one of the
    * `alternatives`, each such a bound itself. As the clock advances each floor rises, so the rows it admits only shrink.
    */
  private[commands] final case class Demand(
      row: Expression,
      floor: Expression,
      strict: Boolean,
      nulls: Boolean = false,
      alternatives: Seq[Demand] = Nil
  ) {
    def terms: Seq[Demand]       = copy(alternatives = Nil) +: alternatives
    def single: Boolean          = alternatives.isEmpty
    def references: AttributeSet = AttributeSet(terms.flatMap(_.row.references))
    def or(other: Demand): Demand = {
      val all = terms ++ other.terms
      all.head.copy(alternatives = all.tail)
    }

    def predicate: Expression = terms
      .map { t =>
        val bound = if (t.strict) GreaterThan(t.row, t.floor) else GreaterThanOrEqual(t.row, t.floor)
        if (t.nulls) Or(IsNull(t.row), bound) else bound
      }
      .reduce(Or)
  }

  private def clock(e: Expression): Boolean = e match {
    case _: CurrentTimestamp | _: Now | _: CurrentDate => true
    case _                                             => false
  }

  /** Whether `plan` reads the clock: `current_timestamp()`, `now()`, `current_date()` or `localtimestamp()`. */
  def clocked(plan: LogicalPlan): Boolean =
    plan
      .collectWithSubqueries { case node =>
        node.expressions.exists(_.exists(e => clock(e) || e.isInstanceOf[LocalTimestamp]))
      }
      .contains(true)

  private def constant(e: Expression): Boolean =
    e.references.isEmpty && e.deterministic && !e.exists(MvDeterminism.isTimeDependent) &&
      !SubqueryExpression.hasSubquery(e)

  private sealed trait Trend
  private case object Flat    extends Trend
  private case object Rising  extends Trend
  private case object Sinking extends Trend

  private def sum(a: Option[Trend], b: Option[Trend]): Option[Trend] = (a, b) match {
    case (Some(Flat), other)          => other
    case (other, Some(Flat))          => other
    case (Some(x), Some(y)) if x == y => Some(x)
    case _                            => None
  }

  private def negate(t: Option[Trend]): Option[Trend] = t.map {
    case Rising  => Sinking
    case Sinking => Rising
    case Flat    => Flat
  }

  // Only date-level or hour-level patterns: a finer one repeats wall-clock minutes when daylight saving time ends.
  private val SortableFormats =
    Set("yyyy", "yyyyMM", "yyyy-MM", "yyyyMMdd", "yyyy-MM-dd", "yyyy/MM/dd", "yyyyMMddHH", "yyyy-MM-dd HH")

  private def sortableFormat(format: Expression, input: DataType): Boolean =
    (input == DateType || input == TimestampType) && constant(format) &&
      Try(format.eval()).toOption.exists(value => value != null && SortableFormats.contains(value.toString))

  private def digitFormat(e: Expression): Boolean = e match {
    case d: DateFormatClass =>
      sortableFormat(d.right, d.left.dataType) &&
      Try(d.right.eval()).toOption.exists(value => value != null && value.toString.forall(_.isLetter))
    case _ => false
  }

  private def orderPreserving(from: DataType, to: DataType): Boolean = (from, to) match {
    case (a, b) if a == b                                      => true
    case (TimestampType, DateType) | (DateType, TimestampType) => true
    case (DateType, StringType)                                => true
    case _                                                     => Cast.canUpCast(from, to)
  }

  private def scaled(value: Expression, factor: Expression): Option[Trend] =
    if (!constant(factor)) None
    else
      Try(factor.eval()).toOption.flatMap {
        case n: java.lang.Number if n.doubleValue() > 0              => trend(value)
        case n: java.lang.Number if n.doubleValue() < 0              => negate(trend(value))
        case d: org.apache.spark.sql.types.Decimal if d.toDouble > 0 => trend(value)
        case d: org.apache.spark.sql.types.Decimal if d.toDouble < 0 => negate(trend(value))
        case _                                                       => None
      }

  /** How `e`, which reads no column, moves as the clock advances, when that is known. */
  private def trend(e: Expression): Option[Trend] =
    if (constant(e)) Some(Flat)
    else
      e match {
        case c if clock(c)                                            => Some(Rising)
        case a: Alias                                                 => trend(a.child)
        case c: Cast if orderPreserving(c.child.dataType, c.dataType) => trend(c.child)
        // An all-digit date format such as 'yyyyMMdd' read as a number keeps its order.
        case c: Cast if digitFormat(c.child) && (c.dataType == IntegerType || c.dataType == LongType) => trend(c.child)
        case Add(left, right, _)      => sum(trend(left), trend(right))
        case Subtract(left, right, _) => sum(trend(left), negate(trend(right)))
        case u: UnaryMinus            => negate(trend(u.child))
        case t: BinaryExpression if TimestampPlusInterval(t.getClass.getSimpleName) && constant(t.right) =>
          trend(t.left)
        case d: DateAdd if constant(d.days)                    => trend(d.startDate)
        case d: DateSub if constant(d.days)                    => trend(d.startDate)
        case d: DateAddInterval if constant(d.interval)        => trend(d.start)
        case t: TimestampAddYMInterval if constant(t.interval) => trend(t.timestamp)
        // Month arithmetic clamps a day past the target month's end to its last day, so a later date never lands
        // before an earlier one.
        case d: DateAddYMInterval if constant(d.interval)                   => trend(d.date)
        case a: AddMonths if constant(a.numMonths)                          => trend(a.startDate)
        case t: TruncTimestamp if constant(t.format)                        => trend(t.timestamp)
        case t: TruncDate if constant(t.format)                             => trend(t.date)
        case u: UnixSeconds                                                 => trend(u.child)
        case u: UnixMillis                                                  => trend(u.child)
        case u: UnixMicros                                                  => trend(u.child)
        case u: UnixDate                                                    => trend(u.child)
        case u: UnixTimestamp if u.timeExp.dataType != StringType           => trend(u.timeExp)
        case u: ToUnixTimestamp if u.timeExp.dataType != StringType         => trend(u.timeExp)
        case d: DateFormatClass if sortableFormat(d.right, d.left.dataType) => trend(d.left)
        case f: Floor                                                       => trend(f.child)
        case c: Ceil                                                        => trend(c.child)
        case Multiply(left, right, _) => scaled(left, right).orElse(scaled(right, left))
        case Divide(left, right, _)   => scaled(left, right)
        case g: Greatest              => g.children.map(trend).reduceOption(sum).flatten
        case l: Least                 => l.children.map(trend).reduceOption(sum).flatten
        case r: RuntimeReplaceable    => trend(r.replacement)
        case _                        => None
      }

  /** Whether `e` reads only the clock and constants and never decreases as the clock advances. */
  def monotone(e: Expression): Boolean =
    e.references.isEmpty && e.deterministic && e.exists(clock) && trend(e).contains(Rising)

  private def row(e: Expression): Boolean =
    e.references.nonEmpty && e.deterministic && !e.exists(MvDeterminism.isTimeDependent) &&
      !SubqueryExpression.hasSubquery(e)

  private def demands(conjunct: Expression): Seq[Demand] = conjunct match {
    case GreaterThanOrEqual(r, f) if row(r) && monotone(f) => Seq(Demand(r, f, strict = false))
    case GreaterThan(r, f) if row(r) && monotone(f)        => Seq(Demand(r, f, strict = true))
    case LessThanOrEqual(f, r) if row(r) && monotone(f)    => Seq(Demand(r, f, strict = false))
    case LessThan(f, r) if row(r) && monotone(f)           => Seq(Demand(r, f, strict = true))
    case EqualTo(r, f) if row(r) && monotone(f)            => Seq(Demand(r, f, strict = false))
    case EqualTo(f, r) if row(r) && monotone(f)            => Seq(Demand(r, f, strict = false))
    case And(left, right)                                  => demands(left) ++ demands(right)
    // `row IS NULL OR row >= floor` keeps the rows that have no value yet, such as intervals that have not ended, and
    // bounds the others. Only a bound on that same row survives the disjunction.
    case Or(IsNull(n), other) =>
      demands(other).filter(d => d.single && d.row.semanticEquals(n)).map(_.copy(nulls = true))
    case Or(other, IsNull(n)) =>
      demands(other).filter(d => d.single && d.row.semanticEquals(n)).map(_.copy(nulls = true))
    // A row that passes `a OR b` satisfies a bound of `a` or one of `b`, whatever columns they bound, such as
    // `day >= floor OR (seen_at >= floor_ts AND seen_at < end_ts)`. A few pairs are enough to bound a read.
    case Or(left, right) =>
      (for { l <- demands(left); r <- demands(right) } yield l.or(r)).take(MaxDisjunctions)
    // Spark 4 keeps BETWEEN as one expression. CTE inlining and the binding of one-row CTE clock values rewrite its
    // replacement, `value >= lower AND value <= upper`, but not its parameter list, so the bound comes from there.
    case b: RuntimeReplaceable with InheritAnalysisRules if b.prettyName == "between" && b.parameters.length == 3 =>
      val value = b.parameters.head match {
        case _: Attribute if b.references.size == 1 => b.references.head
        case other                                  => other
      }
      val lower = b.replacement.collectFirst { case GreaterThanOrEqual(_, bound) => bound }.getOrElse(b.parameters(1))
      demands(GreaterThanOrEqual(value, lower))
    case _ => Nil
  }

  // Null in any column makes the expression null, so a null-extended join row never passes `row >= floor`.
  private def nullsOut(e: Expression): Boolean =
    e.references.nonEmpty && !e.exists {
      case _: Attribute | _: Literal | _: Alias | _: Cast | _: Add | _: Subtract | _: Multiply | _: Divide |
          _: UnaryMinus | _: DateAdd | _: DateSub | _: DateAddInterval | _: TimestampAddYMInterval | _: TruncTimestamp |
          _: TruncDate | _: UnixSeconds | _: UnixMillis | _: UnixMicros | _: UnixDate | _: DateFormatClass | _: Floor |
          _: Ceil | _: Upper | _: Lower | _: Substring | _: DateAddYMInterval | _: AddMonths =>
        false
      case other => !TimestampPlusInterval(other.getClass.getSimpleName)
    }

  /** `timestamp + interval`: `TimeAdd` on Spark 3.5, `TimestampAddInterval` on Spark 4. */
  private val TimestampPlusInterval = Set("TimeAdd", "TimestampAddInterval")

  /** The most disjunctions of bounds one OR yields, so that a chain of ORs stays small. */
  private val MaxDisjunctions = 8

  /** Clock values that one-row projections define and joins bring in, by attribute. A UNION reuses the attribute IDs
    * of its first branch for values of every branch, so its outputs are never constant. Without `nullExtended`, neither
    * is a value from a side an outer join extends with nulls, nor anything projected from it above that join.
    */
  private def clockConstants(
      plan: LogicalPlan,
      nullExtended: Boolean = true,
      aggregateOutputs: Boolean = false
  ): Map[ExprId, Expression] = {
    val known = mutable.Map.empty[ExprId, Expression]
    def bind(e: Expression): Expression = e.transform {
      case a: Attribute if known.contains(a.exprId) => known(a.exprId)
    }
    def remember(outputs: Seq[NamedExpression]): Unit = outputs.foreach {
      case a: Alias =>
        // Datetime arithmetic such as `ts - INTERVAL 1 HOUR` is runtime-replaceable and never foldable.
        val value = bind(a.child)
        if (
          value.references.isEmpty && value.deterministic && !SubqueryExpression.hasSubquery(value) &&
          !value.isInstanceOf[Literal]
        )
          known(a.exprId) = value
      case _ => ()
    }
    def visit(node: LogicalPlan): Unit = {
      node.children.foreach(visit)
      node match {
        case p: Project => remember(p.projectList)
        case a: Aggregate if aggregateOutputs =>
          remember(a.aggregateExpressions.filterNot(_.exists(_.isInstanceOf[AggregateExpression])))
        case _: Union | _: Expand     => node.output.foreach(a => known.remove(a.exprId))
        case j: Join if !nullExtended => padded(j).foreach(a => known.remove(a.exprId))
        case _                        => ()
      }
    }
    visit(plan)
    known.toMap
  }

  /** The outputs of `join` that it extends with nulls for rows without a match. */
  private def padded(join: Join): Seq[Attribute] = join.joinType match {
    case LeftOuter  => join.right.output
    case RightOuter => join.left.output
    case FullOuter  => join.left.output ++ join.right.output
    case _          => Nil
  }

  private final class Proof(
      sourceOf: LogicalPlan => Option[String],
      constants: Map[ExprId, Expression],
      windowedView: String => Boolean,
      // Whether the keys of each subtree's rows, under each set of demands, are bounded. A trial proof shares it.
      anchors: java.util.IdentityHashMap[LogicalPlan, mutable.Map[Seq[Demand], Boolean]] =
        new java.util.IdentityHashMap[LogicalPlan, mutable.Map[Seq[Demand], Boolean]]()
  ) {
    val bounds    = mutable.ArrayBuffer.empty[Bound]
    val lookups   = mutable.ArrayBuffer.empty[String]
    val views     = mutable.ArrayBuffer.empty[String]
    val unhandled = mutable.ArrayBuffer.empty[String]
    // Each read that no window bounds but keys restrict, with its keys over the input's columns.
    val probes = mutable.ArrayBuffer.empty[(String, Seq[Expression])]
    // The node of each of those reads, in the same order.
    val probed = mutable.ArrayBuffer.empty[LogicalPlan]
    // Each read of a lookup or a windowed view whole, with the node that reads it.
    val whole = mutable.ArrayBuffer.empty[(String, LogicalPlan)]
    // The window of each read of an input, or None for a read that no window bounds.
    val reads = mutable.LinkedHashMap.empty[String, Vector[Option[Expression]]]

    /** Each input that a window bounds at every read, with the disjunction of its windows. */
    def windows: Map[String, Expression] = reads.collect {
      case (input, each) if each.forall(_.nonEmpty) =>
        val distinct = each.flatten.map(_.transform { case a: AttributeReference => a.withQualifier(Nil) })
        input -> distinct.groupBy(_.sql).toSeq.sortBy(_._1).map(_._2.head).reduce(Or)
    }.toMap

    private def bind(e: Expression): Expression = e.transform {
      case a: Attribute if constants.contains(a.exprId) => constants(a.exprId)
    }

    private def conjuncts(condition: Expression): Seq[Expression] =
      splitConjunctivePredicates(condition).map(bind)

    private def within(d: Demand, plan: LogicalPlan): Boolean = d.references.subsetOf(plan.outputSet)

    // A disjunction moves only when every bound in it does.
    private def remap(d: Demand, mapping: Map[ExprId, Expression], to: LogicalPlan): Option[Demand] = {
      val terms = d.terms.flatMap { t =>
        if (!t.row.references.forall(a => mapping.contains(a.exprId))) None
        else {
          val mapped = t.row.transform { case a: Attribute if mapping.contains(a.exprId) => mapping(a.exprId) }
          if (row(mapped) && mapped.references.subsetOf(to.outputSet)) Some(t.copy(row = mapped)) else None
        }
      }
      if (terms.size == d.terms.size) Some(terms.reduce(_ or _)) else None
    }

    // Probe keys over a node's output, rewritten over `to`, when every key maps to a row expression of it.
    private def rekey(keys: Seq[Expression], mapping: Map[ExprId, Expression], to: LogicalPlan) = {
      val mapped = keys.flatMap { key =>
        if (!key.references.forall(a => mapping.contains(a.exprId))) None
        else Some(key.transform { case a: Attribute if mapping.contains(a.exprId) => mapping(a.exprId) })
      }
      Some(mapped).filter(m => m.size == keys.size && m.forall(k => row(k) && k.references.subsetOf(to.outputSet)))
    }

    private def keysWithin(keys: Seq[Expression], plan: LogicalPlan) =
      Some(keys).filter(_.forall(_.references.subsetOf(plan.outputSet)))

    // Conjuncts `row = literal` and `row IN (literals)`: the filter keeps only the rows of those constant keys.
    private def pinned(terms: Seq[Expression], child: LogicalPlan): Option[Seq[Expression]] = {
      def key(r: Expression) = row(r) && r.references.subsetOf(child.outputSet)
      Some(terms.collect {
        case EqualTo(r, c) if c.foldable && key(r)                             => r
        case EqualTo(c, r) if c.foldable && key(r)                             => r
        case In(r, list) if list.nonEmpty && list.forall(_.foldable) && key(r) => r
        case InSet(r, _) if key(r)                                             => r
      }).filter(_.nonEmpty)
    }

    /** Whether the keys of `plan`'s rows, given `wanted`, are bounded: a clock window bounds every row it outputs, or it
      * reads no input whole. A side whose rows a window bounds may still join them to an input it reads whole, such as
      * a mapping of each row's account. Each join below `plan` asks the same of its own side, so every answer is kept:
      * retrying a subtree at each join above it doubles the work with every join in a chain.
      */
    private def anchored(plan: LogicalPlan, wanted: Seq[Demand]): Boolean = {
      val known = Option(anchors.get(plan)).getOrElse {
        val created = mutable.Map.empty[Seq[Demand], Boolean]
        anchors.put(plan, created)
        created
      }
      known.getOrElseUpdate(
        wanted,
        windowed(plan) || {
          val trial = new Proof(sourceOf, constants, windowedView, anchors)
          trial.visit(plan, wanted)
          trial.lookups.isEmpty && trial.unhandled.isEmpty
        }
      )
    }

    private def projected(p: Project): Map[ExprId, Expression] =
      p.projectList.map {
        case a: Alias => a.exprId     -> a.child
        case other    => other.exprId -> (other: Expression)
      }.toMap

    /** Windows that every output row of `plan` satisfies. */
    def facts(plan: LogicalPlan): Seq[Demand] = plan match {
      case f: Filter => (facts(f.child) ++ conjuncts(f.condition).flatMap(demands)).filter(within(_, f))
      case p: Project =>
        val passed = p.projectList.collect {
          case a: Attribute                => a.exprId -> (a: Expression)
          case al @ Alias(a: Attribute, _) => a.exprId -> (al.toAttribute: Expression)
        }.toMap
        facts(p.child).flatMap(remap(_, passed, p))
      case j: Join =>
        j.joinType match {
          case Inner | Cross =>
            facts(j.left) ++ facts(j.right) ++ j.condition.toSeq.flatMap(conjuncts).flatMap(demands)
          case LeftOuter | LeftAnti | ExistenceJoin(_) => facts(j.left)
          case LeftSemi =>
            facts(j.left) ++ j.condition.toSeq.flatMap(conjuncts).flatMap(demands).filter(within(_, j.left))
          case RightOuter => facts(j.right)
          case _          => Nil
        }
      case a: Aggregate =>
        val keys = a.aggregateExpressions.collect {
          case k: Attribute if a.groupingExpressions.exists(_.semanticEquals(k)) => k.exprId -> (k: Expression)
        }.toMap
        facts(a.child).flatMap(remap(_, keys, a))
      case _: SubqueryAlias | _: View | _: Sort | _: Distinct | _: ResolvedHint | _: Window | _: Generate |
          _: RepartitionOperation | _: RebalancePartitions | _: Deduplicate =>
        facts(plan.children.head).filter(within(_, plan))
      case _ => Nil
    }

    /** Whether a clock window bounds every output row of `plan`: a window filters it, or it comes from a materialized
      * view that holds only the rows of its own window. Unlike a fact, this never filters a read, because such a view
      * keeps the window of its last refresh, which can trail this one.
      */
    def windowed(plan: LogicalPlan): Boolean =
      window(plan, true, false, windowedView)((left, right) => left || right(), _.forall(_()))

    def windowProof(plan: LogicalPlan): WindowProof =
      window[WindowProof](plan, AlwaysBounded, NeverBounded, ReadWindow)(
        (left, right) => either(Vector(left, right())),
        all => every(all.map(_()).toVector)
      )

    private def window[A](plan: LogicalPlan, yes: A, no: A, read: String => A)(
        either: (A, () => A) => A,
        all: Iterator[() => A] => A
    ): A = {
      def below(child: LogicalPlan): A = window(child, yes, no, read)(either, all)
      if (facts(plan).nonEmpty) yes
      else
        sourceOf(plan) match {
          case Some(input) => read(input)
          case None =>
            plan match {
              case j: Join =>
                j.joinType match {
                  case Inner | Cross                                      => either(below(j.left), () => below(j.right))
                  case LeftOuter | LeftSemi | LeftAnti | ExistenceJoin(_) => below(j.left)
                  case RightOuter                                         => below(j.right)
                  case _ => all(Iterator(j.left, j.right).map(child => () => below(child)))
                }
              case u: Union => all(u.children.iterator.map(child => () => below(child)))
              case _: Filter | _: Project | _: Aggregate | _: SubqueryAlias | _: View | _: Sort | _: Distinct |
                  _: ResolvedHint | _: Window | _: Generate | _: RepartitionOperation | _: RebalancePartitions |
                  _: Deduplicate | _: GlobalLimit | _: LocalLimit =>
                below(plan.children.head)
              case _ => no
            }
        }
    }

    // `x <= y` (or `<`, `=`) with every row of x's side above a floor bounds the rows of y's side that can match. So
    // does `g(x) <= y` for a `g` that never decreases, such as `x - INTERVAL 28 DAYS` or a cast to a wider type: the
    // floor of y is `g(floor)`, which must again read only the clock and rise with it.
    private def transitive(condition: Seq[Expression], from: Seq[Demand], to: LogicalPlan): Seq[Demand] = {
      def ordered(c: Expression): Seq[(Expression, Expression, Boolean)] = c match {
        case LessThanOrEqual(a, b)    => Seq((a, b, false))
        case LessThan(a, b)           => Seq((a, b, true))
        case GreaterThanOrEqual(a, b) => Seq((b, a, false))
        case GreaterThan(a, b)        => Seq((b, a, true))
        case EqualTo(a, b)            => Seq((a, b, false), (b, a, false))
        case _                        => Nil
      }
      def shifted(lower: Expression, fact: Demand): Option[(Expression, Boolean)] =
        if (fact.row.semanticEquals(lower)) Some(fact.floor -> fact.strict)
        else {
          // A runtime-replaceable function, such as `ts - INTERVAL 28 DAYS`, runs its replacement, which holds the row.
          val runnable = lower.transformUp { case r: RuntimeReplaceable => r.replacement }
          // A null row matches nothing only through a g that keeps it null.
          if (!runnable.exists(_.semanticEquals(fact.row)) || (fact.nulls && !nullsOut(runnable))) None
          else
            // A non-decreasing g keeps `>=` but may flatten `>`, so the shifted floor is never strict.
            Some(runnable.transformDown { case e if e.semanticEquals(fact.row) => fact.floor })
              .filter(monotone)
              .map(_ -> false)
        }
      for {
        c                        <- condition
        (lower, upper, strictly) <- ordered(c)
        if row(upper) && upper.references.subsetOf(to.outputSet)
        fact            <- from if fact.single
        (floor, strict) <- shifted(lower, fact)
      } yield Demand(upper, floor, strict || strictly)
    }

    private def windowSafe(w: Window)(d: Demand): Boolean =
      d.references.subsetOf(w.child.outputSet) && (
        d.references.forall(r => w.partitionSpec.exists(_.semanticEquals(r))) ||
          // A null first key sorts first, so a row without a value reads the rows a floor would remove.
          (d.single && !d.nulls && forwardOnly(w, d))
      )

    // Rows sorted after a row of the window never precede it, so a frame starting at or after the current row of an
    // ascending first key reads no row below that row's key.
    private def forwardOnly(w: Window, d: Demand): Boolean =
      w.orderSpec.headOption.exists { first =>
        first.direction == Ascending && (first.nullOrdering == NullsFirst || !first.child.nullable) &&
        first.child.semanticEquals(d.row)
      } && w.windowExpressions.forall(_.collect { case e: WindowExpression => e }.forall { e =>
        e.windowSpec.frameSpecification match {
          case SpecifiedWindowFrame(_, lower, _) =>
            lower match {
              case CurrentRow | UnboundedFollowing => true
              case l: Literal =>
                l.value match {
                  case n: java.lang.Number => n.longValue() >= 0L
                  case _                   => false
                }
              case _ => false
            }
          case _ => false
        }
      })

    def visit(plan: LogicalPlan, wanted: Seq[Demand], probe: Option[Seq[Expression]] = None): LogicalPlan = {
      val visited = sourceOf(plan) match {
        case Some(input) =>
          val usable = wanted.filter(within(_, plan)).distinct
          val window = usable.map(_.predicate).reduceOption(And)
          reads(input) = reads.getOrElse(input, Vector.empty) :+ window
          window match {
            case None =>
              if (windowedView(input)) {
                views += input
                whole += input -> plan
              } else
                probe.flatMap(keysWithin(_, plan)) match {
                  case Some(keys) =>
                    probes += input -> keys
                    probed += plan
                  case None =>
                    lookups += input
                    whole += input -> plan
                }
              plan
            case Some(condition) =>
              bounds ++= usable.map(bound(input, _))
              Filter(condition, plan)
          }
        case None =>
          plan match {
            case _: OneRowRelation | _: LocalRelation | _: ResolvedInlineTable | _: Range => plan
            case leaf: LeafNode =>
              unhandled += leaf.nodeName
              plan
            case f: Filter =>
              val terms = conjuncts(f.condition)
              f.copy(child = visit(f.child, wanted ++ terms.flatMap(demands), probe.orElse(pinned(terms, f.child))))
            case p: Project =>
              val mapping = projected(p)
              p.copy(child =
                visit(p.child, wanted.flatMap(remap(_, mapping, p.child)), probe.flatMap(rekey(_, mapping, p.child)))
              )
            case u: Union if !u.byName && !u.allowMissingCol =>
              u.withNewChildren(u.children.map { branch =>
                val mapping = u.output.map(_.exprId).zip(branch.output.map(a => a: Expression)).toMap
                visit(branch, wanted.flatMap(remap(_, mapping, branch)), probe.flatMap(rekey(_, mapping, branch)))
              })
            case j: Join =>
              val condition = j.condition.toSeq.flatMap(conjuncts)
              val local     = condition.flatMap(demands)
              val (leftNulls, rightNulls) = j.joinType match {
                case LeftOuter  => (false, true)
                case RightOuter => (true, false)
                case FullOuter  => (true, true)
                case _          => (false, false)
              }
              val (leftOn, rightOn) = j.joinType match {
                case Inner | Cross | LeftSemi                => (true, true)
                case LeftOuter | LeftAnti | ExistenceJoin(_) => (false, true)
                case RightOuter                              => (true, false)
                case _                                       => (false, false)
              }
              val fromLeft = j.joinType match {
                case Inner | Cross | LeftOuter | LeftSemi | LeftAnti | ExistenceJoin(_) => true
                case _                                                                  => false
              }
              val fromRight = j.joinType match {
                case Inner | Cross | RightOuter => true
                case _                          => false
              }
              // A null-extended row passes a demand that keeps nulls, so only a demand that drops it moves below.
              def side(out: LogicalPlan, nulls: Boolean, on: Boolean): Seq[Demand] =
                wanted.filter(d => within(d, out) && (!nulls || d.terms.forall(t => !t.nulls && nullsOut(t.row)))) ++
                  (if (on) local.filter(within(_, out)) else Nil)
              val left =
                side(j.left, leftNulls, leftOn) ++ (if (fromRight) transitive(condition, facts(j.right), j.left)
                                                    else Nil)
              val right =
                side(j.right, rightNulls, rightOn) ++ (if (fromLeft) transitive(condition, facts(j.left), j.right)
                                                       else Nil)
              // A side whose rows reach the result only by matching the keys of a side whose keys are bounded is read
              // through those keys.
              val keys = condition.collect {
                case EqualTo(l, r)
                    if row(l) && row(r) && l.references.subsetOf(j.left.outputSet) &&
                      r.references.subsetOf(j.right.outputSet) =>
                  l -> r
                case EqualTo(r, l)
                    if row(l) && row(r) && l.references.subsetOf(j.left.outputSet) &&
                      r.references.subsetOf(j.right.outputSet) =>
                  l -> r
              }
              val probeRight = keys.nonEmpty && fromLeft && anchored(j.left, left)
              val probeLeft  = keys.nonEmpty && fromRight && !probeRight && anchored(j.right, right)
              j.copy(
                left = visit(j.left, left, if (probeLeft) Some(keys.map(_._1)) else None),
                right = visit(j.right, right, if (probeRight) Some(keys.map(_._2)) else None)
              )
            case a: Aggregate =>
              val keys = a.aggregateExpressions.collect {
                case k: Attribute if a.groupingExpressions.exists(_.semanticEquals(k))   => k.exprId -> (k: Expression)
                case k: Alias if a.groupingExpressions.exists(_.semanticEquals(k.child)) => k.exprId -> k.child
              }.toMap
              a.withNewChildren(
                Seq(visit(a.child, wanted.flatMap(remap(_, keys, a.child)), probe.flatMap(rekey(_, keys, a.child))))
              )
            case w: Window =>
              val partitioned =
                probe.filter(_.forall(_.references.forall(r => w.partitionSpec.exists(_.semanticEquals(r)))))
              w.withNewChildren(Seq(visit(w.child, wanted.filter(windowSafe(w)), partitioned)))
            case d: Deduplicate =>
              val keys = AttributeSet(d.keys)
              d.withNewChildren(
                Seq(
                  visit(
                    d.child,
                    wanted.filter(_.references.subsetOf(keys)),
                    probe.filter(_.forall(_.references.subsetOf(keys)))
                  )
                )
              )
            case _: SubqueryAlias | _: View | _: Sort | _: Distinct | _: ResolvedHint | _: Generate |
                _: RepartitionOperation | _: RebalancePartitions =>
              val child = plan.children.head
              plan.withNewChildren(
                Seq(visit(child, wanted.filter(within(_, child)), probe.flatMap(keysWithin(_, child))))
              )
            case other => other.withNewChildren(other.children.map(visit(_, Nil)))
          }
      }
      visited.transformExpressions { case s: SubqueryExpression => s.withNewPlan(visit(s.plan, Nil)) }
    }
  }

  private def human(bytes: Long): String =
    if (bytes < 1024L) s"$bytes B"
    else {
      val units = Seq("KiB", "MiB", "GiB", "TiB", "PiB")
      val exp   = math.min((math.log(bytes.toDouble) / math.log(1024.0)).toInt, units.size)
      f"${bytes / math.pow(1024.0, exp.toDouble)}%.1f ${units(exp - 1)}"
    }

  private def render(e: Expression): String =
    Try(e.transform { case a: AttributeReference => a.withQualifier(Nil) }.sql).getOrElse(e.toString)

  /** The bytes of each of `inputs`' current Delta snapshot, None for one that is not a Delta table. A size Delta knows
    * from a checksum costs nothing, and so does Delta's size of a snapshot the running statement scans whole, such as
    * a CREATE's: Spark's statistics of the scan ask Delta for it anyway. Elsewhere the others are summed from their file
    * lists by one Spark job for all of them, not one job per input, which on object storage reads each input's log
    * again (#437). The job sums the sizes in each snapshot's state rows as Delta does, without decoding them into file
    * actions. Each input's sum reduces in a stage of its own: a stage over every input's state would ship all of their
    * plans to each of its tasks.
    */
  def bytes(spark: SparkSession, inputs: Seq[String]): Map[String, Option[Long]] = {
    val snapshots = inputs.distinct.map { input =>
      input -> Try(DeltaTableVersion.deltaLogOption(spark, input).map(StatementSnapshots.latest)).toOption.flatten
    }
    val unknown = snapshots.collect { case (input, Some(s)) if s.checksumOpt.isEmpty => input -> s }
    val summed =
      if (StatementSnapshots.scansLatest) None
      else
        Try {
          val sizes = unknown.zipWithIndex.map { case ((_, s), i) =>
            s.stateDF
              .where(functions.col("add").isNotNull)
              .select(functions.col("add.size"))
              .queryExecution
              .toRdd
              .mapPartitions(rows => Iterator.single(i -> rows.foldLeft(0L)((sum, row) => sum + row.getLong(0))))
              .reduceByKey(_ + _, 1)
          }
          val totals = new Array[Long](unknown.size)
          if (sizes.nonEmpty) spark.sparkContext.union(sizes).collect().foreach { case (i, sum) => totals(i) += sum }
          unknown.map(_._1).zip(totals).toMap
        }.toOption
    snapshots.map { case (input, snapshot) =>
      input -> snapshot.flatMap { s =>
        s.checksumOpt
          .map(_.tableSizeBytes)
          .orElse(summed.map(_.getOrElse(input, 0L)))
          .orElse(Try(s.sizeInBytes).toOption)
      }
    }.toMap
  }

  /** The lookup limit of a view with `properties`: its [[LookupLimitProperty]] when set, else the session's. */
  def lookupLimit(spark: SparkSession, properties: Map[String, String]): Long =
    limitOf(properties, LookupLimitProperty, FeatureGate.clockWindowMaxLookupBytes(spark))

  /** The probe limit of a view with `properties`: its [[ProbeLimitProperty]] when set, else the session's. */
  def probeLimit(spark: SparkSession, properties: Map[String, String]): Long =
    limitOf(properties, ProbeLimitProperty, FeatureGate.clockWindowMaxProbeBytes(spark))

  private def limitOf(properties: Map[String, String], property: String, session: => Long): Long =
    properties.get(property).fold(session) { raw =>
      val parsed =
        Try(org.apache.spark.network.util.JavaUtils.byteStringAsBytes(raw.trim)).toOption.filter(_ >= 0L)
      require(parsed.isDefined, s"$property must be a size in bytes, such as 64m or 1g, not '$raw'")
      parsed.get
    }

  /** The proven windows of `analyzed`, which reads `sources`, or why it has none. Lookups and probes are measured now:
    * CREATE (`refuseOversized`) refuses one over the limit of a view with `properties`; a refresh admits it and
    * records it as oversized. With `maintain`, an input read whole only through supported aggregates is maintained as
    * state instead of being a lookup or a windowed view.
    */
  def admit(
      spark: SparkSession,
      analyzed: LogicalPlan,
      sources: Seq[String],
      refuseOversized: Boolean = true,
      properties: Map[String, String] = Map.empty,
      maintain: Boolean = false,
      allowSourceFree: Boolean = false
  ): Either[Refusal, Admission] = {
    if (!clocked(analyzed)) return scala.util.Left(Refusal(Unsupported, "the query reads no clock"))
    if (sources.isEmpty && !allowSourceFree)
      return scala.util.Left(Refusal(Unsupported, "the query reads no table to maintain"))
    val varying = MvDeterminism
      .varyingExpressions(analyzed)
      .filterNot(e => clock(e) || e.isInstanceOf[LocalTimestamp] || e.isInstanceOf[CurrentTimeZone])
    if (varying.nonEmpty)
      return scala.util.Left(
        Refusal(Unsupported, s"the query also reads ${varying.map(MvDeterminism.describe).mkString(", ")}")
      )
    if (analyzed.exists(_.expressions.exists(_.exists(FullSourceSnapshot.changesWithoutCommit))))
      return scala.util.Left(Refusal(Unsupported, "the query reads a session value or a user-defined function"))
    val sourceOf = WindowRefreshSources
      .resolve(spark, sources)
      .getOrElse(return scala.util.Left(Refusal(Unsupported, "two inputs share one table name")))
    // SELECT DISTINCT is a GROUP BY of every column, and COUNT_IF, BOOL_OR and BOOL_AND are a COUNT, a MAX and a MIN,
    // which a maintained read keeps as state like any other.
    val inlined  = MaintainedReads.normalized(ReplaceDistinctWithAggregate(InlineCTE(alwaysInline = true)(analyzed)))
    val windowed = mutable.Map.empty[(String, Set[String]), Boolean]
    val prepared = mutable.Map.empty[String, Option[WindowProof]]
    // Resolve alternate lakehouse names against one catalog for this admission.
    lazy val published = MvCatalog.listReadOnly(spark)
    // An upstream may occur in several branches. Its ancestry determines the cycle and depth checks.
    def bounded(input: String, seen: Set[String]): Boolean =
      windowed.getOrElseUpdate(
        (input, seen),
        windowedView(spark, input, seen, published, prepared, bounded)
      )
    val proof   = new Proof(sourceOf, clockConstants(inlined), bounded(_, Set.empty))
    val visited = proof.visit(inlined, Nil)
    if (proof.unhandled.nonEmpty)
      return scala.util.Left(
        Refusal(Unsupported, s"the query reads ${proof.unhandled.distinct.mkString(", ")}, not a Delta table")
      )
    // An input read whole only through aggregates it keeps as state is neither a lookup nor a windowed view, and a probe
    // read only through one is no probe. An aggregate with a COUNT(DISTINCT) is kept once split as Spark splits it; the
    // view keeps the split only where it keeps another input as state.
    val (plan, detection) =
      if (!maintain) visited -> MaintainedReads.Detection.Empty
      else {
        val wholeReads = proof.whole.toSeq
        val keyedReads = proof.probes.map(_._1).zip(proof.probed).toSeq
        val unsplit    = MaintainedReads.detect(spark, visited, sourceOf, wholeReads, keyedReads)
        val candidates = MaintainedReads.identities((wholeReads ++ keyedReads).map(_._2))
        val distinct   = MaintainedReads.splitDistinct(visited, sourceOf, candidates, unsplit.summarized)
        val union      = MaintainedReads.splitUnionCounts(distinct, sourceOf, candidates)
        val split      = JoinedAggregateReads.split(union, sourceOf, candidates)
        val detected =
          if (split eq visited) unsplit else MaintainedReads.detect(spark, split, sourceOf, wholeReads, keyedReads)
        if (unsplit.inputs.subsetOf(detected.inputs) && detected.inputs != unsplit.inputs) split -> detected
        else visited                                                                             -> unsplit
      }
    val kept = detection.inputs
    // A read of an input whole makes it a lookup, whatever keys its other reads use.
    val whole = proof.lookups.distinct.filterNot(kept)
    val keyed = proof.probes.zip(proof.probed).collect {
      case (probe, leaf) if !whole.contains(probe._1) && !detection.covered.contains(leaf) => probe
    }
    val read  = (whole ++ keyed.map(_._1)).distinct
    val sizes = bytes(spark, read.toSeq)
    read.find(sizes(_).isEmpty) match {
      case Some(input) => return scala.util.Left(Refusal(Unsupported, s"$input is not a Delta table"))
      case None        => ()
    }
    val lookups = whole.map { input =>
      val reads = proof.whole.collect { case (read, leaf) if read == input => leaf }.toSeq
      val why   = if (maintain) MaintainedReads.blocker(plan, sourceOf, input, reads, detection.summarized) else None
      Lookup(input, sizes(input).get, why)
    }
    val probes = keyed.map(_._1).distinct.map { input =>
      Probe(input, keyed.filter(_._1 == input).flatMap(_._2).map(render).distinct.toVector, sizes(input).get)
    }
    val limit = lookupLimit(spark, properties)
    val setting =
      if (properties.contains(LookupLimitProperty)) LookupLimitProperty else FeatureGate.ClockWindowMaxLookupBytesKey
    // A probe reads no more of its input than a lookup would, so the larger of the two limits admits it.
    val (keyedLimit, keyedSetting) = probeLimit(spark, properties) match {
      case own if own >= limit =>
        own -> (if (properties.contains(ProbeLimitProperty)) ProbeLimitProperty
                else FeatureGate.ClockWindowMaxProbeBytesKey)
      case _ => limit -> setting
    }
    val admission = Admission(
      plan,
      proof.bounds.distinct.toSeq,
      lookups.toSeq,
      limit,
      proof.views.distinct.filterNot(kept).toSeq,
      setting,
      proof.windows,
      probes.toSeq,
      keyedLimit,
      keyedSetting,
      detection.summaries,
      ClockDelta.analyze(inlined, sourceOf, clockConstants(inlined, nullExtended = false)),
      SlidingClockAggregate.analyze(inlined, sourceOf),
      GroupedClockAggregate.analyze(inlined, sourceOf)
    )
    oversizedRefusal(admission).filter(_ => refuseOversized) match {
      case Some(refused) => scala.util.Left(refused)
      case None          => scala.util.Right(admission)
    }
  }

  // Keep only a proof over input names, not an analyzed plan that can retain a refresh's isolated Spark session.
  private sealed trait WindowProof {
    def holds(read: String => Boolean): Boolean
  }
  private case object AlwaysBounded extends WindowProof {
    def holds(read: String => Boolean): Boolean = true
  }
  private case object NeverBounded extends WindowProof {
    def holds(read: String => Boolean): Boolean = false
  }
  private final case class ReadWindow(input: String) extends WindowProof {
    def holds(read: String => Boolean): Boolean = read(input)
  }
  private final case class EitherWindow(parts: Vector[WindowProof]) extends WindowProof {
    def holds(read: String => Boolean): Boolean = parts.exists(_.holds(read))
  }
  private final case class AllWindows(parts: Vector[WindowProof]) extends WindowProof {
    def holds(read: String => Boolean): Boolean = parts.forall(_.holds(read))
  }

  // A definition with many joins or branches names the same few inputs again and again.
  private def either(parts: Vector[WindowProof]): WindowProof =
    parts
      .flatMap { case EitherWindow(nested) => nested; case part => Vector(part) }
      .distinct
      .filterNot(_ == NeverBounded) match {
      case Vector()                             => NeverBounded
      case Vector(only)                         => only
      case some if some.contains(AlwaysBounded) => AlwaysBounded
      case some                                 => EitherWindow(some)
    }
  private def every(parts: Vector[WindowProof]): WindowProof =
    parts
      .flatMap { case AllWindows(nested) => nested; case part => Vector(part) }
      .distinct
      .filterNot(_ == AlwaysBounded) match {
      case Vector()                            => AlwaysBounded
      case Vector(only)                        => only
      case some if some.contains(NeverBounded) => NeverBounded
      case some                                => AllWindows(some)
    }

  /** The property that records whether a clock window bounds every row of the view `meta` is about to register, which
    * `analyzed` defines. It holds while the row keeps its definition, its inputs and the columns it reads of them.
    */
  def recordedProperties(spark: SparkSession, meta: MvMetadata, analyzed: LogicalPlan): Map[String, String] =
    Try {
      window(spark, analyzed, meta.sourceTables).map { proof =>
        val root = json.createObjectNode().put("of", definition(meta))
        root.set[JsonNode]("window", encode(proof, meta.sourceTables))
        OutputWindowProperty -> json.writeValueAsString(root)
      }.toMap
    }.getOrElse(Map.empty)

  private def window(spark: SparkSession, analyzed: LogicalPlan, sources: Seq[String]): Option[WindowProof] = {
    val inlined = InlineCTE(alwaysInline = true)(analyzed)
    WindowRefreshSources
      .resolve(spark, sources)
      .map(new Proof(_, clockConstants(inlined), _ => false).windowProof(inlined))
  }

  /** The proof `meta` records, or None when it records none of this definition, as a row of an older build. */
  private def recordedWindow(meta: MvMetadata): Option[WindowProof] =
    meta.properties.get(OutputWindowProperty).flatMap { encoded =>
      Try {
        val root = json.readTree(encoded)
        require(root.get("of").asText == definition(meta))
        decode(root.get("window"), meta.sourceTables)
      }.toOption
    }

  private def definition(meta: MvMetadata): String =
    RewriteLineage.sha256Utf8((meta.querySql +: meta.sourceSchemaFingerprint +: meta.sourceTables).mkString("\n"))

  // An input is its place in the row's list of them, a choice or a conjunction an object of its parts.
  private def encode(proof: WindowProof, sources: Seq[String]): JsonNode = {
    val nodes = json.getNodeFactory
    def of(kind: String, parts: Vector[WindowProof]): JsonNode = {
      val node   = nodes.objectNode()
      val listed = node.putArray(kind)
      parts.foreach(part => listed.add(encode(part, sources)))
      node
    }
    proof match {
      case AlwaysBounded       => nodes.booleanNode(true)
      case NeverBounded        => nodes.booleanNode(false)
      case ReadWindow(input)   => nodes.numberNode(sources.indexOf(input))
      case EitherWindow(parts) => of("any", parts)
      case AllWindows(parts)   => of("all", parts)
    }
  }

  private def decode(node: JsonNode, sources: Seq[String]): WindowProof = {
    def parts(kind: String) = node.get(kind).elements().asScala.map(decode(_, sources)).toVector
    if (node.isBoolean) { if (node.asBoolean) AlwaysBounded else NeverBounded }
    else if (node.isInt) ReadWindow(sources(node.asInt))
    else if (node.has("any")) EitherWindow(parts("any"))
    else AllWindows(parts("all"))
  }

  // The windows of views whose rows record none, by [[definition]]: a reader analyzes a definition once per driver.
  private val windows = new java.util.LinkedHashMap[String, WindowProof](16, 0.75f, true) {
    override def removeEldestEntry(eldest: java.util.Map.Entry[String, WindowProof]): Boolean = size > 1024
  }

  /** The window of a view whose row records none, as a row of an older build, proved from its definition. */
  private def analyzedWindow(spark: SparkSession, meta: MvMetadata): Option[WindowProof] = {
    val key = definition(meta)
    windows.synchronized(Option(windows.get(key))).orElse {
      val analyzed = StatementSnapshots.frame(spark, meta.querySql).queryExecution.analyzed
      val proof    = window(spark, analyzed, meta.sourceTables)
      if (everySession(spark, meta.querySql, analyzed)) proof.foreach(p => windows.synchronized(windows.put(key, p)))
      proof
    }
  }

  // Whether every session analyzes `sql` as `analyzed`: no temporary view or function stands in for a name of it.
  private def everySession(spark: SparkSession, sql: String, analyzed: LogicalPlan): Boolean = {
    def builtin(function: UnresolvedFunction): Boolean = {
      val id = FunctionIdentifier(function.nameParts.last.toLowerCase(java.util.Locale.ROOT))
      function.nameParts.size == 1 && FunctionRegistry.builtin.lookupFunctionBuilder(id).exists { builder =>
        spark.sessionState.functionRegistry.lookupFunctionBuilder(id).exists(_ eq builder)
      }
    }
    analyzed.collectWithSubqueries { case view: View if view.isTempView => view }.isEmpty &&
    CTESubstitution(spark.sessionState.sqlParser.parsePlan(sql))
      .collectWithSubqueries { case node =>
        node.expressions.forall(_.collect { case function: UnresolvedFunction => function }.forall(builtin))
      }
      .forall(identity)
  }

  /** Whether `input` is a materialized view whose own clock window bounds every row, directly or through the views it
    * reads. Such a view holds only its window's rows, so reading it whole costs about as much as reading the window.
    */
  private def windowedView(
      spark: SparkSession,
      input: String,
      seen: Set[String],
      published: => Seq[MvMetadata],
      prepared: mutable.Map[String, Option[WindowProof]],
      bounded: (String, Set[String]) => Boolean
  ): Boolean =
    !seen.contains(input) && seen.size < 4 && Try {
      // Analysis is independent of ancestry; the proof's cycle and depth checks are not.
      prepared
        .getOrElseUpdate(
          input,
          Try {
            val parts = input.split('.')
            // A lakehouse reports its internal database rather than the view's registered schema (#534).
            val id = TableIdentifier(parts.last, parts.dropRight(1).lastOption)
            MvCatalog
              .lookupRelation(spark, id, MvCatalog.lookup(spark, _), published)
              .flatMap(meta => recordedWindow(meta).orElse(analyzedWindow(spark, meta)))
          }.toOption.flatten
        )
        .exists(_.holds(bounded(_, seen + input)))
    }.getOrElse(false)

  /** `plan` with every clock expression folded to its value at `micros`, as one statement at that instant reads it. */
  def freeze(spark: SparkSession, plan: LogicalPlan, micros: Long): Option[LogicalPlan] = {
    def at(e: Expression): Option[Expression] =
      EvaluationClock.bind(spark, Project(Seq(Alias(e, "clock")()), OneRowRelation()), micros).collect {
        case Project(Seq(Alias(bound, _)), _) => bound
      }
    val folded = plan.transformDownWithSubqueries { case node =>
      node.transformExpressionsDown {
        case e
            if e.foldable && !e.isInstanceOf[Literal] && e.exists(x => clock(x) || MvDeterminism.isTimeDependent(x)) =>
          at(e).flatMap(bound => Try(Literal(bound.eval(), e.dataType)).toOption).getOrElse(e)
      }
    }
    EvaluationClock.bind(spark, folded, micros)
  }

  /** A view that reads only bounded inputs, recomputed at the instant of each refresh, `micros`. */
  private[commands] final case class Recompute(
      spark: SparkSession,
      admission: Admission,
      frozen: LogicalPlan,
      micros: Long,
      slidingProjection: Option[CalendarProjection.Projection] = None
  ) extends ClockedCdf.Plan {
    val reason          = Reason
    val refreshType     = RefreshTypeCode.ClockWindowRecompute
    val refreshTypeName = RefreshTypeCode.ClockWindowRecomputeName
    // It reads each input at the captured version, and a maintained read takes its changes itself, reading its input
    // whole when it cannot (MaintainedReads): none needs the version a refresh starts from.
    override val readsPriorInputs = false

    // Without input changes the result moves only when a clock expression folds to another value.
    override def unchanged(previous: Instant): Boolean =
      freeze(spark, admission.plan, DateTimeUtils.instantToMicros(previous)).exists(_.fastEquals(frozen))

    def changes(input: ClockedCdf.Inputs): Option[ClockedCdf.Result] = {
      requireProbesWithinLimit(input.meta.name, this)
      var repaired = Option.empty[(Long, Long)]
      Some(
        ClockedCdf.Update(
          Reason,
          signedOrCompare(input) {
            val from       = DateTimeUtils.instantToMicros(input.previous)
            val moved      = movedColumn(spark, admission.plan, from, micros)
            val recomputed = rows(input)
            val area       = region(input, from, moved)
            // A region leaves every other stored row as it was, which holds only while they are rows its CREATE loaded
            // or a refresh of this build wrote; otherwise the whole view is compared, and the region tells the rows its
            // changes reach from stored rows that were wrong (#597). The whole-view write compares with the table's
            // head, so it stays exact after a region attempt that failed past its commit.
            val written = area.filterOrElse(_ => input.rowsProven, Unproven).flatMap { bounded =>
              try
                if (ClockDelta.write(input.spark, input.meta, recomputed, bounded, input.profile))
                  scala.util.Right(())
                else scala.util.Left("the stored rows cannot be compared exactly")
              catch {
                case NonFatal(failure) =>
                  scala.util.Left(s"the region write failed (${failure.getClass.getSimpleName})")
              }
            }
            written.left.foreach { reason =>
              input.profile.appendStep("clock_window_region_skipped", s"reason=$reason", 0L)
              val outside = area.toOption.filterNot(_ => input.rowsProven)
              val wrong   = write(input.spark, input.meta, recomputed, input.profile, moved, outside)
              if (!input.rowsProven) {
                val outcome = wrong.fold("checked") {
                  case (0L, 0L)            => "proved"
                  case (removed, appended) => s"repaired;removed_rows=$removed;appended_rows=$appended"
                }
                input.profile.appendStep("stored_rows_proof", s"proof=clock_window;outcome=$outcome", 0L)
                // A retry after a committed attempt finds nothing to rewrite; the rows that attempt repaired still count.
                repaired = wrong.filter { case (removed, appended) => removed + appended > 0L }.orElse(repaired)
              }
            }
          },
          repaired = () => repaired
        )
      )
    }

    private def signedOrCompare(input: ClockedCdf.Inputs)(compare: => Unit): () => Unit = () => {
      val from = DateTimeUtils.instantToMicros(input.previous)
      val enabled = FeatureGate.clockWindowClockDeltaEnabled(spark) &&
        recordedZone(input.meta.properties).contains(spark.sessionState.conf.sessionLocalTimeZone)
      val signed =
        if (!enabled) None
        else
          admission.slidingAggregate
            .flatMap(SlidingClockAggregate.rows(_, input, from, micros))
            .map(_ -> "clock_window_signed_aggregate")
            .orElse(
              admission.groupedAggregate
                .flatMap(GroupedClockAggregate.rows(_, input, from, micros))
                .map(_ -> "clock_window_signed_groups")
            )
      signed match {
        case Some((rows, step)) =>
          write(spark, input.meta, rows, input.profile)
          val change = if (input.batches.isEmpty) "unchanged_source" else "changed_source"
          input.profile.appendStep(step, change, 0L)
        case None if enabled && admission.delta.toOption.exists(ClockDelta.expire(input, _, frozen, from, micros)) => ()
        case None if enabled && slideProjection(input)                                                             => ()
        case None => compare
      }
    }

    private def slideProjection(input: ClockedCdf.Inputs): Boolean = {
      if (
        !input.regional || !input.rowsProven || input.checkOutput || input.originalTables.nonEmpty ||
        input.reconcileOwners || input.agedPrior.nonEmpty ||
        input.batches.map(_.baseTable).distinct.size != input.batches.size ||
        input.policies.values.exists(_.mode != "log")
      ) return false
      val projection = slidingProjection.getOrElse(return false)
      if (
        input.batches.exists(batch =>
          !batch.hasBaseline || !input.pinned.sources
            .exists(s => s.name == batch.baseTable && s.version == batch.endVersionInclusive)
        ) || DeltaTableVersion.requireLatest(spark, input.meta.location) != input.meta.lastVersion
      ) return false
      val changes = input.batches.map(b => b.baseTable -> ClockDelta.changeRows(input, b))
      if (changes.exists(_._2.isLeft)) return false
      val feeds = changes.flatMap { case (name, rows) => rows.toOption.flatten.map(name -> _) }.toMap
      val active = input.copy(
        batches = input.batches.filter(b => feeds.contains(b.baseTable)),
        read = b => feeds(b.baseTable)
      )
      val signed = projection.signedChanges(active).getOrElse(return false)
      // The recompute family doesn't require historic change files. Finish reading them before the first write:
      // if an image is unavailable the existing pinned comparison remains valid.
      val staged = signed.persist()
      try {
        val count =
          try staged.count()
          catch {
            case NonFatal(failure) =>
              input.profile.appendStep(
                "clock_window_slide_skipped",
                s"images unavailable: ${failure.getClass.getSimpleName}",
                0L
              )
              return false
          }
        projection.writeSigned(input, staged)
        input.profile.appendStep("clock_window_signed_projection", s"signed_rows=$count", 0L)
        true
      } finally staged.unpersist()
    }

    /** The region of the view this refresh can rewrite instead of the whole view (ClockDelta), or why it cannot. */
    private def region(
        input: ClockedCdf.Inputs,
        from: Long,
        moved: Option[String]
    ): Either[String, ClockDelta.Region] = {
      val zone = input.spark.sessionState.conf.sessionLocalTimeZone
      if (!FeatureGate.clockWindowClockDeltaEnabled(input.spark)) scala.util.Left("disabled")
      else if (moved.nonEmpty) scala.util.Left(s"every row holds the moved clock value of ${moved.get}")
      else if (!input.regional || input.originalTables.nonEmpty || input.agedPrior.nonEmpty || input.reconcileOwners)
        scala.util.Left("the cut is not a replay of the inputs' accepted changes")
      else if (!recordedZone(input.meta.properties).forall(_ == zone))
        scala.util.Left("the session time zone is not the view's")
      else
        admission.delta.flatMap { shape =>
          try ClockDelta.region(input.spark, shape, from, micros, input, quickLoad(input).nonEmpty)
          catch {
            case NonFatal(failure) => scala.util.Left(s"the region failed (${failure.getClass.getSimpleName})")
          }
        }
    }

    private def quickLoad(input: ClockedCdf.Inputs): Option[Long] =
      RepairLimit.loadMs(input.spark, input.meta).filter(_ < FeatureGate.maintainedReadsMinLoadMs(input.spark))

    // Bringing each state to the cut takes several Spark jobs, more than reading the inputs takes in a view that loads
    // quickly. CREATE's load read them without any state.
    private def loadsQuickly(input: ClockedCdf.Inputs): Boolean = {
      val load = quickLoad(input).filter { _ =>
        !input.meta.properties.contains(DeltaSourcePolicy.Property) &&
        !input.policies.valuesIterator.exists(_.skip) && !admission.maintained.exists(_.joinedRank)
      }
      load.foreach(ms => input.profile.appendStep("maintained_reads_bypassed", s"load_ms=$ms", 0L))
      load.nonEmpty
    }

    // Without the replay policy of each maintained input, the recompute reads that input whole, as without state.
    private def rows(input: ClockedCdf.Inputs): DataFrame =
      if (admission.maintained.isEmpty || input.policies.isEmpty || loadsQuickly(input)) {
        val pinned = input.pinned.bind(input.spark, frozen, (_, _) => (), pinSmallInputs = true)
        StreamingDatasetAccess.ofRows(input.spark, pinned)
      } else MaintainedReads.rows(input, frozen, admission.maintained, micros)
  }

  def plan(
      spark: SparkSession,
      analyzed: LogicalPlan,
      sources: Seq[String],
      now: Instant,
      refuseOversized: Boolean,
      properties: Map[String, String] = Map.empty
  ): Option[ClockedCdf.Plan] =
    admit(
      spark,
      analyzed,
      sources,
      refuseOversized,
      properties,
      maintain = FeatureGate.clockWindowMaintainedReadsEnabled(spark),
      allowSourceFree = true
    ).toOption.flatMap { admission =>
      val micros = DateTimeUtils.instantToMicros(now)
      val hidden = admission.delta.toOption.exists(
        _.sites.exists(s => s.spine && s.compared.isEmpty && s.slice.isEmpty && s.below.isEmpty)
      )
      val projection =
        if (hidden && analyzed.output.forall(a => CdfNetChangeGrouping.supports(a.dataType)))
          CalendarProjection.plan(spark, analyzed, sources, now, precise = true)
        else None
      freeze(spark, admission.plan, micros).map(Recompute(spark, admission, _, micros, projection))
    }

  private[commands] def clockOnlyRegion(
      spark: SparkSession,
      analyzed: LogicalPlan,
      sources: Seq[String],
      from: Long,
      to: Long
  ): Option[ClockDelta.Region] =
    WindowRefreshSources.resolve(spark, sources).flatMap { sourceOf =>
      val inlined = InlineCTE(alwaysInline = true)(analyzed)
      ClockDelta
        .analyze(inlined, sourceOf, clockConstants(inlined, nullExtended = false))
        .toOption
        .flatMap(ClockDelta.clockOnlyRegion(spark, _, from, to).toOption)
    }

  /** The output columns of `plan` that hold one clock value in every row, with that value. Each is defined by a
    * projection of the clock and constants alone, such as a one-row CTE of instants, and reaches the output through
    * projections, filters, inner joins, GROUP BY keys and windows, never from a side that an outer join extends with
    * nulls, whether a projection above that join passes it on, renames it or derives another value from it. A UNION or
    * a grouping set makes such a value one of several, so its output is no such column ([[clockConstants]]).
    */
  private[commands] def uniformClockColumns(plan: LogicalPlan): Seq[(Attribute, Expression)] = {
    val constants = clockConstants(plan, nullExtended = false, aggregateOutputs = true)
    plan.output.collect {
      case a
          if exactlyComparable(a.dataType) && constants
            .get(a.exprId)
            .exists(_.exists(e => clock(e) || MvDeterminism.isTimeDependent(e))) =>
        a -> constants(a.exprId)
    }
  }

  // Values whose equality as JVM objects is the equality a MERGE compares rows by.
  private def exactlyComparable(dataType: DataType): Boolean = dataType match {
    case TimestampType | TimestampNTZType | DateType | StringType | BooleanType => true
    case ByteType | ShortType | IntegerType | LongType | _: DecimalType         => true
    case _                                                                      => false
  }

  /** The first of `plan`'s [[uniformClockColumns]] whose value at `from` differs from its value at `to`: every row
    * computed at `from` holds the first value and every row computed at `to` the second, so no row of one equals a row
    * of the other.
    */
  private[commands] def movedColumn(spark: SparkSession, plan: LogicalPlan, from: Long, to: Long): Option[String] =
    Try {
      val uniform = uniformClockColumns(plan)
      if (uniform.isEmpty || from == to) None
      else {
        val values = Project(uniform.map { case (column, value) => Alias(value, column.name)() }, OneRowRelation())
        def at(micros: Long): Option[org.apache.spark.sql.Row] =
          freeze(spark, values, micros).map(StreamingDatasetAccess.ofRows(spark, _).collect().head)
        for {
          before <- at(from)
          after  <- at(to)
          moved  <- uniform.indices.find(i => before.get(i) != after.get(i))
        } yield uniform(moved)._1.name
      }
    }.toOption.flatten

  /** Replaces the rows of `meta`'s table by `rows`. With `moved`, a column whose one clock value every row holds has
    * moved since the stored rows were computed, so while the table still holds them no row of `rows` equals a stored
    * row: one overwrite writes them, a signed refresh write whose consumers read it as change rows. Otherwise only the
    * rows that changed are written. Each attempt compares with the table's head, so a retry after a committed attempt
    * writes nothing. With `region`, returns the rows that changed outside it, removed and appended (#597).
    */
  def write(
      spark: SparkSession,
      meta: MvMetadata,
      rows: DataFrame,
      profile: RefreshProfile = RefreshProfile.NoOp,
      moved: Option[String] = None,
      region: Option[ClockDelta.Region] = None
  ): Option[(Long, Long)] = SharedCtes.withShared(SharedSubplans.rows(rows, profile)) { shared =>
    val head = DeltaTableVersion.requireSnapshot(spark, meta.location)
    if (meta.sourceTables.isEmpty && meta.refreshPolicy == RefreshPolicy.IncrementalStrict)
      require(PublishedChanges.supportsExactSlice(spark, head), PublishedChanges.SourceFreeClockRefusal.message)
    def replace(): Unit = {
      val writer = shared.sparkSession
      val sizing = WriteSizing.loadConf(writer, head.metadata.configuration, shared.queryExecution.optimizedPlan)
      MvCommandHelper.withSessionConf(writer, sizing) {
        shared.write
          .format("delta")
          .mode("overwrite")
          .option("replaceWhere", "true")
          .option("partitionOverwriteMode", "static")
          .option("userMetadata", DeltaCommitClassifier.tagged(spark, DeltaCommitClassifier.FullRecomputeCdfCommit))
          .save(meta.location)
      }
    }
    moved.filter(_ => head.version == meta.lastVersion) match {
      case Some(column) =>
        profile.timeStep("clock_window_overwrite", s"moved_column=$column")(replace())
        None
      case None if meta.sourceTables.isEmpty && region.isEmpty && PublishedChanges.replaceSlice(meta, rows)(identity) =>
        None
      case None =>
        val prior = StatementClockProjection.previousRows(spark, meta.copy(lastVersion = head.version))
        if (RecomputeDiff.supports(prior.schema)) {
          val start = System.nanoTime()
          WindowRankOne.withStagedChanges(RecomputeDiff.changes(shared, prior, prior.schema)) { changed =>
            // The count fills the same staged RDD the write reads next.
            if (profile.isActive) {
              val count = changed.count()
              profile.appendStep("clock_window_diff", s"changed_rows=$count", (System.nanoTime() - start) / 1000000L)
            }
            val inside = region.flatMap(area => Try(ClockDelta.counts(spark, changed, area)).toOption)
            val (removed, appended) =
              profile.timeStep("clock_window_merge")(RecomputeDiff.write(spark, meta.location, changed, prior.schema))
            profile.appendStep("clock_window_merged", s"removed_rows=$removed;appended_rows=$appended", 0L)
            inside.map { case (removedInside, appendedInside) => (removed - removedInside, appended - appendedInside) }
          }
        } else {
          profile.timeStep("clock_window_overwrite", "unsupported_columns")(replace())
          None
        }
    }
  }

  /** The analysis an intercept-mode CREATE records, with the session time zone its clock binds in. Base64 keeps the
    * bounds' SQL literals out of the quoted table property.
    */
  def state(spark: SparkSession, admission: Admission): Map[String, String] = {
    val node = admission.report
    node.put("session_time_zone", spark.sessionState.conf.sessionLocalTimeZone)
    val encoded = java.util.Base64.getEncoder.encodeToString(
      json.writeValueAsString(node).getBytes(java.nio.charset.StandardCharsets.UTF_8)
    )
    Map(Property -> encoded)
  }

  /** The analysis a view recorded in its properties, for its refresh evidence. */
  def recorded(properties: Map[String, String]): Option[JsonNode] =
    properties.get(Property).flatMap { encoded =>
      Try(json.readTree(new String(java.util.Base64.getDecoder.decode(encoded), "UTF-8"))).toOption
    }

  /** The session time zone a view recorded at CREATE, when it records one. */
  def recordedZone(properties: Map[String, String]): Option[String] =
    recorded(properties).map(_.path("session_time_zone").asText("")).filter(_.nonEmpty)
}
