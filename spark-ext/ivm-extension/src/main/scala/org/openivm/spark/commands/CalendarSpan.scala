package org.openivm.spark.commands

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Min, Max}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.functions.{col, max, min, unix_date}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{DateType, DayTimeIntervalType, IntegerType}
import org.openivm.spark.common.RefreshTypeCode

import java.time.{Instant, ZoneId, ZoneOffset}
import scala.util.Try

/** An inclusive calendar has one immutable output row per date. Keep the
  * common interval in place and generate only added days.
  */
private[commands] object CalendarSpan {
  private final case class Span(start: Int, end: Int) {
    require(start <= end)
    def common(that: Span): Option[Span] =
      if (end < that.start || start > that.end) None else Some(Span(start.max(that.start), end.min(that.end)))
  }
  private def read(row: Row): Option[Span] =
    if (row.isNullAt(0) || row.isNullAt(1)) None else Some(Span(row.getInt(0), row.getInt(1)))

  def plan(spark: SparkSession, query: LogicalPlan, now: Instant): Option[ClockedCdf.Plan] = Try {
    if (!query.exists(_.isInstanceOf[Generate])) return None
    val zone = spark.sessionState.conf.sessionLocalTimeZone
    require(ZoneId.of(zone, ZoneId.SHORT_IDS).normalized() == ZoneOffset.UTC)
    val today = now.atZone(ZoneOffset.UTC).toLocalDate.toEpochDay.toInt
    val plan = InlineCTE(alwaysInline = true)(query).transformDown { case g: Generate =>
      g.transformExpressions { case d: CurrentDate =>
        require(d.timeZoneId.forall(_ == zone))
        Literal(today, DateType)
      }
    }
    val g   = plan.collect { case x: Generate => x } match { case Seq(x) => x; case _ => return None }
    val seq = g.generator match { case Explode(s: Sequence) => s; case _ => return None }
    require(!g.outer && g.generatorOutput.size == 1 && g.generatorOutput.head.dataType == DateType)
    // UTC days have a fixed width. Do not treat calendar months or
    // descending, nullable, or irregular steps as contiguous daily data.
    require(
      seq.stepOpt.exists(e =>
        e.foldable && e.dataType
          .isInstanceOf[DayTimeIntervalType] && e.eval() == java.time.Duration.ofDays(1).toNanos / 1000L
      )
    )
    val day = g.generatorOutput.head
    def allowed(p: LogicalPlan): AttributeSet = p match {
      case gen if gen eq g  => AttributeSet(Seq(day))
      case a: SubqueryAlias => allowed(a.child)
      case p: Project =>
        require(p.expressions.forall(_.deterministic) && p.references.subsetOf(allowed(p.child)))
        p.outputSet
      case _ => throw new IllegalArgumentException("Only a projection of the generated date is stable")
    }
    require(allowed(plan).contains(day))
    require(!plan.exists(_.expressions.exists(_.exists(_.isInstanceOf[CurrentDate]))))
    require(plan.output.count(_.name.equalsIgnoreCase(day.name)) == 1)
    def dropAliases(p: LogicalPlan): LogicalPlan = p match {
      case a: SubqueryAlias => dropAliases(a.child)
      case p: Project       => dropAliases(p.child)
      case _                => p
    }
    val aggregate = dropAliases(g.child) match {
      case a: Aggregate if a.groupingExpressions.isEmpty => a
      case _                                             => return None
    }
    val measures = aggregate.aggregateExpressions.flatMap(_.collect { case x: AggregateExpression =>
      x.aggregateFunction
    })
    require(measures.nonEmpty && measures.forall { case _: Min | _: Max => true; case _ => false })
    require(!plan.exists(_.expressions.exists(_.exists(_.isInstanceOf[SubqueryExpression]))))
    // Scalar extrema ignore multiplicity. Avoid the DISTINCT exchange when
    // repeated integral days feed them through row-local expressions.
    def trim(p: LogicalPlan): LogicalPlan = p match {
      case Distinct(child) if child.output.forall(_.dataType == IntegerType) => trim(child)
      case _: Project | _: Union | _: Filter | _: SubqueryAlias              => p.mapChildren(trim)
      case other                                                             => other
    }
    val bounds = g.child.transformDown {
      case a: Aggregate if a eq aggregate => a.copy(child = trim(a.child))
    }
    val endpoints = Project(Seq(Alias(UnixDate(seq.start), "lo")(), Alias(UnixDate(seq.stop), "hi")()), bounds)
    Some(RangePlan(plan, g, seq, endpoints, day.name, today))
  }.toOption.flatten

  // Several date columns often come from the same snapshot. Emit every
  // arm, including NULLs, while scanning that snapshot just once. Rebind
  // the projections by position only after the Delta versions are pinned.
  private def shareDateReads(plan: LogicalPlan): LogicalPlan = {
    def flatten(p: LogicalPlan): Seq[LogicalPlan] = p match {
      case u: Union if !u.byName && !u.allowMissingCol => u.children.flatMap(flatten)
      case _                                           => Seq(p)
    }
    plan.transformDown {
      case u: Union if !u.byName && !u.allowMissingCol && u.output.map(_.dataType) == Seq(IntegerType) =>
        val arms = flatten(u)
        val projects = arms.collect {
          case p: Project if p.deterministic && p.projectList.forall(AppendOnlyProjection.rowLocal) => p
        }
        if (projects.size != arms.size) u
        else {
          val groups = projects.zipWithIndex.groupBy(_._1.child.canonicalized).values.toSeq.sortBy(_.head._2)
          val scans = groups.map { members =>
            val first = members.head._1
            if (members.size == 1) first
            else {
              val values = members.map { case (p, _) =>
                val bindings = AttributeMap(p.child.output.zip(first.child.output))
                val value = p.projectList.head match {
                  case Alias(e, _) => e
                  case other       => other
                }
                Seq(value.transformUp { case a: Attribute => bindings(a) })
              }
              val out = first.output.head
              val day = out.newInstance().withNullability(values.exists(_.head.nullable))
              Project(
                Seq(Alias(day, out.name)(exprId = out.exprId, qualifier = out.qualifier)),
                Expand(values, Seq(day), first.child)
              )
            }
          }
          if (scans.size == 1) scans.head else u.copy(children = scans)
        }
    }
  }

  private final case class RangePlan(
      frozen: LogicalPlan,
      g: Generate,
      seq: Sequence,
      bounds: LogicalPlan,
      day: String,
      today: Int
  ) extends ClockedCdf.Plan {
    val reason                                     = "calendar_span_repair"
    val refreshType                                = RefreshTypeCode.GroupRecompute
    val refreshTypeName                            = "GROUP_RECOMPUTE"
    override def unchanged(last: Instant): Boolean = last.atZone(ZoneOffset.UTC).toLocalDate.toEpochDay == today.toLong
    def changes(in: ClockedCdf.Inputs): Option[ClockedCdf.Update] = Some(
      ClockedCdf.Update(
        reason,
        () => {
          val spark  = in.spark
          val quoted = DistinctPresence.quote(day)
          val oldDay = unix_date(col(quoted))
          // Read each verified small file list once, even when several UNION
          // arms select different date columns from the same pinned source.
          val previous = StatementClockProjection.previousRows(spark, in.meta)
          val days = if (spark.sparkContext.isLocal) LockedDeltaScan.pinned(previous, in.meta.lastVersion) else previous
          val old  = read(days.agg(min(oldDay), max(oldDay)).head())
          val query = in.pinned.bind(spark, bounds, (_, _) => (), pinSmallInputs = true)
          val next  = read(StreamingDatasetAccess.ofRows(spark, shareDateReads(query)).head())
          // The target identity and version were checked by ClockedCdf.
          // Its overlap with the new interval consists of identical day rows.
          if (old != next) {
            val overlap = old.flatMap(o => next.flatMap(o.common))
            val added = next.toSeq.flatMap(n =>
              overlap match {
                case None => Seq(n)
                case Some(b) =>
                  Seq(
                    if (n.start < b.start) Some(Span(n.start, b.start - 1)) else None,
                    if (b.end < n.end) Some(Span(b.end + 1, n.end)) else None
                  ).flatten
              }
            )
            def rows(span: Option[Span]) = StreamingDatasetAccess.ofRows(
              spark,
              frozen.transformDown {
                case v if v eq g =>
                  span.fold[LogicalPlan](LocalRelation(g.generatorOutput)) { range =>
                    g.copy(
                      generator =
                        Explode(seq.copy(start = Literal(range.start, DateType), stop = Literal(range.end, DateType))),
                      child = OneRowRelation(),
                      unrequiredChildIndex = Nil
                    )
                  }
              }
            )
            val data = added.map(d => rows(Some(d))).reduceOption(_ union _).getOrElse(rows(None))
            val predicate =
              overlap.fold("true")(b => s"unix_date($quoted) < ${b.start} OR unix_date($quoted) > ${b.end}")
            CompactCdfWrite.publish(data, in.meta.location, predicate)
          }
        }
      )
    )
  }
}
