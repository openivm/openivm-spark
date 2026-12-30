package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  And,
  Attribute,
  Coalesce,
  CurrentDate,
  Expression,
  GreaterThanOrEqual,
  Literal,
  Not,
  PredicateHelper
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project, SubqueryAlias, Union}
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.types.{ArrayType, DataType, DateType, MapType, StringType, StructType}
import org.openivm.spark.common.RefreshTypeCode

import java.time.{Instant, ZoneId}
import scala.util.Try

/** Project both CDF images through the previous predicate. When the day moves,
  * add the signed boundary of the two predicates over the new pinned snapshot.
  * Each source row then contributes its new visibility minus its old visibility.
  */
private[commands] object CalendarProjection extends PredicateHelper {
  import ClockedCdf.{Inputs, Plan, Update}
  import DistinctPresence.SignColumn

  private def dated(e: Expression): Boolean = e.exists(_.isInstanceOf[CurrentDate])

  private def canProject(t: DataType): Boolean = t match {
    case _: ArrayType | _: MapType | _: StructType => true
    case _                                         => CdfNetChangeGrouping.supports(t)
  }

  private def onDay(condition: Expression, day: Int): Expression =
    condition.transform { case _: CurrentDate => Literal(day, DateType) }

  def plan(
      spark: SparkSession,
      query: LogicalPlan,
      sources: Seq[String],
      now: Instant,
      static: Boolean = false
  ): Option[Projection] = {
    val zone     = spark.sessionState.conf.sessionLocalTimeZone
    val sourceOf = WindowRefreshSources.resolve(spark, sources).getOrElse(return None)
    val inlined  = InlineCTE(alwaysInline = true)(query)
    // Each path must have exactly one clock-sensitive filter. Multiple date
    // comparisons within that same predicate are evaluated together.
    def valid(node: LogicalPlan, filtered: Boolean): Boolean = node match {
      case p: Project       => p.projectList.forall(AppendOnlyProjection.rowLocal) && valid(p.child, filtered)
      case a: SubqueryAlias => valid(a.child, filtered)
      case f: Filter if dated(f.condition) =>
        !filtered && AppendOnlyProjection.rowLocal(onDay(f.condition, 0)) &&
        f.condition.collect { case c: CurrentDate => c }.forall(_.timeZoneId.forall(_ == zone)) &&
        valid(f.child, true)
      case f: Filter => AppendOnlyProjection.rowLocal(f.condition) && valid(f.child, filtered)
      case u: Union if !u.byName && !u.allowMissingCol => u.children.forall(valid(_, filtered))
      case leaf => filtered && sourceOf(leaf).nonEmpty && !leaf.output.exists(_.name.equalsIgnoreCase(SignColumn))
    }
    val names = inlined.output.map(_.name.toLowerCase(java.util.Locale.ROOT))
    // Nested payloads can be projected and appended verbatim, but cannot be
    // consolidated by SQL equality. Repair an exposed calendar key instead.
    val slice =
      if (inlined.output.forall(a => CdfNetChangeGrouping.supports(a.dataType))) None
      else {
        val filters = inlined.collect { case f: Filter if dated(f.condition) => f.condition }
        val terms   = filters.flatMap(splitConjunctivePredicates).filter(dated)
        def exposed(predicates: Seq[Expression]): Option[Attribute] =
          inlined.output.find(a =>
            CdfNetChangeGrouping.lossless(a.dataType) && predicates.exists(_.references.exists(_.semanticEquals(a)))
          )
        val key = exposed(terms).orElse(exposed(filters))
        if (key.isEmpty) return None
        key.map(_.name)
      }
    if (
      names.isEmpty || names.distinct != names || names.exists(_.startsWith("openivm_")) ||
      !inlined.output.forall(a => canProject(a.dataType)) || !valid(inlined, static)
    ) None
    else Some(Projection(inlined, ZoneId.of(zone, ZoneId.SHORT_IDS), now, slice, static))
  }

  final case class Projection(
      query: LogicalPlan,
      zone: ZoneId,
      now: Instant,
      slice: Option[String],
      static: Boolean = false
  ) extends Plan {
    val reason          = if (static) "signed_source_projection" else "calendar_projection_cdf"
    val refreshType     = RefreshTypeCode.SimpleProjection
    val refreshTypeName = "SIMPLE_PROJECTION"

    private def day(t: Instant): Int                   = t.atZone(zone).toLocalDate.toEpochDay.toInt
    private val today                                  = day(now)
    override def unchanged(previous: Instant): Boolean = static || day(previous) == today

    private def at(date: Int, excluding: Option[Int] = None): LogicalPlan = query.transformDown {
      case f: Filter if dated(f.condition) =>
        val included = onDay(f.condition, date)
        f.copy(condition = excluding.fold(included) { other =>
          And(included, Not(Coalesce(Seq(onDay(f.condition, other), Literal(false)))))
        })
    }

    val frozen: LogicalPlan               = at(today)
    def freeze(e: Expression): Expression = onDay(e, today)

    private def projectedFeed(input: Inputs, plan: LogicalPlan): Option[DataFrame] = {
      val changes = input.batches.map(b => b.baseTable -> input.read(b)).toMap
      def feed(source: String): DataFrame = changes.getOrElse(
        source, {
          val schema = input.pinned.sources.find(_.name == source).get.schema.add("_change_type", StringType)
          input.spark.createDataFrame(java.util.Collections.emptyList[Row](), schema)
        }
      )
      NetProjection.signed(input.spark, plan, input.meta.sourceTables, feed, canProject)
    }

    def signedChanges(input: Inputs): Option[DataFrame] = {
      val old = if (static) today else day(input.previous)
      projectedFeed(input, if (old == today) frozen else at(old)).map { signed =>
        def boundary(added: Int, removed: Int, weight: Int): DataFrame =
          input.pinned.initialRows(input.spark, at(added, Some(removed))).withColumn(SignColumn, lit(weight))
        if (old == today) signed
        else signed.union(boundary(today, old, 1)).union(boundary(old, today, -1))
      }
    }

    // A rising lower bound only removes old rows. If the predicate's DATE survives the projection unchanged,
    // the committed target itself supplies every expired occurrence, including duplicates and skipped deletes.
    def expiring(input: Inputs): Option[(String, Int, DataFrame)] = {
      val previous = day(input.previous)
      if (
        static || previous >= today || slice.nonEmpty || !input.regional || !input.rowsProven ||
        (!input.insertOnly && input.batches.nonEmpty) || input.originalTables.nonEmpty || input.reconcileOwners ||
        input.agedPrior.nonEmpty || input.checkOutput || input.meta.sourceTables.size != 1 ||
        !input.policies.get(input.meta.sourceTables.head).exists(_.skip) || query.exists(_.isInstanceOf[Union])
      ) return None
      for {
        floor <- forwardFloor(input.previous)
        (date, next) = floor
        key <- query.output
          .find(_.semanticEquals(date))
          .orElse(query match {
            case p: Project =>
              p.projectList.collectFirst {
                case a @ Alias(child: Attribute, _) if child.semanticEquals(date) => a.toAttribute
              }
            case _ => None
          })
        feed <- projectedFeed(input, frozen)
      } yield (key.name, next, feed)
    }

    def forwardFloor(at: Instant): Option[(Attribute, Int)] = {
      val previous = day(at)
      if (static || previous >= today || query.exists(_.isInstanceOf[Union])) return None
      val terms = query.collect { case f: Filter => splitConjunctivePredicates(f.condition).filter(dated) }.flatten
      terms match {
        case Seq(GreaterThanOrEqual(date: Attribute, bound))
            if date.dataType == DateType && bound.dataType == DateType =>
          def threshold(d: Int): Option[Int] =
            Some(onDay(bound, d)).filter(_.foldable).flatMap(e => Try(e.eval()).toOption.collect { case n: Int => n })
          for {
            old  <- threshold(previous)
            next <- threshold(today) if next >= old
          } yield date -> next
        case _ => None
      }
    }

    private def expiry(input: Inputs): Option[Update] =
      expiring(input).map { case (key, next, feed) =>
        Update(
          "calendar_projection_expiry",
          () => {
            val stored = StatementClockProjection.previousRows(input.spark, input.meta)
            val expired = stored
              .where(s"${DistinctPresence.quote(key)} < ${Literal(next, DateType).sql}")
              .select(query.output.map(a => col(DistinctPresence.quote(a.name))): _*)
              .withColumn(SignColumn, lit(-1))
            NetProjection.write(
              NetProjection.consolidated(feed.unionByName(expired)),
              input.target,
              input.meta.location,
              input.meta.lastVersion
            )((_, _) => None)
          }
        )
      }

    def changes(input: Inputs): Option[Update] = expiry(input).orElse(standardChanges(input))

    private def standardChanges(input: Inputs): Option[Update] = signedChanges(input).map { signed =>
      if (input.insertOnly && unchanged(input.previous))
        Update(
          "calendar_projection_append",
          () => WriteSizing.append(signed.drop(SignColumn), input.meta.location)
        )
      else if (slice.isDefined)
        Update(
          "calendar_projection_slice",
          () => {
            val key          = slice.get
            val affected     = signed.select(signed.col(DistinctPresence.quote(key)).as(key)).distinct()
            lazy val current = input.pinned.initialRows(input.spark, frozen)
            input.replaceKeys(affected, _ => current)(keys => UnionRepairKeys.restrict(current, keys))
          }
        )
      else
        Update(
          "calendar_projection_net",
          () =>
            NetProjection.write(
              NetProjection.consolidated(signed),
              input.target,
              input.meta.location,
              input.meta.lastVersion
            )((_, _) => None)
        )
    }
  }
}
