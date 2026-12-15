package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.DateType
import org.openivm.spark.common.RefreshTypeCode

import java.time.{Instant, ZoneId}
import scala.util.Try

/** A change to a calendar filter is another source of affected keys. Only
  * trace a date predicate to a preserved input, never to the nullable side
  * of an outer join. A new day can change an unmatched row there.
  */
private[commands] object CalendarKeyed extends PredicateHelper {
  import ClockedCdf.{Inputs, Plan, Update}
  private final case class Boundary(source: String, columns: Seq[Attribute], condition: Expression)

  private def at(e: Expression, day: Int): Expression =
    e.transform { case _: CurrentDate => Literal(day, DateType) }

  def plan(spark: SparkSession, query: LogicalPlan, sources: Seq[String], now: Instant): Option[Plan] = Try {
    val root                 = InlineCTE(alwaysInline = true)(query)
    val sourceOf             = WindowRefreshSources.resolve(spark, sources).get
    val zone                 = spark.sessionState.conf.sessionLocalTimeZone
    def dated(e: Expression) = e.exists(_.isInstanceOf[CurrentDate])

    def boundary(node: LogicalPlan, predicate: Expression): Boundary = {
      require(predicate.references.nonEmpty && predicate.references.subsetOf(node.outputSet))
      node match {
        case n if sourceOf(n).isDefined => Boundary(sourceOf(n).get, n.output, predicate)
        case a: SubqueryAlias           => boundary(a.child, predicate)
        case f: Filter                  => boundary(f.child, predicate)
        case j: Join
            if (j.joinType == Inner || j.joinType == LeftOuter) && predicate.references.subsetOf(j.left.outputSet) =>
          boundary(j.left, predicate)
        case p: Project =>
          val byColumn = AttributeMap(p.output.zip(p.projectList.map {
            case a: Alias => a.child
            case other    => other
          }))
          boundary(p.child, predicate.transformUp { case a: Attribute => byColumn(a) })
        case _ => throw new IllegalArgumentException("Date filter has no preserved source")
      }
    }
    val boundaries = root.collect {
      case f: Filter if dated(f.condition) =>
        splitConjunctivePredicates(f.condition).filter(dated).map { e =>
          require(e.collect { case c: CurrentDate => c }.forall(_.timeZoneId.forall(_ == zone)))
          boundary(f.child, e)
        }
    }.flatten
    require(boundaries.nonEmpty)
    val timeZone = ZoneId.of(zone, ZoneId.SHORT_IDS)
    val today    = now.atZone(timeZone).toLocalDate.toEpochDay.toInt
    val frozen = root.transformDown {
      case f: Filter if dated(f.condition) => f.copy(condition = at(f.condition, today))
    }
    // Reject unsupported key paths at CREATE even if the first batch would
    // change only a subset of the inputs. No data are read for this proof.
    val empty = root.collect {
      case leaf if sourceOf(leaf).nonEmpty =>
        sourceOf(leaf).get -> StreamingDatasetAccess.ofRows(spark, LocalRelation(leaf.output.map(_.newInstance())))
    }.toMap
    require(empty.keySet == sources.toSet)
    val (keys, rows) = UnionRepairKeys
      .repair(
        spark,
        frozen,
        sources,
        sources.toSet,
        Nil,
        empty,
        empty,
        windowSlice = true,
        bindCalendar = Some(identity)
      )
      .toOption
      .get
    require(UnionRepairKeys.matches(keys, rows, root.schema))
    Keyed(frozen, timeZone, today, boundaries)
  }.toOption

  private final case class Keyed(frozen: LogicalPlan, zone: ZoneId, today: Int, boundaries: Seq[Boundary])
      extends Plan {
    val reason                       = "calendar_keyed_repair"
    private val ranked               = frozen.exists(_.isInstanceOf[Window])
    val refreshType                  = if (ranked) RefreshTypeCode.WindowPartition else RefreshTypeCode.GroupRecompute
    val refreshTypeName              = if (ranked) "WINDOW_PARTITION" else "GROUP_RECOMPUTE"
    private def day(t: Instant): Int = t.atZone(zone).toLocalDate.toEpochDay.toInt
    override def unchanged(previous: Instant): Boolean = day(previous) == today

    def changes(input: Inputs): Option[Update] = {
      val spark     = input.spark
      val sources   = input.meta.sourceTables
      val sourceOf  = WindowRefreshSources.resolve(spark, sources).get
      val snapshots = scala.collection.mutable.Map.empty[(String, Seq[ExprId]), LogicalPlan]
      input.pinned.bind(spark, frozen, (rows, s) => snapshots.update((s.name, rows.output.map(_.exprId)), rows))
      def bind(plan: LogicalPlan): LogicalPlan = sourceOf(plan) match {
        case Some(name) => snapshots((name, plan.output.map(_.exprId)))
        case None       => plan.mapChildren(bind)
      }
      val current = snapshots.iterator.map { case ((name, _), p) =>
        name -> StreamingDatasetAccess.ofRows(spark, p)
      }.toMap
      val previous = day(input.previous)
      val cdf      = input.batches.map(b => b.baseTable -> input.read(b).drop("_change_type"))
      // A deleted or moved row is already covered by its old CDF image.
      // For retained rows, compare membership at the two instants on the
      // pinned end snapshot. Both false and unknown exclude a row.
      val clock =
        if (previous == today) Nil
        else
          boundaries.map { b =>
            def included(d: Int) = Coalesce(Seq(at(b.condition, d), Literal(false)))
            val rows             = snapshots((b.source, b.columns.map(_.exprId)))
            val crossing         = Filter(Not(EqualTo(included(previous), included(today))), rows)
            b.source -> StreamingDatasetAccess.ofRows(spark, crossing)
          }
      val feeds = (cdf ++ clock).groupBy(_._1).map { case (n, parts) => n -> parts.map(_._2).reduce(_ unionByName _) }
      for {
        pair <- UnionRepairKeys
          .repair(
            spark,
            frozen,
            sources,
            feeds.keySet,
            Nil,
            current,
            feeds,
            windowSlice = true,
            bindCalendar = Some(bind)
          )
          .toOption
        (keys, rows) = pair
        if UnionRepairKeys.matches(keys, rows, frozen.schema)
      } yield Update(reason, () => input.replaceKeys(keys, _ => rows)(UnionRepairKeys.restrict(rows, keys)))
    }
  }
}
