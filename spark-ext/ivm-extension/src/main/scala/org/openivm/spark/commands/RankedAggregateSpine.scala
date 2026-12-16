package org.openivm.spark.commands

import java.time.{Instant, ZoneId}
import scala.util.Try

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{Cross, LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{DateType, IntegerType, LongType}
import org.openivm.spark.common.RefreshTypeCode

/** Dense date grids sometimes join one grouped fact per cell before assigning
  * a global row number. Compare the dimension bag without computing measures.
  * Both fact images supply the other dirty cells, including vanished groups.
  */
private[commands] object RankedAggregateSpine extends PredicateHelper {
  import ClockedCdf.{Inputs, Plan, Update}
  import DistinctPresence.{quote, SignColumn}

  private final case class Proof(group: Aggregate, fields: Seq[Expression], measures: AttributeSet)

  private def direct(e: Expression): Attribute = e match {
    case a: Attribute           => a
    case Alias(a: Attribute, _) => a
    case _                      => throw new IllegalArgumentException("transformed dimension")
  }

  private def forwarded(keys: Seq[Attribute], fields: Seq[NamedExpression]): Seq[Attribute] =
    keys.map(a => direct(fields.find(_.exprId == a.exprId).get))

  private def grouped(right: LogicalPlan, keys: Seq[Attribute]): (Aggregate, Seq[Attribute]) = right match {
    case p: Project if p.projectList.forall(AppendOnlyProjection.rowLocal) =>
      grouped(p.child, forwarded(keys, p.projectList))
    case a: SubqueryAlias => grouped(a.child, keys)
    case a: Aggregate if a.expressions.forall(AppendOnlyProjection.rowLocal) =>
      val raw = forwarded(keys, a.aggregateExpressions)
      require(a.groupingExpressions.toSet == raw.toSet && raw.distinct.size == keys.size)
      a -> raw
    case _ => throw new IllegalArgumentException("not a direct grouped lookup")
  }

  private def proof(p: LogicalPlan, keys: Seq[Attribute]): Proof = p match {
    case a: SubqueryAlias => proof(a.child, keys)
    case p: Project if p.projectList.forall(AppendOnlyProjection.rowLocal) =>
      val child    = proof(p.child, forwarded(keys, p.projectList))
      val measures = p.projectList.filter(_.references.intersect(child.measures).nonEmpty)
      // A lookup value hidden inside a measure could change that measure
      // without changing the visible dimensions or the aggregate.
      require(measures.forall(_.references.subsetOf(child.measures)))
      child.copy(measures = AttributeSet(measures.map(_.toAttribute)))
    case j @ Join(left, right, LeftOuter, Some(test), _)
        if keys.forall(left.outputSet.contains) && AppendOnlyProjection.rowLocal(test) =>
      if (!right.exists(_.isInstanceOf[Aggregate])) {
        val below = proof(left, keys)
        require(test.references.intersect(below.measures).isEmpty)
        below
      } else {
        require(left.exists { case j: Join => j.joinType == Cross; case _ => false })
        val terms = splitConjunctivePredicates(test)
        require(terms.length == keys.size && keys.distinct.size == keys.size)
        val rhs = keys.map { key =>
          terms.collectFirst {
            case EqualTo(a: Attribute, v) if a.semanticEquals(key) => v
            case EqualTo(v, a: Attribute) if a.semanticEquals(key) => v
          }.get
        }
        def input(e: Expression): Attribute = e match {
          case c: Cast if c.dataType == LongType && c.child.dataType == IntegerType => direct(c.child)
          case a: Attribute                                                         => a
          case _ => throw new IllegalArgumentException("non-injective join key")
        }
        val (group, raw) = grouped(right, rhs.map(input))
        val fields       = rhs.zip(raw).map { case (e, a) => e.transformUp { case _: Attribute => a } }
        Proof(group, fields, right.outputSet)
      }
    case _ => throw new IllegalArgumentException("not a projection of a grouped lookup")
  }

  def plan(spark: SparkSession, query: LogicalPlan, sources: Seq[String], now: Instant): Option[Plan] = Try {
    if (!query.exists { case w: Window => w.partitionSpec.isEmpty && w.orderSpec.length > 1; case _ => false })
      return None
    val zone     = ZoneId.of(spark.sessionState.conf.sessionLocalTimeZone)
    val today    = now.atZone(zone).toLocalDate.toEpochDay.toInt
    val original = InlineCTE(alwaysInline = true)(query)
    require(!original.exists(_.expressions.exists(SubqueryExpression.hasSubquery)))
    val ordered = OrdinalSuffix.analyze(original, composite = true).get
    require(ordered.order.size == ordered.order.distinct.size)
    val rows    = ordered.unnumbered
    val terms   = ordered.order.map(k => rows.output.find(_.name == k).get)
    val found   = proof(rows, terms)
    val resolve = WindowRefreshSources.resolve(spark, sources).get
    def fact(p: LogicalPlan): String = resolve(p).getOrElse(p match {
      case f: Filter if AppendOnlyProjection.rowLocal(f.condition)           => fact(f.child)
      case p: Project if p.projectList.forall(AppendOnlyProjection.rowLocal) => fact(p.child)
      case a: SubqueryAlias                                                  => fact(a.child)
      case _ => throw new IllegalArgumentException("non-local aggregate input")
    })
    val source = fact(found.group.child)
    val dims   = rows.output.filterNot(a => a.name == ordered.rank || found.measures.contains(a))
    require(dims.forall(a => CdfNetChangeGrouping.lossless(a.dataType) && !a.name.equalsIgnoreCase(SignColumn)))
    require(terms.forall(dims.contains))
    def freeze(p: LogicalPlan) = p.transformAllExpressions {
      case c: CurrentDate if c.timeZoneId.forall(ZoneId.of(_) == zone) => Literal(today, DateType)
    }
    Spine(freeze(original), ordered.copy(unnumbered = freeze(rows)), source, found, dims.map(_.name), today, zone)
  }.toOption

  private final case class Spine(
      frozen: LogicalPlan,
      rank: OrdinalSuffix,
      source: String,
      scope: Proof,
      dimensions: Seq[String],
      today: Int,
      zone: ZoneId
  ) extends Plan {
    val reason                                     = "ranked_aggregate_spine"
    val refreshType                                = RefreshTypeCode.WindowPartition
    val refreshTypeName                            = "WINDOW_PARTITION"
    override def unchanged(last: Instant): Boolean = last.atZone(zone).toLocalDate.toEpochDay == today.toLong

    def changes(input: Inputs): Option[Update] = Some(
      Update(
        reason,
        () => {
          val spark                               = input.spark
          def frame(plan: LogicalPlan): DataFrame = StreamingDatasetAccess.ofRows(spark, plan)
          val bound                 = input.pinned.bind(spark, rank.unnumbered, (_, _) => (), pinSmallInputs = true)
          val group                 = scope.group
          def matches(g: Aggregate) = g.outputSet == group.outputSet
          require(bound.collect { case g: Aggregate if matches(g) => g }.size == 1)
          // With the full grouping key equated, LEFT JOIN emits exactly one
          // row per spine row. Replacing the fact by an empty relation preserves
          // all dimension multiplicities, even when a lookup duplicates keys.
          val spine = bound.transformDown { case g: Aggregate if matches(g) => LocalRelation(g.output) }
          val saved = StatementClockProjection.previousRows(spark, input.meta)
          val cols  = dimensions.map(n => col(quote(n)))
          def signed(df: DataFrame, weight: Long) = df.select(cols: _*).withColumn(SignColumn, lit(weight))
          val selected                            = rank.order.map(n => col(quote(n)))
          val changed =
            NetProjection.consolidated(signed(frame(spine), 1L).union(signed(saved, -1L))).select(selected: _*)
          val fields = scope.fields.zip(rank.order).map { case (e, name) => Alias(e, name)() }
          val dirty = input.batches.find(_.baseTable == source).fold(changed) { batch =>
            val data = input.read(batch).queryExecution.analyzed
            // Read both before and after images. A change of group dirties both keys.
            val projected = AppendOnlyProjection
              .rewriteInputs(Project(fields, group.child), allowUnion = false) { node =>
                val attrs =
                  node.output.map(a => data.output.find(f => f.name == a.name && f.dataType == a.dataType).get)
                Some(Project(attrs, data))
              }
              .get
            changed.union(frame(projected))
          }
          // Use independent attributes for both semijoins. The dimensions
          // and the repaired rows share a lineage. On Spark 3.5 a comparison
          // of the very same attribute would admit every row in the grid.
          val changes = dirty.distinct().queryExecution.analyzed
          val ids     = Project(changes.output.map(a => Alias(a, a.name)()), changes)
          val keys    = frame(ids)
          val cond    = scope.fields.zip(ids.output).map { case (a, b) => EqualNullSafe(a, b): Expression }.reduce(And)
          val repaired = bound.transformDown {
            case g: Aggregate if matches(g) =>
              g.copy(child = Join(g.child, ids, LeftSemi, Some(cond), JoinHint.NONE))
          }
          // Use the same hash predicate on the fact groups and the visible
          // cells. A collision must restore the other cell's measures as well.
          // Bind through the projected keys to preserve aliases and casts.
          def repairGroups(filter: String): DataFrame = frame(bound.transformDown {
            case g: Aggregate if matches(g) =>
              val predicate = frame(Project(fields, g.child)).where(filter).queryExecution.analyzed match {
                case Filter(expr, out: Project) =>
                  val attrs = AttributeMap(out.output.zip(scope.fields))
                  expr.transformUp { case a: Attribute => attrs(a) }
                case _ => throw new IllegalStateException("Expected a grouped filter")
              }
              g.copy(child = Filter(predicate, g.child))
          })
          rank.write(input, keys, frame(repaired), Some(repairGroups))
        }
      )
    )
  }
}
