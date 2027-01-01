package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Count}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.Cross
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.functions.{coalesce, lit, sum}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{LongType, TimestampType}
import org.openivm.spark.common.RefreshTypeCode

import java.time.Instant
import scala.util.Try

/** An unfiltered product of global aggregates has exactly one row. An exposed
  * COUNT(*) on a direct source can advance from that row and the signed feed.
  * Keep the other summaries and validation expressions in the original plan.
  */
private[commands] object ScalarCountProduct {
  private final case class Field(source: String, ordinal: Int)

  def plan(
      spark: SparkSession,
      query: LogicalPlan,
      sources: Seq[String],
      now: Instant,
      direct: Boolean = false
  ): Option[ClockedCdf.Plan] = Try {
    require(sources.size > 1 || direct)
    val root = InlineCTE(alwaysInline = true)(query)
    require(direct || root.exists { case j: Join => j.joinType == Cross; case _ => false })
    require(!root.exists(_.expressions.exists(SubqueryExpression.hasSubquery)))
    val sourceOf = WindowRefreshSources.resolve(spark, sources).get
    def exposed(e: Expression): Option[ExprId] = e match {
      case a: Attribute if a.dataType == LongType => Some(a.exprId)
      case a: Alias                               => exposed(a.child)
      case c: Cast if c.dataType == LongType      => exposed(c.child)
      case _                                      => None
    }
    def counts(n: LogicalPlan, visible: Map[ExprId, Int]): Seq[(ExprId, Field)] = n match {
      case a: SubqueryAlias => counts(a.child, visible)
      case p: Project =>
        val prior = p.projectList.flatMap(e => visible.get(e.exprId).flatMap(i => exposed(e).map(_ -> i)))
        counts(p.child, prior.toMap)
      case j: Join if j.joinType == Cross && j.condition.isEmpty =>
        counts(j.left, visible) ++ counts(j.right, visible)
      // Only a global aggregate always returns exactly one row. Follow
      // visible long aliases, never arithmetic, filters or grouped counts.
      case a: Aggregate if a.groupingExpressions.isEmpty =>
        a.aggregateExpressions match {
          case Seq(Alias(AggregateExpression(c: Count, Complete, false, None, _), _))
              if c.children.nonEmpty && c.children.forall { case l: Literal => l.value != null; case _ => false } =>
            val attr = a.output.head
            for (s <- sourceOf(a.child).toSeq; i <- visible.get(attr.exprId))
              yield attr.exprId -> Field(s, i)
          case _ => Nil
        }
      case other => throw new IllegalArgumentException(other.nodeName)
    }
    val fields = counts(root, root.output.zipWithIndex.map { case (x, i) => x.exprId -> i }.toMap)
    require(fields.nonEmpty && fields.toMap.size == fields.size)
    require(!direct || (root.isInstanceOf[Aggregate] && fields.size == 1))
    val tick   = Literal.create(java.sql.Timestamp.from(now), TimestampType)
    val frozen = root.transformAllExpressions { case _: CurrentTimestamp => tick }
    ProductPlan(frozen, fields.toMap)
  }.toOption

  private final case class ProductPlan(frozen: LogicalPlan, fields: Map[ExprId, Field]) extends ClockedCdf.Plan {
    val reason                                         = "scalar_count_product"
    val refreshType                                    = RefreshTypeCode.GroupRecompute
    val refreshTypeName                                = "GROUP_RECOMPUTE"
    override def unchanged(previous: Instant): Boolean = frozen.isInstanceOf[Aggregate]
    // Only the count(*) fields below use the feed. A cancelling insert/delete pair already contributes
    // zero to SUM(changeWeight). Other scalar aggregates read their pinned input as before.
    override def readsOnlyCounts: Boolean = true

    def changes(input: ClockedCdf.Inputs): Option[ClockedCdf.Update] = {
      val batches = input.batches.map(b => b.baseTable -> b).toMap
      val bound   = input.pinned.bind(input.spark, frozen, (_, _) => (), pinSmallInputs = true)
      Some(
        ClockedCdf.Update(
          reason,
          () => {
            val target = StatementClockProjection.previousRows(input.spark, input.meta)
            val prior  = LockedDeltaScan.pinned(target, input.meta.lastVersion).take(2)
            require(prior.length == 1, "Expected one retained aggregate row")
            def advance(plan: LogicalPlan): LogicalPlan = plan match {
              case a: Aggregate if a.output.size == 1 && fields.contains(a.output.head.exprId) =>
                val out      = a.output.head
                val field    = fields(out.exprId)
                val previous = prior.head.getLong(field.ordinal)
                val total = batches.get(field.source) match {
                  case None => OneRowRelation() -> Literal(previous)
                  case Some(batch) =>
                    val changes =
                      input.read(batch).agg(coalesce(sum(NetProjection.changeWeight), lit(0L))).queryExecution.analyzed
                    changes -> Add(changes.output.head, Literal(previous))
                }
                Project(Seq(Alias(total._2, out.name)(exprId = out.exprId)), total._1)
              case a: Aggregate => a
              case other        => other.mapChildren(advance)
            }
            // The product always writes one row. Retire its one-row snapshot in
            // the same commit, so downstream feeds still see the old and new row.
            val next = StreamingDatasetAccess.ofRows(input.spark, advance(bound))
            CompactCdfWrite.publishTerminal(next, input.meta, input.profile)
          }
        )
      )
    }
  }
}
