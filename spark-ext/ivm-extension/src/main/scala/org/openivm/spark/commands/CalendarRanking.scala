package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  CurrentDate,
  Expression,
  PredicateHelper,
  SubqueryExpression
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project, SubqueryAlias, Window}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.RefreshTypeCode

import java.time.Instant
import scala.util.Try

/** Partitioned ranking over a moving calendar range. A day change can also
  * affect a filter on the winner after ranking. Include those partitions even
  * if the underlying row remains in the input range.
  */
private[commands] object CalendarRanking extends PredicateHelper {
  import ClockedCdf.{Inputs, Plan, Update}

  def plan(spark: SparkSession, query: LogicalPlan, sources: Seq[String], now: Instant): Option[Plan] = Try {
    val root                          = InlineCTE(alwaysInline = true)(query)
    def dated(e: Expression): Boolean = e.exists(_.isInstanceOf[CurrentDate])
    def above(node: LogicalPlan, terms: Seq[Expression]): (Window, Seq[Expression]) = node match {
      case a: SubqueryAlias => above(a.child, terms)
      case p: Project if !p.expressions.exists(dated) && !p.expressions.exists(SubqueryExpression.hasSubquery) =>
        above(p.child, terms)
      case f: Filter if !SubqueryExpression.hasSubquery(f.condition) =>
        above(f.child, terms ++ splitConjunctivePredicates(f.condition).filter(dated))
      case w: Window if !w.expressions.exists(dated) => w -> terms
      case n                                         => throw new IllegalArgumentException(n.nodeName)
    }
    val (window, after) = above(root, Nil)
    require(window.partitionSpec.nonEmpty && after.forall(_.references.subsetOf(window.child.outputSet)))
    // An exposed subset suffices. If the remaining key distinguishes several
    // partitions, the write replaces all of them together.
    require(window.partitionSpec.forall(_.isInstanceOf[Attribute]))
    val keys = window.partitionSpec
      .collect {
        case k: Attribute if CdfNetChangeGrouping.lossless(k.dataType) => k
      }
      .flatMap { k =>
        root.output
          .find(a => WindowActiveKeys.toWindow(window, root, a.exprId).contains(k.exprId))
          .map(out => Alias(k, out.name)())
      }
    require(keys.nonEmpty)
    val lower   = CalendarProjection.plan(spark, Project(keys, window.child), sources, now).get
    val current = lower.frozen.asInstanceOf[Project]
    // A row entering or leaving the window input is covered by lower. For
    // retained rows, test each date-sensitive conjunct on the new input.
    val upper = after.map { condition =>
      val probe = current.copy(child = Filter(condition, current.child))
      CalendarProjection.plan(spark, probe, sources, now).get
    }
    val pinned = root.transformDown {
      case f: Filter if dated(f.condition) => f.copy(condition = lower.freeze(f.condition))
    }
    Ranked(pinned, keys.map(_.name), lower, upper)
  }.toOption

  private final case class Ranked(
      frozen: LogicalPlan,
      names: Seq[String],
      lower: CalendarProjection.Projection,
      upper: Seq[CalendarProjection.Projection]
  ) extends Plan {
    val reason                                         = "calendar_window_partitions"
    val refreshType                                    = RefreshTypeCode.WindowPartition
    val refreshTypeName                                = "WINDOW_PARTITION"
    override def unchanged(previous: Instant): Boolean = lower.unchanged(previous)

    def changes(input: Inputs): Option[Update] = {
      val probes  = if (unchanged(input.previous)) Seq(lower) else lower +: upper
      val changes = probes.map(_.signedChanges(input))
      if (changes.exists(_.isEmpty)) return None
      // An update can replace a winner without changing the multiplicity
      // of its key. Keep both images until after extracting the key set.
      val affected = changes.flatten.reduce(_ union _).drop(DistinctPresence.SignColumn).distinct()
      val current  = input.pinned.bind(input.spark, frozen, (_, _) => (), pinSmallInputs = true)
      def scoped(keys: org.apache.spark.sql.DataFrame) =
        WindowActiveKeys.scopedPlan(current, keys.queryExecution.analyzed, names)
      scoped(affected).map { _ =>
        Update(
          reason,
          () =>
            input.replaceKeys(affected, _ => StreamingDatasetAccess.ofRows(input.spark, current)) { staged =>
              StreamingDatasetAccess.ofRows(input.spark, scoped(staged).get)
            }
        )
      }
    }
  }
}
