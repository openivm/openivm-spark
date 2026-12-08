package org.openivm.spark.optimizer

import java.util.Locale

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  AttributeMap,
  Expression,
  NamedExpression,
  SubqueryExpression
}
import org.apache.spark.sql.catalyst.plans.{Inner, JoinType, LeftOuter, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.{Join, JoinHint, LogicalPlan, Project, Union}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.JOIN
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.openivm.spark.common.FeatureGate

/** Join delta rows to an unchanged outer-join tree before its outer joins.
  *
  * Native refresh SQL can join a delta to `X LEFT JOIN Y` (or `Y RIGHT JOIN X`)
  * when every unchanged input sits on the preserved side. Spark then evaluates
  * the full-table outer joins before the delta filters them. When the inner
  * join condition reads only the delta and `X`, and the outer join condition
  * reads only `X` and `Y`,
  * {{{
  *   delta JOIN (X LEFT JOIN Y ON c2) ON c1  ==  (delta JOIN X ON c1) LEFT JOIN Y ON c2
  * }}}
  * holds for bags: the outer join keeps every `X` row with the same `Y` matches
  * or NULL extension, and the inner join filters `X` rows without reading `Y`.
  *
  * The rewrite applies only when the delta side carries native multiplicity,
  * the outer-join tree carries none, and Spark does not estimate the delta side
  * larger than `X`. A change-feed scan has no size estimate (Spark assumes the
  * default, larger than any table), so a delta read from one always qualifies.
  * Hinted joins, non-deterministic expressions and subqueries keep their
  * original plan.
  *
  * A delta read only from change feeds is smaller than any side that also scans
  * a full table, so it also moves below outer joins whose tree carries another
  * delta (the term for one changed source joined to the reconstructed state of
  * another), and into each branch of a UNION ALL it is inner-joined to:
  * {{{
  *   delta JOIN (A UNION ALL B) ON c  ==  (delta JOIN A ON c) UNION ALL (delta JOIN B ON c)
  * }}}
  */
final class DeltaFirstOuterJoinRule(session: SparkSession) extends Rule[LogicalPlan] {
  private val Multiplicity = "openivm_multiplicity"

  private def isMultiplicity(a: Attribute): Boolean =
    a.name.toLowerCase(Locale.ROOT).endsWith(Multiplicity)

  private def carriesDelta(plan: LogicalPlan): Boolean =
    plan.exists(_.output.exists(isMultiplicity))

  /** Every input of `plan` is a change-feed scan. */
  private def changeFeedOnly(plan: LogicalPlan): Boolean = {
    val leaves = plan.collectLeaves()
    leaves.nonEmpty && leaves.forall {
      case r: LogicalRelation => r.relation.getClass.getSimpleName == "DeltaCDFRelation"
      case _                  => false
    }
  }

  /** `delta` may move below joins of `other` that carry a delta themselves. */
  private def smallerDelta(delta: LogicalPlan, other: LogicalPlan): Boolean =
    carriesDelta(delta) && (!carriesDelta(other) || (changeFeedOnly(delta) && !changeFeedOnly(other)))

  /** False when some input of `plan` has no size estimate and Spark assumed the default. */
  private def sizeKnown(plan: LogicalPlan): Boolean =
    plan.collectLeaves().forall(_.stats.sizeInBytes < conf.defaultSizeInBytes)

  private def safe(e: Expression): Boolean =
    e.deterministic && !e.exists(_.isInstanceOf[SubqueryExpression])

  private case class OuterTree(projectList: Seq[NamedExpression], join: Join) {
    def preserved: LogicalPlan = if (join.joinType == LeftOuter) join.left else join.right
    def nullable: LogicalPlan  = if (join.joinType == LeftOuter) join.right else join.left
  }

  private def outerTree(plan: LogicalPlan): Option[OuterTree] = plan match {
    case p @ Project(list, j: Join) if list.forall(safe) => outerJoin(j).map(_ => OuterTree(p.projectList, j))
    case j: Join                                         => outerJoin(j).map(_ => OuterTree(j.output, j))
    case _                                               => None
  }

  private def outerJoin(j: Join): Option[Join] = j match {
    case Join(_, _, LeftOuter | RightOuter, Some(c), JoinHint.NONE) if safe(c) => Some(j)
    case _                                                                     => None
  }

  private def reassociate(join: Join, delta: LogicalPlan, other: LogicalPlan, deltaLeft: Boolean): Option[LogicalPlan] =
    for {
      tree <- outerTree(other)
      if smallerDelta(delta, tree.join)
      aliases = tree.projectList.collect { case a: Alias => a.toAttribute.exprId -> a.child }.toMap
      condition = join.condition.get.transform {
        case a: Attribute if aliases.contains(a.exprId) => aliases(a.exprId)
      }
      x = tree.preserved
      if condition.references.subsetOf(delta.outputSet ++ x.outputSet)
      if !sizeKnown(delta) || delta.stats.sizeInBytes <= x.stats.sizeInBytes
    } yield {
      logInfo(s"[openivm] DeltaFirstOuterJoinRule: delta joined before the unchanged ${tree.join.joinType} join")
      val inner =
        if (deltaLeft) Join(delta, x, Inner, Some(condition), JoinHint.NONE)
        else Join(x, delta, Inner, Some(condition), JoinHint.NONE)
      val outer: JoinType = tree.join.joinType
      val joined =
        if (outer == LeftOuter) Join(inner, tree.nullable, LeftOuter, tree.join.condition, JoinHint.NONE)
        else Join(tree.nullable, inner, RightOuter, tree.join.condition, JoinHint.NONE)
      val deltaOutput = delta.output
      Project(
        if (deltaLeft) deltaOutput ++ tree.projectList else tree.projectList ++ deltaOutput,
        joined
      )
    }

  private def throughUnion(
      join: Join,
      delta: LogicalPlan,
      other: LogicalPlan,
      deltaLeft: Boolean
  ): Option[LogicalPlan] =
    other match {
      case u: Union if !u.byName && !u.allowMissingCol && changeFeedOnly(delta) && smallerDelta(delta, u) =>
        val branches = u.children.map { child =>
          val toChild   = AttributeMap(u.output.zip(child.output))
          val condition = join.condition.get.transform { case a: Attribute if toChild.contains(a) => toChild(a) }
          if (deltaLeft) Join(delta, child, Inner, Some(condition), JoinHint.NONE)
          else Join(child, delta, Inner, Some(condition), JoinHint.NONE)
        }
        logInfo(s"[openivm] DeltaFirstOuterJoinRule: delta joined into ${branches.size} UNION ALL branches")
        Some(u.withNewChildren(branches))
      case _ => None
    }

  override def apply(plan: LogicalPlan): LogicalPlan =
    if (!FeatureGate.enabled(session) || !plan.containsPattern(JOIN) || plan.isStreaming) plan
    else
      plan.transformUpWithPruning(_.containsPattern(JOIN)) {
        case j @ Join(left, right, Inner, Some(condition), JoinHint.NONE) if j.resolved && safe(condition) =>
          reassociate(j, left, right, deltaLeft = true)
            .orElse(reassociate(j, right, left, deltaLeft = false))
            .orElse(throughUnion(j, left, right, deltaLeft = true))
            .orElse(throughUnion(j, right, left, deltaLeft = false))
            .getOrElse(j)
      }
}
