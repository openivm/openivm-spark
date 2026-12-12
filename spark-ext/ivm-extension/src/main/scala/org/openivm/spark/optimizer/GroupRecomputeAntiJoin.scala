package org.openivm.spark.optimizer

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  AttributeSet,
  EqualNullSafe,
  Expression,
  PythonUDF,
  ScalaUDF,
  NamedExpression,
  PredicateHelper,
  SubqueryExpression
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Max, Min}
import org.apache.spark.sql.catalyst.plans.{Inner, LeftAnti}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  Filter,
  Join,
  JoinHint,
  LeafNode,
  LogicalPlan,
  Project,
  SubqueryAlias
}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.commands.CdfNetChangeGrouping

private[spark] object GroupRecomputeAntiJoin extends PredicateHelper {
  def apply(rows: DataFrame): Option[DataFrame] = {
    if (
      !rows.queryExecution.analyzed.exists {
        case j @ Join(_, _, LeftAnti, _, JoinHint.NONE) => j.condition.exists(pairsFor(j, _).nonEmpty)
        case _                                          => false
      }
    ) return None
    val plan = rows.queryExecution.optimizedPlan
    val updated = plan.transformUp { case anti @ Join(_, _, LeftAnti, _, JoinHint.NONE) =>
      rewrite(anti).getOrElse(anti)
    }
    if (updated eq plan) None
    else {
      val result = StreamingDatasetAccess.ofRows(rows.sparkSession, updated)
      if (result.schema == rows.schema) Some(result) else None
    }
  }

  // Native decorrelation can join the same grouped keys into the anti join's
  // right side. Each left row proves its own key exists in that second copy.
  // Substitute that key directly into the inner membership test.
  private def rewrite(anti: Join): Option[Join] = for {
    condition <- anti.condition
    pairs     <- pairsFor(anti, condition)
    (leftKeys, rightKeys) = pairs.unzip
    (leftGroup, leftOutputs) <- forwarded(anti.left, leftKeys, allowGrouping = false)
    if stableExtrema(leftGroup)
    (right, rightOutputs) <- forwarded(anti.right, rightKeys, allowGrouping = true)
    if rightOutputs.map(_.exprId).distinct.size == rightOutputs.size
    joined <- right match {
      case j @ Join(_, _, Inner, Some(_), JoinHint.NONE) => Some(j)
      case _                                             => None
    }
    (shared, inventory) <- Seq(joined.left -> joined.right, joined.right -> joined.left)
      .find { case (side, _) => AttributeSet(rightOutputs).subsetOf(side.outputSet) }
    (rightGroup, sharedOutputs) <- forwarded(shared, rightOutputs, allowGrouping = true)
    if leftGroup.output.size == rightGroup.output.size &&
      leftOutputs.map(outputIndex(leftGroup, _)) == sharedOutputs.map(outputIndex(rightGroup, _)) &&
      rowLocal(inventory) && anti.left.outputSet.intersect(inventory.outputSet).isEmpty &&
      stableExtrema(rightGroup) && leftGroup.sameResult(rightGroup)
    inner <- joined.condition
    if safe(inner) && inner.references.subsetOf(AttributeSet(rightOutputs) ++ inventory.outputSet)
    replacements = rightOutputs.map(_.exprId).zip(leftKeys).toMap
    direct = inner.transform { case key: Attribute if replacements.contains(key.exprId) => replacements(key.exprId) }
  } yield anti.copy(right = inventory, condition = Some(direct))

  private def outputIndex(plan: LogicalPlan, a: Attribute): Int = plan.output.indexWhere(_.exprId == a.exprId)

  private def pairsFor(join: Join, condition: Expression): Option[Seq[(Attribute, Attribute)]] = {
    val conjuncts = splitConjunctivePredicates(condition)
    def valid(left: Attribute, right: Attribute): Boolean =
      join.left.outputSet.contains(left) && join.right.outputSet.contains(right) &&
        left.dataType == right.dataType && CdfNetChangeGrouping.lossless(left.dataType)
    val pairs = conjuncts.collect {
      case EqualNullSafe(left: Attribute, right: Attribute) if valid(left, right) => left -> right
      case EqualNullSafe(right: Attribute, left: Attribute) if valid(left, right) => left -> right
    }
    if (
      pairs.nonEmpty && pairs.size == conjuncts.size && pairs.map(_._1.exprId).distinct.size == pairs.size &&
      pairs.map(_._2.exprId).distinct.size == pairs.size
    ) Some(pairs)
    else None
  }

  private def forwarded(
      plan: LogicalPlan,
      fields: Seq[Attribute],
      allowGrouping: Boolean
  ): Option[(LogicalPlan, Seq[Attribute])] = {
    def follow(outputs: Seq[NamedExpression], child: LogicalPlan): Option[(LogicalPlan, Seq[Attribute])] = {
      val refs = fields.flatMap { field =>
        outputs.find(_.exprId == field.exprId).flatMap {
          case a: Attribute           => Some(a)
          case Alias(a: Attribute, _) => Some(a)
          case _                      => None
        }
      }
      if (refs.size == fields.size && AttributeSet(refs).subsetOf(child.outputSet))
        forwarded(child, refs, allowGrouping)
      else None
    }
    if (!AttributeSet(fields).subsetOf(plan.outputSet)) None
    else
      plan match {
        case a: SubqueryAlias                         => forwarded(a.child, fields, allowGrouping)
        case p: Project if p.projectList.forall(safe) => follow(p.projectList, p.child)
        case d: Distinct if allowGrouping             => forwarded(d.child, fields, allowGrouping)
        case a: Aggregate
            if allowGrouping && a.groupingExpressions.nonEmpty &&
              a.aggregateExpressions.forall { named =>
                val value = named match { case alias: Alias => alias.child; case other => other }
                value.foldable || a.groupingExpressions.exists(_.semanticEquals(value))
              } =>
          follow(a.aggregateExpressions, a.child)
        case other => Some(other -> fields)
      }
  }

  private def rowLocal(node: LogicalPlan): Boolean = node match {
    case _: Project | _: Filter | _: SubqueryAlias => node.expressions.forall(safe) && rowLocal(node.children.head)
    case leaf: LeafNode                            => !leaf.isStreaming && leaf.expressions.forall(safe)
    case _                                         => false
  }

  private def stableExtrema(plan: LogicalPlan): Boolean = {
    plan match {
      case a: Aggregate if a.groupingExpressions.nonEmpty =>
        a.groupingExpressions.forall(e => CdfNetChangeGrouping.lossless(e.dataType) && safe(e)) &&
        a.aggregateExpressions.forall {
          case Alias(AggregateExpression(extremum @ (_: Max | _: Min), Complete, false, None, _), _) =>
            CdfNetChangeGrouping.lossless(extremum.dataType) && extremum.children.forall(safe)
          case _ => false
        } && rowLocal(a.child)
      case _ => false
    }
  }

  private def safe(e: Expression): Boolean = e.deterministic && !e.exists {
    case _: SubqueryExpression | _: PythonUDF | _: ScalaUDF => true
    case _                                                  => false
  }
}
