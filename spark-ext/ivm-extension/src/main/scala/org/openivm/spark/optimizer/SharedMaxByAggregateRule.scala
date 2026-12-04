package org.openivm.spark.optimizer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, MaxBy}
import org.apache.spark.sql.catalyst.plans.LeftOuter
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.JOIN
import org.openivm.spark.common.FeatureGate

private[spark] object SharedMaxByAggregateRule {
  val EnabledKey              = "spark.openivm.refresh.sharedMaxByAggregate.enabled"
  val StageCurrentSnapshotKey = "spark.openivm.refresh.sharedMaxByAggregateStageCurrent.enabled"
  private val RefreshProperty = "openivm.refresh.sharedMaxByAggregate"

  def duringRefresh[A](spark: SparkSession, onFused: Int => Unit = _ => ())(run: => A): A = {
    val context = spark.sparkContext
    if (!context.getConf.getBoolean(EnabledKey, false)) run
    else {
      val previous = context.getLocalProperty(RefreshProperty)
      context.setLocalProperty(RefreshProperty, "0")
      try {
        val result = run
        count(spark).filter(_ > 0).foreach(onFused)
        result
      } finally context.setLocalProperty(RefreshProperty, previous)
    }
  }

  def stageCurrentEnabled(spark: SparkSession): Boolean = {
    val conf = spark.sparkContext.getConf
    conf.getBoolean(EnabledKey, false) && conf.getBoolean(StageCurrentSnapshotKey, false)
  }

  def canStageCurrent(spark: SparkSession, sql: String): Boolean = {
    val timeExpressions = Set("current_date", "current_timestamp", "localtimestamp", "now")
    var fused           = false
    duringRefresh(spark, _ => fused = true) {
      val query = spark.sql(sql).queryExecution
      val stable = !query.analyzed.exists(
        _.expressions.exists(e =>
          !e.deterministic || SubqueryExpression.hasSubquery(e) || e.exists(x => timeExpressions(x.prettyName))
        )
      )
      if (stable) query.optimizedPlan
    }
    fused
  }

  private def count(spark: SparkSession): Option[Int] =
    Option(spark.sparkContext.getLocalProperty(RefreshProperty)).map(_.toInt)

  private def active(spark: SparkSession): Boolean =
    spark.sparkContext.getLocalProperty(RefreshProperty) != null && FeatureGate.enabled(spark)

  private def recordFusion(spark: SparkSession): Unit =
    count(spark).foreach(n => spark.sparkContext.setLocalProperty(RefreshProperty, (n + 1).toString))
}

/** Merge keyed MAX_BY aggregates over the same source into one scan and grouping.
  * Each right input must be a subset of the base input, and only its aggregate
  * result may be observed. Its WHERE predicates become an aggregate FILTER.
  */
private[spark] class SharedMaxByAggregateRule(spark: SparkSession) extends Rule[LogicalPlan] with PredicateHelper {
  private case class Input(scan: LeafNode, columns: AttributeMap[Expression], filters: Seq[Expression]) {
    def expand(expression: Expression): Expression =
      expression.transform { case attribute: Attribute => columns.getOrElse(attribute, attribute) }
  }

  private case class Winner(
      plan: Aggregate,
      group: Attribute,
      key: NamedExpression,
      result: Alias,
      value: AggregateExpression,
      input: Input
  )

  private def safe(expression: Expression): Boolean =
    expression.deterministic && !SubqueryExpression.hasSubquery(expression)

  private def input(plan: LogicalPlan): Option[Input] = plan match {
    case leaf: LeafNode if !leaf.isStreaming =>
      Some(Input(leaf, AttributeMap(leaf.output.map(a => a -> a)), Nil))
    case Project(columns, child) if columns.forall(safe) =>
      input(child).map { source =>
        source.copy(columns = AttributeMap(columns.map {
          case a: Alias => a.toAttribute -> source.expand(a.child)
          case a        => a.toAttribute -> source.expand(a)
        }))
      }
    case Filter(condition, child) if safe(condition) =>
      input(child).map(source =>
        source.copy(filters = source.filters ++ splitConjunctivePredicates(source.expand(condition)))
      )
    case alias: SubqueryAlias => input(alias.child)
    case _                    => None
  }

  private def valueOf(output: NamedExpression): Expression = output match {
    case alias: Alias => alias.child
    case other        => other
  }

  private def winner(plan: LogicalPlan): Option[Winner] = plan match {
    case a: Aggregate =>
      (a.groupingExpressions, a.aggregateExpressions) match {
        case (Seq(group: Attribute), Seq(key, result: Alias)) if valueOf(key).semanticEquals(group) && safe(result) =>
          result.child match {
            case e: AggregateExpression
                if e.aggregateFunction.isInstanceOf[MaxBy] && e.mode == Complete &&
                  !e.isDistinct =>
              input(a.child).map(Winner(a, group, key, result, e, _))
            case _ => None
          }
        case _ => None
      }
    case _ => None
  }

  private def chain(plan: LogicalPlan): Option[(Winner, Seq[Winner])] = plan match {
    case Project(outputs, child) if outputs.forall(_.isInstanceOf[Attribute]) => chain(child)
    case Join(left, right, LeftOuter, Some(EqualTo(first: Attribute, second: Attribute)), hint)
        if hint == JoinHint.NONE =>
      for {
        pair <- chain(left)
        (base, others) = pair
        next <- winner(right)
        if (first.semanticEquals(base.key.toAttribute) && second.semanticEquals(next.key.toAttribute)) ||
          (second.semanticEquals(base.key.toAttribute) && first.semanticEquals(next.key.toAttribute))
      } yield base -> (others :+ next)
    case other => winner(other).map(_ -> Seq.empty)
  }

  private def filteredWinner(base: Winner, right: Winner): Option[Alias] = {
    val leftScan  = base.input.scan
    val rightScan = right.input.scan
    if (
      !leftScan.sameResult(rightScan) ||
      leftScan.output.map(a => (a.name, a.dataType)) != rightScan.output.map(a => (a.name, a.dataType))
    ) None
    else {
      val replacements = AttributeMap(rightScan.output.zip(leftScan.output))
      def rebind(expression: Expression): Expression =
        expression.transform { case a: Attribute => replacements.getOrElse(a, a) }
      def onBase(expression: Expression): Expression = rebind(right.input.expand(expression))
      val baseKey                                    = base.input.expand(base.group)
      val filters                                    = right.input.filters.map(rebind)
      def inBase(predicate: Expression): Boolean     = base.input.filters.exists(_.semanticEquals(predicate))
      if (
        !baseKey.semanticEquals(onBase(right.group)) ||
        !base.input.filters.forall(p => filters.exists(_.semanticEquals(p)))
      ) None
      else {
        // A NULL key still has a base group, but an ordinary equality join cannot match it.
        val keyPresent = IsNotNull(baseKey)
        val additional = filters.filterNot(p => inBase(p) || p.semanticEquals(keyPresent))
        val conditions = additional ++ right.value.filter.map(onBase) :+ keyPresent
        val filtered = right.value.copy(
          aggregateFunction = onBase(right.value.aggregateFunction).asInstanceOf[MaxBy],
          filter = Some(conditions.reduceLeft(And))
        )
        Some(right.result.withNewChildren(Seq(filtered)).asInstanceOf[Alias])
      }
    }
  }

  private def combine(project: Project): Option[Project] = for {
    pair <- chain(project.child)
    (base, others) = pair
    if others.nonEmpty
    rightOutputs = others.map(filteredWinner(base, _))
    if rightOutputs.forall(_.isDefined)
    group      = base.input.expand(base.group)
    key        = Alias(group, base.key.name)(exprId = base.key.exprId, qualifier = base.key.qualifier)
    baseOutput = base.result.withNewChildren(Seq(base.input.expand(base.value))).asInstanceOf[Alias]
    scan       = base.input.filters.reduceLeftOption(And).fold[LogicalPlan](base.input.scan)(Filter(_, base.input.scan))
    combined = base.plan.copy(
      groupingExpressions = Seq(group),
      aggregateExpressions = Seq(key, baseOutput) ++ rightOutputs.flatten,
      child = scan
    )
    if project.references.subsetOf(combined.outputSet)
  } yield project.copy(child = combined)

  override def apply(plan: LogicalPlan): LogicalPlan =
    if (!SharedMaxByAggregateRule.active(spark) || plan.isStreaming) plan
    else
      plan.transformDownWithPruning(_.containsPattern(JOIN)) {
        case project: Project if project.resolved =>
          combine(project).fold(project) { fused =>
            SharedMaxByAggregateRule.recordFusion(spark)
            fused
          }
      }
}
