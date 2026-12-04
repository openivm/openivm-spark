package org.openivm.spark.optimizer

import org.apache.hadoop.fs.Path
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, MaxBy}
import org.apache.spark.sql.catalyst.plans.{LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.JOIN
import org.apache.spark.sql.delta.files.{TahoeFileIndex, TahoeLogFileIndex}
import org.apache.spark.sql.delta.stats.PreparedDeltaFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.openivm.spark.common.FeatureGate

import scala.util.control.NonFatal

private[spark] object SharedMaxByAggregateRule extends Logging {
  val StoredWinnersEnabledKey  = "spark.openivm.refresh.maxByStoredWinners.enabled"
  val KeyedRecomputeEnabledKey = "spark.openivm.refresh.maxByKeyedRecompute.enabled"
  val EnabledKey               = "spark.openivm.refresh.sharedMaxByAggregate.enabled"
  val StageCurrentSnapshotKey  = "spark.openivm.refresh.sharedMaxByAggregateStageCurrent.enabled"
  private val RefreshProperty  = "openivm.refresh.sharedMaxByAggregate"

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
    var fused = false
    duringRefresh(spark, _ => fused = true) {
      val query = spark.sql(sql).queryExecution
      if (stableQuery(query.analyzed)) query.optimizedPlan
    }
    fused
  }

  def keyedRecompute(
      spark: SparkSession,
      sql: String,
      source: DataFrame,
      delta: DataFrame,
      report: String => Unit = _ => (),
      saved: => Option[DataFrame] = None,
      onStoredWinners: Boolean => Unit = _ => (),
      allowKeyedRecompute: Boolean = true
  ): Option[(DataFrame, DataFrame)] = try {
    new SharedMaxByAggregateRule(spark).keyedRecompute(
      spark.sql(sql),
      source,
      delta,
      saved,
      onStoredWinners,
      allowKeyedRecompute
    ) match {
      case scala.util.Right(plan) =>
        report("applied")
        Some(plan)
      case scala.util.Left(reason) =>
        report(reason)
        None
    }
  } catch {
    case NonFatal(error) =>
      logDebug("Retaining current-result diff for an unsupported keyed MAX_BY plan", error)
      report("analysis_error")
      None
  }

  private def stableQuery(plan: LogicalPlan): Boolean = {
    val clockFunctions = Set("current_date", "current_timestamp", "localtimestamp", "now")
    !plan.exists(
      _.expressions.exists(e =>
        !e.deterministic || SubqueryExpression.hasSubquery(e) || e.exists(x => clockFunctions(x.prettyName))
      )
    )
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
private[spark] class SharedMaxByAggregateRule(spark: SparkSession)
    extends Rule[LogicalPlan]
    with PredicateHelper
    with Logging {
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

  private def deltaSnapshot(plan: LogicalPlan): Option[(Path, String, Long)] = {
    val index: Option[TahoeFileIndex] = plan match {
      case leaf: LogicalRelation =>
        leaf.relation match {
          case relation: HadoopFsRelation =>
            relation.location match {
              case read: TahoeLogFileIndex      => Some(read)
              case read: PreparedDeltaFileIndex => Some(read)
              case _                            => None
            }
          case _ => None
        }
      case _ => None
    }
    index.map(read => (read.deltaLog.dataPath, read.metadata.id, read.version))
  }

  private def sameDeltaSnapshot(left: LogicalPlan, right: LogicalPlan): Boolean =
    deltaSnapshot(left).exists(read => deltaSnapshot(right).contains(read))

  private def partitionRebinding(
      base: Winner,
      right: Winner,
      allowPrunedScans: Boolean = false
  ): Either[String, AttributeMap[Attribute]] = {
    val leftScan  = base.input.scan
    val rightScan = right.input.scan
    if (
      !(leftScan.sameResult(rightScan) || (allowPrunedScans && sameDeltaSnapshot(leftScan, rightScan))) ||
      leftScan.output.map(a => (a.name, a.dataType)) != rightScan.output.map(a => (a.name, a.dataType))
    ) scala.util.Left("winner_source")
    else {
      val replacements = AttributeMap(rightScan.output.zip(leftScan.output))
      val baseKey      = base.input.expand(base.group)
      val rightKey     = rebindKey(right.input.expand(right.group), replacements)
      Either.cond(baseKey.semanticEquals(rightKey), replacements, "winner_key")
    }
  }

  private def filteredWinner(base: Winner, right: Winner): Option[Alias] =
    partitionRebinding(base, right).toOption.flatMap { replacements =>
      def onBase(expression: Expression): Expression = rebindKey(right.input.expand(expression), replacements)
      val baseKey                                    = base.input.expand(base.group)
      val filters                                    = right.input.filters.map(rebindKey(_, replacements))
      def inBase(predicate: Expression): Boolean     = base.input.filters.exists(_.semanticEquals(predicate))
      if (!base.input.filters.forall(p => filters.exists(_.semanticEquals(p)))) None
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

  private def keyedRecompute(
      query: DataFrame,
      source: DataFrame,
      delta: DataFrame,
      saved: => Option[DataFrame],
      onStoredWinners: Boolean => Unit,
      allowKeyedRecompute: Boolean
  ): Either[String, (DataFrame, DataFrame)] = {
    if (!SharedMaxByAggregateRule.stableQuery(query.queryExecution.analyzed)) return scala.util.Left("unstable_query")

    query.queryExecution.optimizedPlan match {
      case project: Project =>
        for {
          pair <- chain(project.child).toRight("winner_shape")
          (base, others) = pair
          leaf           = base.input.scan
          _ <- Either.cond(others.nonEmpty, (), "winner_shape")
          // Each branch retains its original scan and filters, including Delta file pruning.
          _ <- others.foldLeft[Either[String, Unit]](scala.util.Right(())) { (lineage, right) =>
            lineage.flatMap(_ => partitionRebinding(base, right, allowPrunedScans = true).map(_ => ()))
          }
          sourcePlan = source.queryExecution.optimizedPlan
          _ <- Either.cond(leaf.sameResult(sourcePlan) || sameDeltaSnapshot(leaf, sourcePlan), (), "source_relation")
          exposedKey <- project.projectList.find(valueOf(_).semanticEquals(base.key.toAttribute)).toRight("output_key")
          key = base.input.expand(base.group)
          _ <- Either.cond(key.references.subsetOf(leaf.outputSet), (), "key_lineage")
          deltaPlan = delta.queryExecution.analyzed
          deltaColumns <- keyColumns(leaf.output, deltaPlan.output).toRight("delta_schema")
          affected = Distinct(Project(Seq(Alias(rebindKey(key, deltaColumns), exposedKey.name)()), deltaPlan))
          branches = base +: others
          scans    = branches.map(_.input.scan).toSet
          result <- {
            def restrict(keys: LogicalPlan): LogicalPlan = project.transformUp {
              case scan: LeafNode if scans(scan) =>
                val columns = AttributeMap(leaf.output.zip(scan.output))
                Join(
                  scan,
                  keys,
                  LeftSemi,
                  Some(EqualNullSafe(rebindKey(key, columns), keys.output.head)),
                  JoinHint.NONE
                )
            }
            val append =
              try {
                saved.flatMap(
                  storedRecompute(project, branches, exposedKey.toAttribute, deltaPlan, affected, _, restrict)
                )
              } catch {
                case NonFatal(error) =>
                  logDebug("Retaining existing MAX_BY repair after stored-winner proof failed", error)
                  None
              }
            append match {
              case Some((keys, current, repaired)) =>
                onStoredWinners(repaired)
                scala.util.Right(keys -> current)
              case None if allowKeyedRecompute =>
                scala.util.Right(
                  StreamingDatasetAccess.ofRows(spark, affected) -> StreamingDatasetAccess.ofRows(
                    spark,
                    restrict(affected)
                  )
                )
              case None => scala.util.Left("stored_winners_unavailable")
            }
          }
        } yield result
      case _ => scala.util.Left("output_projection")
    }
  }

  private def preservesScanFilters(input: Input): Boolean = input.scan match {
    case leaf: LogicalRelation =>
      leaf.relation match {
        case relation: HadoopFsRelation =>
          relation.location match {
            case read: TahoeLogFileIndex =>
              read.partitionFilters.forall(p => input.filters.exists(_.semanticEquals(p)))
            case read: PreparedDeltaFileIndex =>
              read.preparedScan.partitionFilters.forall(p => input.filters.exists(_.semanticEquals(p)))
            case _ => true
          }
        case _ => true
      }
    case _ => true
  }

  private def storedRecompute(
      project: Project,
      branches: Seq[Winner],
      exposedKey: Attribute,
      delta: LogicalPlan,
      affected: LogicalPlan,
      saved: DataFrame,
      restrict: LogicalPlan => LogicalPlan
  ): Option[(DataFrame, DataFrame, Boolean)] = {
    val outputs = AttributeSet(branches.head.key.toAttribute +: branches.map(_.result.toAttribute))
    if (!project.references.subsetOf(outputs)) return None

    val base = branches.head
    val definitions = branches.zipWithIndex.map { case (branch, i) =>
      val winner  = branch.result.toAttribute
      val maxBy   = branch.value.aggregateFunction.asInstanceOf[MaxBy]
      val outputs = project.projectList.filter(_.references.contains(winner))
      if (outputs.isEmpty || outputs.exists(p => !p.references.subsetOf(AttributeSet(winner)))) return None
      val payload = branch.input.expand(maxBy.left) match {
        case struct: CreateNamedStruct => struct.valExprs
        case _                         => return None
      }
      val visible = outputs.flatMap { output =>
        valueOf(output) match {
          case field: GetStructField if field.child.semanticEquals(winner) =>
            Some(payload(field.ordinal) -> output.toAttribute)
          case _ => None
        }
      }
      val sourceRank = branch.input.expand(maxBy.right)
      val rank = sourceRank.transformDown {
        case expr if visible.exists(_._1.semanticEquals(expr)) =>
          visible.find(_._1.semanticEquals(expr)).get._2
      }
      if (visible.isEmpty || rank.references.isEmpty || !rank.references.subsetOf(project.outputSet)) return None
      val scan = branch.input.scan
      if (!preservesScanFilters(branch.input)) return None
      val columns     = keyColumns(scan.output, delta.output).getOrElse(return None)
      val incomingKey = rebindKey(branch.input.expand(branch.group), columns)
      val incomingFilters = branch.input.filters.map(rebindKey(_, columns)) ++
        branch.value.filter.map(p => rebindKey(branch.input.expand(p), columns)) ++
        (if (i == 0) Nil else Seq(IsNotNull(incomingKey)))
      val aggregate = branch.value.copy(
        aggregateFunction = rebindKey(branch.input.expand(maxBy), columns).asInstanceOf[MaxBy],
        filter = incomingFilters.reduceLeftOption(And)
      )
      val incomingWinner = branch.result.withNewChildren(Seq(aggregate)).asInstanceOf[Alias]
      val present        = Alias(IsNotNull(winner), s"__openivm_incoming_max_by_$i")()
      val definition = StoredMaxByAppend.Winner(
        rank,
        outputs.map(_.toAttribute),
        visible.map(_._2),
        incomingKey,
        rebindKey(sourceRank, columns),
        incomingFilters,
        present.toAttribute
      )
      (incomingWinner, present, definition)
    }
    // Group every changed key. An append can supply an optional winner without a base candidate.
    val group    = definitions.head._3.incomingKey
    val key      = Alias(group, base.key.name)(exprId = base.key.exprId, qualifier = base.key.qualifier)
    val grouped  = Aggregate(Seq(group), key +: definitions.map(_._1), delta)
    val incoming = project.copy(projectList = project.projectList ++ definitions.map(_._2), child = grouped)
    StoredMaxByAppend.repair(
      spark,
      StreamingDatasetAccess.ofRows(spark, incoming),
      project.output,
      exposedKey,
      saved,
      affected,
      delta,
      definitions.map(_._3),
      restrict
    )
  }

  private def rebindKey(key: Expression, attributes: AttributeMap[Attribute]): Expression =
    key.transform { case attribute: Attribute => attributes.getOrElse(attribute, attribute) }

  private def keyColumns(source: Seq[Attribute], destination: Seq[Attribute]): Option[AttributeMap[Attribute]] = {
    val resolver = spark.sessionState.conf.resolver
    val pairs = source.map { column =>
      destination.filter(a => resolver(column.name, a.name) && column.dataType == a.dataType) match {
        case Seq(found) => Some(column -> found)
        case _          => None
      }
    }
    if (pairs.forall(_.isDefined)) Some(AttributeMap(pairs.flatten)) else None
  }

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
