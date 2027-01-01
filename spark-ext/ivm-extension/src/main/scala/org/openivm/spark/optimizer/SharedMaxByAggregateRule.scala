package org.openivm.spark.optimizer

import org.apache.hadoop.fs.Path
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, MaxBy}
import org.apache.spark.sql.catalyst.plans.{LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.delta.files.{TahoeFileIndex, TahoeLogFileIndex}
import org.apache.spark.sql.delta.stats.PreparedDeltaFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}

import scala.util.control.NonFatal

private[spark] object SharedMaxByAggregateRule extends Logging {
  val StoredWinnersEnabledKey  = "spark.openivm.refresh.maxByStoredWinners.enabled"
  val KeyedRecomputeEnabledKey = "spark.openivm.refresh.maxByKeyedRecompute.enabled"

  sealed trait WinnerWrite
  case object Unchanged                               extends WinnerWrite
  case object Append                                  extends WinnerWrite
  case object Merge                                   extends WinnerWrite
  final case class Replace(writers: Int, files: Long) extends WinnerWrite

  final case class CheckedWinners(rows: DataFrame, write: WinnerWrite, release: () => Unit)
  final case class WinnerCheck(replacement: Option[Replace], keep: CheckedWinners => Unit)

  def keyedRecompute(
      spark: SparkSession,
      sql: String,
      source: DataFrame,
      delta: DataFrame,
      report: String => Unit = _ => (),
      saved: => Option[DataFrame] = None,
      onStoredWinners: Boolean => Unit = _ => (),
      allowKeyedRecompute: Boolean = true,
      checkWinners: => Option[WinnerCheck] = None
  ): Option[(DataFrame, DataFrame)] = try {
    new SharedMaxByAggregateRule(spark).keyedRecompute(
      spark.sql(sql),
      source,
      delta,
      saved,
      onStoredWinners,
      allowKeyedRecompute,
      checkWinners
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

  /** Share the initial scan only when all optional winner branches read
    * the same candidate set as the driving aggregate, or a subset of it.
    */
  def initial(rows: DataFrame): DataFrame = {
    val spark = rows.sparkSession
    val plan  = rows.queryExecution.analyzed
    if (
      !org.apache.spark.sql.openivm.SparkSessionAccess.contextConf(spark).getBoolean(KeyedRecomputeEnabledKey, true) ||
      !plan.exists(_.expressions.exists(_.exists(_.isInstanceOf[MaxBy]))) || !stableQuery(plan)
    ) rows
    else
      try {
        new SharedMaxByAggregateRule(spark)
          .initial(rows.queryExecution.optimizedPlan)
          .map(StreamingDatasetAccess.ofRows(spark, _))
          .getOrElse(rows)
      } catch {
        case NonFatal(e) =>
          logDebug("Retaining independent aggregates on the initial load", e)
          rows
      }
  }

  private def stableQuery(plan: LogicalPlan): Boolean = {
    val clockFunctions = Set("current_date", "current_timestamp", "localtimestamp", "now")
    !plan.exists(
      _.expressions.exists(e =>
        !e.deterministic || SubqueryExpression.hasSubquery(e) || e.exists(x => clockFunctions(x.prettyName))
      )
    )
  }
}

/** Repair keyed MAX_BY aggregates joined on their group key from signed source keys,
  * or from stored winners when the batch only appends.
  */
private[spark] class SharedMaxByAggregateRule(spark: SparkSession) extends PredicateHelper with Logging {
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

  // The compiler can rename all outputs after each left join. Follow these
  // identities through the join predicates without rewriting keys or payloads.
  private def stripJoinRenames(plan: LogicalPlan): LogicalPlan = {
    val normalized = plan.transformUpWithNewOutput {
      case p @ Project(fields, _: Join)
          if fields.exists(_.isInstanceOf[Alias]) && fields.forall(f => valueOf(f).isInstanceOf[Attribute]) =>
        val projected = p.copy(projectList = fields.map(f => valueOf(f).asInstanceOf[Attribute]))
        projected -> p.output.zip(projected.output)
    }
    if (normalized.output == plan.output && normalized.resolved) normalized else plan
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

  private def initial(plan: LogicalPlan): Option[LogicalPlan] = plan match {
    case project: Project =>
      val (base, others) = chain(project.child).getOrElse(return None)
      if (others.isEmpty || !preservesScanFilters(base.input)) return None
      val scan   = base.input.scan
      val key    = base.input.expand(base.group)
      val source = base.input.filters.reduceLeftOption(And).map(Filter(_, scan)).getOrElse(scan)
      val group  = Alias(key, base.group.name)()
      val values = (base +: others).map { branch =>
        if (!preservesScanFilters(branch.input)) return None
        val columns = partitionRebinding(base, branch, allowPrunedScans = true).toOption.getOrElse(return None)
        def bound(e: Expression): Expression = rebindKey(branch.input.expand(e), columns)
        val filters                          = branch.input.filters.map(rebindKey(_, columns))
        if (!base.input.filters.forall(f => filters.exists(_.semanticEquals(f)))) return None
        val predicates = filters.filterNot(f => base.input.filters.exists(_.semanticEquals(f))) ++
          branch.value.filter.map(bound) ++
          (if (branch eq base) Nil else Seq(IsNotNull(group.toAttribute)))
        val agg = branch.value.copy(
          aggregateFunction = bound(branch.value.aggregateFunction).asInstanceOf[MaxBy],
          filter = predicates.reduceLeftOption(And)
        )
        branch.result.withNewChildren(Seq(agg)).asInstanceOf[Alias]
      }
      val left    = Alias(group.toAttribute, base.key.name)(exprId = base.key.exprId, qualifier = base.key.qualifier)
      val grouped = Aggregate(Seq(group.toAttribute), left +: values, Project(scan.output :+ group, source))
      Option(project.copy(child = grouped)).filter(p => p.references.subsetOf(grouped.outputSet) && p.resolved)
    case _ => None
  }

  private def keyedRecompute(
      query: DataFrame,
      source: DataFrame,
      delta: DataFrame,
      saved: => Option[DataFrame],
      onStoredWinners: Boolean => Unit,
      allowKeyedRecompute: Boolean,
      checkWinners: => Option[SharedMaxByAggregateRule.WinnerCheck]
  ): Either[String, (DataFrame, DataFrame)] = {
    val analyzed = query.queryExecution.analyzed
    if (!SharedMaxByAggregateRule.stableQuery(analyzed)) return scala.util.Left("unstable_query")
    // Every winner is a MAX_BY aggregate and no optimizer rule introduces one. Optimizing the
    // query lists the files of each Delta input, one Spark job per scan, to reach the same answer.
    if (!analyzed.exists(_.expressions.exists(_.exists(_.isInstanceOf[MaxBy])))) return scala.util.Left("winner_shape")

    stripJoinRenames(query.queryExecution.optimizedPlan) match {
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
                  storedRecompute(
                    project,
                    branches,
                    exposedKey.toAttribute,
                    deltaPlan,
                    affected,
                    _,
                    restrict,
                    checkWinners
                  )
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
      restrict: LogicalPlan => LogicalPlan,
      checkWinners: => Option[SharedMaxByAggregateRule.WinnerCheck]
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
    // If optional rows can predate their first base row, absence from the
    // stored result does not imply absence from every aggregate's history.
    val mandatory = definitions.head._3
    val verifyMissing = mandatory.incomingRank.nullable || base.value.filter.nonEmpty ||
      !definitions.tail.forall(d => mandatory.covers(d._3))
    StoredMaxByAppend.repair(
      spark,
      StreamingDatasetAccess.ofRows(spark, incoming),
      project.output,
      exposedKey,
      saved,
      affected,
      delta,
      definitions.map(_._3),
      verifyMissing,
      restrict,
      checkWinners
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
}
