package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  EventTimeWatermark,
  Filter,
  Project,
  SubqueryAlias,
  Union
}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.{lit, pmod, spark_partition_id}
import org.apache.spark.sql.execution.exchange.{REPARTITION_BY_NUM, ShuffleExchangeExec}
import scala.util.control.NonFatal
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Final, MaxBy, PartialMerge}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.{ColumnarRule, ProjectExec, SortExec, SparkPlan}
import org.apache.spark.sql.execution.aggregate.SortAggregateExec
import org.apache.spark.sql.types.{DataType, StructType}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.commands.CdfNetChangeGrouping

/** A watermark emits one max_by buffer per closed group in append mode.
 * Keep Spark's grouping, shuffle and checkpoint writer. The final sort and
 * merge see only one value per key. No parent may rely on the sort order.
 */
private[spark] final class StreamWinnerOutput(session: SparkSession) extends ColumnarRule {
  override def preColumnarTransitions: Rule[SparkPlan] = new Rule[SparkPlan] {
    override def apply(plan: SparkPlan): SparkPlan = plan match {
      case e: ShuffleExchangeExec if e.shuffleOrigin == REPARTITION_BY_NUM =>
        e.mapChildren(rewrite)
      case _ => rewrite(plan)
    }
    private def rewrite(plan: SparkPlan): SparkPlan = plan match {
      case p @ ProjectExec(fields, a: SortAggregateExec)
          if a.isStreaming && fields.forall(_.deterministic) && FeatureGate.enabled(session) =>
        finalizeWinner(a).map(out => p.copy(child = out)).getOrElse(p)
      case _ => plan
    }
  }

  private def exact(dataType: DataType): Boolean = dataType match {
    case t: StructType => t.fields.forall(f => exact(f.dataType))
    case _             => CdfNetChangeGrouping.lossless(dataType)
  }

  // At version zero the restore has no previous buffer to join to
  // the single partial winner per key. Keep the restore and state writer,
  // but do not sort and merge that same buffer a second time.
  private def initialWinner(store: SparkPlan, keys: Seq[Attribute]): SparkPlan = {
    def sameMerge(a: SortAggregateExec): Boolean =
      a.isStreaming && a.groupingExpressions == keys && a.initialInputBufferOffset == keys.size &&
        a.output == store.output && a.resultExpressions == a.output && a.aggregateExpressions.size == 1 &&
        a.aggregateExpressions.forall { e =>
          e.mode == PartialMerge && !e.isDistinct && e.filter.isEmpty && (e.aggregateFunction match {
            case m: MaxBy => !m.right.nullable
            case _        => false
          })
        }
    store.mapChildren {
      case merge: SortAggregateExec if sameMerge(merge) =>
        val prior = for {
          s <- Option(merge.child).collect { case sort: SortExec if !sort.global => sort }
          restore = s.child
          input <- StreamingPlanCompatibility.initialRestore(restore, keys)
          first <- Option(input).collect { case a: SortAggregateExec if sameMerge(a) => a }
          if restore.output == merge.output && first.output == restore.output
        } yield restore
        prior.getOrElse(merge)
      case other => other
    }
  }

  private def finalizeWinner(a: SortAggregateExec): Option[ProjectExec] = for {
    sort <- Option(a.child).collect { case s: SortExec if !s.global => s }
    store = sort.child
    keys <- StreamingPlanCompatibility.appendStateKeys(store)
    if keys.nonEmpty && keys == a.groupingExpressions && keys.forall(k => exact(k.dataType))
    if a.initialInputBufferOffset == keys.size && store.output.take(keys.size) == keys
    if a.aggregateExpressions.size == 1 && a.aggregateAttributes.size == 1 && a.resultExpressions.size == 1
    agg = a.aggregateExpressions.head
    if agg.mode == Final && !agg.isDistinct && agg.filter.isEmpty
    m <- Option(agg.aggregateFunction).collect { case fn: MaxBy if !fn.right.nullable => fn }
    buffer = store.output.drop(keys.size)
    if buffer.map(_.dataType) == m.aggBufferAttributes.map(_.dataType)
    value <- m.evaluateExpression match {
      case v: Attribute => buffer.lift(m.aggBufferAttributes.indexOf(v))
      case _            => None
    }
    output <- a.resultExpressions.head match {
      case alias @ Alias(attr: Attribute, _) if attr == a.aggregateAttributes.head =>
        Some(
          Alias(value, alias.name)(
            exprId = alias.exprId,
            qualifier = alias.qualifier,
            explicitMetadata = alias.explicitMetadata
          )
        )
      case _ => None
    }
    result = ProjectExec(Seq(output), initialWinner(store, keys))
    if result.schema == a.schema
  } yield result
}

// Adjust only the final Delta write. Coalescing across the state stores
// serializes their work. Repartitioning after the aggregate lets all the
// existing state partitions run independently, including on a restart.
private[streaming] object StreamWinnerOutput {
  def forSink(
      frame: DataFrame,
      runtime: StreamingRuntimeOptions,
      sources: Seq[String],
      partitionColumns: Seq[String]
  ): DataFrame = try {
    val spark = frame.sparkSession
    val conf  = spark.sessionState.conf
    if (
      !spark.sparkContext.isLocal || runtime.outputMode != "append" || runtime.trigger != "availablenow" ||
      partitionColumns.isEmpty || sources.isEmpty || conf.numShufflePartitions <= 1 ||
      conf.filesOpenCostInBytes <= 0L || !FeatureGate.enabled(spark)
    )
      return frame

    val plan   = InlineCTE(alwaysInline = true)(frame.queryExecution.analyzed)
    val leaves = plan.collectLeaves()
    val eligible = leaves.size == sources.size && leaves.forall(_.isStreaming) &&
      plan.exists(_.isInstanceOf[EventTimeWatermark]) && !plan.exists {
        case _: Aggregate | _: EventTimeWatermark | _: Project | _: Filter | _: Union | _: SubqueryAlias => false
        case n => n.children.nonEmpty
      }
    if (!eligible) return frame
    plan.collect { case a: Aggregate => a } match {
      case Seq(group)
          if group.groupingExpressions.nonEmpty && group.aggregateExpressions.exists(_.exists(_.isInstanceOf[MaxBy])) =>
        // Use the entire input's existing Delta statistics as an estimate.
        // Never reconstruct missing sizes or count streaming input rows.
        val sizes = sources.flatMap { p =>
          val log = DeltaLog.forTable(spark, new Path(p))
          log.unsafeVolatileSnapshot.checksumOpt.map(_.tableSizeBytes).filter(_ >= 0L)
        }
        if (sizes.size != sources.size) return frame
        val bytes   = sizes.iterator.map(s => BigInt(s)).sum
        val cost    = conf.filesOpenCostInBytes
        val split   = conf.filesMaxPartitionBytes
        val writers = ((bytes + cost - 1) / cost).max(1).min(conf.numShufflePartitions).toInt
        if (split <= 0L) return frame
        val shards = ((bytes + split - 1) / split).max(1)
        if (writers == 1 && shards == 1) frame.repartition(1)
        else if (shards >= writers) frame
        else {
          // A round-robin exchange can create a file per writer per directory.
          // Keep each directory together for small inputs. For larger sources,
          // let several writers share one hot directory without changing the state layout.
          val keys         = partitionColumns.map(c => frame.col("`" + c.replace("`", "``") + "`"))
          val distribution = if (shards == 1) keys else keys :+ pmod(spark_partition_id(), lit(shards.toInt))
          frame.repartition(writers, distribution: _*)
        }
      case _ => frame
    }
  } catch { case NonFatal(_) => frame }
}
