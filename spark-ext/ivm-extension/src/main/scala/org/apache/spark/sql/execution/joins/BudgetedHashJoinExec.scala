package org.apache.spark.sql.execution.joins

import com.google.common.io.{ByteStreams, CountingOutputStream}

import org.apache.spark.SparkEnv
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.internal.config.{BROADCAST_COMPRESS, MAX_RESULT_SIZE}
import org.apache.spark.io.CompressionCodec
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, BindReferences, Expression, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildSide}
import org.apache.spark.sql.catalyst.plans.JoinType
import org.apache.spark.sql.execution.{BinaryExecNode, LeafExecNode, RDDScanExec, SparkPlan}
import org.apache.spark.sql.execution.exchange.EnsureRequirements
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.util.Utils
import org.openivm.spark.optimizer.BroadcastBoundedSides

/** Statistics only nominate a build side. Ship the measured Spark hash table or execute a shuffle join. */
case class BudgetedHashJoinExec(
    leftKeys: Seq[Expression],
    rightKeys: Seq[Expression],
    joinType: JoinType,
    buildSide: BuildSide,
    condition: Option[Expression],
    left: SparkPlan,
    right: SparkPlan,
    domainBudget: Option[Long] = None
) extends BinaryExecNode {
  private def shuffled                = SortMergeJoinExec(leftKeys, rightKeys, joinType, condition, left, right)
  override def output: Seq[Attribute] = shuffled.output
  override lazy val metrics: Map[String, SQLMetric] = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
    "dataSize"      -> SQLMetrics.createSizeMetric(sparkContext, "built relation bytes broadcast"),
    "fallback"      -> SQLMetrics.createMetric(sparkContext, "shuffle fallbacks")
  )

  override protected def doExecute(): RDD[InternalRow] = {
    val outputRows = longMetric("numOutputRows")
    executeJoin().mapPartitions(
      _.map { row =>
        outputRows += 1L
        row
      },
      preservesPartitioning = true
    )
  }

  private def executeJoin(): RDD[InternalRow] = {
    val budget = BroadcastBoundedSides.budget(session.sessionState.conf, domainBudget).min((8L << 30) - 1)
    val plan   = if (buildSide == BuildLeft) left else right
    val keys   = if (buildSide == BuildLeft) leftKeys else rightKeys
    // Keep nested joins and their shuffle dependencies if the parent falls back.
    lazy val buildRows = plan.execute()
    def fallback(): RDD[InternalRow] = {
      longMetric("fallback") += 1L
      val reused =
        RDDScanExec(plan.output, buildRows, "measured build side", plan.outputPartitioning, plan.outputOrdering)
      val join = if (buildSide == BuildLeft) shuffled.copy(left = reused) else shuffled.copy(right = reused)
      EnsureRequirements().apply(join).execute()
    }
    if (budget <= 0L) return fallback()

    // A compressed scan can expand far beyond its estimate in a single partition. Bound each task's reply before it
    // crosses the executor/driver boundary. One job reads every partition: a job for each costs more than the join
    // when the rows are spread over hundreds of nearly empty ones. The replies together stay within half the result
    // size the driver accepts.
    val attrs     = plan.output
    val maxResult = sparkContext.conf.get(MAX_RESULT_SIZE)
    val replies   = if (maxResult > 0L) (maxResult / 2 / budget).max(1L) else Long.MaxValue
    val tasks     = replies.min(sparkContext.defaultParallelism.max(1).toLong).toInt
    val batches = buildRows
      .coalesce(tasks)
      .mapPartitions { it =>
        val project = UnsafeProjection.create(attrs, attrs)
        val rows    = Array.newBuilder[UnsafeRow]
        var bytes   = 0L
        while (it.hasNext && bytes <= budget) {
          val row = project(it.next())
          bytes += math.max(16L, row.getSizeInBytes.toLong)
          if (bytes <= budget) rows += row.copy()
        }
        Iterator.single((bytes, if (bytes <= budget) rows.result() else Array.empty[UnsafeRow]))
      }
      .collect()
    val bytes = batches.map(_._1).sum
    if (bytes > budget) return fallback()
    val rows = Array.newBuilder[InternalRow]
    batches.foreach { case (_, batch) => rows ++= batch }
    val bound = BindReferences.bindReferences(HashJoin.rewriteKeyExpr(keys), attrs)
    val table = HashedRelationBroadcastMode(bound).transform(rows.result())
    // A table on text or composite keys reports whole memory pages, up to 64 MiB for a single row. The unused rest of
    // its last page isn't shipped, so it doesn't count.
    val size = table match {
      case paged: UnsafeHashedRelation => bytes.max(paged.estimatedSize - SparkEnv.get.memoryManager.pageSizeBytes)
      case other                       => other.estimatedSize
    }
    // TorrentBroadcast serializes the key and its row separately, even when they contain the same text.
    // Count its configured stream, including the codec trailer, before publishing any broadcast pieces.
    val shipped =
      if (size > budget) size
      else {
        val env   = SparkEnv.get
        val count = new CountingOutputStream(ByteStreams.nullOutputStream())
        val out =
          if (env.conf.get(BROADCAST_COMPRESS)) CompressionCodec.createCodec(env.conf).compressedOutputStream(count)
          else count
        val stream = env.serializer.newInstance().serializeStream(out)
        Utils.tryWithSafeFinally(stream.writeObject[HashedRelation](table))(stream.close())
        count.getCount
      }
    if (shipped > budget) {
      table.close()
      fallback()
    } else {
      val sent = sparkContext.broadcastInternal(table, serializedOnly = true)
      longMetric("dataSize") += shipped
      val held = BudgetedBroadcastInput(attrs, sent)
      val l    = if (buildSide == BuildLeft) held else left
      val r    = if (buildSide == BuildLeft) right else held
      BroadcastHashJoinExec(leftKeys, rightKeys, joinType, buildSide, condition, l, r).execute()
    }
  }

  override protected def withNewChildrenInternal(l: SparkPlan, r: SparkPlan): BudgetedHashJoinExec =
    copy(left = l, right = r)
}

private case class BudgetedBroadcastInput(output: Seq[Attribute], relation: Broadcast[HashedRelation])
    extends LeafExecNode {
  override protected[sql] def doExecuteBroadcast[T](): Broadcast[T] = relation.asInstanceOf[Broadcast[T]]
  override protected def doExecute(): RDD[InternalRow] = throw new UnsupportedOperationException("broadcast-only input")
}
