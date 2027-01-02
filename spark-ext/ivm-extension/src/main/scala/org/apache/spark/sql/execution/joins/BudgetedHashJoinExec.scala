package org.apache.spark.sql.execution.joins

import java.util.concurrent.{ExecutionException, Future => JFuture}

import com.google.common.io.{ByteStreams, CountingOutputStream}

import org.apache.spark.SparkEnv
import org.apache.spark.broadcast.Broadcast
import org.apache.spark.internal.config.{BROADCAST_COMPRESS, MAX_RESULT_SIZE}
import org.apache.spark.io.CompressionCodec
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{Attribute, BindReferences, Expression, UnsafeProjection, UnsafeRow}
import org.apache.spark.sql.catalyst.optimizer.{BuildLeft, BuildRight, BuildSide}
import org.apache.spark.sql.catalyst.plans.{Inner, JoinType, LeftSemi}
import org.apache.spark.sql.catalyst.plans.physical.RoundRobinPartitioning
import org.apache.spark.sql.execution.{
  BinaryExecNode,
  CoalescedPartitionSpec,
  CollapseCodegenStages,
  ColumnarToRowExec,
  InputAdapter,
  LeafExecNode,
  LocalTableScanExec,
  ProjectExec,
  RDDScanExec,
  SparkPlan,
  SQLExecution,
  WholeStageCodegenExec
}
import org.apache.spark.sql.execution.adaptive.{AQEShuffleReadExec, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.exchange.{EnsureRequirements, REPARTITION_BY_NUM, ShuffleExchangeExec}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.util.{ThreadUtils, Utils}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.optimizer.BroadcastBoundedSides

/** Statistics only nominate a build side. Ship the measured Spark hash table, or that of the rows a few probe rows
  * match, or execute a shuffle join.
  */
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
    "numOutputRows"   -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
    "dataSize"        -> SQLMetrics.createSizeMetric(sparkContext, "built relation bytes broadcast"),
    "fallback"        -> SQLMetrics.createMetric(sparkContext, "shuffle fallbacks"),
    "probePartitions" -> SQLMetrics.createMetric(sparkContext, "row-balanced probe partitions")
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

  private def build     = if (buildSide == BuildLeft) left else right
  private def buildKeys = if (buildSide == BuildLeft) leftKeys else rightKeys

  @transient private lazy val budget =
    BroadcastBoundedSides.budget(session.sessionState.conf, domainBudget).min((8L << 30) - 1)
  // Keep nested joins and their shuffle dependencies if the parent falls back.
  @transient private lazy val buildRows = scan(build, build.execute(), "measured build side")

  /** Measured in the background, as Spark builds its own broadcasts. The joins of one query then measure their build
    * sides together, and not each after the join below it.
    */
  @transient private lazy val measuredBuild: JFuture[Option[Broadcast[HashedRelation]]] = {
    val limit = budget
    SQLExecution.withThreadLocalCaptured(session, BudgetedHashJoinExec.measuring) {
      // A staged domain already returned its rows to the driver during measurement.
      // Keep both the raw-byte guard and the final built/serialized table checks.
      val measured = build match {
        case local: LocalTableScanExec if local.rows.size <= 256 && local.rows.forall(_.isInstanceOf[UnsafeRow]) =>
          val bytes = local.rows.iterator.map(r => math.max(16L, r.asInstanceOf[UnsafeRow].getSizeInBytes.toLong)).sum
          if (bytes <= limit) Some(Measured(local.rows.toArray, bytes)) else None
        case _ => collect(buildRows, limit)
      }
      measured.flatMap(ship(_, buildKeys, build.output, limit))
    }
  }

  override protected def doPrepare(): Unit = if (budget > 0L) measuredBuild

  private def executeJoin(): RDD[InternalRow] = {
    val (probe, probeKeys, probeSide) =
      if (buildSide == BuildLeft) (right, rightKeys, BuildRight) else (left, leftKeys, BuildLeft)
    def joined(join: SparkPlan => SparkPlan => SparkPlan, buildInput: SparkPlan, probeInput: SparkPlan) =
      if (buildSide == BuildLeft) join(buildInput)(probeInput) else join(probeInput)(buildInput)
    lazy val probeRows = scan(probe, probe.execute(), "measured probe side")
    def broadcast(side: BuildSide, buildInput: SparkPlan, probeInput: SparkPlan): RDD[InternalRow] =
      CollapseCodegenStages()
        .apply(
          joined(
            l => r => BroadcastHashJoinExec(leftKeys, rightKeys, joinType, side, condition, l, r),
            buildInput,
            probeInput
          )
        )
        .execute()

    if (budget > 0L) {
      val measured =
        try measuredBuild.get()
        catch { case e: ExecutionException if e.getCause != null => throw e.getCause }
      measured match {
        // Runtime joins need their own codegen pass, without revisiting already prepared child pipelines.
        case Some(table) =>
          return broadcast(buildSide, BudgetedBroadcastInput(build.output, table), balancedProbe(probe, probeRows))
        case None =>
          // Every join type here keeps only the build rows that match. Of a large lookup probed by a few changed rows
          // these can fit, and finding them doesn't shuffle the lookup.
          for {
            few  <- collect(probeRows, budget)
            keys <- ship(few, probeKeys, probe.output, budget)
          } {
            val probed = BudgetedBroadcastInput(probe.output, keys)
            // An inner join can build either side, so it needs no separate pass for the matches.
            if (joinType == Inner) return broadcast(probeSide, buildRows, probed)
            for {
              found <- collect(
                BroadcastHashJoinExec(buildKeys, probeKeys, LeftSemi, BuildRight, None, buildRows, probed),
                budget
              )
              table <- ship(found, buildKeys, build.output, budget)
            } {
              val local = sparkContext.parallelize(few.rows.toIndexedSeq, 1)
              return broadcast(
                buildSide,
                BudgetedBroadcastInput(build.output, table),
                RDDScanExec(probe.output, local, "measured probe rows")
              )
            }
          }
      }
    }
    longMetric("fallback") += 1L
    EnsureRequirements()
      .apply(joined(l => r => shuffled.copy(left = l, right = r), buildRows, if (budget > 0L) probeRows else probe))
      .execute()
  }

  private def scan(plan: SparkPlan, rows: RDD[InternalRow], name: String) =
    RDDScanExec(plan.output, rows, name, plan.outputPartitioning, plan.outputOrdering)

  private def probeShuffle(plan: SparkPlan): Option[AQEShuffleReadExec] = plan match {
    case read: AQEShuffleReadExec if read.getClass == classOf[AQEShuffleReadExec] => Some(read)
    case project: ProjectExec if project.expressions.forall(_.deterministic)      => probeShuffle(project.child)
    case rows: ColumnarToRowExec                                                  => probeShuffle(rows.child)
    case adapter: InputAdapter                                                    => probeShuffle(adapter.child)
    case generated: WholeStageCodegenExec                                         => probeShuffle(generated.child)
    case _                                                                        => None
  }

  /** Use completed shuffle statistics, never another evaluation of an upstream join or aggregate. */
  private def balancedProbe(plan: SparkPlan, input: RDDScanExec): SparkPlan = {
    if (
      !FeatureGate.enabled(session) || !SQLConf.get.sortBeforeRepartition || !condition.forall(_.deterministic) ||
      !SQLConf.get.getConfString(FeatureGate.TextScanGuardScopeKey, "false").equalsIgnoreCase("true")
    ) return input
    val candidate = probeShuffle(plan).flatMap { read =>
      read.child match {
        case stage: ShuffleQueryStageExec
            if stage.isMaterialized && read.partitionSpecs.forall(_.isInstanceOf[CoalescedPartitionSpec]) =>
          for {
            rows  <- stage.getRuntimeStatistics.rowCount if rows >= BalancedJoinInputExec.MinRows
            stats <- stage.mapStats
          } yield {
            val bytes = read.partitionSpecs.collect { case spec: CoalescedPartitionSpec =>
              stats.bytesByPartitionId
                .slice(spec.startReducerIndex, spec.endReducerIndex)
                .foldLeft(BigInt(0))((sum, n) => sum + n)
            }
            val useful = (rows + BalancedJoinInputExec.RowsPerTask - 1) / BalancedJoinInputExec.RowsPerTask
            val target = useful.min(BigInt(sparkContext.defaultParallelism.max(1))).toInt
            (bytes.sum, bytes.max, target)
          }
        case _ => None
      }
    }
    candidate match {
      case Some((total, largest, target)) if target >= 2 && largest > (total / target) * 2 =>
        longMetric("probePartitions") += target
        SQLMetrics.postDriverMetricUpdates(
          sparkContext,
          sparkContext.getLocalProperty(SQLExecution.EXECUTION_ID_KEY),
          Seq(longMetric("probePartitions"))
        )
        val shuffled = ShuffleExchangeExec(RoundRobinPartitioning(target), input, REPARTITION_BY_NUM)
        RDDScanExec(plan.output, shuffled.execute(), "row-balanced measured probe")
      case _ => input
    }
  }

  /** The rows of `plan`, or None if they exceed `budget`.
    *
    * A compressed scan can expand far beyond its estimate in a single partition. Bound each task's reply before it
    * crosses the executor/driver boundary. One job reads every partition: a job for each costs more than the join when
    * the rows are spread over hundreds of nearly empty ones. The replies together stay within half the result size the
    * driver accepts.
    */
  private def collect(plan: SparkPlan, budget: Long): Option[Measured] = {
    val attrs     = plan.output
    val maxResult = sparkContext.conf.get(MAX_RESULT_SIZE)
    val replies   = if (maxResult > 0L) (maxResult / 2 / budget).max(1L) else Long.MaxValue
    val tasks     = replies.min(sparkContext.defaultParallelism.max(1).toLong).toInt
    val batches = plan
      .execute()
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
    if (bytes > budget) None
    else {
      val rows = Array.newBuilder[InternalRow]
      batches.foreach { case (_, batch) => rows ++= batch }
      Some(Measured(rows.result(), bytes))
    }
  }

  /** The broadcast hash table of `input`, or None if the built table exceeds `budget`. */
  private def ship(
      input: Measured,
      keys: Seq[Expression],
      attrs: Seq[Attribute],
      budget: Long
  ): Option[Broadcast[HashedRelation]] = {
    val bound = BindReferences.bindReferences(HashJoin.rewriteKeyExpr(keys), attrs)
    val table = HashedRelationBroadcastMode(bound).transform(input.rows)
    // A table on text or composite keys reports whole memory pages, up to 64 MiB for a single row. The unused rest of
    // its last page isn't shipped, so it doesn't count.
    val size = table match {
      case paged: UnsafeHashedRelation =>
        input.bytes.max(paged.estimatedSize - SparkEnv.get.memoryManager.pageSizeBytes)
      case other => other.estimatedSize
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
      None
    } else {
      longMetric("dataSize") += shipped
      Some(sparkContext.broadcastInternal(table, serializedOnly = true))
    }
  }

  override protected def withNewChildrenInternal(l: SparkPlan, r: SparkPlan): BudgetedHashJoinExec =
    copy(left = l, right = r)
}

object BudgetedHashJoinExec {
  // A nested join is waited for in its parent's thread, so a limit on the threads could block every one of them.
  private lazy val measuring = ThreadUtils.newDaemonCachedThreadPool("openivm-measured-join")
}

private final case class Measured(rows: Array[InternalRow], bytes: Long)

private case class BudgetedBroadcastInput(output: Seq[Attribute], relation: Broadcast[HashedRelation])
    extends LeafExecNode {
  override protected[sql] def doExecuteBroadcast[T](): Broadcast[T] = relation.asInstanceOf[Broadcast[T]]
  override protected def doExecute(): RDD[InternalRow] = throw new UnsupportedOperationException("broadcast-only input")
}
