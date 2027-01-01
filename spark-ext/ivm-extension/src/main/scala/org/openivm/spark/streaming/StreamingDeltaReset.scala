package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Row, SQLContext}
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{Inner, LeftAnti, LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Join, LogicalPlan, Project, SubqueryAlias, View}
import org.apache.spark.sql.delta.{DeltaConfigs, DeltaLog, DeltaOperations, Serializable => SerializableIsolation}
import org.apache.spark.sql.delta.sources.{DeltaDataSource, DeltaSink}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.streaming.Sink
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.sources.{BaseRelation, StreamSinkProvider, TableScan}
import org.apache.spark.sql.streaming.OutputMode
import org.apache.spark.sql.types.StructType

import scala.annotation.tailrec
import scala.util.Try

private[streaming] object StreamingDeltaReset {
  val Owner                                               = "openivm.rawresetowner"
  @volatile var afterOutputVerifiedForTesting: () => Unit = () => ()
  @volatile var beforeBatchWriteForTesting: Long => Unit  = (_: Long) => ()
  @volatile private var targetCheckDisabled               = false

  /** Runs `body` as a build from before running streams checked their target. Tests only. */
  private[streaming] def withTargetCheckDisabledForTesting[T](body: => T): T = {
    val previous = targetCheckDisabled
    targetCheckDisabled = true
    try body
    finally targetCheckDisabled = previous
  }

  /** SQL name of a canonical `length:part/...` target identity, or the identity itself if it does not parse. */
  private def displayName(identity: String): String = {
    @tailrec def parts(rest: String, done: Vector[String]): Option[Vector[String]] = {
      val colon = rest.indexOf(':')
      val size  = if (colon > 0) Try(rest.take(colon).toInt).toOption.filter(_ >= 0) else None
      size match {
        case Some(length) if colon + 1 + length <= rest.length =>
          val part = rest.slice(colon + 1, colon + 1 + length)
          val tail = rest.drop(colon + 1 + length)
          if (tail.isEmpty) Some(done :+ part)
          else if (tail.startsWith("/")) parts(tail.drop(1), done :+ part)
          else None
        case _ => None
      }
    }
    parts(identity, Vector.empty).fold(identity)(StreamingTableMetadata.quoteMultipart)
  }

  def generation(target: StreamingTableTarget): String =
    StreamingTableDefinition.sha256(
      s"${target.identity}\n${target.tableId}\n${target.deltaTableId}\n${target.dataPath}"
    )

  /** Only one driver may own the entire result. In particular no aggregate, watermark, union,
    * or stream-stream join state can be reconstructed from a single replacement snapshot.
    */
  private def eligible(plan: LogicalPlan): Boolean =
    plan.expressions.forall(e => e.deterministic && !SubqueryExpression.hasSubquery(e)) && (plan match {
      case _: Project | _: Filter | _: SubqueryAlias | _: View => eligible(plan.children.head)
      case join: Join if !join.right.isStreaming =>
        (join.joinType == Inner || join.joinType == LeftOuter || join.joinType == LeftSemi || join.joinType == LeftAnti) &&
        eligible(join.left)
      case leaf =>
        StreamingPlanCompatibility.extract(leaf).exists {
          case input: CompatibleV1StreamingRelation => input.dataSource.className == StreamingRawDelta.Provider
          case _                                    => false
        }
    })

  def enable(frame: DataFrame, runtime: StreamingRuntimeOptions, target: StreamingTableTarget): Option[DataFrame] = {
    if (runtime.trigger != "availablenow" || runtime.outputMode != "append") return None
    val plan = InlineCTE(alwaysInline = true)(frame.queryExecution.analyzed)
    if (!eligible(plan)) None
    else
      Some(
        StreamingDatasetAccess.ofRows(
          frame.sparkSession,
          StreamingPlanCompatibility.enableReset(plan, generation(target))
        )
      )
  }

  /** A reset stays visible as a physical leaf in the analyzed batch even for a zero-row result.
    * Do not infer replacement from the rows surviving the user's filters.
    */
  final class SnapshotInput(
      override val sqlContext: SQLContext,
      override val schema: StructType,
      val owner: String,
      path: String,
      id: String,
      version: Long
  ) extends BaseRelation
      with TableScan {
    override def buildScan(): RDD[Row] = {
      val columns = schema.fieldNames.toSeq.map(name => col(s"`${name.replace("`", "``")}`"))
      StreamingRawDelta.snapshotAt(sqlContext.sparkSession, path, id, version).select(columns: _*).rdd
    }
  }

  /** An ordinary batch writes only on top of its stream's last batch, as resume requires. Before the write, and again
    * after it, every other commit since that batch must change no rows. A replacement batch proves ownership of the
    * whole history in [[replace]] instead.
    */
  def requireContinuous(sink: DeltaSink, batch: Long): Unit =
    if (!targetCheckDisabled) {
      val spark    = sink.sqlContext.sparkSession
      val log      = DeltaLog.forTable(spark, sink.path)
      val snapshot = log.update()
      val table = snapshot.metadata.configuration
        .get(StreamingTableMetadata.TargetIdentityMarkerKey)
        .filter(_.nonEmpty)
        .fold(log.dataPath.toString)(displayName)
      StreamingTargetContinuity.requireWritable(spark, log, snapshot, Option(sink.queryId), table, batch)
    }

  def replace(
      sink: DeltaSink,
      expected: String,
      batch: Long,
      data: DataFrame,
      tag: Option[StreamingSinkProof.Tag]
  ): Unit = {
    val spark      = sink.sqlContext.sparkSession
    val log        = DeltaLog.forTable(spark, sink.path)
    val txn        = log.startTransaction(sink.catalogTable, None)
    val snapshot   = txn.snapshot
    val options    = snapshot.metadata.configuration
    val root       = StreamingTableMetadata.normalizePath(spark, log.dataPath)
    val owner      = options.getOrElse(StreamingTableMetadata.TargetIdentityMarkerKey, "")
    val tableId    = options.getOrElse(StreamingTableMetadata.TableIdMarkerKey, "")
    val generation = StreamingTableDefinition.sha256(s"$owner\n$tableId\n${snapshot.metadata.id}\n$root")
    if (
      owner.isEmpty || tableId.isEmpty || generation != expected ||
      !options.get(StreamingTableMetadata.OwnerMarkerKey).contains(StreamingTableMetadata.OwnerMarkerValue) ||
      !options.get(StreamingTableMetadata.DeltaIdMarkerKey).contains(snapshot.metadata.id) ||
      !options.get(StreamingTableMetadata.TargetPathMarkerKey).contains(root)
    )
      StreamingTableErrors.invalid("Cannot replace an unverified streaming target generation")
    if (
      StreamingTableDefinition.targetSchemaSignature(snapshot.metadata.schema) !=
        StreamingTableDefinition.targetSchemaSignature(data.schema) ||
        !snapshot.metadata.partitionColumns.corresponds(sink.partitionColumns)(spark.sessionState.analyzer.resolver)
    )
      StreamingTableErrors.invalid("Cannot replace a streaming target whose schema or partitioning changed")
    // A blind append need not conflict under WriteSerializable. The ownership scan and
    // whole-table read must cover the very snapshot from which we remove files.
    if (DeltaConfigs.ISOLATION_LEVEL.fromMetaData(snapshot.metadata) != SerializableIsolation)
      StreamingTableErrors.invalid("Streaming target replacement requires Serializable Delta isolation")
    val query = Option(sink.queryId)
      .getOrElse(StreamingTableErrors.invalid("Missing native query ID during source reset"))
    val committed = txn.txnVersion(query)
    txn.readWholeTable()
    val latest = StreamingSinkProof.latestOwned(log, query, snapshot.version)
    val lastBatch = StreamingSinkProof.ownership(log, query, batch, snapshot.version, latest) match {
      case StreamingSinkProof.Proven(_, epoch) => epoch
      case StreamingSinkProof.Unowned =>
        StreamingTableErrors.invalid("Refusing to replace streaming history not owned by this query")
      case StreamingSinkProof.Truncated =>
        val name = displayName(owner)
        StreamingTableErrors.invalid(
          s"Cannot reset streaming table $name after its source was overwritten: Delta cleaned up the target's " +
            "early log before OpenIVM recorded a verified ownership cut, so ownership of the removed commits " +
            s"cannot be proven. Run DROP STREAMING TABLE $name and CREATE it again to rebuild it from the source."
        )
    }
    if (committed != -1L && committed != lastBatch)
      StreamingTableErrors.invalid("Insufficient Delta history to verify streaming target ownership")
    if (lastBatch == batch) return
    afterOutputVerifiedForTesting()
    DeltaLog.assertRemovable(snapshot)
    val removed = txn.filterFiles().map(_.remove)
    val added   = txn.writeFiles(data, Some(sink.options))
    val update = DeltaOperations.StreamingUpdate(
      OutputMode.Complete(),
      query,
      batch,
      tag
        .map(_.copy(ownership = Some(StreamingSinkProof.Proven(snapshot.version, lastBatch))).encode)
        .orElse(sink.options.userMetadata)
    )
    // OSS Delta returns void and Fabric returns the committed version. Resolve by name and
    // arguments only, and propagate the original failure without ever retrying a commit.
    val pending = sink.PendingTxn(batch, txn, update, added, removed)
    try pending.getClass.getMethod("commit").invoke(pending)
    catch { case e: java.lang.reflect.InvocationTargetException => throw e.getCause }
  }
}

/** Every streaming target write goes through Delta's native sink and SetTransaction(queryId, batchId).
  * Each batch commit is tagged with its checkpoint end offsets and then receipted in the checkpoint,
  * and switching the write mode for one proved reset never moves offsets or drops the target or its children.
  */
final class StreamingDeltaResetSink extends StreamSinkProvider {
  override def createSink(
      sqlContext: SQLContext,
      parameters: Map[String, String],
      partitionColumns: Seq[String],
      outputMode: OutputMode
  ): Sink = {
    val owner = parameters.get(StreamingDeltaReset.Owner)
    val positions = for {
      binding <- parameters.get(StreamingCheckpointProgress.InputBinding)
      width   <- parameters.get(StreamingCheckpointProgress.InputCount)
    } yield (binding, width.toInt)
    val committedEnd = parameters.get(StreamingCheckpointProgress.CommittedEnd)
    val options = parameters - StreamingDeltaReset.Owner - StreamingCheckpointProgress.InputBinding -
      StreamingCheckpointProgress.InputCount - StreamingCheckpointProgress.CommittedEnd
    def native(metadata: Option[String]): DeltaSink = {
      val base = if (metadata.isEmpty) options else options.filterNot(_._1.equalsIgnoreCase("userMetadata"))
      new DeltaDataSource().createSink(
        sqlContext,
        base ++ metadata.map("userMetadata" -> _),
        partitionColumns,
        outputMode
      ) match {
        case sink: DeltaSink => sink
        case _               => StreamingTableErrors.invalid("Cannot verify the Delta streaming sink")
      }
    }
    val append = native(None)
    new Sink {
      override def addBatch(batchId: Long, data: DataFrame): Unit = {
        val replacements = data.queryExecution.analyzed.collect {
          case leaf: LogicalRelation if leaf.relation.isInstanceOf[StreamingDeltaReset.SnapshotInput] =>
            leaf.relation.asInstanceOf[StreamingDeltaReset.SnapshotInput].owner
        }
        if (replacements.isEmpty) StreamingDeltaReset.requireContinuous(append, batchId)
        positions.foreach { case (binding, width) =>
          StreamingCheckpointProgress.record(
            sqlContext.sparkSession,
            new Path(parameters("checkpointLocation")),
            binding,
            width,
            append,
            batchId,
            committedEnd
          )
        }
        val tag = StreamingSinkProof.batchTag(data.sparkSession, options, append.queryId, batchId)
        if (replacements.isEmpty) {
          val tracked =
            if (owner.isEmpty) tag else tag.map(_.copy(ownership = Some(StreamingSinkProof.track(append, batchId))))
          StreamingDeltaReset.beforeBatchWriteForTesting(batchId)
          tracked.fold(append)(value => native(Some(value.encode))).addBatch(batchId, data)
          StreamingDeltaReset.requireContinuous(append, batchId)
        } else if (owner.isEmpty || replacements != owner.toSeq)
          StreamingTableErrors.invalid("Unmatched Delta source reset")
        else StreamingDeltaReset.replace(append, owner.get, batchId, data, tag)
        StreamingSinkProof.recordReceipt(data.sparkSession, options, append.path, tag)
      }

      override def toString: String = append.toString
    }
  }
}
