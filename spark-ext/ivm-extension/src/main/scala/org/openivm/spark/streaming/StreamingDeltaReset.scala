package org.openivm.spark.streaming

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Row, SQLContext}
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{Inner, LeftAnti, LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Join, LogicalPlan, Project, SubqueryAlias, View}
import org.apache.spark.sql.delta.{DeltaConfigs, DeltaLog, DeltaOperations, Serializable => SerializableIsolation}
import org.apache.spark.sql.delta.actions.{AddFile, RemoveFile, SetTransaction}
import org.apache.spark.sql.delta.sources.{DeltaDataSource, DeltaSink}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.streaming.Sink
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.sources.{BaseRelation, StreamSinkProvider, TableScan}
import org.apache.spark.sql.streaming.OutputMode
import org.apache.spark.sql.types.StructType

private[streaming] object StreamingDeltaReset {
  val Owner                                               = "openivm.rawresetowner"
  @volatile var afterOutputVerifiedForTesting: () => Unit = () => ()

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

  def replace(sink: DeltaSink, expected: String, batch: Long, data: DataFrame): Unit = {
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
    var next      = 0L
    var lastBatch = -1L
    log.getChanges(0L, failOnDataLoss = true).takeWhile(_._1 <= snapshot.version).foreach { case (version, actions) =>
      val changed = actions.exists {
        case file: AddFile    => file.dataChange
        case file: RemoveFile => file.dataChange
        case _                => false
      }
      val epoch = actions.collectFirst { case marker: SetTransaction if marker.appId == query => marker.version }
      if (version != next || (changed && epoch.isEmpty) || epoch.exists(id => id <= lastBatch || id > batch))
        StreamingTableErrors.invalid("Refusing to replace streaming history not owned by this query")
      epoch.foreach(id => lastBatch = id)
      next += 1L
    }
    if (next != snapshot.version + 1L || (committed != -1L && committed != lastBatch))
      StreamingTableErrors.invalid("Insufficient Delta history to verify streaming target ownership")
    if (lastBatch == batch) return
    afterOutputVerifiedForTesting()
    DeltaLog.assertRemovable(snapshot)
    val removed = txn.filterFiles().map(_.remove)
    val added   = txn.writeFiles(data, Some(sink.options))
    val update  = DeltaOperations.StreamingUpdate(OutputMode.Complete(), query, batch, sink.options.userMetadata)
    sink.PendingTxn(batch, txn, update, added, removed).commit()
  }
}

/** Both branches use Delta's native SetTransaction(queryId, batchId) in the same log. Switching
  * the sink's write mode for one proved reset never moves offsets or drops the target or its children.
  */
final class StreamingDeltaResetSink extends StreamSinkProvider {
  override def createSink(
      sqlContext: SQLContext,
      parameters: Map[String, String],
      partitionColumns: Seq[String],
      outputMode: OutputMode
  ): Sink = {
    val owner   = parameters(StreamingDeltaReset.Owner)
    val options = parameters - StreamingDeltaReset.Owner
    val append  = new DeltaDataSource().createSink(sqlContext, options, partitionColumns, outputMode)
    new Sink {
      override def addBatch(batchId: Long, data: DataFrame): Unit = {
        val replacements = data.queryExecution.analyzed.collect {
          case leaf: LogicalRelation if leaf.relation.isInstanceOf[StreamingDeltaReset.SnapshotInput] =>
            leaf.relation.asInstanceOf[StreamingDeltaReset.SnapshotInput].owner
        }
        if (replacements.isEmpty) append.addBatch(batchId, data)
        else if (replacements != Seq(owner)) StreamingTableErrors.invalid("Unmatched Delta source reset")
        else
          append match {
            case sink: DeltaSink => StreamingDeltaReset.replace(sink, owner, batchId, data)
            case _ => StreamingTableErrors.invalid("Cannot verify the Delta streaming sink for replacement")
          }
      }
    }
  }
}
