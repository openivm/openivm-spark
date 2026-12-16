package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, Row, SQLContext, SparkSession}
import org.apache.spark.sql.catalyst.expressions.SubqueryExpression
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{Inner, LeftAnti, LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Join, LogicalPlan, Project, SubqueryAlias, View}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddFile, RemoveFile, SetTransaction}
import org.apache.spark.sql.delta.sources.DeltaDataSource
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.streaming.Sink
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.sources.{BaseRelation, StreamSinkProvider, TableScan}
import org.apache.spark.sql.streaming.OutputMode
import org.apache.spark.sql.types.StructType

private[streaming] object StreamingDeltaReset {
  val Owner = "openivm.rawresetowner"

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

  def verifyOutput(spark: SparkSession, path: String, expected: String, batch: Long): Unit = {
    val log        = DeltaLog.forTable(spark, new Path(path))
    val snapshot   = log.update()
    val options    = snapshot.metadata.configuration
    val root       = StreamingTableMetadata.normalizePath(spark, log.dataPath)
    val owner      = options(StreamingTableMetadata.TargetIdentityMarkerKey)
    val tableId    = options(StreamingTableMetadata.TableIdMarkerKey)
    val generation = StreamingTableDefinition.sha256(s"$owner\n$tableId\n${snapshot.metadata.id}\n$root")
    if (
      generation != expected ||
      !options.get(StreamingTableMetadata.OwnerMarkerKey).contains(StreamingTableMetadata.OwnerMarkerValue) ||
      !options.get(StreamingTableMetadata.DeltaIdMarkerKey).contains(snapshot.metadata.id) ||
      !options.get(StreamingTableMetadata.TargetPathMarkerKey).contains(root)
    )
      StreamingTableErrors.invalid("Cannot replace an unverified streaming target generation")

    val query = Option(spark.sparkContext.getLocalProperty("sql.streaming.queryId"))
      .getOrElse(StreamingTableErrors.invalid("Missing native query ID during source reset"))
    var next = 0L
    log.getChanges(0L, failOnDataLoss = true).takeWhile(_._1 <= snapshot.version).foreach { case (version, actions) =>
      val changed = actions.exists {
        case file: AddFile    => file.dataChange
        case file: RemoveFile => file.dataChange
        case _                => false
      }
      val owned = actions.exists {
        case txn: SetTransaction => txn.appId == query && txn.version <= batch
        case _                   => false
      }
      if (version != next || (changed && !owned))
        StreamingTableErrors.invalid("Refusing to replace streaming history not owned by this query")
      next += 1L
    }
    if (next != snapshot.version + 1L)
      StreamingTableErrors.invalid("Insufficient Delta history to verify streaming target ownership")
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
    val delta   = new DeltaDataSource()
    val append  = delta.createSink(sqlContext, options, partitionColumns, outputMode)
    new Sink {
      override def addBatch(batchId: Long, data: DataFrame): Unit = {
        val replacements = data.queryExecution.analyzed.collect {
          case leaf: LogicalRelation if leaf.relation.isInstanceOf[StreamingDeltaReset.SnapshotInput] =>
            leaf.relation.asInstanceOf[StreamingDeltaReset.SnapshotInput].owner
        }
        if (replacements.isEmpty) append.addBatch(batchId, data)
        else {
          if (replacements != Seq(owner)) StreamingTableErrors.invalid("Unmatched Delta source reset")
          StreamingDeltaReset.verifyOutput(sqlContext.sparkSession, options("path"), owner, batchId)
          delta.createSink(sqlContext, options, partitionColumns, OutputMode.Complete()).addBatch(batchId, data)
        }
      }
    }
  }
}
