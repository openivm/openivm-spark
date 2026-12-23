package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Explode, PosExplode}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{
  CTERelationRef,
  Filter,
  Generate,
  LogicalPlan,
  Project,
  SubqueryAlias,
  Union,
  View
}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddFile, Metadata, Protocol, RemoveFile}
import org.apache.spark.sql.delta.sources.DeltaSourceOffset
import org.apache.spark.sql.delta.util.JsonUtils
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate}
import org.openivm.spark.insights.OpenIvmInsightsContract

import scala.util.control.NonFatal

private[streaming] final case class CommittedReplayBatch(
    batchId: Long,
    previous: Seq[Option[String]],
    current: Seq[Option[String]],
    advance: () => Unit
)

/** Only the discarded V1 last-committed-batch replay is bypassed, never unread source data. */
private[streaming] object StreamingCommittedReplayRepair extends Logging {
  private val CommitFile = "([0-9]{20})\\.json".r

  private val ReplayOptions = Set("path", "ignoredeletes", "ignorechanges", "maxfilespertrigger")

  private def stateless(plan: LogicalPlan): Boolean =
    !plan.exists {
      case _: Project | _: Filter | _: SubqueryAlias | _: View | _: Union                           => false
      case g: Generate if g.generator.isInstanceOf[Explode] || g.generator.isInstanceOf[PosExplode] => false
      case other => other.children.nonEmpty
    }

  // Spark calls getBatch(None, committedEnd) on restart and discards the frame.
  // When one data commit makes up the entire initial snapshot, replay that
  // commit instead of reconstructing and sorting the snapshot. A real batch has
  // a start offset, which takes precedence over startingVersion.
  def resumeFrame(frame: DataFrame, runtime: StreamingRuntimeOptions, checkpoint: String): DataFrame = try {
    val spark = frame.sparkSession
    if (
      !spark.sparkContext.isLocal || runtime.trigger != "availablenow" ||
      runtime.outputMode != "append" || !FeatureGate.enabled(spark)
    ) return frame
    val root = new Path(checkpoint)
    val fs   = root.getFileSystem(spark.sessionState.newHadoopConf())
    if (
      !fs.exists(new Path(root, "commits/0")) || !fs.exists(new Path(root, "offsets/0")) ||
      fs.exists(new Path(root, "state"))
    ) return frame

    val plan = InlineCTE(alwaysInline = true)(frame.queryExecution.analyzed)
    if (!stateless(plan)) return frame

    val leaves  = plan.collectLeaves()
    val offsets = StreamingReplayCheckpointLog.committedFirstOffsets(spark, checkpoint).getOrElse(return frame)
    val ends    = offsets.flatMap(completedSnapshot)
    if (ends.size != offsets.size || ends.size != leaves.size || ends.isEmpty) return frame
    val version = ends.head.reservoirVersion - 1L
    // A UNION may read the same table more than once. Keep every occurrence,
    // in Spark's checkpoint order, and require a common replay version.
    if (!ends.forall(_.reservoirVersion == ends.head.reservoirVersion)) return frame
    // Reject the whole UNION if even one source is partial or changed position.
    // Preserve all source options, including file limits, for the unread batches.
    val ready = leaves.zip(ends).forall { case (leaf, end) =>
      StreamingPlanCompatibility.extract(leaf).exists {
        case v1: CompatibleV1StreamingRelation if v1.dataSource.className.equalsIgnoreCase("delta") =>
          val options = org.apache.spark.sql.catalyst.util.CaseInsensitiveMap(v1.dataSource.options)
          options.keys.forall(k => ReplayOptions(k.toLowerCase(java.util.Locale.ROOT))) &&
          options
            .get("path")
            .exists(p =>
              singleDataCommit(
                spark,
                new Path(p),
                end.reservoirId,
                version,
                options.get("maxFilesPerTrigger").map(_.toInt)
              )
            )
        case _ => false
      }
    }
    if (!ready) return frame
    StreamingDatasetAccess.ofRows(spark, StreamingPlanCompatibility.replayFromCommit(plan, version))
  } catch { case NonFatal(_) => frame }

  // Check the persisted Delta v1 offset. Only -1 marks the boundary after
  // the snapshot, never a partial file index or a schema-change marker.
  private[streaming] def completedSnapshot(json: String): Option[DeltaSourceOffset] = {
    val wire = JsonUtils.fromJson[com.fasterxml.jackson.databind.JsonNode](json)
    deltaOffset(json)
      .filter { offset =>
        wire.path("sourceVersion").asText == "1" && wire.path("index").asText == "-1" &&
        wire.path("isStartingVersion").isBoolean && !offset.isInitialSnapshot && offset.reservoirVersion > 0L
      }
  }

  private def singleDataCommit(
      spark: SparkSession,
      path: Path,
      id: String,
      version: Long,
      limit: Option[Int]
  ): Boolean = {
    val log      = DeltaLog.forTable(spark, path)
    val snapshot = log.update()
    if (
      snapshot.version <= version || snapshot.metadata.id != id || version >= log.checkpointInterval(snapshot.metadata)
    )
      return false
    // A streaming parent creates its table and writes metadata before the
    // first append. Require the complete, bounded prefix and no earlier data.
    val conf    = spark.sessionState.conf
    val count   = version.toInt + 1
    val commits = snapshot.logSegment.deltas.take(count)
    if (
      commits.size != count || snapshot.logSegment.deltas.size != snapshot.version + 1L ||
      commits.iterator.map(_.getLen).sum > math.min(conf.filesOpenCostInBytes, conf.filesMaxPartitionBytes)
    )
      return false
    val changes = log.getChanges(0L, failOnDataLoss = true).take(count).toVector
    if (changes.size != count || !changes.indices.forall(i => changes(i)._1 == i.toLong)) return false
    val actions = changes.flatMap(_._2)
    val files   = actions.collect { case f: AddFile => f }
    actions.collect { case m: Metadata => m }.lastOption.contains(snapshot.metadata) &&
    actions.collect { case p: Protocol => p }.lastOption.contains(snapshot.protocol) &&
    !actions.exists(_.isInstanceOf[RemoveFile]) && files.nonEmpty && files.map(_.path).distinct.size == files.size &&
    files.size == changes.last._2.count(_.isInstanceOf[AddFile]) &&
    limit.forall(_ > files.size) && files.forall(f => f.dataChange && f.deletionVector == null)
  }

  // Caller must hold the table lifecycle admission locks and have stopped any old writer.
  def beforeStart(
      spark: SparkSession,
      frame: DataFrame,
      target: StreamingTableTarget,
      operationId: Option[String] = None
  ): Unit = {
    if (!StreamingLifecycleSettings.fromSpark(spark).repairExpiredCommittedBatchReplay) return
    val checkpoint = new Path(target.checkpointLocation)
    val conf       = spark.sessionState.newHadoopConf()
    val fs         = checkpoint.getFileSystem(conf)
    if (!fs.exists(checkpoint) || fs.exists(new Path(checkpoint, "state"))) return

    // Inspect operators inside CTEs, but check offset slots against the original analyzed plan.
    val plan = InlineCTE(alwaysInline = true)(frame.queryExecution.analyzed)
    // An allow-list is deliberately narrower than Spark's evolving set of stateful operators.
    // Unknown operators, static joins, aggregates, watermarks and deduplication are not repaired.
    if (
      plan.exists { node =>
        node match {
          case _: Project | _: Filter | _: Union | _: SubqueryAlias | _: View => false
          case other =>
            !StreamingPlanCompatibility.extract(other).exists {
              case source: CompatibleV1StreamingRelation => source.dataSource.className.equalsIgnoreCase("delta")
              case _                                     => false
            }
        }
      }
    ) return

    val batch = StreamingReplayCheckpointLog
      .latestCommitted(spark, target.checkpointLocation)
      .getOrElse(
        return
      )
    // Spark assigns checkpoint positions in analyzed plan order, before CTE inlining. A UNION that reuses
    // the same V1 reader keeps a position per reference; references to one CTE share their definition's.
    val leaves = frame.queryExecution.analyzed.collectLeaves().filterNot(_.isInstanceOf[CTERelationRef])
    if (
      batch.previous.size != batch.current.size || batch.current.size != leaves.size ||
      batch.current.size != StreamingCheckpointProgress.inputCount(frame)
    ) return

    val logs = leaves.map { node =>
      StreamingPlanCompatibility
        .extract(node)
        .collect { case source: CompatibleV1StreamingRelation =>
          source.dataSource.catalogTable
            .flatMap(table => DeltaTableVersion.deltaLogOption(spark, table.identifier.quotedString))
            .orElse(
              source.dataSource.paths.headOption
                .orElse(source.dataSource.options.get("path"))
                .map(path => DeltaLog.forTable(spark, new Path(path)))
            )
        }
        .flatten
    }
    val parsed = batch.previous.zip(batch.current).zip(logs).map { case ((start, end), sourceLog) =>
      for {
        log     <- sourceLog
        endJson <- end
        current <- deltaOffset(endJson)
        if current.reservoirId == log.update().metadata.id && !current.isInitialSnapshot
        // The first source version the restart reads to replay this batch, if it reads any.
        replay <- start match {
          // The first batch has no start offset: Delta rebuilds the snapshot just before its end.
          case None if batch.batchId == 0L && current.reservoirVersion > 0L => Some(Some(current.reservoirVersion - 1L))
          case None                                                         => None
          case Some(startJson) =>
            deltaOffset(startJson)
              .filter(previous => previous.reservoirId == current.reservoirId && !previous.isInitialSnapshot)
              .filter(_.compareTo(current) <= 0)
              .map(previous => Some(previous.reservoirVersion).filter(_ => previous != current))
        }
      } yield (replay, current, log)
    }
    if (parsed.exists(_.isEmpty)) return

    val ranges = parsed.flatten.map { case (replay, end, log) =>
      val earliest = log.store
        .listFrom(new Path(log.logPath, "00000000000000000000.json"), conf)
        .collectFirst {
          case file if CommitFile.pattern.matcher(file.getPath.getName).matches() =>
            file.getPath.getName.take(20).toLong
        }
      (replay, end, earliest)
    }
    val details = ranges
      .map { case (replay, end, earliest) =>
        s"${end.reservoirId}: ${replay.getOrElse(end.reservoirVersion)} -> ${end.reservoirVersion} " +
          s"(earliest retained=$earliest)"
      }
      .mkString(", ")
    if (ranges.exists { case (_, end, earliest) => earliest.forall(_ > end.reservoirVersion) })
      StreamingTableErrors.invalid(
        s"Cannot resume streaming table ${target.sqlIdentifier}: committed END offset is outside " +
          s"Delta log retention; unread data may have been lost. Rebuild the table with a full refresh. $details"
      )
    if (ranges.exists { case (replay, _, earliest) => replay.exists(version => earliest.exists(_ > version)) }) {
      val manifest = StreamingTableMetadata.readManifest(spark, target)
      batch.advance()
      StreamingCheckpointProgress.verify(spark, target, manifest.semanticJson, frame)
      operationId.foreach { id =>
        StreamingInsightEvents.action(
          spark,
          id,
          target.sqlIdentifier,
          targetKind = "streaming",
          targetIdentity = target.identity,
          causedBy = None,
          stage = "checkpoint",
          code = OpenIvmInsightsContract.Code.StreamingCommittedReplayRepaired,
          message = "Advanced the expired, fully committed Delta replay horizon without changing source positions.",
          level = OpenIvmInsightsContract.Level.Warn,
          details = Seq(
            "committed_batch_id" -> batch.batchId,
            "replay_batch_id"    -> (batch.batchId + 1L),
            "source_versions"    -> details
          )
        )
      }
      logWarning(
        s"Repaired expired committed-batch replay for ${target.sqlIdentifier}: " +
          s"batch ${batch.batchId} -> ${batch.batchId + 1L}; $details"
      )
    }
  }

  private def deltaOffset(json: String): Option[DeltaSourceOffset] =
    try Some(JsonUtils.fromJson[DeltaSourceOffset](json))
    catch { case NonFatal(_) => None }
}
