package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  ChangeBatch,
  DeltaSourcePolicy,
  DeltaTableVersion,
  MvCatalog,
  MvMetadata,
  RefreshTypeCode,
  RewriteLineage,
  StagingCatalog,
  StagingChangeBatch,
  StagingDelta
}
import org.openivm.spark.compiler.SparkTimeTravelSql

import java.util.Locale
import scala.util.Try

/** Whether an intercept-mode refresh can replay the input of a refresh whose state publication was lost.
  *
  * An intercept refresh consumes the staged records its view has not consumed yet, then records its target version
  * together with those records in one state write. The binding on its target commits covers the records the view had
  * consumed when it started ([[cut]]). Once the target is back at the recorded version, the next refresh consumes the
  * lost refresh's records again together with every newer change, exactly as a refresh that had not run since the
  * recorded version would. That replay is exact only when the view still has consumed the same records, the target
  * is the only state the view maintains, and every collected record is a readable signed row change: of a base table
  * whose change position belongs to its live Delta table, or the signed view delta of a materialized view it reads.
  * The changes the lost refresh staged for views that read this one are withdrawn when the target is restored (see
  * [[UnpublishedRefreshRecovery.stoppedProducers]]).
  */
private[commands] object InterceptRefreshInput {
  private val json = new ObjectMapper()

  private val signedChanges = Set(
    StagingDelta.OpTypes.Insert,
    StagingDelta.OpTypes.Delete,
    StagingDelta.OpTypes.UpdateBefore,
    StagingDelta.OpTypes.UpdateAfter
  )

  // Rewrites that keep state outside the target, read a clock or follow another change protocol, and properties that
  // stamp a target version or snapshot that a restored target would no longer match.
  private val otherState = Seq(
    RangeAggregateState.Property,
    RollingSetAppend.Property,
    StatementClockProjection.Property,
    ForwardedClock.Property,
    ClockedCdf.Property,
    DistinctPresence.Property,
    DeltaSourcePolicy.Property,
    FullSourceSnapshot.Key,
    AppendOnlyProjection.DateSnapshotKey,
    MvMetadata.SourceVersionAdvanceCascadePathKey
  )

  /** The consumed-record binding a refresh started from, and the changes the retry collected. */
  final case class Replay(cut: String, batches: Seq[ChangeBatch])

  /** Binding of the staging records `view` has consumed. */
  def cut(spark: SparkSession, view: String): String =
    StagingCatalog.consumedStagingPaths(spark, view).fold("untracked") { paths =>
      RewriteLineage.sha256Utf8(json.writeValueAsString(paths.toArray))
    }

  /** Whether `meta`'s rows depend only on its target, the signed rows staged for its sources and their current
    * snapshots: an incrementally maintained view without a snapshot pin or a rewrite that keeps state elsewhere.
    */
  def eligible(meta: MvMetadata): Boolean =
    meta.refreshType != RefreshTypeCode.FullRefresh && meta.refreshType != RefreshTypeCode.Static &&
      !SparkTimeTravelSql.hasSnapshotPin(meta.querySql) && !otherState.exists(meta.properties.contains)

  /** Why replaying `replay` on `meta`'s recorded target is not proven, or `None` when it is. */
  def unproven(spark: SparkSession, meta: MvMetadata, replay: Replay): Option[String] =
    Try(reason(spark, meta, replay)).fold(_ => Some("unreadable"), identity)

  private def reason(spark: SparkSession, meta: MvMetadata, replay: Replay): Option[String] = {
    val sources                        = meta.sourceTables.distinct
    lazy val views                     = MvCatalog.list(spark)
    def source(table: String): Boolean = sources.exists(_.equalsIgnoreCase(table))
    // A source that is another materialized view receives its upstream's signed view delta, not intercepted rows.
    def managed(table: String): Boolean = views.exists(view => short(table) == short(view.name.table))
    def signed(delta: StagingDelta) =
      source(delta.baseTable) && (signedChanges.contains(delta.opType) ||
        delta.opType == StagingDelta.OpTypes.MvViewDelta && managed(delta.baseTable))
    val staged = replay.batches.collect { case batch: StagingChangeBatch => batch }
    if (!eligible(meta)) Some("refresh_shape")
    else if (cut(spark, MvCommandHelper.metaName(meta.name)) != replay.cut) Some("consumed_records_changed")
    else if (!sources.forall(table => managed(table) || position(spark, table))) Some("source_position")
    else if (staged.size != replay.batches.size || !staged.forall(b => source(b.baseTable) && b.deltas.forall(signed)))
      Some("change_kind")
    else if (!staged.flatMap(_.deltas.map(_.stagingPath)).distinct.forall(complete(spark, _)))
      Some("staged_change_missing")
    else None
  }

  // The source's change position belongs to the Delta table it reads, at or before that table's version.
  private def position(spark: SparkSession, source: String): Boolean =
    DeltaTableVersion.deltaLogOption(spark, source).map(_.update()).exists { live =>
      live.version >= 0L && StagingCatalog
        .ledger(spark, source)
        .exists(entry => entry.tableId == live.metadata.id && entry.version <= live.version)
    }

  // A staged Delta table that still has every file and deletion vector it reads.
  private def complete(spark: SparkSession, path: String): Boolean =
    Try {
      val snapshot = DeltaLog.forTable(spark, new Path(path)).update()
      val conf     = spark.sessionState.newHadoopConf()
      snapshot.version >= 0L && snapshot.allFiles.collect().forall { file =>
        RefreshCommitEvidence.required(snapshot.deltaLog.dataPath, file).forall(p => p.getFileSystem(conf).exists(p))
      }
    }.getOrElse(false)

  private def short(name: String): String =
    name.split("\\.").last.stripPrefix("`").stripSuffix("`").toLowerCase(Locale.ROOT)
}
