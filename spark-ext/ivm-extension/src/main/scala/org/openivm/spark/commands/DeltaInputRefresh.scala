package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.Path
import org.apache.spark.internal.Logging
import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan}
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.delta.{DeltaLog, RowId, Snapshot}
import org.apache.spark.sql.delta.actions.{
  Action,
  AddCDCFile,
  AddFile,
  CommitInfo,
  DomainMetadata,
  Metadata,
  Protocol,
  RemoveFile,
  SetTransaction
}
import org.apache.spark.sql.types.{DataType, StructType}
import org.openivm.spark.analyzer.{DeltaWriteTransactions, SourceChangeLedger}
import org.openivm.spark.common._
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import org.openivm.spark.common.DeltaCommits._

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/** The only path from a source-local subscription to a write. Ordinary CDF repair,
  * staging and the live-snapshot shortcuts must never see this subscription.
  */
private[commands] object DeltaInputRefresh extends Logging {
  import DeltaSourcePolicy.Property
  import MvCommandHelper.metaName

  private val json               = new ObjectMapper()
  private val TxnId              = "spark.databricks.delta.write.txnAppId"
  private val TxnVersion         = "spark.databricks.delta.write.txnVersion"
  private val Reset              = "whole_source_overwrite"
  private val Repair             = "correctness_repair_executed"
  private val Full               = "full_refresh_executed"
  private[commands] val StateLag = "state_lag"
  // ALTER MATERIALIZED VIEW ... RESUME INPUTS FROM CURRENT SNAPSHOT re-cut the view's inputs and rebuilt it.
  private[commands] val Resumed = "inputs_resumed"
  private val Recovery          = "recovery"

  /** The class of the error a refresh raises when its view's own Delta table holds history it cannot prove. Each such
    * refusal keeps its decision reason, which tells them apart.
    */
  val TargetUnproven = "MATERIALIZED_VIEW_TARGET_UNPROVEN"

  /** The view's own Delta table holds history this refresh cannot prove, and the refresh may not rebuild the view.
    * It fails before writing anything, except [[unprovenOutput]] after its write, with a message that starts with
    * [[TargetUnproven]].
    *
    * @param reason refresh decision reason
    */
  sealed class UnprovenTarget(val reason: String, message: String)
      extends IllegalStateException(s"$TargetUnproven: $message")

  final case class Result(
      meta: MvMetadata,
      inputs: CdfCreateSnapshots.Captured,
      intervals: Seq[CdfChangeBatch],
      outcome: String,
      reason: Option[String],
      republish: Boolean = false,
      unchangedState: Boolean = false,
      exactText: Boolean = false,
      // It publishes a refresh whose state publication was lost from that refresh's write, at its cut: the source
      // commits after that cut still have to be applied.
      recovered: Boolean = false
  )

  final case class TxnMarker(appId: String, version: Long)

  // Delta keeps every SetTransaction app ID until a retention it never sets here. Older engines used
  // a new ID per write; their entries remain, but each family now keeps one ID per target. The
  // high half follows the target log, so it exceeds every marker committed before and Delta never
  // suppresses the write. The random low half leaves a racing writer at the same version unproven.
  private[commands] def nextMarker(family: String, target: Snapshot): Option[TxnMarker] = {
    val next = target.version + 1L
    if (next >= (1L << 31)) None
    else {
      val appId = s"openivm.$family.${target.metadata.id}"
      require(
        SnapshotFacts.transaction(target, appId).forall(_ < (next << 32)),
        s"Delta transaction $appId is ahead of target version ${target.version}"
      )
      Some(TxnMarker(appId, (next << 32) | (java.util.UUID.randomUUID().getLeastSignificantBits & 0xffffffffL)))
    }
  }

  private def legacyMarker(intent: String) = TxnMarker("openivm.inputs." + RewriteLineage.sha256Utf8(intent), 0L)

  private def marker(intent: String, pending: JsonNode): TxnMarker =
    if (pending.has("txn"))
      TxnMarker("openivm.inputs." + pending.path("table").asText(), pending.path("txn").asLong(-1L))
    else legacyMarker(intent)

  def withTransaction[A](spark: SparkSession, marker: TxnMarker)(write: => A): A =
    MvCommandHelper.withSessionConf(spark, Map(TxnId -> marker.appId, TxnVersion -> marker.version.toString))(write)

  // Delta allocates consecutive IDs for new physical rows. A deletion-vector
  // update can instead keep an existing file's range below the old watermark.
  private[commands] def verifiedRowHighWaterMark(actions: Vector[Action], previous: Long): Option[Long] = {
    var high = previous
    val valid = actions.forall {
      case file: AddFile =>
        (file.baseRowId, file.numPhysicalRecords) match {
          case (Some(base), Some(count)) if base >= 0 && count >= 0 =>
            if (base <= previous) count - 1 <= previous - base
            else if (base - 1 == high && high <= Long.MaxValue - count) {
              high += count
              true
            } else false
          case _ => false
        }
      case _ => true
    }
    val domains = actions.collect { case d: DomainMetadata => d }
    val expected =
      if (high == previous) Vector.empty else Vector(RowId.RowTrackingMetadataDomain(high).toDomainMetadata)
    if (valid && domains == expected) Some(high) else None
  }

  // A CHECK constraint binds only the rows later writes add, which Delta checks as it writes them.
  private def targetContract(metadata: Metadata): Metadata =
    metadata.copy(
      schemaString = "",
      description = null,
      configuration = metadata.configuration.filter { case (key, _) =>
        val k     = key.toLowerCase(java.util.Locale.ROOT)
        val delta = k.startsWith("delta.") && !k.startsWith("delta.constraints.")
        (delta && k != DeltaSourceChanges.CheckpointPolicy && !DeltaSourceChanges.ReadNeutralProperties(k)) ||
        k.startsWith("_ivm_") ||
        k.startsWith("openivm.") || k.startsWith("spark.") || k == MaterializedViewLifecycle.QueryHashKey
      }
    )

  // A column or table comment documents the target and changes no row (#297).
  private def sameTarget(before: Metadata, after: Metadata): Boolean =
    targetContract(before) == targetContract(after) &&
      SourceColumns.withoutComments(before.schema) == SourceColumns.withoutComments(after.schema)

  // ALTER TABLE ... CHANGE COLUMN ... COMMENT: one metadata action that changes only documentation. Only such a
  // commit reads `previous`: a refresh's own write can let log cleanup remove the state it would rebuild.
  private def documentsOnly(previous: => Metadata, actions: Vector[Action]): Boolean =
    actions.size == 2 && actions.exists(_.isInstanceOf[CommitInfo]) && actions.exists {
      case m: Metadata =>
        val before = previous
        m.copy(schemaString = before.schemaString, description = before.description) == before &&
        SourceColumns.withoutComments(m.schema) == SourceColumns.withoutComments(before.schema)
      case _ => false
    }

  def compatibleTarget(before: Snapshot, after: Snapshot): Boolean =
    sameTarget(before.metadata, after.metadata) &&
      DeltaSourceChanges.targetMaintenanceUpgrade(before.protocol, after.protocol)

  def provesMaintenance(log: DeltaLog, start: Long, head: Snapshot): Boolean = {
    if (start < 0L || start > head.version) return false
    if (head.version == start) return true
    DeltaCommitClassifier.stateAt(log, start, head).exists { base =>
      compatibleTarget(base, head) && provesInterval(log, start, head.version, None, Some(base))
    }
  }

  /** Whether `head` keeps the rows and the table contract of the `recorded` version: every later commit is proven
    * maintenance, or follows the last RESTORE back to that version. History that log cleanup removed proves nothing;
    * callers decide what its absence means.
    */
  def continuous(log: DeltaLog, recorded: Long, head: Snapshot): Boolean =
    provesMaintenance(log, recorded, head) || recorded >= 0L &&
      DeltaCommitClassifier.unchangedSuffixStart(log, recorded, head.version).exists { restored =>
        restored > recorded && compatibleTarget(StatementSnapshots.version(log, recorded), head) &&
        provesMaintenance(log, restored, head)
      }

  // Where the view's own table stops being provable, for an error that names it.
  private[commands] def unprovenCommit(log: DeltaLog, recorded: Long, head: Snapshot): String =
    if (head.version <= recorded) s"its Delta table is at version ${head.version}, not after version $recorded"
    else
      scala.util
        .Try {
          val base = StatementSnapshots.version(log, recorded)
          val version = (recorded + 1L to head.version)
            .find(end => !provesTargetInterval(log, recorded, end, None, Some(base)))
            .getOrElse(head.version)
          val (at, actions) = log.commits(version, failOnDataLoss = true).next()
          require(at == version)
          val operation = actions.collectFirst { case info: CommitInfo => info.operation }.getOrElse("unknown")
          val changes = actions.collectFirst { case m: Metadata => m }.toSeq.flatMap { m =>
            DeltaSourceChanges.readContractChanges(StatementSnapshots.version(log, version - 1L).metadata, m)
          }
          val detail = if (changes.isEmpty) "" else changes.mkString(": ", ", ", "")
          s"version $version of its Delta table ($operation$detail)"
        }
        .getOrElse(s"the history of its Delta table after version $recorded, which cannot be read in full")

  /** Whether the columns of a view's own table, without their comments, differ between two of its snapshots. */
  private[commands] def columnsChanged(before: Snapshot, after: Snapshot): Boolean =
    SourceColumns.withoutComments(before.metadata.schema) != SourceColumns.withoutComments(after.metadata.schema)

  /** The recovery a refusal of `view` names. A RESTORE TABLE back to the version its last refresh recorded keeps the
    * view incremental only while Delta still holds that version with every file it re-adds, columns `holds` accepts,
    * the table's current column-mapping mode and a protocol a refresh accepts after it, and nothing reads the view:
    * VACUUM deletes the files later commits such as OPTIMIZE retired, RESTORE never downgrades a protocol, Delta
    * cannot take a table back out of column mapping, and a reader of the view's change feed cannot read across the
    * change. DROP and CREATE always rebuild the view, and DROP also drops its readers.
    *
    * @param view  the view, as its errors name it
    * @param meta  the view's recorded state
    * @param head  the latest snapshot of its own table
    * @param holds whether a refresh writes a table with these columns
    */
  private[commands] def recovery(
      spark: SparkSession,
      view: String,
      meta: MvMetadata,
      head: Snapshot,
      holds: StructType => Boolean = _ => true
  ): String = {
    val read = scala.util.Try(MaterializedViewReplacement.readBy(spark, meta)).getOrElse(true)
    val restorable = !read &&
      scala.util
        .Try(DeltaCommitClassifier.stateAt(head.deltaLog, meta.lastVersion, head))
        .toOption
        .flatten
        .exists { state =>
          holds(state.metadata.schema) && state.metadata.columnMappingMode == head.metadata.columnMappingMode &&
          DeltaSourceChanges.targetMaintenanceUpgrade(state.protocol, head.protocol) &&
          scala.util.Try(RefreshCommitEvidence.restorable(spark, state, head)).getOrElse(false)
        }
    if (read) RefreshPolicyTransition.wedgedRecovery(spark, view, meta)
    else if (restorable)
      s"RESTORE TABLE delta.`${meta.location}` TO VERSION AS OF ${meta.lastVersion} keeps the view incremental, " +
        s"or DROP MATERIALIZED VIEW $view and CREATE it again"
    else s"DROP MATERIALIZED VIEW $view and CREATE it again"
  }

  /** The refusal of a refresh whose view's own table holds a commit, after the version its last refresh recorded, that
    * nothing proves keeps that version's rows and table contract: a write outside OpenIVM, or a metadata change that
    * alters how the table is read. A refresh under REFRESH POLICY FULL rewrites its rows from its query, a RESTORE back
    * to the recorded version keeps the view incremental where it can, and DROP and CREATE always rebuild it.
    *
    * @param view the view, as its errors name it
    * @param meta the view's recorded state
    * @param head the latest snapshot of its own table
    */
  private[commands] def unprovenMaintenance(
      spark: SparkSession,
      view: String,
      meta: MvMetadata,
      head: Snapshot
  ): UnprovenTarget =
    new UnprovenTarget(
      "target_maintenance_unproven",
      s"Unproven target maintenance for $view from ${meta.lastVersion} to ${head.version}: " +
        s"${unprovenCommit(head.deltaLog, meta.lastVersion, head)} is not proven to keep the rows and table contract " +
        s"that its last refresh recorded. ${rewrite(spark, view, meta, head)}"
    )

  /** The refusal of a refresh whose own write to `view`'s table, or a commit after that write, is not proven to keep the
    * rows and table contract the refresh wrote: another writer's commit, or a write that changed the table's metadata
    * beyond a read-neutral property, as a writer's configuration can inside the refresh's own commit (#590). The
    * refresh's writes stay committed, but the view still records its last refresh's version and no source cursor
    * advanced. A refresh under REFRESH POLICY FULL rewrites its rows from its query, a RESTORE back to the recorded
    * version keeps the view incremental where it can, and DROP and CREATE always rebuild it.
    *
    * @param view     the view, as its errors name it
    * @param meta     the view's recorded state
    * @param verified the last snapshot of its own table that the refresh proved
    * @param after    the latest snapshot of its own table
    * @param expected the transaction of the refresh's write after `verified`, when it wrote
    */
  private[commands] def unprovenOutput(
      spark: SparkSession,
      view: String,
      meta: MvMetadata,
      verified: Snapshot,
      after: Snapshot,
      expected: Option[TxnMarker]
  ): UnprovenTarget =
    new UnprovenTarget(
      "projection_output_unproven",
      s"Unproven projection output for $view from ${verified.version} to ${after.version}: " +
        s"${unprovenOutputCommit(verified, after, expected)} is not proven to keep the rows and table contract that " +
        "the refresh wrote. A refresh's own write may change only read-neutral table properties, such as " +
        s"${DeltaSourceChanges.AdaptiveFileSize}, and no other writer may commit to the view's table while it " +
        s"refreshes. Stop the writer or setting that made that change. Then ALTER MATERIALIZED VIEW $view SET REFRESH " +
        s"POLICY FULL lets the next refresh rewrite its rows from its query, and ALTER MATERIALIZED VIEW $view SET " +
        s"REFRESH POLICY ${meta.refreshPolicy.sql} after that refresh restores its policy. Alternatively, " +
        s"${recovery(spark, view, meta, after)}. Any write of this refresh stays committed, but the view still records " +
        s"version ${meta.lastVersion}, and no source cursor was advanced."
    )

  // The first commit after `verified` that keeps the refresh's output from being proven, for the error that names it.
  private def unprovenOutputCommit(verified: Snapshot, after: Snapshot, expected: Option[TxnMarker]): String =
    scala.util
      .Try {
        val log = after.deltaLog
        val commits = log
          .commits(verified.version + 1L, failOnDataLoss = true)
          .takeWhile(_._1 <= after.version)
          .map { case (version, actions) => version -> actions.toVector }
          .toVector
        def own(actions: Seq[Action]): Boolean = actions.exists {
          case txn: SetTransaction => expected.contains(TxnMarker(txn.appId, txn.version))
          case _                   => false
        }
        val written = commits.collectFirst { case (version, actions) if own(actions) => version }
        commits
          .find { case (version, _) =>
            val marker = expected.filter(_ => written.exists(_ <= version))
            !provesTargetInterval(log, verified.version, version, marker, Some(verified))
          }
          .map { case (version, actions) =>
            val operation = actions.collectFirst { case info: CommitInfo => info.operation }.getOrElse("unknown")
            val metadata  = actions.collectFirst { case m: Metadata => m }
            val changes =
              metadata.toSeq.flatMap(metadataChanges(StatementSnapshots.version(log, version - 1L).metadata, _)) ++
                actions.collectFirst { case _: Protocol => "a protocol change" }
            val by     = if (own(actions)) "this refresh's " else ""
            val detail = if (changes.isEmpty) "" else changes.mkString(": ", ", ", "")
            s"version $version of its Delta table ($by$operation$detail)"
          }
          .getOrElse {
            if (written.isEmpty && expected.nonEmpty)
              s"its Delta table after version ${verified.version}, which does not hold the refresh's write"
            else s"its Delta table at version ${after.version}"
          }
      }
      .getOrElse(s"the history of its Delta table after version ${verified.version}, which cannot be read in full")

  // What one commit's metadata changed beyond read-neutral properties.
  private def metadataChanges(before: Metadata, after: Metadata): Seq[String] =
    if (DeltaSourceChanges.neutralMetadata(before, after)) Nil
    else {
      // readContractChanges names the Delta properties that change how the table is read; these are the others.
      def others(m: Metadata): Map[String, String] = m.configuration.filter { case (key, _) =>
        val lower = key.toLowerCase(java.util.Locale.ROOT)
        !lower.startsWith("delta.") || lower.startsWith("delta.constraints.")
      }
      val (was, now) = (others(before), others(after))
      val properties = (was.keySet ++ now.keySet).toVector.sorted.collect {
        case key if was.get(key) != now.get(key) =>
          s"$key: ${was.getOrElse(key, "unset")} -> ${now.getOrElse(key, "unset")}"
      }
      val changes = DeltaSourceChanges.readContractChanges(before, after) ++ properties
      if (changes.isEmpty) Seq("table metadata") else changes
    }

  /** The refusal of a refresh of `view` whose own table's log cleanup removed the history after the version its last
    * refresh recorded, so nothing proves its rows did not change since.
    */
  private[commands] def unavailableHistory(
      spark: SparkSession,
      view: String,
      meta: MvMetadata,
      head: Snapshot
  ): UnprovenTarget =
    new UnprovenTarget(
      MvStateLag.HistoryUnavailable,
      s"Unproven target maintenance for $view from ${meta.lastVersion} to ${head.version}: log cleanup removed the " +
        s"history after its last refresh, so nothing proves that its rows did not change. " +
        rewrite(spark, view, meta, head)
    )

  // A refresh under REFRESH POLICY FULL rewrites the rows of a view whose columns still match from its query.
  private def rewrite(spark: SparkSession, view: String, meta: MvMetadata, head: Snapshot): String =
    s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY FULL lets the next refresh rewrite its rows from its query, " +
      s"and ALTER MATERIALIZED VIEW $view SET REFRESH POLICY ${meta.refreshPolicy.sql} after that refresh restores " +
      s"its policy. Alternatively, ${recovery(spark, view, meta, head)}. No source cursor or target rows were advanced."

  /** The refusal of a refresh whose view's own table changed its columns after the version its last refresh recorded,
    * as ALTER TABLE ... ADD COLUMNS or column mapping does. A refresh writes only the columns its definition produces,
    * so no policy rebuilds the table in place: a RESTORE back to the recorded version keeps the view incremental
    * where it can, and DROP and CREATE rebuild it.
    *
    * @param view the view, as its errors name it
    * @param meta the view's recorded state
    * @param head the latest snapshot of its own table
    */
  private[commands] def changedTarget(
      spark: SparkSession,
      view: String,
      meta: MvMetadata,
      head: Snapshot
  ): UnprovenTarget =
    new UnprovenTarget(
      "target_contract_changed",
      s"Materialized view $view cannot refresh: ${unprovenCommit(head.deltaLog, meta.lastVersion, head)} changed the " +
        s"columns of its own Delta table after version ${meta.lastVersion}, which its last refresh recorded, and a " +
        s"refresh writes only the columns its definition produces. ${recovery(spark, view, meta, head)}. No source cursor " +
        "or target rows were advanced."
    )

  /** The refusal of a refresh of `view` whose own table no longer holds exactly the columns, in order, that the
    * refresh writes: each by name under the session's resolver, and by type where `expected` gives one. None while it
    * holds them; a spelling Spark resolves to the same column is no change. A RESTORE recovers the table when the
    * version the view recorded still holds them, and DROP and CREATE always does.
    *
    * @param view     the view, as its errors name it
    * @param meta     the view's recorded state
    * @param head     the latest snapshot of its own table
    * @param expected each column the refresh writes, with its type when the refresh knows it
    */
  private[commands] def changedColumns(
      spark: SparkSession,
      view: String,
      meta: MvMetadata,
      head: Snapshot,
      expected: Seq[(String, Option[DataType])]
  ): Option[UnprovenTarget] = {
    val resolver = spark.sessionState.conf.resolver
    def sameType(a: DataType, b: DataType): Boolean =
      if (spark.sessionState.conf.caseSensitiveAnalysis) DataType.equalsIgnoreNullability(a, b)
      else DataType.equalsIgnoreCaseAndNullability(a, b)
    def holds(schema: StructType): Boolean =
      schema.size == expected.size && schema.fields.zip(expected).forall { case (field, (name, dataType)) =>
        resolver(field.name, name) && dataType.forall(sameType(field.dataType, _))
      }
    val actual = head.metadata.schema
    if (holds(actual)) None
    else {
      val added   = actual.fieldNames.toSeq.filterNot(a => expected.exists(e => resolver(a, e._1)))
      val removed = expected.map(_._1).filterNot(e => actual.fieldNames.exists(resolver(_, e)))
      val retyped = actual.fields.toSeq.flatMap { field =>
        expected
          .find(e => resolver(field.name, e._1))
          .flatMap(_._2)
          .filterNot(sameType(field.dataType, _))
          .map(dataType => s"`${field.name}` is ${field.dataType.sql} where the refresh writes ${dataType.sql}")
      }
      val changes = added.map(c => s"added `$c`") ++ removed.map(c => s"removed `$c`") ++ retyped
      val remedy  = recovery(spark, view, meta, head, holds)
      Some(
        new UnprovenTarget(
          "target_contract_changed",
          s"Materialized view $view cannot refresh: the columns of its own Delta table no longer match the columns " +
            s"the refresh writes (${if (changes.isEmpty) "reordered" else changes.mkString(", ")}), and a refresh " +
            s"writes only the columns its definition produces. $remedy. No source cursor or target rows were advanced."
        )
      )
    }
  }

  private def autoRecovery(meta: MvMetadata, view: String): String =
    if (meta.refreshPolicy == RefreshPolicy.Auto) ""
    else s" once ALTER MATERIALIZED VIEW $view SET REFRESH POLICY AUTO allows it"

  // Auto-compaction can commit before the writer returns. Prove the whole interval, not just its last commit.
  // Without a baseline, a SET or UNSET counts only when it changes nothing but read-neutral properties of the version
  // before it. A metadata-bearing OPTIMIZE needs its exact predecessor.
  def provesTargetInterval(
      log: DeltaLog,
      start: Long,
      end: Long,
      expected: Option[TxnMarker],
      baseline: Option[Snapshot] = None
  ): Boolean = !baseline.exists(_.version != start) && provesInterval(log, start, end, expected, baseline)

  /** [[provesTargetInterval]] from `baseline`, a snapshot with the state of `start` that
    * [[org.openivm.spark.common.DeltaCommitClassifier.stateAt]] returned.
    */
  def provesInterval(
      log: DeltaLog,
      start: Long,
      end: Long,
      expected: Option[TxnMarker],
      baseline: Option[Snapshot]
  ): Boolean = {
    if (start < 0L || end < start || baseline.exists(_.version < start)) return false
    if (start == end) return expected.isEmpty
    // OPTIMIZE preserves logical IDs but allocates fresh base IDs for its output files.
    var highWaterMark = baseline.filter(s => RowId.isSupported(s.protocol)).map { snapshot =>
      RowId.RowTrackingMetadataDomain
        .fromSnapshot(snapshot)
        .map(_.rowIdHighWaterMark)
        .getOrElse(RowId.MISSING_HIGH_WATER_MARK)
    }
    val commits   = log.commits(start + 1L, failOnDataLoss = true)
    var cursor    = start
    var remaining = expected
    var previous  = baseline.map(_.metadata)
    var protocol  = baseline.map(_.protocol)
    while (cursor < end) {
      if (!commits.hasNext) return false
      val (version, entries) = commits.next()
      if (version != cursor + 1L) return false
      val actions    = entries.toVector
      val operations = actions.collect { case info: CommitInfo => info.operation }
      val seal       = DeltaCommitClassifier.isRefreshSeal(actions)
      val clustering = DeltaSourceChanges.clusteringOnly(actions)
      // A commit of metadata and protocol alone changes no row while its metadata keeps the target contract and its
      // protocol only adds support for later writes or V2 checkpoints. Without a baseline that contract is unknown: a
      // commit of one metadata action alone counts only when it changes nothing but read-neutral properties of the
      // version before it, as Fabric's separate V-Order setting does (#726).
      def metadataOnly(): Boolean = {
        val metadata = actions.collect { case m: Metadata => m }
        val upgrades = actions.collect { case p: Protocol => p }
        val compatible = baseline match {
          case Some(base) =>
            actions.size == 1 + metadata.size + upgrades.size && actions.size > 1 &&
            metadata.size <= 1 && metadata.forall(m => sameTarget(base.metadata, m)) &&
            upgrades.size <= 1 && upgrades.forall(p =>
              protocol.exists(DeltaSourceChanges.targetMaintenanceUpgrade(_, p))
            )
          case None =>
            actions.size == 2 && metadata.size == 1 && previous
              .orElse(scala.util.Try(StatementSnapshots.version(log, cursor).metadata).toOption)
              .exists(DeltaSourceChanges.neutralTargetMetadata(_, metadata.head))
        }
        protocol = upgrades.headOption.orElse(protocol)
        compatible
      }
      // The same rewrite as OPTIMIZE: every file action keeps its rows, and the live rows they hold stay equal.
      def rewrite(op: String): Boolean =
        DeltaCommitClassifier.keepsRowCount(actions) && actions.count(_.isInstanceOf[Metadata]) <= 1 &&
          actions.forall {
            case _: CommitInfo     => true
            case file: AddFile     => !file.dataChange
            case file: RemoveFile  => !file.dataChange
            case _: DomainMetadata => highWaterMark.nonEmpty
            case m: Metadata if op != "REORG" =>
              DeltaSourceChanges.neutralMetadata(
                previous.getOrElse(StatementSnapshots.version(log, cursor).metadata),
                m
              )
            case _ => false
          }
      val valid = operations match {
        case Vector("SET TBLPROPERTIES" | "UNSET TBLPROPERTIES")        => metadataOnly()
        case Vector("REORG") if !DeltaCommitClassifier.isPurge(actions) => false
        case Vector(op @ ("OPTIMIZE" | "REORG"))                        => rewrite(op)
        case Vector("CLUSTER BY")                                       => clustering
        // Fabric commits its V-Order compaction as OPTIMIZE_VORDER_FAST_REWRITE.
        case Vector(op) if DeltaCommitClassifier.isOptimize(op) && rewrite(op) => true
        case Vector("VACUUM START") | Vector("VACUUM END")                     => actions.size == 1
        case _ if seal                                                         => true
        case Vector(_)
            if documentsOnly(previous.getOrElse(StatementSnapshots.version(log, cursor).metadata), actions) =>
          true
        // ALTER TABLE ... ADD CONSTRAINT, DROP CONSTRAINT and protocol upgrades commit metadata alone too.
        case Vector(_) if actions.forall {
              case _: CommitInfo | _: Metadata | _: Protocol => true
              case _                                         => false
            } =>
          metadataOnly()
        case _ =>
          val txns = actions.collect { case txn: SetTransaction => TxnMarker(txn.appId, txn.version) }
          if (operations.size > 1 || txns.size != 1 || !remaining.contains(txns.head))
            return false
          remaining = None
          // A writer may record a read-neutral property in the refresh's own write, as Fabric's adaptive file sizing
          // records the size it chose for a table that has none (#590).
          actions.count(_.isInstanceOf[Metadata]) <= 1 && actions.forall {
            case _: CommitInfo | _: SetTransaction | _: AddCDCFile | _: AddFile | _: RemoveFile => true
            case _: DomainMetadata => highWaterMark.nonEmpty
            case m: Metadata =>
              DeltaSourceChanges.neutralMetadata(
                previous.getOrElse(StatementSnapshots.version(log, cursor).metadata),
                m
              )
            case _ => false
          }
      }
      if (!valid) return false
      actions.collectFirst { case m: Metadata => m }.foreach(m => previous = Some(m))
      if (highWaterMark.nonEmpty && !clustering) {
        highWaterMark = verifiedRowHighWaterMark(actions, highWaterMark.get)
        if (highWaterMark.isEmpty) return false
      }
      cursor = version
    }
    remaining.isEmpty
  }

  private def before(meta: MvMetadata): String =
    RewriteLineage.sha256Utf8(meta.properties(Property) + "\n" + meta.properties(ClockedCdf.Property))

  private def normalizedClock(clock: String, signature: String): String =
    s"${clock.takeWhile(_ != '|')}|$signature"

  // Whether an input of `meta` skips change commits, so that its accepted rows keep what those commits removed.
  private def skipsChangeCommits(meta: MvMetadata): Boolean =
    sourceEntries(meta).exists(_.path("skip_change_commits").asBoolean(false))

  /** Whether a skipping input of `meta` keeps a retained chain in the view's OpenIVM state. A lost publication loses
    * that chain's newest segments together with the refresh's intent, so such a stopped refresh can't be published
    * from its write's evidence: a STRICT refresh restores and replays it instead.
    */
  private[commands] def retainsChain(meta: MvMetadata): Boolean = sourceEntries(meta).exists(_.has("history_id"))

  /** Whether a stopped refresh of `meta` can be one that [[restoresStopped]] restores: a skipping input keeps a retained
    * chain, or the view's inputs skip change commits. It reads only the view's metadata.
    */
  private[commands] def mayRestoreStopped(meta: MvMetadata): Boolean = retainsChain(meta) || skipsChangeCommits(meta)

  /** Whether an INCREMENTAL STRICT refresh restores the recorded version of `meta` and replays a stopped refresh rather
    * than publish it from its write's evidence: a skipping input keeps a retained chain (see [[retainsChain]]), or the
    * view's inputs skip change commits and no commit of its table after the recorded version through `head` carries a
    * refresh's intent, as a release before #516 wrote them. Either holds only while the view's state has none of that
    * refresh's intent: a state that still holds it, as after a stop in the same application, publishes the refresh
    * exactly.
    */
  private[commands] def restoresStopped(spark: SparkSession, meta: MvMetadata, head: Snapshot): Boolean =
    !SubscriptionSchemaChange.committed(meta, head) &&
      (retainsChain(meta) || skipsChangeCommits(meta) && !writtenIntent(meta, head)) &&
      RetainedDeltaRows.pending(spark, metaName(meta.name)).isEmpty

  // Whether a commit of `head`'s table after the recorded version of `meta` carries a refresh's intent. A log that
  // cannot be read counts as one, so the refresh keeps the path that refuses.
  private def writtenIntent(meta: MvMetadata, head: Snapshot): Boolean =
    scala.util
      .Try {
        head.deltaLog
          .commits(meta.lastVersion + 1L, failOnDataLoss = true)
          .takeWhile(_._1 <= head.version)
          .map(_._2)
          .toVector
          .flatMap(_.collectFirst { case info: CommitInfo => info })
          .flatMap(_.userMetadata)
          .flatMap(DeltaCommitClassifier.refreshEvidence)
          .exists(fields =>
            fields.get("mv").contains(head.metadata.id) && RefreshCommitEvidence.intentOf(fields).nonEmpty
          )
      }
      .getOrElse(true)

  private def sourceEntries(meta: MvMetadata): Seq[JsonNode] =
    scala.util
      .Try(json.readTree(meta.properties(Property)).get("sources").elements().asScala.toVector)
      .getOrElse(Vector.empty)

  /** Why a refresh of `meta`'s view may refuse with the re-baseline (see [[stoppedRefresh]]): inputs of it skip change
    * commits, and only its own refreshes wrote its table after the version its OpenIVM state records, as when that
    * state was restored from before their publication. A refresh still publishes such a write where it can.
    */
  private[commands] def stopped(spark: SparkSession, meta: MvMetadata): Option[String] =
    if (!skipsChangeCommits(meta)) None
    else
      scala.util
        .Try {
          val target = DeltaLog.forTable(spark, new Path(meta.location))
          val head   = target.update()
          if (
            head.version <= meta.lastVersion ||
            !meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(head.metadata.id)
          ) None
          else
            DeltaCommitClassifier
              .unpublishedRefreshCommits(target, head.metadata.id, meta.lastVersion, head.version)
              .filter(_.nonEmpty)
              .map(commits =>
                s"its refreshes wrote versions ${commits.mkString(", ")} of its table after version " +
                  s"${meta.lastVersion}, which its OpenIVM state records"
              )
        }
        .toOption
        .flatten

  // Per session, the views a CREATE IF NOT EXISTS restated while refreshes of them were stopped, by location, with the
  // version their OpenIVM state recorded and their table's head then.
  private val restated =
    new java.util.WeakHashMap[SparkSession, java.util.concurrent.ConcurrentHashMap[String, (Long, Long)]]()

  private def targetHead(spark: SparkSession, meta: MvMetadata): Option[Long] =
    scala.util.Try(DeltaLog.forTable(spark, new Path(meta.location)).update().version).toOption

  /** Lets the next refresh of `meta`'s view in this session resume the view's inputs where that refresh refuses the
    * re-baseline, as long as its state and table stay as this CREATE IF NOT EXISTS, which restates the view, found
    * them (#518). That refresh still publishes, or restores and replays, the stopped refreshes where it can.
    */
  private[commands] def restate(spark: SparkSession, meta: MvMetadata): Unit =
    targetHead(spark, meta).foreach { head =>
      restated
        .synchronized {
          Option(restated.get(spark)).getOrElse {
            val views = new java.util.concurrent.ConcurrentHashMap[String, (Long, Long)]()
            restated.put(spark, views)
            views
          }
        }
        .put(meta.location, meta.lastVersion -> head)
    }

  /** Whether a refresh of `name` that refuses the re-baseline resumes the view's inputs instead: a CREATE IF NOT EXISTS
    * restated the view in this session, and its state and table are still as that statement found them. Asking takes
    * the permission, so it serves one refresh.
    */
  private[commands] def resumable(spark: SparkSession, name: TableIdentifier): Option[() => Boolean] =
    restated
      .synchronized(Option(restated.get(spark)))
      .filterNot(_.isEmpty)
      .flatMap(views => MvCatalog.lookup(spark, name).flatMap(meta => Option(views.remove(meta.location))))
      .map { case (recorded, head) =>
        () =>
          MvCatalog
            .lookup(spark, name)
            .exists(meta => meta.lastVersion == recorded && targetHead(spark, meta).contains(head))
      }

  /** The intent of the refresh of `meta` that wrote its table after the recorded version, from that write's commit
    * evidence (see [[RefreshCommitEvidence.withIntent]]): OpenIVM state restored from before that refresh's
    * publication holds none of it. It counts only when the refresh started from `meta`'s cut and clock, nothing but
    * maintenance precedes its write (unless it replaces every row), and the target proves that write its own with
    * nothing but maintenance after it, as for an intent this driver prepared.
    */
  private def committedIntent(
      target: DeltaLog,
      meta: MvMetadata,
      tableId: String,
      base: Long,
      lag: Option[MvStateLag]
  ): Option[(String, JsonNode)] =
    if (base <= meta.lastVersion || lag.exists(_.liveVersion != base)) None
    else
      scala.util
        .Try(
          target
            .commits(meta.lastVersion + 1L, failOnDataLoss = true)
            .takeWhile(_._1 <= base)
            .map(_._2)
            .toVector
            .flatMap(_.collectFirst { case info: CommitInfo => info })
            .flatMap(_.userMetadata)
            .flatMap(DeltaCommitClassifier.refreshEvidence)
            .filter(_.get("mv").contains(tableId))
            .flatMap(RefreshCommitEvidence.intentOf)
            .distinct
        )
        .getOrElse(Vector.empty)
        .flatMap(intent => scala.util.Try(intent -> json.readTree(intent)).toOption)
        .find { case (intent, pending) =>
          val start = pending.path("base").asLong(-1L)
          scala.util
            .Try(
              pending.path("table").asText() == tableId && pending.path("before").asText() == before(meta) &&
                meta.lastVersion <= start && start <= base &&
                (pending.path("reason").asText() == Reset ||
                  provesTargetInterval(target, meta.lastVersion, start, None)) &&
                provesTargetInterval(target, start, base, Some(marker(intent, pending)))
            )
            .getOrElse(false)
        }

  /** The refusal of a refresh of `view` when refreshes of it wrote its table
    * after the version its OpenIVM state records and that state cannot publish them, as when it was restored from
    * before they were published. For inputs that skip change commits, a rebuild from current snapshots loses the rows those commits
    * removed, so the refusal names the re-baseline, which keeps them and the view's policy, rather than DROP and
    * CREATE.
    */
  private def stoppedRefresh(
      view: String,
      meta: MvMetadata,
      head: Long,
      why: String,
      rebuild: Option[String] = None
  ): OpenIvmInputRebaselineRequiredException = {
    val recovery =
      if (skipsChangeCommits(meta))
        s"A rebuild from its inputs' current snapshots alone would lose the rows that the change " +
          s"commits its inputs skipped removed${rebuild.fold("")(reason => s", and AUTO refuses it because $reason")}. " +
          s"Nothing was modified. Restore the missing Delta history and retry, or explicitly " +
          s"${OpenIvmInputRebaselineRequiredException.remedy(view)}. ${OpenIvmInputRebaselineRequiredException.Restating}"
      else
        rebuild.fold("")(reason => s"AUTO refuses a rebuild because $reason. ") +
          "Nothing was modified. Restore the unavailable source cut named above and retry. " +
          s"If it cannot be restored, ${OpenIvmInputRebaselineRequiredException.rebaselineRemedy(view)}."
    new OpenIvmInputRebaselineRequiredException(
      view,
      s"Materialized view $view cannot continue from its OpenIVM state: refreshes of it wrote its Delta table after " +
        s"version ${meta.lastVersion}, which that state records, through version $head, and that state cannot " +
        s"publish them: $why. $recovery"
    )
  }

  /** Whether log cleanup removed the first commit that publishing the write `pending` stages must read: the one after
    * the recorded version or, for a staged rebuild, which needs no older history, the one after its start.
    */
  private def publicationCleaned(log: DeltaLog, meta: MvMetadata, pending: JsonNode, head: Long): Boolean = {
    val start = if (pending.path("reason").asText() == Reset) pending.path("base").asLong(-1L) else meta.lastVersion
    start >= 0L && start < head && DeltaCommitClassifier.commitRemoved(log, start + 1L)
  }

  // Older drivers prepared the intent before reading the lookup's old image.
  // A verified AUTO repair may supersede it, never clear it ahead of the new write.
  private[commands] def unwrittenPriorIntent(
      meta: MvMetadata,
      target: Snapshot,
      program: ClockedCdf.Program,
      intent: String
  ): Boolean = {
    val pending = json.readTree(intent)
    val txn     = marker(intent, pending)
    val base    = pending.path("base")
    val version = pending.path("txn")
    val validMarker = version.isMissingNode ||
      (version.isIntegralNumber && version.canConvertToLong && (txn.version >>> 32) == target.version + 1L)
    target.version == meta.lastVersion && program.plan.beforeImagePlans.nonEmpty &&
    pending.path("reason").asText() == program.plan.reason &&
    pending.path("table").asText() == target.metadata.id && pending.path("before").asText() == before(meta) &&
    base.isIntegralNumber && base.canConvertToLong && base.asLong(-1L) == target.version &&
    validMarker && SnapshotFacts.transaction(target, txn.appId).forall(_ < txn.version) &&
    DeltaInputs.definition(Map(Property -> pending.path("cut").asText())) == DeltaInputs.definition(meta.properties) &&
    !program
      .previous(Map(ClockedCdf.Property -> pending.path("clock").asText()))
      .isBefore(program.previous(meta.properties))
  }

  def publishInterceptCascade(spark: SparkSession, previous: MvMetadata, result: Result): Unit = {
    val next = result.meta
    // A consumer records this view under the name its query resolved, which a managed lakehouse spells under the
    // internal database it reports.
    val names = new MvCommandHelper.SourceNames(spark, metaName(next.name))
    val consumers = MvCatalog
      .list(spark)
      .filterNot(m => m.refreshPolicy == RefreshPolicy.Full || m.properties.contains(Property))
      .flatMap(_.sourceTables.filter(names))
      .distinct
    val tableId = next.properties(MvMetadata.TargetDeltaTableIdKey)
    consumers.foreach { source =>
      val end = SourceLedgerEntry(tableId, next.lastVersion)
      SourceChangeLedger.publishCascade(spark, source, previous.lastVersion, end) { start =>
        val changes = DeltaSourceChanges.plan(
          DeltaLog.forTable(spark, new Path(next.location)),
          tableId,
          start,
          next.lastVersion,
          "cdf",
          skip = false,
          managed = true
        )
        if (changes.accepted.isEmpty) None
        else {
          val rows = MvProjectionSource.project(
            changes.read(spark, byteExact = result.exactText),
            spark.table(source).schema,
            Seq("_change_type"),
            MvProjectionSource.outputNames(spark, source)
          )
          Some(rows.withColumn(CdfChangePropagation.SignColumn, NetProjection.changeWeight).drop("_change_type"))
        }
      }
    }
  }

  /** An empty interval need not erase the evidence of the last committed interval. Compare every state/proof field,
    * allowing only that empty report and an absent zero compensation count; retain the original encoding on reuse.
    */
  private def sameIdleInputState(before: String, after: String): Boolean = {
    if (before == after) return true
    val prior      = json.readTree(before)
    val next       = json.readTree(after)
    val oldSources = prior.path("sources").elements().asScala.toVector
    val newSources = next.path("sources").elements().asScala.toVector
    val ranges     = Seq("accepted_ranges", "skipped_ranges", "maintenance_ranges", "overwrites")
    if (oldSources.size != newSources.size) return false
    val idle = oldSources.zip(newSources).forall {
      case (old, node: ObjectNode)
          if old.path("name") == node.path("name") && old.path("version") == node.path("version") &&
            node.path("start_version") == node.path("version") &&
            ranges.forall(k => node.path(k).isArray && node.path(k).size() == 0) &&
            !node.has("skipped_commits") && !node.has("first_skipped") =>
        (ranges ++ Seq("start_version", "skipped_commits", "first_skipped")).foreach { key =>
          Option(old.get(key)) match {
            case Some(value) => node.set[JsonNode](key, value)
            case None        => node.remove(key)
          }
        }
        true
      case _ => false
    }
    next match {
      case node: ObjectNode if !prior.has("skipped_compensation") =>
        val empty = json.createObjectNode().put("generations", 0).put("bytes", 0)
        if (node.path("skipped_compensation") == empty) node.remove("skipped_compensation")
      case _ =>
    }
    idle && prior == next
  }

  private[commands] def result(
      spark: SparkSession,
      meta: MvMetadata,
      cut: CdfCreateSnapshots.Captured,
      version: Long,
      encoded: String,
      clock: String,
      outcome: String,
      reason: Option[String],
      scope: DeltaInputPlan.Scope
  ): Result = {
    val intervals = cut.sources.flatMap { s =>
      val start = meta.changeWatermarks(s.name) match {
        case ChangeWatermark.DeltaVersion(v) => v
        case _                               => throw new IllegalStateException(s"Missing Delta version for ${s.name}")
      }
      require(start <= s.version, "Delta input moved backwards")
      if (s.version == start) None else Some(CdfChangeBatch(s.name, start, s.version))
    }
    val progress = MvMetadata.changeWatermarkProperties(cut.versions.map { case (name, v) =>
      name -> ChangeWatermark.DeltaVersion(v)
    })
    // A cut past a whole-table replacement reads the replacing table from now on. The view's scope keeps hashing the
    // identity the input had when the view subscribed.
    val adopted = CdfCreateSnapshots.adopt(meta.properties, tableIds(encoded))
    val props =
      meta.properties ++ progress ++ Map(Property -> encoded, ClockedCdf.Property -> clock) ++ adopted ++
        scope.replaced ++ SourceHistory.record(spark, cut) ++ SourceHistory.recordTarget(spark, meta, version)
    val published = scope.normalizedClockAndScope.fold(props) { case (signature, portable) =>
      props
        .updated(ClockedCdf.Property, normalizedClock(clock, signature))
        .updated(DeltaInputPlan.PortableProperty, portable)
    }
    Result(meta.copy(lastVersion = version, properties = published), cut, intervals, outcome, reason)
  }

  // The table ID of each input, as a cut records it.
  private[commands] def tableIds(encoded: String): Map[String, String] =
    json
      .readTree(encoded)
      .get("sources")
      .elements()
      .asScala
      .map(node => node.path("name").asText() -> node.path("table_id").asText())
      .toMap

  // Catalog names of one physical Delta table read it at one captured version.
  private[commands] def aligned(captured: CdfCreateSnapshots.Captured): CdfCreateSnapshots.Captured = {
    val shared = captured.sources
      .filter(_.tracked)
      .groupBy(s => MvCommandHelper.normalizeDeltaPath(new Path(s.dataPath)))
      .values
      .filter(_.size > 1)
    shared.foreach(aliases =>
      require(aliases.map(_.tableId).distinct.size == 1, "Delta input aliases changed identity during capture")
    )
    val versions = shared.flatMap(aliases => aliases.map(_.name -> aliases.map(_.version).min)).toMap
    if (versions.forall { case (name, v) => captured.versions(name) == v }) captured
    else captured.atVersions(versions)
  }

  final case class ReviewedCut(pinned: CdfCreateSnapshots.Captured, checked: DeltaInputs.ResetCheck)

  // STRICT may have to RESTORE an unacknowledged target before replay. Check the reset first and replay only
  // this cut; capturing again could reject a newer replacement after RESTORE had already changed the target.
  def beforeRestore(
      spark: SparkSession,
      meta: MvMetadata,
      profile: RefreshProfile,
      expectedScope: Option[String],
      resume: Boolean,
      captured: Option[CdfCreateSnapshots.Captured] = None
  ): Option[ReviewedCut] = {
    // A renamed input must stop even an unguarded replay before it restores the target.
    val query = analyzed(spark, meta)
    if (
      captured.isEmpty && spark.conf.getOption(FeatureGate.SkipOnResetKey).isEmpty &&
      spark.conf.getOption(FeatureGate.SkipAcceptResetKey).isEmpty
    ) return None
    val (sources, schemas, _, _) = MvCommandHelper.collectSourceSchemas(query)
    if (sources != meta.sourceTables) InputViews.otherInputs(spark, meta, query).foreach(throw _)
    require(sources == meta.sourceTables, "Delta input lineage changed")
    val program = DeltaInputs.program(spark, meta.querySql, query, sources, Some(meta))
    val pinned = captured.getOrElse {
      aligned(CdfCreateSnapshots.capture(spark, sources, schemas, Nil, program.plan.frozen))
    }
    captured.foreach { cut =>
      require(
        cut.readsOnlySnapshots && !cut.hasLogicalInputs && cut.versions.keySet == sources.toSet &&
          cut.sources.forall(source => source.tracked && schemas.get(source.name).contains(source.schema)) &&
          !skipsChangeCommits(meta),
        "Supplied refresh cut does not match the exact Delta input subscription"
      )
      cut.verify(spark)
    }
    DeltaInputPlan.validate(spark, expectedScope, Some(DeltaInputs.currentScope(spark, meta, query, pinned)))
    val positions = meta.changeWatermarks.collect { case (name, ChangeWatermark.DeltaVersion(v)) => name -> v }
    SourceHistory.requireMarked(spark, meta, pinned)
    val winner = LatestDistinctSnapshot.textSource(program.plan)
    Some(ReviewedCut(pinned, DeltaInputs.checkResets(spark, meta, query, pinned, positions, winner, profile, resume)))
  }

  /** Refreshes a view with a Delta subscription. `schemaDrift` reports a changed or widened input read and, for an
    * eligible subscription, the cut-specific approval needed to adopt it.
    */
  def run(
      spark: SparkSession,
      meta: MvMetadata,
      query: LogicalPlan,
      lag: Option[MvStateLag],
      profile: RefreshProfile,
      expectedScope: Option[String],
      requireStrictReads: () => Unit,
      recordFingerprint: (TableIdentifier, String, String, Map[String, String]) => Unit,
      staging: AgedCdf,
      schemaDrift: (SourceFingerprint.Verdict, Option[String]) => Throwable,
      reviewed: Option[ReviewedCut],
      resume: Boolean = false,
      fullSample: Boolean = false
  ): Result =
    try
      refresh(
        spark,
        meta,
        query,
        lag,
        profile,
        expectedScope,
        requireStrictReads,
        recordFingerprint,
        staging,
        schemaDrift,
        reviewed,
        resume,
        fullSample
      )
    catch {
      case change: DeltaSourceChanges.ReadContractChange if change.subscription.isEmpty =>
        throw input(spark, meta, change.path).fold(change)(
          change.named(metaName(meta.name), _, MaterializedDropPolicy.warning(spark, meta))
        )
      case replaced: DeltaSourceChanges.IncompatibleReplacement if replaced.subscription.isEmpty =>
        throw input(spark, meta, replaced.path).fold(replaced)(
          replaced.named(metaName(meta.name), _, MaterializedDropPolicy.warning(spark, meta))
        )
      case recreated: DeltaSourceChanges.RecreatedTable if recreated.subscription.isEmpty =>
        throw input(spark, meta, recreated.path).fold(recreated)(
          recreated.named(metaName(meta.name), _, MaterializedDropPolicy.warning(spark, meta))
        )
    }

  // The input of `meta` that reads the Delta table at `path`.
  private def input(spark: SparkSession, meta: MvMetadata, path: String): Option[String] = {
    val location = MvCommandHelper.normalizeDeltaPath(new Path(path))
    meta.sourceTables.find { source =>
      scala.util
        .Try(DeltaTableVersion.deltaLogOption(spark, source))
        .toOption
        .flatten
        .exists(log => MvCommandHelper.normalizeDeltaPath(log.dataPath) == location)
    }
  }

  /** An unresolved column can be a renamed input or an incompatible whole-table replacement. */
  def analyzed(spark: SparkSession, meta: MvMetadata): LogicalPlan =
    try StatementSnapshots.analysis(spark, meta.querySql)
    catch {
      case unresolved: AnalysisException =>
        throw inputChange(spark, meta, unresolved, diagnoseRead = true).getOrElse(unresolved)
    }

  // Reuse the planner on failure only: a missing column prevents the ordinary query-based contract check.
  private def inputChange(
      spark: SparkSession,
      meta: MvMetadata,
      cause: Throwable,
      diagnoseRead: Boolean = false
  ): Option[IllegalArgumentException] = {
    val read = SourceReadColumns.recorded(meta).map(_.read).getOrElse(Map.empty)
    json
      .readTree(meta.properties(Property))
      .get("sources")
      .elements()
      .asScala
      .map { node =>
        val name  = node.path("name").asText()
        val start = node.path("version").asLong(-1L)
        scala.util.Try {
          val log = DeltaLog.forTable(spark, new Path(node.path("path").asText()))
          val end = log.update().version
          if (start >= 0L && start < end)
            DeltaSourceChanges.plan(
              log,
              node.path("table_id").asText(),
              start,
              end,
              "log",
              node.path("skip_change_commits").asBoolean(),
              node.path("managed").asBoolean(),
              read.get(name)
            )
        } match {
          case scala.util.Failure(replaced: DeltaSourceChanges.IncompatibleReplacement) =>
            Some(replaced.named(metaName(meta.name), name, MaterializedDropPolicy.warning(spark, meta)))
          case scala.util.Failure(changed: DeltaSourceChanges.ReadContractChange) if diagnoseRead =>
            Some(changed.named(metaName(meta.name), name, MaterializedDropPolicy.warning(spark, meta)))
          case _ => None
        }
      }
      .collectFirst { case Some(change) =>
        change.initCause(cause)
        change
      }
  }

  final case class FieldChange(path: String, before: Option[String], after: Option[String]) {
    def detail: String = s"$path: ${before.getOrElse("<absent>")} -> ${after.getOrElse("<absent>")}"
  }
  final case class SchemaChange(input: String, version: Long, fields: Vector[FieldChange]) {
    def detail: String = s"Delta input $input at version $version: ${fields.map(_.detail).mkString(", ")}"
  }

  // A protocol upgrade can precede the widening. Report the metadata commit that changed the read field,
  // not the first protocol change or the version of a later append.
  def changedFields(
      spark: SparkSession,
      meta: MvMetadata,
      expandedRead: Option[Map[String, Set[String]]] = None
  ): Seq[SchemaChange] = {
    def fields(before: StructType, after: StructType, prefix: String): Vector[FieldChange] = {
      val old = before.fields.map(f => f.name -> f.dataType).toMap
      val now = after.fields.map(f => f.name -> f.dataType).toMap
      (before.fieldNames.toVector ++ after.fieldNames).distinct.flatMap { name =>
        val path = prefix + "`" + name.replace("`", "``") + "`"
        (old.get(name), now.get(name)) match {
          case (Some(a: StructType), Some(b: StructType)) => fields(a, b, path + ".")
          case (a, b) if a.map(_.sql) != b.map(_.sql) =>
            Vector(FieldChange(path, a.map(_.sql), b.map(_.sql)))
          case _ => Vector.empty
        }
      }
    }
    val read = expandedRead.orElse(SourceReadColumns.recorded(meta).map(_.read)).getOrElse(Map.empty)
    json.readTree(meta.properties(Property)).get("sources").elements().asScala.toVector.flatMap { node =>
      val name                   = node.path("name").asText()
      val start                  = node.path("version").asLong(-1L)
      val id                     = node.path("table_id").asText()
      def projected(m: Metadata) = SourceColumns.readOnly(m.schema, read.get(name))
      try {
        val log  = DeltaLog.forTable(spark, new Path(node.path("path").asText()))
        val head = StatementSnapshots.latest(log)
        if (start < 0 || start >= head.version || head.metadata.id != id) None
        else {
          val base = StatementSnapshots.version(log, start).metadata
          if (base.id != id) None
          else
            log
              .commits(start + 1L, failOnDataLoss = true)
              .takeWhile(_._1 <= head.version)
              .flatMap { case (version, actions) => actions.collect { case m: Metadata => version -> m } }
              .takeWhile(_._2.id == id)
              .map { case (version, m) => version -> fields(projected(base), projected(m), "") }
              .collectFirst {
                case (version, diff) if diff.nonEmpty =>
                  SchemaChange(name, version, diff)
              }
        }
      } catch {
        case NonFatal(e) =>
          logWarning(s"Could not resolve schema history for Delta input $name", e)
          None
      }
    }
  }

  private def refresh(
      spark: SparkSession,
      meta: MvMetadata,
      query: LogicalPlan,
      lag: Option[MvStateLag],
      profile: RefreshProfile,
      expectedScope: Option[String],
      requireStrictReads: () => Unit,
      recordFingerprint: (TableIdentifier, String, String, Map[String, String]) => Unit,
      staging: AgedCdf,
      schemaDrift: (SourceFingerprint.Verdict, Option[String]) => Throwable,
      reviewed: Option[ReviewedCut],
      resume: Boolean,
      fullSample: Boolean
  ): Result = {
    val view                     = metaName(meta.name)
    val (sources, schemas, _, _) = MvCommandHelper.collectSourceSchemas(query)
    if (sources != meta.sourceTables) InputViews.otherInputs(spark, meta, query).foreach(throw _)
    require(sources == meta.sourceTables, "Delta input lineage changed")
    val inventory  = MvCatalog.list(spark)
    val upstream   = MvCommandHelper.upstreamMvsByQualifiedSource(spark, sources, inventory)
    val identities = upstream.map { case (s, m) => s -> MvCatalog.mvIdentity(m) }
    // The subscription's identity covers the input columns its view recorded, so a read set stays as recorded.
    SourceFingerprint.verify(spark, meta, schemas, identities, () => query, narrow = false) match {
      case SourceFingerprint.Current(fingerprint, properties, _) =>
        if (fingerprint != meta.sourceSchemaFingerprint || properties.nonEmpty)
          recordFingerprint(meta.name, meta.sourceSchemaFingerprint, fingerprint, properties)
      case drift =>
        def refuse(hint: Option[String]): Nothing = {
          val refused = schemaDrift(drift, hint)
          throw inputChange(spark, meta, refused).getOrElse(refused)
        }
        drift match {
          case _: SourceFingerprint.Changed | _: SourceFingerprint.Widened
              if !resume && reviewed.isEmpty && upstream.isEmpty &&
                skipsChangeCommits(meta) && SubscriptionSchemaChange.supported(query) =>
            return SubscriptionSchemaChange.adopt(
              spark,
              meta,
              query,
              schemas,
              profile,
              expectedScope,
              requireStrictReads,
              inventory,
              refuse
            )
          case _ => refuse(None)
        }
    }
    val program = DeltaInputs.program(spark, meta.querySql, query, sources, Some(meta))
    if (program.plan.isInstanceOf[AnyRowsLimit]) requireStrictReads()
    val target          = DeltaLog.forTable(spark, new Path(meta.location))
    val snapshot        = target.update()
    val tableId         = snapshot.metadata.id
    val sameTable       = meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(tableId)
    val rewrittenTarget = SourceHistory.targetChanged(meta, snapshot)
    if (rewrittenTarget && (!lag.exists(_.historyChanged) || (meta.refreshPolicy != RefreshPolicy.Auto && !resume)))
      throw MvStateLag.rewritten(view)
    val columns = snapshot.metadata.schema.fields.map(f => f.name -> f.dataType).toSeq
    val planned = program.plan.frozen.output.map(a => a.name -> a.dataType)
    val holds   = ClockedCdf.sameColumns(columns, planned)
    // Columns changed on the view's own table after its last refresh, by ALTER TABLE ... ADD COLUMNS for example.
    if (sameTable && !holds && snapshot.version > meta.lastVersion)
      throw changedTarget(spark, view, meta, snapshot)
    require(
      sameTable &&
        snapshot.metadata.configuration
          .get(Property)
          .exists(saved => DeltaInputs.definition(Map(Property -> saved)) == DeltaInputs.definition(meta.properties)) &&
        meta.refreshType == program.plan.refreshType && holds,
      "Delta subscription target or maintenance plan changed"
    )
    // Consumers read the view's own change feed: a write without it would hide its rows from them.
    if (!CdfChangePropagation.logHasCdf(target))
      throw new UnprovenTarget(
        "target_change_feed_disabled",
        s"The change data feed of materialized view $view is disabled on its Delta table. After ALTER TABLE " +
          s"delta.`${meta.location}` SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true'), a refresh rebuilds " +
          s"it from its inputs' current snapshots${autoRecovery(meta, view)}. No source cursor or target rows were " +
          "advanced."
      )
    val separate  = FeatureGate.deltaCatalogEnabled(spark)
    val positions = meta.changeWatermarks.collect { case (name, ChangeWatermark.DeltaVersion(v)) => name -> v }
    val consumed  = CdfWatermarkCatalog.getAll(spark, view, sources)
    require(
      positions.keySet == sources.toSet && (if (separate)
                                              consumed.forall { case (s, v) => v >= 0 && v <= positions(s) }
                                            else consumed == positions),
      "Delta input watermark and MV state disagree"
    )
    val pinned = reviewed.map(_.pinned).getOrElse {
      CommandConcurrencyInjection.maybePauseBeforeRefreshCapture()
      aligned(CdfCreateSnapshots.capture(spark, sources, schemas, Nil, program.plan.frozen))
    }
    SourceHistory.requireMarked(spark, meta, pinned)
    // A whole-table replacement since the last refresh resets its input, so no proof of the rows it replaced applies.
    val replaced = {
      val recorded = tableIds(meta.properties(Property))
      pinned.sources.exists(s => recorded.get(s.name).exists(_ != s.tableId))
    }
    // Only an idle cut needs no file reads: this refresh's captured versions and every cursor
    // equal the committed vector, and no clock or state recovery can publish.
    if (lag.nonEmpty || EvaluationClock.dependsOn(query) || pinned.versions != positions || consumed != positions)
      requireStrictReads()
    val previous = program.previous(meta.properties)
    val scope    = DeltaInputs.currentScope(spark, meta, query, pinned)
    DeltaInputPlan.validate(spark, expectedScope, Some(scope))
    val winner = LatestDistinctSnapshot.textSource(program.plan)
    // An older engine could advance an exact cursor without decoding a change row. Such a cut
    // is used only after the stored target matches the query at that cut, read byte-exactly.
    val legacyExact   = DeltaInputs.unmarkedExact(meta.properties(Property), winner)
    val windowSources = pinned.sources.filter(program.plan.textWindow).map(_.name).toSet
    // Only without a skipping input are the rows a cut accepted its inputs' snapshots, which later drivers can name.
    val durable = !skipsChangeCommits(meta) && program.proofQuery.isEmpty
    def windowCut(inputs: CdfCreateSnapshots.Captured, clock: String, encoded: String) =
      new ExactTextCdf.ClockedWindow(
        spark,
        meta,
        inputs,
        clock,
        Some(encoded),
        durableGroups = durable,
        definition = program.definition
      )
    lazy val priorWindow =
      windowCut(pinned.atVersions(positions), meta.properties(ClockedCdf.Property), meta.properties(Property))
    lazy val priorProven = priorWindow.known || {
      val recorded = priorWindow.groupedRecorded(snapshot)
      if (recorded) priorWindow.remember(meta.lastVersion)
      recorded
    }
    val proveWindow = !replaced && program.proofQuery.isEmpty &&
      DeltaInputs.advancedWindowCdf(meta.properties(Property), windowSources) && !priorProven
    // Only a lenient baseline needs the retained seed files again. The window probe changes
    // non-skipping CDF reads; its proof uses the verified logical bag for any skipping peer.
    def validate(encoded: String, provenExact: Boolean = false, recoveryClock: Option[Long] = None) =
      DeltaInputs.validateRecorded(
        spark,
        view,
        query,
        DeltaInputs.recordedReads(meta, query),
        pinned,
        encoded,
        scope.digest,
        winner,
        program.proofQuery.nonEmpty && !replaced,
        provenExact,
        recoveryClock
      )
    lazy val committed = validate(meta.properties(Property), legacyExact)()
    if (winner.nonEmpty || program.proofQuery.nonEmpty || windowSources.nonEmpty)
      require(committed.versions == positions, "Delta input cursor differs from the committed cut")
    // The recorded rows, read at the head when proven maintenance kept them there: log cleanup may have removed
    // the recorded version's commit (#315).
    lazy val stored = MvStateLag.readVersion(meta, snapshot)
    lazy val proveWindowBaseline: Unit =
      if (proveWindow) {
        profile.timeStep("stored_rows_proof") {
          ClockedCdf.verifyBaseline(spark, DeltaInputs.expanded(query), previous, committed, snapshot, stored)
        }
        priorWindow.remember(meta.lastVersion)
      }
    lazy val proveExact: Unit =
      if (!replaced && legacyExact && program.proofQuery.isEmpty) {
        requireStrictReads()
        ClockedCdf.verifyBaseline(spark, DeltaInputs.expanded(query), previous, committed, snapshot, stored)
      }
    val base = snapshot.version
    val prepared =
      if (rewrittenTarget || (!separate && lag.isEmpty && base == meta.lastVersion)) None
      else RetainedDeltaRows.pending(spark, view).map(intent => intent -> json.readTree(intent))
    // OpenIVM state restored from before a refresh's publication holds none of its intent, but its write's evidence
    // does. STRICT also needs that proof for ordinary inputs: it cannot rebuild an unproven target.
    lazy val skipping = skipsChangeCommits(meta)
    val recovered =
      if (
        rewrittenTarget || prepared.nonEmpty || lag.isEmpty ||
        (!skipping && !program.plan.isInstanceOf[AnyRowsLimit] && meta.refreshPolicy != RefreshPolicy.IncrementalStrict)
      )
        None
      else committedIntent(target, meta, tableId, base, lag)
    val staged = prepared.orElse(recovered)
    val published = staged.filter { case (_, pending) =>
      separate && pending.path("table").asText() == tableId && pending.path("cut").asText() == meta.properties(
        Property
      ) &&
      pending.path("published_clock").asText(pending.path("clock").asText()) == meta.properties(ClockedCdf.Property)
    }
    val recovering      = lag.nonEmpty || (published.isEmpty && staged.exists(_._2.path("base").asLong(-1L) != base))
    lazy val maintained = continuous(target, meta.lastVersion, snapshot)
    // Rows of a table this refresh cannot prove are rebuilt, never read as the view's old state.
    val unprovenTarget = if (recovering) staged.isEmpty else !maintained
    lazy val exactText = DeltaInputs.exactCdf(meta) && ExactTextCdf.applies(meta, query)
    // Rows that are not Spark's result of the definition at the committed cut, such as rows an earlier build wrote,
    // cannot be proven either (#363).
    var changedRows = Option.empty[ExactTextCdf.StoredRowsChanged]
    // Nor can rows at a cut whose files VACUUM removed (#413).
    var unreadableCut = Option.empty[String]
    val exact =
      if (
        !replaced && !unprovenTarget &&
        (lag.nonEmpty || base != meta.lastVersion || pinned.versions != positions || consumed != positions) &&
        exactText
      ) {
        require(committed.versions == positions, "Delta input cursor differs from the committed cut")
        val cut = new ExactTextCdf.Cut(meta, pinned, snapshot)
        try {
          profile.timeObservedStepWith("stored_rows_proof", "")(cut.verify(spark, query, stored, positions))(identity)
          Some(cut)
        } catch {
          case changed: ExactTextCdf.StoredRowsChanged =>
            changedRows = Some(changed)
            None
          case NonFatal(missing) if CdfChangeAvailability.isChangeDataUnavailable(missing) =>
            unreadableCut = Some(CdfChangeAvailability.unreadableCut(missing))
            None
        }
      } else None
    // A subscription's committed logical rows include retained deletes. Replaying the
    // physical source versions instead would report those accepted rows as corruption.
    // Current source snapshots do not represent rows a skip-listed subscription accepted.
    val proveGroups = program.proveGroups && !exactText && program.proofQuery.isEmpty && !skipping
    if (
      proveGroups && !replaced && !recovering && !unprovenTarget && !priorProven &&
      (pinned.versions != positions || EvaluationClock.dependsOn(query))
    ) {
      require(committed.versions == positions, "Delta input cursor differs from the committed cut")
      try {
        profile.timeStep("stored_rows_proof") {
          ClockedCdf.verifyBaseline(
            spark,
            DeltaInputs.expanded(query),
            previous,
            committed,
            snapshot,
            stored,
            storedProof = true
          )
        }
        priorWindow.remember(meta.lastVersion)
      } catch {
        case changed: ExactTextCdf.StoredRowsChanged => changedRows = Some(changed)
        case NonFatal(missing) if CdfChangeAvailability.isChangeDataUnavailable(missing) =>
          unreadableCut = Some(CdfChangeAvailability.unreadableCut(missing))
      }
    }
    val unprovenRows = unprovenTarget || changedRows.nonEmpty || unreadableCut.nonEmpty
    val exactOutput =
      program.plan.isInstanceOf[AnyRowsLimit] || exact.nonEmpty || windowSources.nonEmpty || unprovenRows && exactText
    lazy val checkChild = LatestDistinctSnapshot.textOutput(program.plan) &&
      RefreshPolicyTransition.consumers(spark, meta, inventory).nonEmpty
    lazy val checkWinner: Option[CdfCreateSnapshots.Captured => Unit] =
      if (!checkChild) None
      else
        Some { proposed =>
          val old = StatementClockProjection.previousRows(spark, meta.copy(lastVersion = base))
          LatestDistinctSnapshot.requireReadableCascade(old, proposed.initialRows(spark, program.plan.frozen))
        }
    DeltaInputPlan.publication(expectedScope, meta).foreach { publication =>
      require(lag.isEmpty && base == meta.lastVersion, "Cannot republish an altered target")
      return Result(
        meta,
        committed,
        Nil,
        publication.outcome,
        publication.reason,
        republish = true,
        recovered = publication.recovered
      )
    }
    var superseded = Option.empty[String]
    // RESUME INPUTS replaces every row of the view from its inputs' current snapshots, so it needs no proof of the history
    // before it, and supersedes a staged write, including one its write's evidence recorded.
    val inputResumeReason = if (resume && skipping) DeltaInputs.resumeReason(spark, meta) else None
    val unproven = if (resume) {
      superseded = staged.map(_._1)
      if (skipping) staged.nonEmpty || unprovenRows || inputResumeReason.nonEmpty else true
    } else
      staged match {
        // Nothing proves the rows a staged write started from once log cleanup removed that history (#327). A rebuild
        // replaces the write, so only AUTO rebuilds; other policies refuse before writing.
        case Some((intent, pending)) if recovering && publicationCleaned(target, meta, pending, base) =>
          superseded = Some(intent)
          true
        case Some((intent, pending)) if recovering =>
          val start = pending.path("base").asLong(-1L)
          // A rebuild replaces every row, so it needs no proof of the history before it.
          val reset        = pending.path("reason").asText() == Reset
          lazy val written = provesTargetInterval(target, start, base, Some(marker(intent, pending)))
          require(
            pending.path("table").asText() == tableId && pending.path("before").asText() == before(meta) &&
              lag.forall(_.liveVersion == base) && meta.lastVersion <= start && start <= base &&
              (reset || provesTargetInterval(target, meta.lastVersion, start, None)) &&
              (written || ((lag.isEmpty || reset) && provesTargetInterval(target, start, base, None))),
            s"Unproven Delta input publication for $view"
          )
          try {
            val encoded    = pending.get("cut").asText()
            val clock      = pending.get("clock").asText()
            val preparedAt = program.previous(Map(ClockedCdf.Property -> clock))
            require(
              DeltaInputs.definition(Map(Property -> encoded)) == scope.digest,
              "Recovered Delta input definition changed"
            )
            // A prior reclaim may have removed unwritten segments before clearing the intent.
            // Recollect from the committed vector unless our exact transaction needs finalizing.
            if (written) {
              // An older engine could prepare an exact cut past its seed without decoding a row.
              // Only its own transaction wrote the target, so the target must match that cut.
              val preparedExact  = DeltaInputs.unmarkedExact(encoded, winner)
              val preparedWindow = DeltaInputs.advancedWindowCdf(encoded, windowSources)
              val recoveryClock  = recovered.map(_ => DateTimeUtils.instantToMicros(program.now))
              val restoredCut = recoveryClock.fold(encoded) { at =>
                DeltaInputs.recoverRaisedCopies(spark, meta, query, pinned, encoded, winner, at)
              }
              val restored = validate(restoredCut, preparedExact, recoveryClock)()
              exact.foreach(c => c.verify(spark, query, base, restored.versions))
              if ((preparedExact || preparedWindow || restoredCut != encoded) && program.proofQuery.isEmpty) {
                requireStrictReads()
                ClockedCdf.verifyBaseline(spark, DeltaInputs.expanded(query), preparedAt, restored, snapshot, base)
              }
              if (checkChild) {
                requireStrictReads()
                LatestDistinctSnapshot.requireReadableCascade(
                  StatementClockProjection.previousRows(spark, meta),
                  StatementClockProjection.previousRows(spark, meta.copy(lastVersion = base))
                )
              }
              program.proofQuery.foreach { original =>
                ClockedCdf.verifyBaseline(spark, original, preparedAt, restored, snapshot, base)
              }
              val reason = pending.get("reason").asText()
              val (outcome, decision) =
                if (pending.path(Recovery).asText() == StateLag) Full -> StateLag
                else if (pending.path(Recovery).asText() == Resumed) Full -> Resumed
                else if (pending.path(Recovery).asText() == RefreshCostGuard.Reason) Full -> RefreshCostGuard.Reason
                else if (reason == Reset) Repair -> reason
                else "incremental_executed"      -> reason
              return result(spark, meta, restored, base, restoredCut, clock, outcome, Some(decision), scope)
                .copy(exactText = exactOutput, recovered = true)
            }
          } catch {
            case regression: RetainedFloor.Regression => throw regression
            // Its write's evidence names a cut whose retained rows this state lacks, such as a chain the lost
            // publication held, or that no longer proves the rows it wrote.
            case NonFatal(cause) if recovered.nonEmpty =>
              throw stoppedRefresh(
                view,
                meta,
                base,
                s"the cut their last write recorded does not prove the rows it wrote (${cause.getMessage})"
              )
          }
          // An unwritten rebuild leaves the history it was to replace.
          if (reset && !maintained) superseded = Some(intent)
          superseded.nonEmpty
        case _ => unprovenRows
      }
    // Recover the sealed cut before checking consent for later changes, still before any rebuild or reclamation.
    val checked = reviewed
      .map(_.checked)
      .getOrElse(DeltaInputs.checkResets(spark, meta, query, pinned, positions, winner, profile, resume))
    val previousMicros = if (EvaluationClock.dependsOn(query)) Some(DateTimeUtils.instantToMicros(previous)) else None
    // History the view's own table cannot prove leaves no baseline to extend. Only AUTO and RESUME INPUTS may rebuild it.
    // When this view's own refreshes wrote every commit that changed its table since its recorded version, as when
    // OpenIVM state was restored from before their publication, a refusal names the re-baseline, which keeps the rows
    // its skipping inputs accepted and the view's policy.
    lazy val ownStopped =
      skipping && lag.nonEmpty && changedRows.isEmpty && unreadableCut.isEmpty &&
        scala.util
          .Try(DeltaCommitClassifier.unpublishedRefreshCommits(target, tableId, meta.lastVersion, base))
          .toOption
          .flatten
          .exists(_.nonEmpty)
    val rebuild =
      if (!unproven) None
      else {
        DeltaInputs.requireHistory(view, meta.properties(Property))
        lazy val detail = changedRows
          .map(_.getMessage)
          .orElse(unreadableCut)
          .getOrElse(
            s"${unprovenCommit(target, meta.lastVersion, snapshot)} is not proven to keep the rows of " +
              s"version ${meta.lastVersion}"
          )
        lazy val rebuildRefusal = {
          val changedSources = pinned.sources.iterator.collect {
            case source if positions.get(source.name).exists(_ < source.version) => source.name
          }.toSet
          if (DeltaInputs.hasGroupedSkipChangeInput(meta, query, changedSources))
            Some("a grouped view over skipChangeCommits=true inputs cannot be rebuilt from current snapshots")
          else
            DeltaInputs.rebuildRefusal(
              spark,
              meta,
              snapshot,
              query,
              pinned,
              program,
              winner,
              checkWinner,
              legacyExact,
              superseded
            )
        }
        if (meta.refreshPolicy != RefreshPolicy.Auto && !resume) {
          val refusal = rebuildRefusal
          // The re-baseline keeps the rows its skipping inputs accepted and the view's policy, whether or not AUTO could
          // rebuild it.
          if (ownStopped) throw stoppedRefresh(view, meta, base, s"$StateLag ($detail)", refusal)
          val recovery = refusal match {
            case Some(reason) =>
              s"AUTO cannot rebuild it because $reason; ${RefreshPolicyTransition.wedgedRecovery(spark, view, meta)}"
            case None =>
              val compensation = if (skipping) ", compensating for skipped commits" else ""
              s"${OpenIvmInputRebaselineRequiredException.remedy(view)} rebuilds it once$compensation without changing " +
                s"its ${meta.refreshPolicy.sql} policy"
          }
          throw new UnprovenTarget(
            StateLag,
            s"${meta.refreshPolicy.sql} refuses a full refresh of $view: $StateLag ($detail). $recovery. " +
              "No source cursor or target rows were advanced."
          ) with InputRebaselineRequired
        }
        if (meta.refreshPolicy == RefreshPolicy.Auto && !resume && skipping)
          rebuildRefusal.foreach(reason =>
            throw new UnprovenTarget(
              StateLag,
              s"AUTO cannot rebuild $view after $StateLag ($detail) because $reason. " +
                "No source cursor or target rows were advanced."
            )
          )
        requireStrictReads()
        val intervals = pinned.sources.flatMap { s =>
          val start = positions(s.name)
          if (start == s.version) None else Some(CdfChangeBatch(s.name, start, s.version))
        }
        profile.timeStep("delta_input_cut") {
          DeltaInputs.rebuildAfterUnavailablePrior(
            spark,
            meta,
            snapshot,
            query,
            pinned,
            previousMicros,
            intervals,
            program,
            winner,
            checkWinner,
            legacyExact,
            superseded,
            resume
          )
        } match {
          case Right(cut) =>
            Some(
              cut.copy(recoveryReason =
                Some(if (resume) Resumed else if (rewrittenTarget) MvStateLag.HistoryChanged else StateLag)
              )
            )
          case Left(reason) if resume =>
            throw new IllegalStateException(
              s"Resuming the inputs of $view from their current snapshots cannot re-cut them because $reason; DROP " +
                s"MATERIALIZED VIEW $view and CREATE it again. No source cursor or target rows were advanced."
            )
          case Left(reason) if ownStopped =>
            throw stoppedRefresh(view, meta, base, s"$StateLag ($detail)", Some(reason))
          case Left(reason) =>
            throw new UnprovenTarget(
              StateLag,
              s"AUTO cannot rebuild $view after $StateLag ($detail) because $reason; DROP MATERIALIZED VIEW $view " +
                "and CREATE it again. No source cursor or target rows were advanced."
            )
        }
      }
    // The Delta catalog commits the authoritative vector before its separate watermark table.
    // A retry may see that cut and its old RocksDB intent together, even after later maintenance.
    var deferredRepair = Map.empty[String, Long]
    if (separate && rebuild.isEmpty) {
      val behind = positions.filter { case (s, v) => !consumed.get(s).contains(v) }
      if (behind.nonEmpty || published.nonEmpty) {
        require(committed.versions == positions, "Delta input cursor differs from the committed cut")
        // A replaced input no longer holds the committed cut's table; its history proves the replacement below.
        if (!replaced) committed.verify(spark)
        proveExact
        proveWindowBaseline
        val resume = published.flatMap { case (intent, pending) =>
          val start = pending.path("base").asLong(-1L)
          require(
            start == meta.lastVersion || provesTargetInterval(
              target,
              start,
              meta.lastVersion,
              Some(marker(intent, pending))
            ),
            "Unproven published Delta input transaction"
          )
          if (start < meta.lastVersion && behind.nonEmpty) Some(pending.get("reason").asText()) else None
        }
        if (resume.nonEmpty) CdfWatermarkCatalog.putAll(spark, view, behind)
        else deferredRepair = behind
        resume.foreach { reason =>
          return Result(
            meta.copy(lastVersion = base),
            committed,
            Nil,
            if (reason == Reset) Repair else "incremental_executed",
            Some(reason),
            exactText = exactOutput,
            recovered = true
          )
        }
      }
    }
    def finishQuiet(completed: Result, recoveryFree: Boolean): Result = {
      val quiet = completed.outcome == "no_pending_deltas" && staged.isEmpty && deferredRepair.isEmpty &&
        recoveryFree && !resume && lag.isEmpty && !EvaluationClock.dependsOn(query)
      val properties =
        if (quiet && sameIdleInputState(meta.properties(Property), completed.meta.properties(Property)))
          completed.meta.properties.updated(Property, meta.properties(Property))
        else completed.meta.properties
      // A clock-independent definition at the identical cut has no new state to publish. Keep its last evaluated
      // clock only after all source, target and scope proofs; changing any other property still finalizes.
      val unchanged = quiet && completed.meta.copy(
        properties = properties ++ meta.properties.get(ClockedCdf.Property).map(ClockedCdf.Property -> _)
      ) == meta && RetainedDeltaRows.pending(spark, view).isEmpty
      if (unchanged) completed.copy(meta = meta, unchangedState = true) else completed
    }
    // An idle cut publishes no rows and no cursor, so it keeps an unproven legacy vector as recorded.
    val idle = rebuild.isEmpty && lag.isEmpty && !EvaluationClock.dependsOn(query) && pinned.versions == positions &&
      consumed == positions && published.isEmpty
    if (legacyExact && idle) {
      committed.verify(spark)
      scope.verifyRoots(spark)
      return finishQuiet(
        result(
          spark,
          meta,
          committed,
          base,
          meta.properties(Property),
          program.state(ClockedCdf.Property),
          "no_pending_deltas",
          None,
          scope
        ),
        recoveryFree = rebuild.isEmpty
      )
    }
    if (rebuild.isEmpty) proveExact
    var cut = rebuild.getOrElse(profile.timeStep("delta_input_cut") {
      try
        DeltaInputs.collect(
          spark,
          meta,
          query,
          pinned,
          previousMicros,
          program,
          snapshot,
          winner,
          checkWinner,
          legacyExact,
          exactText = exact.nonEmpty || program.plan.isInstanceOf[AnyRowsLimit],
          staging = Some(staging),
          checked = checked.plans,
          resume = resume
        )
      catch {
        case failure: OpenIvmInputRebaselineRequiredException
            if !unproven && !replaced && failure.getCause.isInstanceOf[DeltaInputs.MissingDeltaInputHistoryException] &&
              spark.conf.get(FeatureGate.FreshSnapshotOnExpiredSkipKey, "false").toBoolean =>
          requireStrictReads()
          DeltaInputs
            .freshAfterExpiredSkip(
              spark,
              meta,
              snapshot,
              query,
              pinned,
              previousMicros,
              program,
              winner,
              checkWinner,
              legacyExact
            )
            .getOrElse(throw failure)
      }
    })
    // A complete snapshot rebuild replaces the old baseline; other cuts still prove it.
    val rebuiltInputs = cut.recoveryReason.exists(Set("delta_input_history_rebuilt", StateLag, Resumed))
    if (!resume && !rebuiltInputs) {
      val advanced = pinned.sources.filter(s => positions.get(s.name).exists(_ < s.version)).map { source =>
        source.name -> StatementSnapshots.at(DeltaLog.forTable(spark, new Path(source.dataPath)), source.version)
      }
      val orders = SourceReadColumns.recorded(meta).map(_.order).getOrElse(Map.empty[String, Seq[String]])
      SourceFingerprint.requirePublicationOrder(spark, meta, schemas, positions, advanced.toMap, orders)
    }
    if (!replaced && !rebuiltInputs) {
      program.proofQuery.foreach { original =>
        ClockedCdf.verifyBaseline(spark, original, previous, committed, snapshot, stored)
      }
      proveWindowBaseline
    }
    val current = meta.copy(lastVersion = base)
    val clock   = program.state(ClockedCdf.Property)
    // An input that only deleted rows and appended them again, as an in-place seed reload does, leaves the view's rows
    // as they were when the change rows the view reads cancel exactly, so nothing is written (#459).
    val reloadUnchanged =
      !cut.overwrite && !cut.insertOnly && cut.recoveryReason.isEmpty && cut.replaced.isEmpty && cut.active.nonEmpty &&
        !EvaluationClock.dependsOn(query) && FeatureGate.netZeroReloadSkipEnabled(spark) &&
        cut.active.groupBy(_.baseTable).forall { case (source, batches) =>
          cut.feeds.get(source).exists { feed =>
            DeltaTableVersion.deltaLogOption(spark, source).exists { log =>
              DeltaCommitClassifier.reloadShaped(
                log,
                batches.map(_.startVersionExclusive).min,
                batches.map(_.endVersionInclusive).max
              )
            } && profile.timeStep("delta_input_net_change_probe", s"source=$source") {
              CdfNetChangeGrouping.projectionUnchanged(
                feed.withColumn(CdfChangePropagation.SignColumn, NetProjection.changeWeight),
                feed.columns.filterNot(_.equalsIgnoreCase("_change_type")).toSet
              )
            }
          }
        }
    // A subscription bypasses ClockedCdf.refresh. Net its change images before a lookup can nominate
    // the entire history of a fact. Keep the original cut for retained rows, evidence and cursors.
    val netted =
      if (
        cut.retracting.nonEmpty && sources.size > 1 && !reloadUnchanged && !cut.overwrite &&
        !cut.projectionOverwrite && !cut.preserveTarget && !cut.reconcileOwners && cut.originalTables.isEmpty &&
        cut.recoveryReason.isEmpty && cut.replaced.isEmpty && !(fullSample && !skipping) &&
        Set("digest_key_repair", "membership_key_repair")(program.plan.reason) &&
        program.plan.unchanged(previous) && !EvaluationClock.dependsOn(query)
      ) {
        val columns = CdfNetChangeGrouping.imageColumns(spark, Seq(program.plan.frozen), sources)
        val images = cut.retracting.iterator.flatMap { name =>
          for {
            feed <- cut.feeds.get(name)
            read <- columns.get(name) if read.nonEmpty
          } yield name -> ClockedCdf.probeImages(feed, read, profile, Some(staging))
        }.toMap
        if (images.nonEmpty) profile.appendStep("change_images_netted", s"inputs=${images.size}", 0L)
        images
      } else Map.empty[String, DataFrame]
    val netZero = reloadUnchanged || (netted.nonEmpty && cut.active.forall { batch =>
      netted
        .get(batch.baseTable)
        .exists(_.queryExecution.analyzed match {
          case r: LocalRelation => r.data.isEmpty
          case _                => false
        })
    })
    def fullRecompute(cut: DeltaInputs.Cut, step: String = Reset): ClockedCdf.Update = {
      ClockWindow.requireProbesWithinLimit(meta.name, program.plan)
      val (rows, scanned) = program.plan match {
        case p: AnyRowsLimit => p.initial(spark, cut.pinned)
        case plan            => cut.pinned.initialRows(spark, plan.frozen) -> (() => Option.empty[Long])
      }
      ClockedCdf.Update(
        step,
        () => {
          val writer = rows.write
            .format("delta")
            .mode("overwrite")
            .option("partitionOverwriteMode", "static")
            .option("userMetadata", DeltaCommitClassifier.tagged(spark, DeltaCommitClassifier.FullRecomputeCdfCommit))
          if (!cut.projectionOverwrite) writer.option("replaceWhere", "true")
          writer.save(meta.location)
          scanned().foreach(n => profile.appendStep(AnyRowsLimit.ScanStep, n.toString, 0L))
        }
      )
    }
    val costFull = RefreshCostGuard.configured(spark) && !cut.preserveTarget && !cut.overwrite && !netZero &&
      cut.active.nonEmpty && cut.replaced.isEmpty && cut.recoveryReason.isEmpty && !resume &&
      program.plan.reason == CalendarRanking.Reason &&
      // A single append across a date boundary can expire whole partitions without staging keys.
      !(cut.insertOnly && cut.active.size == 1 && !program.plan.unchanged(previous)) &&
      RefreshCostGuard.chooseFull(
        spark,
        meta,
        profile,
        cut.pinned.sources.map { source =>
          val log = cut.pinned.verifiedLog(spark, source)
          StatementSnapshots.at(log, source.version)
        },
        snapshot,
        cut.active.size,
        MvCommandHelper.provenTerminalMv(Some(inventory), Set(view), meta.name.identifier)
      )
    if (costFull) cut = cut.copy(overwrite = true, recoveryReason = Some(RefreshCostGuard.Reason))
    val instruction =
      if (cut.preserveTarget) ClockedCdf.Unchanged
      else if (cut.overwrite || (fullSample && !skipping)) fullRecompute(cut)
      else if (cut.projectionOverwrite) fullRecompute(cut, "delta_input_projection_overwrite")
      else if (netZero) ClockedCdf.Unchanged
      else {
        val inputs = ClockedCdf.Inputs(
          spark,
          current,
          previous,
          cut.pinned,
          cut.active,
          b => netted.getOrElse(b.baseTable, cut.feeds(b.baseTable)),
          cut.insertOnly,
          _ => false,
          profile = profile,
          originalTables = cut.originalTables,
          reconcileOwners = cut.reconcileOwners,
          agedPrior = Option(staging).filter(_.sources.nonEmpty),
          policies = cut.policies,
          appended = cut.appendFiles.map { plans => batch =>
            plans(batch.baseTable)
              .read(spark, byteExact = true)
              .drop("_change_type", "_commit_version", "_commit_timestamp")
          },
          rankChanges = cut.rankChangeFiles.map { plan =>
            ClockedCdf.RankChanges(
              batch => {
                val source = cut.pinned.sources.find(_.name == batch.baseTable).getOrElse {
                  throw new IllegalStateException(s"No captured source for ranked input ${batch.baseTable}")
                }
                MvProjectionSource.project(
                  plan.read(spark, byteExact = true),
                  source.schema,
                  Seq("_change_type"),
                  MvProjectionSource.outputNames(spark, source.name)
                )
              },
              staging.detach
            )
          },
          // A recovered or replaced cut reads its inputs anew, so only a whole recompute proves its rows.
          regional = cut.recoveryReason.isEmpty && cut.replaced.isEmpty
        )
        try
          program
            .changes(inputs, snapshot)
            .getOrElse(throw new IllegalStateException(s"No proven incremental plan for Delta subscription $view"))
        catch {
          case missing: ClockedCdf.MissingPriorInputFile =>
            val interval = cut.intervals.find(_.baseTable == missing.source)
            val recovery =
              if (missing.raced)
                Left("history disappeared during refresh")
              else if (meta.refreshPolicy == RefreshPolicy.Auto)
                DeltaInputs.rebuildAfterUnavailablePrior(
                  spark,
                  meta,
                  snapshot,
                  query,
                  pinned,
                  previousMicros,
                  cut.intervals,
                  program,
                  winner,
                  checkWinner,
                  legacyExact
                )
              else Left(s"Automatic recovery was not attempted because refresh policy is ${meta.refreshPolicy.sql}.")
            recovery match {
              case Right(rebuilt) =>
                cut = rebuilt
                fullRecompute(cut)
              case Left(reason) =>
                val detail =
                  if (meta.refreshPolicy == RefreshPolicy.Auto) s"AUTO snapshot recovery was refused because $reason."
                  else reason
                throw DeltaInputs.missingHistoryFailure(
                  view,
                  meta.properties(Property),
                  missing.source,
                  interval,
                  missing.cause,
                  detail
                )
            }
        }
      }
    instruction match {
      case _: ClockedCdf.Update if program.plan.isInstanceOf[AnyRowsLimit] => ()
      case update: ClockedCdf.Update if update.keepsHistory =>
        if (spark.conf.get(FeatureGate.HistoryInViewKey, "false").toBoolean)
          cut = cut.copy(encoded = DeltaInputs.markHistory(cut.encoded))
      case ClockedCdf.Unchanged if cut.active.isEmpty =>
      case _                                          => DeltaInputs.requireHistory(view, cut.encoded)
    }
    if (checked.approvals.nonEmpty) cut = cut.copy(encoded = checked.audit(cut.encoded))
    if (deferredRepair.nonEmpty) CdfWatermarkCatalog.putAll(spark, view, deferredRepair)
    cut.pinned.verify(spark)
    scope.verifyRoots(spark)
    val completed = instruction match {
      case ClockedCdf.RangeUpdate(_, prepared) =>
        prepared.discard()
        throw new IllegalStateException("Range groups cannot consume a Delta subscription directly")
      case ClockedCdf.Unchanged =>
        val (outcome, reason) =
          if (netZero) "cdf_net_zero_skip" -> None
          else if (cut.preserveTarget) "noop_fast_exit" -> Some("inputs_resumed_with_unread_history")
          else if (cut.intervals.isEmpty) "no_pending_deltas" -> None
          else
            "noop_fast_exit" -> Some(
              if (cut.replaced.nonEmpty) "input_replaced"
              else if (cut.skipped) "skip_change_commits"
              else "maintenance_only"
            )
        val completed = result(spark, meta, cut.pinned, base, cut.encoded, clock, outcome, reason, scope)
        finishQuiet(completed, recoveryFree = cut.recoveryReason.isEmpty)
      case update: ClockedCdf.Update =>
        val ready = target.update()
        require(ready.version == base && ready.metadata.id == tableId, "Delta subscription target changed before write")
        val next = nextMarker("inputs", ready)
        val node = json
          .createObjectNode()
          .put("table", tableId)
          .put("before", before(meta))
          .put("base", base)
          .put("cut", cut.encoded)
          .put("clock", clock)
          .put("reason", update.step)
        scope.normalizedClockAndScope.foreach { case (signature, _) =>
          node.put("published_clock", normalizedClock(clock, signature))
        }
        next.foreach(m => node.put("txn", m.version))
        cut.recoveryReason.foreach(node.put(Recovery, _))
        val intent = json.writeValueAsString(node)
        val txn    = next.getOrElse(legacyMarker(intent))
        RetainedDeltaRows.prepare(spark, view, intent)
        profile.timeStep(update.step) {
          CommandLocalState.withDmlBypass {
            // The intent travels with the rows: OpenIVM state restored from before this refresh's publication holds
            // none, and the next refresh publishes the write from it (see `committedIntent`).
            RefreshCommitEvidence.withIntent(spark, intent) {
              withTransaction(spark, txn) {
                DeltaWriteTransactions.fenced(ready)(update.write())
              }
            }
          }
        }
        CommandConcurrencyInjection.maybePauseBeforeRefreshFinalize()
        val after = target.update()
        val proven = after.metadata.id == tableId && (after.version == base ||
          provesTargetInterval(target, base, after.version, Some(txn)))
        if (!proven) OpenIvmStateSync.checkWriterAfterWriteFailure(spark)
        require(proven, "Delta subscription write has no unique transaction proof")
        cut.pinned.verify(spark)
        val (outcome, reason) =
          if (cut.recoveryReason.exists(Set(StateLag, Resumed, RefreshCostGuard.Reason))) Full -> cut.recoveryReason
          else if (cut.overwrite) Repair -> Some(cut.recoveryReason.getOrElse(Reset))
          else if (update.repaired().nonEmpty) Repair -> Some(ClockWindow.RepairedReason)
          else if (after.version == base && cut.active.nonEmpty && program.plan.unchanged(previous))
            "cdf_net_zero_skip"       -> None
          else "incremental_executed" -> Some(update.step)
        val nextMeta =
          if (program.plan.isInstanceOf[ClockWindow.Recompute] && FeatureGate.clockWindowRegionProofEnabled(spark))
            meta.copy(properties =
              meta.properties ++
                ExactTextCdf.clockWindowRows(spark, meta, tableId, after.version, clock, program.definition)
            )
          else meta
        result(spark, nextMeta, cut.pinned, after.version, cut.encoded, clock, outcome, reason, scope)
    }
    exact.foreach(_.remember(completed.meta.lastVersion))
    // A quiet subscription need not read the target, but cannot certify it for the next active cut.
    val grouped = (if (proveGroups) priorWindow.known else windowSources.nonEmpty) && {
      windowCut(cut.pinned, clock, cut.encoded).remember(completed.meta.lastVersion)
      priorWindow.known && !completed.unchangedState
    }
    val proofs =
      if (completed.unchangedState) Nil
      else
        exact.flatMap(_.evidence(spark, completed.meta.lastVersion)).toSeq ++
          // Only the version this refresh proved: a later commit by another writer is not covered.
          (if (grouped) Some(target.update()) else None).filter(_.version == completed.meta.lastVersion).flatMap {
            windowCut(
              pinned.atVersions(cut.pinned.versions),
              completed.meta.properties(ClockedCdf.Property),
              completed.meta.properties(Property)
            ).groupedEvidence(_)
          }
    completed.copy(
      meta = completed.meta.copy(properties = completed.meta.properties ++ proofs),
      exactText = exactOutput
    )
  }
}
