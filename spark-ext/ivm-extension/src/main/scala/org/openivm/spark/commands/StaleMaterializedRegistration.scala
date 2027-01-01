package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.actions.{CommitInfo, Metadata, SetTransaction}
import org.openivm.spark.common.{MvCatalog, MvMetadata, SessionCatalogLookup, StreamingDependencySource}
import org.openivm.spark.streaming.{StreamingTableManager, StreamingTableMetadata}
import org.openivm.spark.streaming.StreamingDependencyWitness

/** A foreign table is not an interrupted OpenIVM write. Keep the old row until the replacement journal
  * publishes: failures before that boundary can re-prove retirement without losing its identity or edges.
  */
private[spark] object StaleMaterializedRegistration {
  import MvCommandHelper._

  val Previous = "_ivm_replace_foreign_previous"
  val Detached = "_ivm_replace_foreign_detached"

  private def unmarked(snapshot: Snapshot): Boolean =
    !snapshot.metadata.configuration.keys.exists(k => k.startsWith("openivm.") || k.startsWith("_ivm_"))

  private def unmarkedHead(spark: SparkSession, meta: MvMetadata, since: Option[Long] = None): Option[Snapshot] = {
    if (
      meta.usesBackingDataTable || meta.properties.contains(PublishedTable.Table) ||
      meta.properties.contains(MaterializedViewReplacement.JournalKey)
    ) None
    else {
      val head = DeltaLog.forTable(spark, new Path(meta.location)).update(checkIfUpdatedSinceTs = since)
      Some(head).filter(h => h.version >= 0 && unmarked(h))
    }
  }

  def proven(spark: SparkSession, meta: MvMetadata): Boolean = unmarkedHead(spark, meta).exists { head =>
    meta.properties.get(MvMetadata.TargetDeltaTableIdKey).exists { registered =>
      registered != head.metadata.id || meta.lastVersion >= 0 && head.version > meta.lastVersion && {
        // A same-UUID REPLACE must be visible, not inferred from missing history or a missing catalog entry.
        val base = head.deltaLog.getSnapshotAt(meta.lastVersion)
        val commits = head.deltaLog
          .getChanges(meta.lastVersion + 1, failOnDataLoss = true)
          .takeWhile(_._1 <= head.version)
          .map { case (version, actions) => version -> actions.toVector }
          .toVector
        base.metadata.id == registered &&
        base.metadata.configuration.get(CreateRecoveryWatermarksMarker).contains("true") &&
        commits.map(_._1) == (meta.lastVersion + 1 to head.version).toVector &&
        commits.exists { case (_, actions) =>
          actions.exists {
            case c: CommitInfo =>
              Set(
                "CREATE OR REPLACE TABLE AS SELECT",
                "REPLACE TABLE AS SELECT",
                "CREATE OR REPLACE TABLE",
                "REPLACE TABLE"
              )(c.operation)
            case _ => false
          } && actions.exists {
            case m: Metadata => !m.configuration.keys.exists(k => k.startsWith("openivm.") || k.startsWith("_ivm_"))
            case _           => false
          } && !actions.exists(_.isInstanceOf[SetTransaction])
        }
      }
    }
  }

  def refusal(meta: MvMetadata, reason: String): Nothing =
    throw new IllegalStateException(
      s"Cannot re-upgrade ${sqlIdent(meta.name)}: $reason. The existing relation and registration are retained. " +
        "Preserve accepted rows and restore matching ownership/history evidence before retrying. " +
        "Follow spark-ext/docs/MATERIALIZED_VIEWS.md#recovering-a-foreign-replaced-table; do not DROP or cascade " +
        "an unproven generation."
    )

  /** Exact recorded parent binding, used only to retire a derived child's original dependency edge. */
  def provenParent(spark: SparkSession, source: StreamingDependencySource): Boolean =
    source.parentIdentity.startsWith("materialized:") && MvCatalog.listReadOnly(spark).exists { meta =>
      source.parentIdentity == "materialized:" + metaName(meta.name) &&
      source.parentPath == StreamingTableMetadata.normalizePath(spark, meta.location) &&
      meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(source.parentDeltaTableId) &&
      MvCatalog.mvIdentity(meta) == source.parentTableId && proven(spark, meta)
    }

  def registration(spark: SparkSession, name: TableIdentifier): Option[MvMetadata] =
    MvCatalog.lookupForRelation(spark, name).filter { meta =>
      val provenForeign =
        try proven(spark, meta)
        catch {
          case scala.util.control.NonFatal(_) => refusal(meta, "foreign replacement history is unavailable")
        }
      if (
        !provenForeign && !meta.usesBackingDataTable &&
        !meta.properties.contains(MaterializedViewReplacement.JournalKey) &&
        !meta.properties.contains(PublishedTable.Table)
      ) {
        val head = DeltaLog.forTable(spark, new Path(meta.location)).update()
        if (head.version >= 0 && unmarked(head))
          refusal(meta, "a missing relation or missing ownership history does not prove foreign replacement")
      }
      provenForeign
    }

  /** CREATE passes the legacy-name proof it holds and when it began, so this check reuses the registration and target
    * head the statement already read. The locked ownership proof below reads both again.
    */
  def intent(
      spark: SparkSession,
      name: TableIdentifier,
      discovery: Option[MvCatalog.LegacyDiscovery] = None,
      since: Option[Long] = None
  ): Option[MaterializedViewReplacement.Intent] = {
    val found = discovery.fold(MvCatalog.lookupPublished(spark, name)) { held =>
      held.verifyingOnce(MvCatalog.lookupPublished(spark, name))
    }
    // An ordinary redefinition must discover its upstream locks before it waits for the view.
    // Only a possibly foreign target needs the locked ownership proof below.
    if (
      !found.exists { meta =>
        try unmarkedHead(spark, meta, since).nonEmpty
        catch {
          case scala.util.control.NonFatal(_) => refusal(meta, "foreign replacement history is unavailable")
        }
      }
    ) return None
    RefreshMutex.withLocks(Nil, mvLockKeys(spark, name, found)) {
      registration(spark, name).map { _ =>
        MaterializedViewReplacement.Intent
          .fresh()
          .copy(
            plainTarget = Some(MaterializedViewReplacement.plainTarget(spark, name))
          )
      }
    }
  }

  def requireUnread(spark: SparkSession, meta: MvMetadata): Unit = {
    val dependents =
      try StreamingTableManager.foreignReplacementDependents(spark, meta)
      catch {
        case scala.util.control.NonFatal(_) => refusal(meta, "the complete set of derived dependents is unproven")
      }
    if (dependents.nonEmpty) {
      val drops = dependents
        .map { target =>
          s"DROP MATERIALIZED VIEW ${StreamingTableMetadata.quoteMultipart(target.name)} RESTRICT;"
        }
        .mkString("\n")
      throw new IllegalStateException(
        s"Cannot re-upgrade ${sqlIdent(meta.name)} while derived views depend on its former generation. " +
          "Nothing was dropped. Preserve any retained-only results first. Execute these statements leaf-first; " +
          "they drop only derived materialized views, not the rebuilt parent, sources or streams:\n" +
          drops + "\nThen retry the SAME CREATE MATERIALIZED VIEW statement and recreate the derived views " +
          "from their source queries, as at first go-live."
      )
    }
    try
      StreamingDependencyWitness.requireUnreadGeneration(
        spark,
        meta.location,
        meta.properties(MvMetadata.TargetDeltaTableIdKey)
      )
    catch {
      case scala.util.control.NonFatal(_) => refusal(meta, "the complete set of dependent generations is unproven")
    }
  }

  def journal(spark: SparkSession, name: TableIdentifier): Map[String, String] =
    registration(spark, name)
      .map { old =>
        requireUnread(spark, old)
        Map(Previous -> old.properties(MvMetadata.TargetDeltaTableIdKey)) ++
          (if (SessionCatalogLookup.tableExists(spark, name)) Map.empty[String, String] else Map(Detached -> "true"))
      }
      .getOrElse(Map.empty)

  def retire(spark: SparkSession, name: TableIdentifier): Unit =
    registration(spark, name).foreach { old =>
      requireUnread(spark, old)
      MaterializedViewLifecycle.retireState(spark, old.name, old, "foreign-replacement", keepRegistration = true)
    }
}
