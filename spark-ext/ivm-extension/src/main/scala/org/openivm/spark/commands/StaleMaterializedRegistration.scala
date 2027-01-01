package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.actions.{CommitInfo, Metadata, SetTransaction}
import org.openivm.spark.common.{MvCatalog, MvMetadata, SessionCatalogLookup}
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

  def proven(spark: SparkSession, meta: MvMetadata): Boolean = {
    if (
      meta.usesBackingDataTable || meta.properties.contains(PublishedTable.Table) ||
      meta.properties.contains(MaterializedViewReplacement.JournalKey)
    ) return false
    val head = DeltaLog.forTable(spark, new Path(meta.location)).update()
    head.version >= 0 && unmarked(head) &&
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

  def refusal(meta: MvMetadata, reason: String): Nothing = {
    val separate = sqlIdent(meta.name.copy(table = meta.name.table + "__recovered"))
    throw new IllegalStateException(
      s"Cannot re-upgrade ${sqlIdent(meta.name)}: $reason. The existing relation and registration are retained. " +
        "Preserve accepted rows and the original registrations; no automatic cascade is safe. " +
        s"To build independently from current inputs, run CREATE MATERIALIZED VIEW $separate " +
        s"REFRESH POLICY ${meta.refreshPolicy.sql} AS ${meta.querySql}"
    )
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

  def intent(spark: SparkSession, name: TableIdentifier): Option[MaterializedViewReplacement.Intent] = {
    val found = MvCatalog.lookupForRelation(spark, name)
    if (found.isEmpty) return None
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
    val name = meta.name
    MvCatalog.list(spark).filterNot(_.name == meta.name).foreach { other =>
      if (
        other.sourceTables.exists { source =>
          val parts = spark.sessionState.sqlParser.parseMultipartIdentifier(source)
          parts.lastOption.exists(spark.sessionState.conf.resolver(_, name.table)) ||
          scala.util
            .Try(
              readDeltaPaths(spark.table(source).queryExecution.analyzed).forall(_.contains(meta.location))
            )
            .getOrElse(true)
        }
      )
        refusal(
          meta,
          s"reader ${sqlIdent(other.name)} must be preserved"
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
