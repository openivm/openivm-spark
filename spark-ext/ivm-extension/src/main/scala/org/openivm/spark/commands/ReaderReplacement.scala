package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.openivm.spark.common.{ChangeFeedMode, ChangePropagationFactory, DeltaSourcePolicy, MvCatalog, MvMetadata}
import org.openivm.spark.compiler.SparkTimeTravelSql
import org.openivm.spark.streaming.StreamingDependencyWitness

import scala.util.Try

private[commands] object ReaderReplacement {
  import MvCommandHelper._

  val Ancestors  = "_ivm_replaced_delta_generations"
  val OldEdges   = "_ivm_reader_replace_old_edges"
  val OldOwner   = "_ivm_reader_replace_old_owner"
  val FormerPath = "_ivm_replaced_former_path"
  val FormerIds  = "_ivm_replaced_former_ids"
  val reserved   = Set(Ancestors, OldEdges, OldOwner, FormerPath, FormerIds)

  def journal(spark: SparkSession, old: MvMetadata, previous: String): Map[String, String] = {
    val ancestors = old.properties.get(Ancestors).toSeq.flatMap(_.split(",")) :+ previous
    val edges =
      if (
        StreamingDependencyWitness.configured(spark) && StreamingDependencyWitness.storedSources(old).exists(_.nonEmpty)
      )
        Map(OldEdges -> old.properties(StreamingDependencyWitness.SourcesKey), OldOwner -> MvCatalog.mvIdentity(old))
      else Map.empty[String, String]
    old.properties.filter { case (k, _) => Set(FormerPath, FormerIds)(k) } ++ edges + (Ancestors -> ancestors.distinct
      .mkString(","))
  }

  def moveEdges(spark: SparkSession, pending: MvMetadata, previous: String): Unit =
    pending.properties.get(OldEdges).foreach { edges =>
      require(StreamingDependencyWitness.configured(spark), "Restore dependency witnesses before replacing this reader")
      // Use the installed location, not the stage: it participates in this reader's public identity.
      StreamingDependencyWitness.recordMaterialized(spark, pending)
      val before = pending.copy(properties =
        pending.properties ++ Map(
          StreamingDependencyWitness.SourcesKey -> edges,
          MvMetadata.DefinitionIdentityKey      -> pending.properties(OldOwner),
          MvMetadata.TargetDeltaTableIdKey      -> previous
        )
      )
      StreamingDependencyWitness.retireMaterializedEdges(spark, before)
    }

  def succeeded(parent: MvMetadata, dep: DirectMvDependency, path: String, id: String): Boolean = {
    val former       = parent.properties.get(FormerIds).exists(_.split(",").contains(dep.deltaTableMetadataId))
    val expectedPath = if (former) parent.properties.get(FormerPath) else Some(path)
    expectedPath
      .contains(dep.deltaLogDataPath) && parent.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(id) &&
    parent.properties.get(Ancestors).exists(_.split(",").contains(dep.deltaTableMetadataId)) &&
    !parent.properties.contains(MaterializedViewReplacement.JournalKey)
  }

  private def inputs(spark: SparkSession, reader: MvMetadata, plan: LogicalPlan): Boolean = {
    val deps = upstreamMvDependencyLockKeys(spark, reader.name, Some(reader))._2
    if (
      deps.isEmpty || reader.timeTravelPins.nonEmpty || SparkTimeTravelSql.hasSnapshotPin(reader.querySql) ||
      reader.properties.contains(RefreshPolicyTransition.ViewPinVersionKey) || reader.properties.contains(
        DeltaSourcePolicy.Property
      ) ||
      ChangePropagationFactory.forSession(spark).mode != ChangeFeedMode.Cdf
    ) return false
    val changed = deps.flatMap { dep =>
      val key        = spark.sessionState.sqlParser.parseTableIdentifier(dep.key)
      val parent     = MvCatalog.lookup(spark, key).get
      val (path, id) = mvBackingIdentity(spark, parent).get
      require(MaterializedViewLifecycle.liveOwnership(spark, key, parent).owned)
      if (id == dep.deltaTableMetadataId && path == dep.deltaLogDataPath) None
      else {
        require(succeeded(parent, dep, path, id))
        Some((dep.deltaLogDataPath, dep.deltaTableMetadataId) -> (path, id))
      }
    }.toMap
    if (changed.isEmpty) return false
    if (StreamingDependencyWitness.configured(spark)) {
      val before = StreamingDependencyWitness.storedSources(reader).get
      val after  = StreamingDependencyWitness.analyzedSources(spark, analyzedDeltaPaths(plan), MvCatalog.list(spark))
      val live   = after.map(s => s.parentIdentity -> s).toMap
      if (
        before.isEmpty || before.size != after.size || !before.forall { old =>
          val path = deltaDataPath(spark.sessionState.newHadoopConf(), old.parentPath)
          live.get(old.parentIdentity).exists { now =>
            now == old || (changed
              .get(path -> old.parentDeltaTableId)
              .contains(deltaDataPath(spark.sessionState.newHadoopConf(), now.parentPath) -> now.parentDeltaTableId) &&
              old.copy(
                parentPath = now.parentPath,
                parentDeltaTableId = now.parentDeltaTableId,
                parentTableId = now.parentTableId
              ) == now)
          }
        }
      ) return false
    }
    val (names, schemas, _, _) = collectSourceSchemas(plan)
    val saved                  = CdfCreateSnapshots.decode(reader.properties(CdfCreateSnapshots.Property))
    val keys = saved.map(s => deltaDataPath(spark.sessionState.newHadoopConf(), s.dataPath) -> s.tableId)
    if (names.sorted != reader.sourceTables.sorted || !changed.keySet.subsetOf(keys.toSet)) return false
    // Substitute only the generations certified by the managed parents. Every other physical binding stays exact.
    CdfCreateSnapshots.recorded(
      spark,
      saved.zip(keys).map { case (s, key) =>
        changed.get(key).fold(s) { case (dest, id) => s.copy(dataPath = dest, tableId = id) }
      },
      names,
      schemas,
      plan
    )
    true
  }

  def admits(spark: SparkSession, cmd: CreateMaterializedViewCommand, reader: MvMetadata): Boolean =
    Try(
      cmd.sourceOptions.isEmpty && cmd.refreshPolicy == reader.refreshPolicy &&
        MaterializedViewReplacement.sameStatement(spark, cmd, reader, declaring = false) &&
        inputs(spark, reader, spark.sql(cmd.originalQueryText).queryExecution.analyzed)
    ).getOrElse(false)

  def remedy(spark: SparkSession, reader: MvMetadata): String = {
    val name = sqlIdent(reader.name)
    val plan = Try(spark.sql(reader.querySql).queryExecution.analyzed)
    plan.failed.toOption match {
      case Some(e: AnalysisException)
          if SparkCommandCompat
            .errorCondition(e)
            .exists(c => c.startsWith("UNRESOLVED_") || c.startsWith("DATATYPE_MISMATCH") || c == "FIELD_NOT_FOUND") =>
        s"Its stored query no longer resolves. ${RefreshPolicyTransition.dropAndCreate(name, MaterializedViewReplacement.readBy(spark, reader))} with a query over the new columns."
      case _
          if plan.toOption.exists(p => Try(inputs(spark, reader, p)).getOrElse(false)) &&
            MaterializedViewReplacement.refusal(spark, reader.name, reader, changedQuery = true).isEmpty =>
        s"Restate its own definition with CREATE OR REPLACE MATERIALIZED VIEW $name to recompute it in place; its readers are preserved."
      case _ => "Its stored source bindings or replacement safety checks could not be verified; nothing was changed."
    }
  }
}
