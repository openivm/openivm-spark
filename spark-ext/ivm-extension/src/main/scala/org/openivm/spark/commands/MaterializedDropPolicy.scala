package org.openivm.spark.commands

import java.util.Locale

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  FeatureGate,
  LakehouseRoots,
  MvMetadata,
  MvCatalog,
  RewriteLineage,
  SessionCatalogLookup,
  StreamingDependencyCatalog
}
import org.openivm.spark.streaming.{StreamingTableCascadeTarget, StreamingTableManager, StreamingTableMetadata}

import scala.util.control.NonFatal

final class OpenIvmCascadeDroppedException(val view: String, val root: String, val operationId: String)
    extends IllegalStateException(
      s"[OPENIVM_CASCADE_DROPPED] Materialized view $view was removed by the cascade from $root " +
        s"(operation $operationId). Recreate the root first, then its dependents in dependency order before refreshing."
    ) {
  def condition: String = "OPENIVM_CASCADE_DROPPED"
}

private[spark] object MaterializedDropPolicy {
  def defaultCascade(spark: SparkSession): Boolean = {
    val key = FeatureGate.DropDefaultBehaviorKey
    spark.conf.get(key, "RESTRICT").trim.toUpperCase(Locale.ROOT) match {
      case "RESTRICT" => false
      case "CASCADE"  => true
      case _          => throw new IllegalArgumentException(s"$key must be RESTRICT or CASCADE")
    }
  }

  private def names(spark: SparkSession, targets: Seq[StreamingTableCascadeTarget]): Seq[String] =
    targets.map(t => StreamingTableMetadata.qualifiedNameParts(spark, t.name).mkString("."))

  private def warning(view: String, readers: Seq[String]): String = {
    val loss =
      "DROP discards retained-only history of the root and all removed dependents; recreating from current snapshots cannot recover it. "
    if (readers.isEmpty) loss + "Back up accepted rows before rebuilding."
    else
      s"Dependents: ${readers.mkString(", ")}. " + loss +
        s"Back up the root and all dependents. Only after accepting this loss, run DROP MATERIALIZED VIEW $view CASCADE, " +
        s"then recreate root first: ${(view +: readers.reverse).mkString(" -> ")}."
  }

  def requireLeaf(spark: SparkSession, name: TableIdentifier, targets: Seq[StreamingTableCascadeTarget]): Unit =
    if (targets.nonEmpty) {
      val view = MvCommandHelper.sqlIdent(name)
      throw new AnalysisException(
        "_LEGACY_ERROR_TEMP_2273",
        Map(
          "message" ->
            s"[OPENIVM_DROP_RESTRICTED] Cannot drop $view while readers depend on it. ${warning(view, names(spark, targets))}"
        )
      )
    }

  // Recovery advice must not replace the original typed refusal if part of the graph is already unavailable.
  def warning(spark: SparkSession, meta: MvMetadata): String = {
    val view = MvCommandHelper.sqlIdent(meta.name)
    try
      warning(
        view,
        names(spark, StreamingTableManager.resolveMaterializedCascadePlan(spark, meta, restrict = true).descendants)
      )
    catch {
      case NonFatal(error) =>
        val root     = StreamingDependencyCatalog.materializedIdentity(MvCommandHelper.metaName(meta.name))
        val recorded = new MaterializedCascadeSources(spark).recordedDependents(root, error)
        s"Cannot verify all dependents of $view (${error.getClass.getSimpleName}); recorded: ${recorded.mkString(", ")}. " +
          "Do not drop until verified. DROP CASCADE discards retained-only history of the root and its dependents. " +
          "Back up accepted rows before rebuilding root first, then dependents in dependency order."
    }
  }

  // Names outlive both the child's data and its per-view catalog. This is diagnostic evidence only, never
  // authority to retire a generation. Live registrations and relations take precedence over a receipt.
  private val mapper = new ObjectMapper()
  private def receipt(spark: SparkSession, name: TableIdentifier): Path = {
    val qualified = MvCatalog.qualifiedName(spark, name)
    val canonical =
      if (qualified.catalog.getOrElse(spark.catalog.currentCatalog()).equalsIgnoreCase("spark_catalog"))
        qualified.database
          .flatMap(SessionCatalogLookup.databaseName(spark, _))
          .map(db => qualified.copy(database = Some(db)))
          .getOrElse(qualified)
      else qualified
    new Path(
      new Path(LakehouseRoots.workRoot(spark), "_openivm-cascade-drops-v1"),
      RewriteLineage.sha256Utf8(DeltaInputPlan.mvKey(spark, canonical))
    )
  }

  def retire(spark: SparkSession, name: TableIdentifier, root: Option[String], operationId: String): Unit = {
    val path = receipt(spark, name)
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    root match {
      case Some(parent) =>
        val bytes =
          mapper.writeValueAsBytes(mapper.createObjectNode().put("root", parent).put("operation_id", operationId))
        if (fs.exists(path)) StreamingTableMetadata.writeReplacingAtomically(spark, path, bytes)
        else StreamingTableMetadata.writeNewAtomically(fs, path, bytes)
      case None =>
        if (fs.exists(path) && !fs.delete(path, false))
          throw new java.io.IOException(s"Cannot clear cascade receipt $path")
    }
  }

  def requireNotCascaded(spark: SparkSession, name: TableIdentifier): Unit = {
    val path = receipt(spark, name)
    val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
    if (fs.exists(path)) {
      val in = fs.open(path)
      val record =
        try mapper.readTree(in)
        finally in.close()
      val root        = record.path("root").asText("")
      val operationId = record.path("operation_id").asText("")
      if (root.isEmpty || operationId.isEmpty) throw new java.io.IOException(s"Invalid cascade receipt $path")
      throw new OpenIvmCascadeDroppedException(MvCommandHelper.sqlIdent(name), root, operationId)
    }
  }
}
