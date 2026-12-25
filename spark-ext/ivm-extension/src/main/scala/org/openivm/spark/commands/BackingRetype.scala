package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{AnalysisException, DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, Snapshot}
import org.apache.spark.sql.delta.clustering.ClusteringMetadataDomain
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.StructType

import scala.util.Try

/** Rewrites a backing table whose columns change, as a refresh that rebuilds a view an earlier build typed otherwise
  * and a switch of its refresh policy do, keeping the table's layout.
  *
  * Delta's `overwriteSchema` gives a table the writer's layout: the partitioning the writer names, the nullability of
  * the rows written, and no clustering. A table that keeps partition columns, clustering, NOT NULL columns or CHECK
  * constraints is instead rewritten in one commit that records the written columns beside that layout and replaces its
  * files with ones written under them, which Delta checks against those columns and constraints.
  */
private[commands] object BackingRetype {

  /** The refusal of a rewrite that cannot keep its table's layout, which nothing has written yet. */
  final class LayoutRefusal(message: String)
      extends AnalysisException(
        "_LEGACY_ERROR_TEMP_2273",
        Map("message" -> s"${RecordedProjection.ErrorClass}: $message")
      )

  /** Whether the table of `snapshot`, which a view declaring `clusterColumns` writes, keeps a layout that Delta's
    * `overwriteSchema` drops.
    */
  def keepsLayout(snapshot: Snapshot, clusterColumns: Seq[String]): Boolean = {
    val metadata = snapshot.metadata
    clusterColumns.nonEmpty || metadata.partitionColumns.nonEmpty || metadata.schema.fields.exists(!_.nullable) ||
    metadata.configuration.keys.exists(_.startsWith("delta.constraints.")) ||
    ClusteringMetadataDomain.fromSnapshot(snapshot).exists(_.clusteringColumns.nonEmpty)
  }

  /** The columns that the layout of `snapshot`'s table, which a view declaring `clusterColumns` writes, names and
    * `written` does not hold: its partition and clustering columns, its NOT NULL columns and the columns its CHECK
    * constraints read. A constraint that does not parse reads every column.
    */
  def unkept(spark: SparkSession, snapshot: Snapshot, clusterColumns: Seq[String], written: StructType): Seq[String] = {
    val metadata = snapshot.metadata
    val checked = metadata.configuration.toSeq.collect {
      case (key, check) if key.startsWith("delta.constraints.") =>
        Try(spark.sessionState.sqlParser.parseExpression(check).collect { case a: UnresolvedAttribute =>
          a.nameParts.head
        }).getOrElse(metadata.schema.fieldNames.toSeq)
    }.flatten
    val clustered =
      ClusteringMetadataDomain.fromSnapshot(snapshot).toSeq.flatMap(_.clusteringColumns.flatMap(_.headOption))
    val resolver = spark.sessionState.conf.resolver
    (metadata.partitionColumns ++ clusterColumns ++ clustered ++
      metadata.schema.fields.filterNot(_.nullable).map(_.name) ++ checked)
      .filterNot(name => written.fieldNames.exists(resolver(_, name)))
      .distinct
  }

  /** Replaces the rows of `view`'s backing table at `location`, which `view` declares `clusterColumns` for, with
    * `rows`, whose columns differ from its own in type or number, keeping its layout. Refuses before any write when
    * `rows` lacks a column that layout names.
    */
  def overwrite(
      spark: SparkSession,
      view: String,
      location: String,
      clusterColumns: Seq[String],
      rows: DataFrame
  ): Unit = {
    val txn     = DeltaLog.forTable(spark, new Path(location)).startTransaction(None, None)
    val current = txn.metadata
    val missing = unkept(spark, txn.snapshot, clusterColumns, rows.schema)
    if (missing.nonEmpty)
      throw new LayoutRefusal(
        s"Cannot rewrite the Delta table of $view with this build's columns, which lack " +
          s"${missing.map(name => s"`$name`").mkString(", ")} that its partitioning, clustering, NOT NULL columns or " +
          s"CHECK constraints name. DROP MATERIALIZED VIEW $view and CREATE it again"
      )
    val resolver = spark.sessionState.conf.resolver
    val schema = StructType(rows.schema.fields.map { written =>
      current.schema.fields
        .find(stored => resolver(stored.name, written.name))
        .fold(written.copy(nullable = true))(_.copy(dataType = written.dataType))
    })
    txn.updateMetadata(current.copy(schemaString = schema.json))
    val columns = schema.fieldNames.toSeq.map(name => col(s"`${name.replace("`", "``")}`"))
    val added   = txn.writeFiles(rows.select(columns: _*))
    val removed = txn.filterFiles().map(_.remove)
    txn.commit(removed ++ added, DeltaOperations.Write(SaveMode.Overwrite, Some(current.partitionColumns)))
  }
}
