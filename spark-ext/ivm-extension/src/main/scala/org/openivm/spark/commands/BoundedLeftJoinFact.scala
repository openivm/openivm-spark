package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.Alias
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.openivm.spark.common.{
  BatchVerdict,
  CdfChangeBatch,
  CdfWatermarkCatalog,
  ChangeWatermark,
  DeltaTableVersion,
  InlineDeletionVectors,
  LogInputs,
  MvMetadata
}

/** A direct Delta fact has no upstream MV lock. Use the same version
  * for key discovery, replacement rows and the consumption watermark.
  * The nullable sides still require the regular dependency locks.
  */
private[commands] final class BoundedLeftJoinFact private (
    val name: String,
    path: String,
    id: String,
    current: DataFrame,
    val changes: Option[DataFrame],
    val filesBound: Boolean
) {
  def bind(input: LogicalPlan, sourceOf: LogicalPlan => Option[String]): LogicalPlan = input.transformUp {
    case leaf: LogicalRelation if sourceOf(leaf).contains(name) =>
      val log = DeltaTableVersion.deltaLogFromPlan(leaf).get
      require(log.dataPath.toString == path && log.update().metadata.id == id)
      val pinned = current.queryExecution.analyzed
      require(leaf.output.map(a => a.name -> a.dataType) == pinned.output.map(a => a.name -> a.dataType))
      val columns = leaf.output.zip(pinned.output).map { case (original, atVersion) =>
        Alias(atVersion, original.name)(
          exprId = original.exprId,
          qualifier = original.qualifier,
          explicitMetadata = Some(original.metadata)
        )
      }
      Project(columns, pinned)
  }
}

private[commands] object BoundedLeftJoinFact {
  def capture(
      spark: SparkSession,
      meta: MvMetadata,
      view: String,
      source: String,
      identity: (String, String),
      batch: Option[CdfChangeBatch],
      verdict: Option[BatchVerdict],
      bindSnapshotFiles: Boolean,
      resolved: Option[DataFrame] = None,
      exactRows: Option[DataFrame] = None,
      net: DataFrame => DataFrame = rows => rows
  ): BoundedLeftJoinFact = {
    val log = resolved
      .fold(DeltaTableVersion.registeredDeltaLogOption(spark, source)) { df =>
        DeltaTableVersion.registeredDeltaLogOption(df.queryExecution.analyzed)
      }
      .get
    val current = log.update()
    val path    = log.dataPath.toString
    val id      = current.metadata.id
    require((log.dataPath.toUri.normalize().toString.stripSuffix("/"), id) == identity)
    val version = meta.changeWatermarks.get(source).collect { case ChangeWatermark.DeltaVersion(v) => v }
    val start   = (version.toSeq ++ CdfWatermarkCatalog.get(spark, view, source)).max
    val end     = batch.fold(start)(_.endVersionInclusive)
    require(
      start >= 0L && current.version >= end && batch.forall(b =>
        b.baseTable == source && b.startVersionExclusive == start && end > start &&
          // A stream can advance its offset without writing any output rows.
          // Still pin and verify that version, and let its empty feed contribute
          // no keys. Other inputs in this refresh can have real changes.
          verdict.exists(v => v == BatchVerdict.InsertOnly || v == BatchVerdict.Mutating || v == BatchVerdict.Noop)
      )
    )
    require(CdfCreateSnapshots.trackedAtCreate(meta.properties, source, path, id, start))
    // An edit of a fact column the view does not read, or of a comment, changes no row it reads (#297).
    val read = scala.util.Try(SourceReadColumns.ofView(spark, meta)).toOption.flatMap(_.get(source))
    CdfCreateSnapshots.verifyChanges(log, id, start, end, allowMaintenance = true, read = read, keepContract = true)
    def reader = spark.read.format("delta").option("ignoreMissingFiles", "false").option("ignoreCorruptFiles", "false")
    val rows   = reader.option("versionAsOf", end).load(path)
    CdfCreateSnapshots.verifyRead(rows, source, path, id, end)
    // All images identify affected keys. Only a proven insert-only feed
    // can supply the unmodified append arm of the hybrid repair. A log input is read from its Delta log (LogInputs).
    // `net` drops the images that cancel on the columns the view reads (#544).
    val changes = batch.map { _ =>
      net(
        exactRows.getOrElse(
          if (LogInputs.isLogInput(log)) LogInputs.changes(spark, log, start, end)
          else
            InlineDeletionVectors.read(spark, log, start, end)((first, last) =>
              reader
                .option("readChangeFeed", "true")
                .option("startingVersion", first)
                .option("endingVersion", last)
                .load(path)
            )
        )
      )
    }
    // Both the reverse lookup and the replacement scan the same end version.
    // Keep the normal Delta reader when the transaction log cannot prove the file set.
    val snapshot = if (bindSnapshotFiles) LockedDeltaScan.pinned(rows, end) else rows
    new BoundedLeftJoinFact(source, path, id, snapshot, changes, snapshot ne rows)
  }
}
