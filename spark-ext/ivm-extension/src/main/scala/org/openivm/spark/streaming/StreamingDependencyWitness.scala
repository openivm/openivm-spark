package org.openivm.spark.streaming

import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  FeatureGate,
  StreamingDependencyCatalog,
  StreamingDependencySource,
  StreamingDependencyTarget
}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync

/** A valid archive can predate an entire child, including both sides of its RocksDB edge.
  * Keep an independent set of generation markers with the owned parent, outside that archive.
  */
private[spark] object StreamingDependencyWitness {
  import StreamingTableDefinition.sha256

  def configured(spark: SparkSession): Boolean =
    FeatureGate.stateSyncUri(spark).isDefined || OpenIvmStateSync.guardedSqlEnabled(spark)

  private def directory(path: String): Path  = new Path(path, "_openivm-streaming-children-v1")
  private def owner(deltaId: String): String = s"owner-${sha256(deltaId)}"
  private def child(identity: String, tableId: String, deltaId: String): String =
    "child-" + sha256(s"$identity\n$tableId\n$deltaId")

  private def mark(fs: FileSystem, path: Path): Unit =
    if (!fs.exists(path)) StreamingTableMetadata.writeNewAtomically(fs, path, Array.emptyByteArray)

  def witnessed(spark: SparkSession, path: String): Boolean = {
    val dir = directory(path)
    dir.getFileSystem(spark.sessionState.newHadoopConf()).exists(dir)
  }

  // Only a fresh generation can attest an initially empty set. Never infer it from restored rows.
  def initialize(spark: SparkSession, path: String, deltaId: String): Unit =
    if (configured(spark)) {
      val marker = new Path(directory(path), owner(deltaId))
      mark(marker.getFileSystem(spark.sessionState.newHadoopConf()), marker)
    }

  private[streaming] def verifyFirstCreation(
      spark: SparkSession,
      target: StreamingTableTarget,
      bound: Boolean
  ): Unit = {
    val dir     = directory(target.dataPath)
    val fs      = dir.getFileSystem(spark.sessionState.newHadoopConf())
    val entries = if (fs.exists(dir)) fs.listStatus(dir).toSeq else Seq.empty
    val expected = entries match {
      case Seq() => !bound
      case Seq(marker) =>
        marker.isFile && marker.getLen == 0L && marker.getPath.getName == owner(target.deltaTableId)
      case _ => false
    }
    if (!expected)
      StreamingTableErrors.invalid(
        s"Cannot finish first CREATE of ${target.sqlIdentifier}: restore the original dependency markers"
      )
  }

  private def withMarkers(spark: SparkSession, target: StreamingDependencyTarget)(
      action: (FileSystem, Path, StreamingDependencySource) => Unit
  ): Unit =
    target.sources.foreach { source =>
      val dir    = directory(source.parentPath)
      val fs     = dir.getFileSystem(spark.sessionState.newHadoopConf())
      val marker = new Path(dir, child(target.identity, target.tableId, target.deltaTableId))
      if (fs.exists(new Path(dir, owner(source.parentDeltaTableId)))) action(fs, marker, source)
      else if (fs.exists(marker))
        StreamingTableErrors.invalid(s"Unverified streaming dependency owner '${source.parentIdentity}'")
    }

  def record(spark: SparkSession, target: StreamingDependencyTarget): Unit =
    withMarkers(spark, target)((fs, marker, _) => mark(fs, marker))

  def retire(spark: SparkSession, identity: String, deltaId: String): Unit =
    StreamingDependencyCatalog.lookup(spark, identity).filter(_.deltaTableId == deltaId).foreach { target =>
      retire(spark, target)(())
    }

  def checkParents(spark: SparkSession, target: StreamingDependencyTarget, remove: Boolean = false): Unit =
    withMarkers(spark, target) { (fs, marker, source) =>
      if (fs.exists(marker)) {
        val head       = DeltaLog.forTable(spark, new Path(source.parentPath)).update()
        val status     = fs.getFileStatus(marker)
        val properties = head.metadata.configuration
        val streaming  = !source.parentIdentity.startsWith("materialized:")
        if (
          !status.isFile || status.getLen != 0 || head.version < 0 || source.parentDeltaTableId != head.metadata.id ||
          (streaming && (!properties
            .get(StreamingTableMetadata.TargetIdentityMarkerKey)
            .contains(source.parentIdentity) ||
            !properties.get(StreamingTableMetadata.TableIdMarkerKey).contains(source.parentTableId)))
        )
          StreamingTableErrors.invalid(s"Unverified streaming dependency for '${target.identity}'")
        if (remove && (!fs.delete(marker, false) || fs.exists(marker)))
          StreamingTableErrors.invalid(s"Cannot retire streaming dependency for '${target.identity}'")
      }
    }

  def retire(spark: SparkSession, target: StreamingDependencyTarget)(afterMarkers: => Unit): Unit = {
    if (StreamingDependencyCatalog.lookup(spark, target.identity).exists(_ != target))
      StreamingTableErrors.invalid(s"Streaming dependency generation changed for '${target.identity}'")
    // Keep the reverse edges until every parent has acknowledged this exact child generation.
    checkParents(spark, target, remove = true)
    afterMarkers
    StreamingDependencyCatalog.removeLocal(spark, target.identity, Some(target))
    ()
  }

  // The last published archive can still contain rows retired before the replacement failed.
  def retireCompleted(spark: SparkSession, intent: StreamingTableResetIntent): Unit = {
    val completed = intent.completedDescendantIdentities.toSet
    intent.descendants.foreach { target =>
      if (target.kind == "streaming" && completed.contains(target.identity))
        retire(spark, target.identity, target.deltaTableId)
    }
    if (intent.upstreamDropped) retire(spark, intent.targetIdentity, intent.oldDeltaTableId)
  }

  def verify(
      spark: SparkSession,
      parent: StreamingTableCascadeTarget,
      children: Seq[StreamingDependencyTarget],
      archivedChildren: Set[String] = Set.empty
  ): Unit =
    verifyMarkers(
      spark,
      parent.identity,
      parent.dataPath,
      parent.deltaTableId,
      children.map(c => child(c.identity, c.tableId, c.deltaTableId)).toSet,
      resuming = false,
      retired = children
        .filter(c => archivedChildren.contains(c.identity))
        .map(c => child(c.identity, c.tableId, c.deltaTableId))
        .toSet
    )

  // A retry may have already deleted a journaled child, but may not omit a live one.
  def verifyReset(spark: SparkSession, intent: StreamingTableResetIntent): Unit = {
    val completed = intent.completedDescendantIdentities.toSet
    val remaining = intent.descendants.filterNot(t => completed.contains(t.identity))
    val planned   = remaining.filter(_.kind == "streaming").map(t => child(t.identity, t.tableId, t.deltaTableId)).toSet
    verifyMarkers(spark, intent.targetIdentity, intent.targetPath, intent.oldDeltaTableId, planned, resuming = true)
    remaining.foreach { target =>
      val path = new Path(target.dataPath)
      if (path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path))
        verifyMarkers(spark, target.identity, target.dataPath, target.deltaTableId, planned, resuming = true)
    }
  }

  private def verifyMarkers(
      spark: SparkSession,
      identity: String,
      path: String,
      deltaId: String,
      expected: Set[String],
      resuming: Boolean,
      retired: Set[String] = Set.empty
  ): Unit = {
    val dir = directory(path)
    val fs  = dir.getFileSystem(spark.sessionState.newHadoopConf())
    val markers =
      if (fs.exists(dir))
        fs.listStatus(dir)
          .iterator
          .filterNot(_.getPath.getName.startsWith("."))
          .map { status =>
            if (!status.isFile || status.getLen != 0L)
              StreamingTableErrors.invalid(s"Invalid streaming dependency witness for '$identity'")
            status.getPath.getName
          }
          .toSet
      else Set.empty[String]
    if (markers.isEmpty && !configured(spark)) return
    val generation = owner(deltaId)
    if (!markers.contains(generation))
      StreamingTableErrors.invalid(
        s"Cannot prove complete streaming dependencies for '$identity': missing generation witness; " +
          "verify legacy dependents before manual cleanup"
      )
    val recorded = markers - generation
    if (!recorded.subsetOf(expected) || (!resuming && !(expected -- retired).subsetOf(recorded)))
      StreamingTableErrors.invalid(
        s"Incomplete streaming dependencies for '$identity': ${recorded.size} durable children, " +
          s"${expected.size} planned; generations do not match. " +
          "Restore the complete state or resubmit the missing declarations"
      )
  }
}
