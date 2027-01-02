package org.openivm.spark.commands

import java.io.FileNotFoundException
import java.util.{LinkedHashMap, WeakHashMap}
import java.util.concurrent.ConcurrentHashMap

import org.apache.commons.codec.digest.DigestUtils
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.util.FileNames
import org.openivm.spark.common.{
  ChangeWatermark,
  DeltaTableVersion,
  MvMetadata,
  OpenIvmInputRebaselineRequiredException,
  StatementSnapshots
}

private[commands] object SourceHistory {
  val Prefix                                                            = "_ivm_source_history."
  private def key(name: String): String                                 = Prefix + name
  @volatile private[commands] var observeReadForTesting: String => Unit = (_: String) => ()
  private type FileIdentity = (Path, Long, Long)
  private val hashes    = new WeakHashMap[DeltaLog, LinkedHashMap[FileIdentity, String]]()
  private val snapshots = new WeakHashMap[Snapshot, ConcurrentHashMap[Long, Option[String]]]()

  private def cut(head: Snapshot, version: Long): String =
    s"$version:${head.metadata.id}:${head.deltaLog.dataPath}:"

  private def fingerprint(head: Snapshot, version: Long): Option[String] = {
    val observed = snapshots.synchronized(snapshots.computeIfAbsent(head, _ => new ConcurrentHashMap()))
    observed.computeIfAbsent(version, _ => readFingerprint(head, version))
  }

  private def readFingerprint(head: Snapshot, version: Long): Option[String] = {
    val log  = head.deltaLog
    val conf = log.newDeltaHadoopConf()
    val file = new Path(log.logPath, f"$version%020d.json")
    try {
      val status = head.logSegment.deltas
        .find(f =>
          FileNames.isDeltaFile(f.getPath) &&
            FileNames.deltaVersion(f.getPath) == version
        )
        .getOrElse {
          observeReadForTesting("status")
          file.getFileSystem(conf).getFileStatus(file)
        }
      val known = hashes.synchronized(hashes.computeIfAbsent(log, _ => new LinkedHashMap(16, 0.75f, true)))
      val id    = (status.getPath, status.getLen, status.getModificationTime)
      val hash = known.synchronized(Option(known.get(id))).getOrElse {
        observeReadForTesting("open")
        val stream = status.getPath.getFileSystem(conf).open(status.getPath)
        val value =
          try DigestUtils.sha256Hex(stream)
          finally stream.close()
        known.synchronized {
          known.put(id, value)
          if (known.size() > 128) known.remove(known.keySet().iterator().next())
        }
        value
      }
      Some(cut(head, version) + hash)
    } catch { case _: FileNotFoundException => None }
  }

  private val TargetKey = "_ivm_target_history"

  def recordTarget(spark: SparkSession, meta: MvMetadata, version: Long): Map[String, String] =
    recordTarget(DeltaTableVersion.requireSnapshot(spark, meta.location, statement = true), version)

  def recordTarget(head: Snapshot, version: Long): Map[String, String] =
    fingerprint(head, version).map(TargetKey -> _).toMap

  def targetChanged(meta: MvMetadata, head: Snapshot): Boolean =
    meta.properties.get(TargetKey).exists { witness =>
      val version = meta.lastVersion
      witness.startsWith(cut(head, version)) &&
      (head.version < version || fingerprint(head, version).exists(_ != witness))
    }

  def record(name: String, head: Snapshot, version: Long): Map[String, String] =
    fingerprint(head, version).map(key(name) -> _).toMap

  def changed(properties: Map[String, String], name: String, head: Snapshot, version: Long): Boolean =
    properties.get(key(name)) match {
      case Some(witness) if witness.startsWith(cut(head, version)) =>
        head.version < version || fingerprint(head, version).exists(_ != witness)
      case _ =>
        head.version < version &&
        CdfCreateSnapshots.trackedAtCreate(
          properties,
          name,
          head.deltaLog.dataPath.toString,
          head.metadata.id,
          version
        )
    }

  def snapshot(spark: SparkSession, source: CdfCreateSnapshots.Source): Snapshot =
    StatementSnapshots.latest(DeltaLog.forTable(spark, new Path(source.dataPath)))

  def record(spark: SparkSession, cut: CdfCreateSnapshots.Captured): Map[String, String] =
    cut.sources.iterator
      .filter(_.tracked)
      .flatMap { source =>
        record(source.name, snapshot(spark, source), source.version)
      }
      .toMap

  /** The content hash of the commit each input of `cut` was read at, whatever table ID a later replacement gave it. */
  def commits(spark: SparkSession, cut: CdfCreateSnapshots.Captured): Map[String, String] =
    cut.sources.iterator
      .filter(_.tracked)
      .flatMap { source =>
        fingerprint(snapshot(spark, source), source.version).map(w =>
          source.name -> w.substring(w.lastIndexOf(':') + 1)
        )
      }
      .toMap

  def requireMarked(spark: SparkSession, meta: MvMetadata, cut: CdfCreateSnapshots.Captured): Unit =
    cut.sources
      .find { source =>
        meta.changeWatermarks.get(source.name).exists {
          case ChangeWatermark.DeltaVersion(version) =>
            source.version < version || changed(meta.properties, source.name, snapshot(spark, source), version)
          case _ => false
        }
      }
      .foreach(source => refuse(MvCommandHelper.metaName(meta.name), source.name))

  def refuse(view: String, source: String): Nothing =
    throw new OpenIvmInputRebaselineRequiredException(
      view,
      s"source_history_changed: Delta input $source no longer has the history $view consumed. " +
        "No source cursors or target rows were advanced. Restore the original Delta history or recreate the " +
        "materialized view. RESUME INPUTS FROM CURRENT SNAPSHOT cannot recover rewritten history."
    )
}
