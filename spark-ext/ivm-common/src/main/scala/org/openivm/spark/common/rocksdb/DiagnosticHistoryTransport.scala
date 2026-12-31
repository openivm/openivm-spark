package org.openivm.spark.common.rocksdb

import java.io.{File, IOException}
import java.nio.file.{Files, Path => LocalPath}
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.spark.scheduler.{SparkListener, SparkListenerApplicationEnd}
import org.apache.spark.sql.SparkSession
import scala.jdk.CollectionConverters._

private[common] object DiagnosticHistoryTransport {
  import OpenIvmIncrementalSnapshot.{Inline, Inventory}
  import OpenIvmSnapshotObjects.{Receipts, Ref, Writer}

  private final case class Key(app: String, root: String)
  private final case class Binding(fs: FileSystem, control: Path, snapshot: Path, digest: String, index: Inventory) {
    @volatile var suspect: Boolean = false
  }
  private final class State(val cache: LocalPath) {
    @volatile var binding: Option[Binding] = None
  }
  private val states = new ConcurrentHashMap[Key, State]()
  private val HexDigest = "[0-9a-f]{64}".r

  private def key(spark: SparkSession): Key =
    Key(spark.sparkContext.applicationId, OpenIvmStateBarrier.root(spark).toFile.getCanonicalPath)

  private def clean(dir: LocalPath): Unit =
    if (Files.exists(dir)) {
      val walk = Files.walk(dir)
      try walk.iterator.asScala.toVector.reverse.foreach(Files.delete)
      finally walk.close()
    }

  private def state(spark: SparkSession): State = {
    val id = key(spark)
    states.computeIfAbsent(id, _ => {
      val created = new State(Files.createTempDirectory("openivm-history-cache-"))
      spark.sparkContext.addSparkListener(new SparkListener {
        override def onApplicationEnd(event: SparkListenerApplicationEnd): Unit =
          if (states.remove(id, created)) created.synchronized { clean(created.cache) }
      })
      created
    })
  }

  private def checkName(name: String): Unit =
    if (!HexDigest.pattern.matcher(name).matches()) throw new IOException("openivm state-sync: invalid history segment")

  def bind(spark: SparkSession, fs: FileSystem, control: Path, snapshot: Path, historyDigest: Option[String]): Unit = {
    val existing = Option(states.get(key(spark)))
    if (existing.isEmpty && historyDigest.isEmpty) return
    val owner = existing.getOrElse(state(spark))
    owner.synchronized {
      val qualified = fs.makeQualified(control)
      val location = fs.makeQualified(snapshot)
      owner.binding = historyDigest.map { digest =>
        owner.binding.filter(b => b.control == qualified && b.snapshot == location && b.digest == digest).getOrElse {
          val index = OpenIvmIncrementalSnapshot.historyIndex(fs, qualified, new Path(location, "history"), digest, owner.cache.toFile)
          index.files.keysIterator.foreach(checkName)
          Binding(fs, qualified, location, digest, index)
        }
      }
    }
  }

  def distrust(controlRoot: String, missing: Set[String]): Unit =
    states.values().asScala.foreach(_.binding.foreach { b =>
      if (b.control.toString == controlRoot && (missing.isEmpty || b.index.objects.exists(r => missing(r.name))))
        b.suspect = true
    })

  def census(controlRoot: String, present: collection.Map[String, Long]): Unit =
    states.values().asScala.foreach(_.binding.foreach { b =>
      if (b.control.toString == controlRoot && b.index.objects.exists(r => !present.get(r.name).contains(r.length.toLong)))
        b.suspect = true
    })

  def references(spark: SparkSession): Set[Ref] =
    Option(states.get(key(spark))).flatMap(_.binding).fold(Set.empty[Ref])(_.index.objects)

  def trusted(spark: SparkSession): Boolean =
    Option(states.get(key(spark))).flatMap(_.binding).exists(!_.suspect)

  private def parentBinding(spark: SparkSession, fs: FileSystem, control: Path, parent: Option[String]): Option[Binding] = {
    val bound = Option(states.get(key(spark))).flatMap(_.binding)
    if (bound.exists(b => b.control != fs.makeQualified(control) || !parent.contains(b.snapshot.getName)))
      throw new IOException("openivm state-sync: diagnostic history belongs to a different parent generation")
    bound
  }

  def readSegment(spark: SparkSession, name: String): File = {
    checkName(name)
    val owner = Option(states.get(key(spark))).getOrElse(throw new IOException("openivm state-sync: no bound history generation"))
    readSegment(owner, name)
  }

  private def readSegment(owner: State, name: String): File = {
    checkName(name)
    owner.synchronized {
      val bound = owner.binding.getOrElse(throw new IOException("openivm state-sync: no bound history generation"))
      val listed = bound.index.files.getOrElse(name, throw new IOException("openivm state-sync: segment not in bound generation"))
      val target = owner.cache.resolve(name)
      if (!Files.exists(target)) {
        val stage = Files.createTempDirectory(owner.cache, ".segment-")
        try {
          val file = stage.resolve(name)
          listed.content match {
            case Inline(bytes) => Files.write(file, bytes)
            case _ => OpenIvmIncrementalSnapshot.extractHistory(bound.fs, bound.control, new Path(bound.snapshot, "history"),
                bound.digest, stage.toFile, Set(name))
          }
          if (Files.size(file) != listed.length || OpenIvmSnapshotArchive.sha256(file.toFile) != name)
            throw new IOException("openivm state-sync: diagnostic segment content mismatch")
          Files.move(file, target)
        } catch {
          case e: IOException =>
            bound.suspect = true
            throw e
        } finally clean(stage)
      }
      target.toFile
    }
  }

  def pack(spark: SparkSession, capture: File, fs: FileSystem, control: Path, remoteSnapshot: Path,
      generation: String, parent: Option[String]): String = {
    val base = parentBinding(spark, fs, control, parent)
    val stage = Files.createTempDirectory(capture.toPath.getParent, ".openivm-history-")
    try {
      val payload = Files.createDirectory(stage.resolve("payload"))
      val needed = DiagnosticHistoryProjection.project(capture, payload.toFile)
      needed.foreach(checkName)
      val inputs = Vector.newBuilder[File]
      val carried = Map.newBuilder[String, OpenIvmIncrementalSnapshot.Listed]
      needed.toVector.sorted.foreach { name =>
        val current = payload.resolve(name).toFile
        base.flatMap(_.index.files.get(name)) match {
          case Some(prior) if !base.exists(_.suspect) => carried += name -> prior
          case _ if current.isFile =>
            if (OpenIvmSnapshotArchive.sha256(current) != name)
              throw new IOException("openivm state-sync: staged diagnostic segment content mismatch")
            inputs += current
          case _ =>
            // Restore verified the directory, not the payloads. A known unavailable segment cannot be republished.
            val verified = readSegment(spark, name)
            Files.copy(verified.toPath, current.toPath)
            inputs += current
        }
      }
      val space = generation.take(20) + UUID.randomUUID().toString
      val writer = new Writer(fs, control, Some(space), new Receipts, base.filterNot(_.suspect).toSeq.flatMap(_.index.objects),
        trusted = !base.exists(_.suspect))
      val manifest = stage.resolve(OpenIvmIncrementalSnapshot.ManifestName).toFile
      val (digest,index) = OpenIvmIncrementalSnapshot.packInventory(payload.toFile, inputs.result(), manifest, writer,
        _ => (), carried.result())
      if (!index.cacheable) throw new IOException("openivm state-sync: history index exceeds the supported metadata limit")
      val destination = new Path(new Path(remoteSnapshot,"history"), manifest.getName)
      fs.copyFromLocalFile(false, false, new Path(manifest.toURI), destination)
      OpenIvmSnapshotObjects.verified(fs, destination, Ref(Math.toIntExact(manifest.length()), digest))
      digest
    } finally clean(stage)
  }

  def rehydrate(capture: File, fs: FileSystem, control: Path, snapshot: Path, digest: String): Unit = {
    val owner = new State(Files.createTempDirectory(capture.toPath.getParent, ".openivm-history-rehydrate-"))
    try {
      val index = OpenIvmIncrementalSnapshot.historyIndex(fs, control, new Path(snapshot,"history"),digest,owner.cache.toFile)
      owner.binding = Some(Binding(fs, control, snapshot, digest, index))
      DiagnosticHistoryProjection.rehydrate(capture, name => readSegment(owner, name))
    } finally clean(owner.cache)
  }
}
