package org.openivm.spark.common.rocksdb

import org.slf4j.LoggerFactory

import java.io.{IOException, InterruptedIOException, UncheckedIOException}
import java.nio.charset.StandardCharsets
import java.nio.file.attribute.BasicFileAttributes
import java.nio.file.{FileSystemException, Files, LinkOption, NoSuchFileException, Path, StandardOpenOption}
import java.security.MessageDigest
import java.util.concurrent.TimeUnit
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/** Publishes a closed store's last capture again, without opening the store, while its files stay exactly as this JVM
  * left them when it took that capture (#583).
  *
  * Capturing a closed store opens it, which writes a new MANIFEST, write-ahead log and OPTIONS file into it, recovers
  * its logical transactions and seals its newest commit, then checkpoints and closes it. Once that capture left nothing
  * to seal, a capture of the same files would recover and seal nothing either, so it would capture the same state.
  * What that checkpoint published is kept instead: its table files, linked again from the store, which never changes
  * one in place, and the bytes of its other files. A store whose files changed is opened and checkpointed as before.
  */
private[rocksdb] object OpenIvmClosedStoreCapture {
  private final case class Kept(name: String, bytes: Array[Byte], digest: Vector[Byte])
  private final case class Entry(
      capture: OpenIvmCheckpointReuse.Capture,
      signature: String,
      directories: Vector[String],
      tables: Vector[(String, Long)],
      files: Vector[Kept],
      bytes: Long
  )

  private val log           = LoggerFactory.getLogger(getClass)
  private val TableFile     = """[0-9]+\.(?:sst|blob)""".r.pattern
  private val MaxBytes      = 128L * 1024L * 1024L
  private val MaxEntries    = 65536
  private val MaxStoreBytes = 4L * 1024L * 1024L
  private val TableBytes    = 64L
  private val cache         = mutable.LinkedHashMap.empty[String, Entry]
  private var retainedBytes = 0L

  /** Remembers what `checkpoint`, just taken of the store at `store` and followed by its close, publishes, to publish
    * it again while the store's files stay as they are now. Anything unexpected leaves nothing remembered.
    */
  def remember(store: Path, checkpoint: Path, capture: OpenIvmCheckpointReuse.Capture): Unit = {
    forget(store)
    try {
      val before = signature(store)
      val entry  = before.flatMap(describe(store, checkpoint, _, capture))
      if (entry.isDefined && signature(store) == before) put(store.toString, entry.get)
    } catch {
      case NonFatal(error) if !interruption(error) =>
        log.warn(s"openivm state-sync: will capture $store afresh: $error")
    }
  }

  /** Rebuilds at `destination`, which must not exist yet, the capture remembered for the store at `store`, if the
    * store's files are exactly as they were then, before and after the rebuild. Returns None, leaving no
    * `destination`, when they are not or the rebuild fails.
    */
  def replay(store: Path, destination: Path): Option[OpenIvmCheckpointReuse.Capture] = {
    val key = store.toString
    synchronized(cache.get(key)) match {
      case None                                                            => None
      case Some(_) if Files.exists(destination, LinkOption.NOFOLLOW_LINKS) => None
      case Some(entry) =>
        val built = signature(store).contains(entry.signature) && rebuild(store, entry, destination)
        synchronized {
          if (cache.get(key).exists(_ eq entry)) {
            cache.remove(key)
            if (built) cache.put(key, entry) else retainedBytes -= entry.bytes
          }
        }
        if (built) Some(entry.capture) else None
    }
  }

  def forget(store: Path): Unit = synchronized {
    cache.remove(store.toString).foreach(entry => retainedBytes -= entry.bytes)
  }

  def clear(): Unit = synchronized {
    cache.clear()
    retainedBytes = 0L
  }

  private def put(key: String, entry: Entry): Unit = synchronized {
    cache.remove(key).foreach(previous => retainedBytes -= previous.bytes)
    while (cache.nonEmpty && (cache.size >= MaxEntries || retainedBytes + entry.bytes > MaxBytes)) {
      val (oldest, evicted) = cache.head
      cache.remove(oldest)
      retainedBytes -= evicted.bytes
    }
    if (entry.bytes <= MaxBytes) {
      cache.put(key, entry)
      retainedBytes += entry.bytes
    }
  }

  // A store's files that carry its state: all but the pack's transient files and the lock of multi-process mode.
  private def tracked(name: String): Boolean =
    !OpenIvmStateSync.isTransientRocksDbFile(name) && name != "openivm-jvm.lock"

  /** A digest of the store's files that carry state: each one's path, size, modification time and file key. Equal
    * digests mean no such file was added, removed, replaced, resized or touched. None when the store cannot be
    * summarized safely: it is no directory, holds an entry that is neither a regular file nor a directory, or a file
    * has no file key.
    */
  private def signature(store: Path): Option[String] =
    try {
      if (!Files.isDirectory(store, LinkOption.NOFOLLOW_LINKS)) None
      else {
        val lines = Vector.newBuilder[String]
        var safe  = true
        val walk  = Files.walk(store)
        try
          walk.iterator().asScala.foreach { path =>
            OpenIvmSnapshotArchive.checkInterrupted()
            val attrs = Files.readAttributes(path, classOf[BasicFileAttributes], LinkOption.NOFOLLOW_LINKS)
            if (attrs.isRegularFile) {
              if (tracked(path.getFileName.toString)) {
                if (attrs.fileKey() == null) safe = false
                val stamp = attrs.lastModifiedTime().to(TimeUnit.NANOSECONDS)
                lines += s"${relative(store, path)}\t${attrs.size()}\t$stamp\t${attrs.fileKey()}"
              }
            } else if (!attrs.isDirectory) safe = false
          }
        finally walk.close()
        if (safe) Some(hex(digest(lines.result().sorted.mkString("\n").getBytes(StandardCharsets.UTF_8)))) else None
      }
    } catch {
      case error: Throwable if interruption(error)  => throw error
      case _: IOException | _: UncheckedIOException => None
    }

  /** What the checkpoint at `checkpoint` publishes, once the pack drops its transient files: its directories, its
    * table files, each still the store's own, and the bytes of its other files. None when it is anything else.
    */
  private def describe(
      store: Path,
      checkpoint: Path,
      storeSignature: String,
      capture: OpenIvmCheckpointReuse.Capture
  ): Option[Entry] = {
    val directories = Vector.newBuilder[String]
    val tables      = Vector.newBuilder[(String, Long)]
    val files       = Vector.newBuilder[Kept]
    var count       = 0
    var bytes       = 0L
    var usable      = true
    val walk        = Files.walk(checkpoint)
    try {
      val paths = walk.iterator()
      while (usable && paths.hasNext) {
        val path = paths.next()
        if (path != checkpoint) {
          OpenIvmSnapshotArchive.checkInterrupted()
          val attrs = Files.readAttributes(path, classOf[BasicFileAttributes], LinkOption.NOFOLLOW_LINKS)
          val leaf  = path.getFileName.toString
          if (attrs.isDirectory) directories += relative(checkpoint, path)
          else if (!attrs.isRegularFile) usable = false
          else if (OpenIvmStateSync.isTransientRocksDbFile(leaf)) ()
          else if (path.getParent == checkpoint && TableFile.matcher(leaf).matches()) {
            val live = store.resolve(leaf)
            if (Files.isRegularFile(live, LinkOption.NOFOLLOW_LINKS) && Files.isSameFile(live, path)) {
              tables += leaf -> attrs.size()
              count += 1
            } else usable = false
          } else {
            bytes += attrs.size()
            if (bytes > MaxStoreBytes) usable = false
            else {
              val data = Files.readAllBytes(path)
              files += Kept(relative(checkpoint, path), data, digest(data).toVector)
            }
          }
        }
      }
    } finally walk.close()
    if (usable)
      Some(
        Entry(
          capture,
          storeSignature,
          directories.result(),
          tables.result(),
          files.result(),
          bytes + count * TableBytes
        )
      )
    else None
  }

  private def rebuild(store: Path, entry: Entry, destination: Path): Boolean = {
    var created = false
    val built =
      try {
        Files.createDirectory(destination)
        created = true
        entry.directories.foreach(name => Files.createDirectories(destination.resolve(name)))
        entry.tables.foreach { case (name, length) =>
          OpenIvmSnapshotArchive.checkInterrupted()
          val target = destination.resolve(name)
          link(store.resolve(name), target)
          if (Files.size(target) != length) throw new IOException(s"table file $name changed")
        }
        entry.files.foreach { file =>
          OpenIvmSnapshotArchive.checkInterrupted()
          if (digest(file.bytes).toVector != file.digest) throw new IOException(s"kept file ${file.name} is damaged")
          Files.write(destination.resolve(file.name), file.bytes, StandardOpenOption.CREATE_NEW)
        }
        // The store changed meanwhile: capture it afresh.
        val unchanged = signature(store).contains(entry.signature)
        OpenIvmSnapshotArchive.checkInterrupted()
        unchanged
      } catch {
        case error: Throwable if interruption(error) =>
          if (created)
            try remove(destination)
            catch { case cleanup: Throwable => error.addSuppressed(cleanup) }
          throw error
        case NonFatal(error) =>
          log.warn(s"openivm state-sync: will capture $store afresh: $error")
          false
      }
    // No partial copy may stay for the checkpoint that follows: a removal that fails fails the capture.
    if (!built && created) remove(destination)
    built
  }

  // A checkpoint links a table file where it can, and copies it where it cannot.
  private def link(source: Path, target: Path): Unit =
    try {
      Files.createLink(target, source)
      ()
    } catch {
      case _: UnsupportedOperationException | _: FileSystemException =>
        Files.copy(source, target)
        ()
    }

  // Removes the tree at `path`, which may be gone already. Any other failure propagates: an unknown state is no
  // absence.
  private def remove(path: Path): Unit = {
    val walk =
      try Files.walk(path)
      catch { case _: NoSuchFileException => return }
    try walk.iterator().asScala.toVector.sortBy(-_.getNameCount).foreach(Files.delete(_))
    finally walk.close()
  }

  private def interruption(error: Throwable): Boolean =
    error.isInstanceOf[InterruptedIOException] || Thread.currentThread().isInterrupted

  private def relative(root: Path, path: Path): String = root.relativize(path).iterator().asScala.mkString("/")

  private def digest(bytes: Array[Byte]): Array[Byte] = MessageDigest.getInstance("SHA-256").digest(bytes)

  private def hex(bytes: Array[Byte]): String = bytes.map(byte => f"${byte & 0xff}%02x").mkString
}
