package org.openivm.spark.common.rocksdb

import org.rocksdb.RocksDB
import org.slf4j.LoggerFactory

import java.nio.file.{Files, Path}
import java.security.MessageDigest
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

private[rocksdb] object OpenIvmCheckpointReuse {
  final case class Identity(
      handle: RocksDB,
      directoryKey: Object,
      identityFileKey: Object,
      currentFileKey: Object,
      identityDigest: String,
      sequence: Long,
      columnFamilies: Set[String],
      manifests: Vector[(String, String)]
  )

  private final case class FileCopy(name: String, bytes: Array[Byte], digest: Vector[Byte])
  private final case class Entry(identity: Identity, files: Vector[FileCopy], bytes: Long)

  /** A store's capture. `sequence` and `families` are the store's sequence number and column families at the
    * capture, when they were read.
    */
  final case class Capture(
      outcome: String,
      requiresV3: Boolean,
      retain: Option[() => Unit] = None,
      sequence: Option[Long] = None,
      families: Set[String] = Set.empty
  )
  private val log           = LoggerFactory.getLogger(getClass)
  private val maxBytes      = 128L * 1024L * 1024L
  private val maxEntries    = 256
  private val maxStoreBytes = 16L * 1024L * 1024L
  private val maxStoreFiles = 1024
  private val cache         = mutable.LinkedHashMap.empty[OpenIvmRocksDB, Entry]
  private var retainedBytes = 0L

  private def hash(bytes: Array[Byte]): Vector[Byte] = MessageDigest.getInstance("SHA-256").digest(bytes).toVector

  def readIdentity[A](read: => Option[A]): Option[A] =
    try read
    catch {
      case interrupted: java.io.InterruptedIOException => throw interrupted
      case error: java.io.IOException =>
        log.warn("openivm state-sync: checkpoint identity unavailable; capturing natively", error)
        None
    }

  private def remove(db: OpenIvmRocksDB): Unit =
    cache.remove(db).foreach(entry => retainedBytes -= entry.bytes)

  private def readCheckpoint(path: Path, identity: Identity): Option[Entry] = {
    val paths = Files.walk(path)
    try {
      val files = paths.iterator().asScala.filter(_ != path).take(maxStoreFiles * 2 + 1).toVector
      if (files.size > maxStoreFiles * 2) return None
      if (files.exists(Files.isSymbolicLink(_))) throw new java.io.IOException("symbolic checkpoint entry")
      if (files.exists(file => !Files.isDirectory(file) && !Files.isRegularFile(file)))
        throw new java.io.IOException("non-regular checkpoint entry")
      val regular = files.filter(Files.isRegularFile(_)).sortBy(_.toString)
      val size    = regular.map(Files.size(_)).sum
      if (regular.size > maxStoreFiles || size > maxStoreBytes) None
      else {
        val copies = regular.map { file =>
          OpenIvmSnapshotArchive.checkInterrupted()
          val bytes = Files.readAllBytes(file)
          FileCopy(path.relativize(file).toString, bytes, hash(bytes))
        }
        val actualSize = copies.map(_.bytes.length.toLong).sum
        if (actualSize > maxStoreBytes) None else Some(Entry(identity, copies, actualSize))
      }
    } finally paths.close()
  }

  private def retain(db: OpenIvmRocksDB, path: Path, identity: Identity): Unit = {
    try {
      readCheckpoint(path, identity).foreach { entry =>
        synchronized {
          remove(db)
          if (!db.isClosed) {
            while (cache.nonEmpty && (cache.size >= maxEntries || retainedBytes + entry.bytes > maxBytes))
              remove(cache.head._1)
            cache.put(db, entry)
            retainedBytes += entry.bytes
          }
        }
      }
    } catch {
      case _: java.io.InterruptedIOException =>
        Thread.currentThread().interrupt()
        log.info("openivm state-sync: interrupted after publication; checkpoint reuse retention skipped")
      case NonFatal(error) => log.warn("openivm state-sync: could not retain checkpoint for reuse", error)
    }
  }

  private def copy(entry: Entry, destination: Path): Boolean = {
    if (
      entry.files.exists { file =>
        OpenIvmSnapshotArchive.checkInterrupted()
        hash(file.bytes) != file.digest
      }
    ) false
    else {
      try {
        Files.createDirectories(destination)
        entry.files.foreach { file =>
          OpenIvmSnapshotArchive.checkInterrupted()
          val target = destination.resolve(file.name)
          Files.createDirectories(target.getParent)
          Files.write(target, file.bytes)
        }
        true
      } catch {
        case interrupted: java.io.InterruptedIOException => throw interrupted
        case error: java.io.IOException =>
          log.warn("openivm state-sync: cached checkpoint copy failed; capturing natively", error)
          if (Files.exists(destination)) {
            val paths = Files.walk(destination)
            try paths.iterator().asScala.toVector.sortBy(_.getNameCount).reverse.foreach(Files.delete(_))
            catch {
              case cleanup: java.io.IOException =>
                error.addSuppressed(cleanup)
                throw error
            } finally paths.close()
          }
          false
      }
    }
  }

  def checkpoint(db: OpenIvmRocksDB, destination: Path): Capture =
    db.withCheckpointIdentity { identity =>
      val previous = synchronized { cache.get(db) }
      previous match {
        case Some(entry) if entry.identity == identity && copy(entry, destination) =>
          synchronized {
            if (cache.get(db).exists(_ eq entry)) {
              remove(db)
              cache.put(db, entry)
              retainedBytes += entry.bytes
            }
          }
          Capture("reuse", identity.columnFamilies.contains(OpenIvmRocksDB.RetainedBlocks))
        case _ =>
          val outcome  = if (previous.isDefined) "fallback" else "fresh"
          val families = db.checkpointTo(destination)
          Capture(
            outcome,
            families.contains(OpenIvmRocksDB.RetainedBlocks),
            Some(() => retain(db, destination, identity))
          )
      }
    }.getOrElse {
      Capture("fallback", db.checkpointTo(destination).contains(OpenIvmRocksDB.RetainedBlocks))
    }

  def evict(db: OpenIvmRocksDB): Unit = synchronized { remove(db) }

  private[rocksdb] def clearForTesting(): Unit = synchronized {
    cache.clear()
    retainedBytes = 0L
  }

  private[rocksdb] def corruptForTesting(db: OpenIvmRocksDB): Unit = synchronized {
    val file = cache(db).files
      .find(_.bytes.nonEmpty)
      .getOrElse(
        throw new IllegalStateException("cached checkpoint has no non-empty file")
      )
    file.bytes(0) = (file.bytes(0) ^ 1).toByte
  }
}
