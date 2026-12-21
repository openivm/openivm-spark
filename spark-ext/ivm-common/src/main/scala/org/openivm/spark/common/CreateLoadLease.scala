package org.openivm.spark.common

import org.apache.spark.sql.SparkSession

import java.nio.ByteBuffer
import java.nio.channels.{FileChannel, FileLock}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, StandardOpenOption}
import java.security.MessageDigest
import java.util.concurrent.ConcurrentHashMap
import scala.collection.mutable
import scala.util.control.NonFatal

/** Liveness of an intercept CREATE's initial load across drivers that share a state root.
  *
  * The CREATE holds an exclusive byte-range lock, keyed by its load id, in one file beside the
  * state root. It takes the lock before it writes the load's reverse edges and keeps it until it
  * registers the view or ends. The operating system releases the lock with the driver, so an
  * edge whose lock no one holds belongs to a finished, failed or lost attempt.
  */
private[spark] object CreateLoadLease {
  private val FileName = "_openivm-create-loads.lock"

  /** A held load id. Release it after publication or rollback. */
  final class Lease private[CreateLoadLease] (root: Root, region: Long) {
    private var held = true

    def release(): Unit = root.synchronized {
      if (held) {
        held = false
        root.release(region)
      }
    }
  }

  private final class Root(channel: FileChannel) {
    private val held = mutable.HashMap.empty[Long, (FileLock, Int)]

    def tryAcquire(region: Long): Boolean = held.get(region) match {
      case Some((lock, count)) =>
        held(region) = lock -> (count + 1)
        true
      case None =>
        Option(channel.tryLock(region, 1L, false)).exists { lock =>
          held(region) = lock -> 1
          true
        }
    }

    def release(region: Long): Unit = held.get(region).foreach { case (lock, count) =>
      if (count > 1) held(region) = lock -> (count - 1)
      else {
        held.remove(region)
        lock.release()
      }
    }

    def isLive(region: Long): Boolean = held.contains(region) || {
      val probe = channel.tryLock(region, 1L, false)
      probe == null || { probe.release(); false }
    }
  }

  // One channel per file for the JVM's lifetime: closing any descriptor of the file would drop
  // every POSIX lock this JVM holds on it.
  private val roots = new ConcurrentHashMap[Path, Root]()

  private def file(spark: SparkSession): Path =
    OpenIvmStatePaths.warehouseRoot(spark).resolve(FileName).toAbsolutePath.normalize

  private def region(loadId: String): Long =
    ByteBuffer.wrap(MessageDigest.getInstance("SHA-256").digest(loadId.getBytes(UTF_8))).getLong >>> 2

  private val openRoot = new java.util.function.Function[Path, Root] {
    override def apply(path: Path): Root = {
      Files.createDirectories(path.getParent)
      new Root(FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.WRITE))
    }
  }

  private def open(path: Path, create: Boolean): Option[Root] =
    Option(roots.get(path)).orElse {
      if (!create && !Files.exists(path)) None else Some(roots.computeIfAbsent(path, openRoot))
    }

  /** Hold `loadId` until [[Lease.release]]. Fails while another driver holds it. Another driver's
    * [[isLive]] probe holds the lock only briefly, so it is retried for half a second.
    */
  def acquire(spark: SparkSession, loadId: String): Lease = {
    val root     = open(file(spark), create = true).get
    val locked   = region(loadId)
    val deadline = System.nanoTime() + 500000000L
    while (!root.synchronized(root.tryAcquire(locked))) {
      if (System.nanoTime() > deadline)
        throw new IllegalStateException(s"Intercept CREATE load $loadId is held by another driver")
      Thread.sleep(10L)
    }
    new Lease(root, locked)
  }

  /** Whether a running CREATE holds `loadId`. Unreadable lock state counts as live. */
  def isLive(spark: SparkSession, loadId: String): Boolean =
    try open(file(spark), create = false).exists(root => root.synchronized(root.isLive(region(loadId))))
    catch { case NonFatal(_) => true }
}
