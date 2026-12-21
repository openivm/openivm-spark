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

/** The lifetime of an intercept load across drivers that share a state root.
  *
  * A CREATE, or a FULL view's promotion to incremental, holds an exclusive byte-range lock keyed
  * by its load id in one file beside the state root. It takes the lock before it writes the load's
  * reverse edges and keeps it until it registers the view or ends. The operating system releases
  * the lock with the driver, so an edge whose lock no one holds belongs to a finished, failed or
  * lost attempt. A prune holds the same lock while it decides whether such an edge is still needed
  * and retires it, so no retry checks the edge and no command registers over it meanwhile. Holders
  * exclude each other within one JVM, too.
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
    private val held = mutable.HashMap.empty[Long, FileLock]

    def tryAcquire(region: Long): Boolean =
      !held.contains(region) && Option(channel.tryLock(region, 1L, false)).exists { lock =>
        held(region) = lock
        true
      }

    def release(region: Long): Unit = held.remove(region).foreach(_.release())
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

  private def open(spark: SparkSession): Root = roots.computeIfAbsent(file(spark), openRoot)

  /** Hold `loadId` until [[Lease.release]]. Fails while a running command holds it. A prune holds
    * it only while it examines one edge, so it is retried for five seconds.
    */
  def acquire(spark: SparkSession, loadId: String): Lease = {
    val root     = open(spark)
    val locked   = region(loadId)
    val deadline = System.nanoTime() + 5000000000L
    while (!root.synchronized(root.tryAcquire(locked))) {
      if (System.nanoTime() > deadline)
        throw new IllegalStateException(s"Intercept load $loadId is held by another command")
      Thread.sleep(10L)
    }
    new Lease(root, locked)
  }

  /** Hold `loadId` if no one does. `None` while a command holds it or its lock cannot be read. */
  def tryHold(spark: SparkSession, loadId: String): Option[Lease] =
    try {
      val root   = open(spark)
      val locked = region(loadId)
      if (root.synchronized(root.tryAcquire(locked))) Some(new Lease(root, locked)) else None
    } catch { case NonFatal(_) => None }
}
