package org.openivm.spark.common

import org.apache.spark.sql.SparkSession

import java.nio.ByteBuffer
import java.nio.channels.{FileChannel, FileLock}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, StandardOpenOption}
import java.security.MessageDigest
import java.util.Locale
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
  *
  * The same file holds each view's lifecycle, see [[acquireView]].
  */
private[spark] object CreateLoadLease {
  private val FileName = "_openivm-create-loads.lock"

  /** A held load id or view lifecycle. Release it after publication or rollback. */
  final class Lease private[CreateLoadLease] (root: Root, region: Long, shared: Boolean) {
    private var held = true

    def release(): Unit = root.synchronized {
      if (held) {
        held = false
        if (shared) root.unshare(region) else root.release(region)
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

    private val holders = mutable.HashMap.empty[Long, Int]

    /** Holds `region` for every holder in this JVM while no other driver holds it. */
    def share(region: Long): Boolean =
      holders.get(region) match {
        case Some(count) =>
          holders(region) = count + 1
          true
        case None =>
          tryAcquire(region) && {
            holders(region) = 1
            true
          }
      }

    def unshare(region: Long): Unit =
      holders.get(region).foreach { count =>
        if (count > 1) holders(region) = count - 1
        else {
          holders.remove(region)
          release(region)
        }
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

  private def open(spark: SparkSession): Root = roots.computeIfAbsent(file(spark), openRoot)

  private def hold(spark: SparkSession, key: String, shared: Boolean)(conflict: => String): Lease = {
    val root     = open(spark)
    val locked   = region(key)
    val deadline = System.nanoTime() + 5000000000L
    while (!root.synchronized(if (shared) root.share(locked) else root.tryAcquire(locked))) {
      if (System.nanoTime() > deadline) throw new IllegalStateException(conflict)
      Thread.sleep(10L)
    }
    new Lease(root, locked, shared)
  }

  /** Hold `loadId` until [[Lease.release]]. Fails while a running command holds it. A prune holds
    * it only while it examines one edge, so it is retried for five seconds.
    */
  def acquire(spark: SparkSession, loadId: String): Lease =
    hold(spark, loadId, shared = false)(s"Intercept load $loadId is held by another command")

  /** Hold the lifecycle of the materialized view named `table` against a CREATE, replacement,
    * promotion or DROP of that name on another driver that shares the state root. Reverse-index
    * entries are keyed by view name, so each such command holds it from before its first
    * reverse-index write until its cleanup ends. The key is the table name alone, which every
    * stored identity of the view contains, so same-named views of different databases share it.
    * Commands in one JVM share the lock: they are already serialized by name there, and a DROP
    * nests its views' removals. Fails after five seconds while another driver holds it.
    */
  def acquireView(spark: SparkSession, table: String): Lease =
    hold(spark, s"view:${table.toLowerCase(Locale.ROOT)}", shared = true)(
      s"Materialized view $table is being created, replaced, promoted or dropped by another driver"
    )

  /** Hold `loadId` if no one does. `None` while a command holds it or its lock cannot be read. */
  def tryHold(spark: SparkSession, loadId: String): Option[Lease] =
    try {
      val root   = open(spark)
      val locked = region(loadId)
      if (root.synchronized(root.tryAcquire(locked))) Some(new Lease(root, locked, shared = false)) else None
    } catch { case NonFatal(_) => None }
}
