package org.openivm.spark.common.rocksdb

import java.io.{DataInputStream, DataOutputStream, FileNotFoundException, IOException}
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.{Callable, ExecutionException, ExecutorCompletionService, Executors, TimeUnit}

import org.apache.hadoop.fs.{EtagSource, FileStatus, FileSystem, Path}

import scala.collection.mutable
import scala.util.control.NonFatal

/** Immutable V3 objects are siblings of snapshots, never owned by any one generation. */
private[rocksdb] object OpenIvmSnapshotObjects {
  val BlockBytes: Int = 8 * 1024 * 1024
  val DigestChars     = 64
  val RefBytes        = 4 + DigestChars
  private val Hex     = "0123456789abcdef"

  def sha256(data: Array[Byte]): String = {
    val digest = MessageDigest.getInstance("SHA-256").digest(data)
    val hex    = new StringBuilder(DigestChars)
    digest.foreach { b =>
      hex.append(Hex.charAt((b & 0xff) >>> 4))
      hex.append(Hex.charAt(b & 0x0f))
    }
    hex.toString
  }

  final case class Ref(length: Int, digest: String) {
    def write(out: DataOutputStream): Unit = {
      out.writeInt(length)
      out.writeBytes(digest)
    }
    private[rocksdb] def path(control: Path): Path =
      new Path(new Path(control, "objects-v3"), digest.take(2) + "/" + digest)
  }

  def readRef(in: DataInputStream): Ref = {
    val length = in.readInt()
    val digest = new String(in.readNBytes(DigestChars), java.nio.charset.StandardCharsets.US_ASCII)
    if (length <= 0 || length > BlockBytes || digest.length != DigestChars || !digest.forall(c => Hex.indexOf(c) >= 0))
      throw new IOException("openivm state-sync: invalid V3 object reference")
    Ref(length, digest)
  }

  def verified(fs: FileSystem, path: Path, ref: Ref): Array[Byte] = {
    OpenIvmSnapshotArchive.checkInterrupted()
    val input = fs.open(path)
    try {
      val data = new Array[Byte](ref.length)
      input.readFully(data)
      if (input.read() != -1 || sha256(data) != ref.digest)
        throw new IOException("openivm state-sync: V3 object checksum or length mismatch at " + path)
      data
    } finally input.close()
  }

  /** Only the last confirmed publication for this destination may supply trusted object receipts.
    * Loss or eviction costs a read-back. An uncommitted attempt cannot seed the next publication.
    */
  final class Receipts(val capacity: Int = 16384) {
    require(capacity > 0)
    private var confirmed = mutable.LinkedHashMap.empty[Ref, Option[String]]

    private[OpenIvmSnapshotObjects] def contains(ref: Ref, tag: Option[String]): Boolean =
      tag.isDefined && confirmed.get(ref).contains(tag)

    private[OpenIvmSnapshotObjects] def replace(next: mutable.LinkedHashMap[Ref, Option[String]]): Unit =
      confirmed = next
  }

  private def version(status: FileStatus): Option[String] = status match {
    case source: EtagSource => Option(source.getEtag).filter(tag => tag.nonEmpty && !tag.startsWith("W/"))
    case _                  => None
  }

  /** Backpressure includes completed work until the caller has observed its result. Workers never
    * enqueue children or wait for each other. Do not release the staging tree while I/O is live.
    */
  final class Transfers private (width: Int) {
    private val pool      = Executors.newFixedThreadPool(width)
    private val completed = new ExecutorCompletionService[Unit](pool)
    private var pending   = 0

    private def awaitOne(): Unit =
      try {
        completed.take().get()
        pending -= 1
      } catch {
        case error: ExecutionException => throw error.getCause
        case _: InterruptedException =>
          Thread.currentThread().interrupt()
          throw new java.io.InterruptedIOException("openivm state-sync: interrupted V3 transfer")
      }

    def submit(work: => Unit): Unit = {
      OpenIvmSnapshotArchive.checkInterrupted()
      if (pending == width) awaitOne()
      completed.submit(new Callable[Unit] {
        override def call(): Unit = work
      })
      pending += 1
    }
  }

  object Transfers {
    def run[A](width: Int)(body: Transfers => A): A = {
      val transfers = new Transfers(width)
      try {
        val result = body(transfers)
        while (transfers.pending > 0) transfers.awaitOne()
        OpenIvmSnapshotArchive.checkInterrupted()
        result
      } finally {
        transfers.pool.shutdownNow()
        var interrupted = false
        while (!transfers.pool.isTerminated)
          try transfers.pool.awaitTermination(Long.MaxValue, TimeUnit.NANOSECONDS)
          catch { case _: InterruptedException => interrupted = true }
        if (interrupted) Thread.currentThread().interrupt()
      }
    }
  }

  final class Writer(fs: FileSystem, control: Path, receipts: Receipts) {
    private val inFlight      = mutable.Set.empty[Ref]
    private val seen          = mutable.LinkedHashMap.empty[Ref, Option[String]]
    private var uploaded      = 0L
    private var created       = 0L
    private var reused        = 0L
    private var hits          = 0L
    private var verifiedBytes = 0L
    private var nanos         = 0L
    private var sealedWriter  = false
    def uploadedBytes: Long   = uploaded
    def uploadedObjects: Long = created
    def reusedBytes: Long     = reused
    def reusedObjects: Long   = hits
    def readBackBytes: Long   = verifiedBytes
    def objectIoNanos: Long   = nanos

    def committed(): Unit = {
      require(inFlight.isEmpty)
      sealedWriter = true
      receipts.replace(seen)
    }

    def put(data: Array[Byte], transfers: Option[Transfers] = None): Ref = {
      OpenIvmSnapshotArchive.checkInterrupted()
      require(!sealedWriter && data.nonEmpty && data.length <= BlockBytes)
      val ref = Ref(data.length, sha256(data))
      if (synchronized(!seen.contains(ref) && inFlight.add(ref))) {
        transfers match {
          case Some(window) => window.submit(transfer(ref, data))
          case None         => transfer(ref, data)
        }
      }
      ref
    }

    private def transfer(ref: Ref, data: Array[Byte]): Unit = {
      val started = System.nanoTime()
      val path    = ref.path(control)
      val existing =
        try Some(fs.getFileStatus(path))
        catch { case _: FileNotFoundException => None }
      val tag = existing match {
        case Some(value) =>
          if (value.getLen != ref.length || !value.isFile)
            throw new IOException("openivm state-sync: invalid V3 object length at " + path)
          // A timestamp cannot prove identity. Re-read unless the backend exposes the same strong ETag
          // as the last confirmed publication. No ETag or an evicted receipt is a safe cache miss.
          val current = version(value)
          if (!receipts.contains(ref, current)) readBack(path, data)
          current
        case None =>
          install(path, ref, data)
      }
      val elapsed = System.nanoTime() - started
      synchronized {
        if (existing.isDefined) {
          reused += ref.length
          hits += 1
        } else {
          uploaded += ref.length
          created += 1
        }
        inFlight.remove(ref)
        if (seen.size >= receipts.capacity) seen.remove(seen.head._1)
        seen.put(ref, tag)
        nanos += elapsed
      }
    }

    // The writer already has the authenticated bytes. Compare them directly in bounded slices
    // instead of allocating and hashing a second full copy of every block on a cache miss.
    private def readBack(path: Path, expected: Array[Byte]): Unit = {
      val buffer = new Array[Byte](math.min(64 * 1024, expected.length))
      val in     = fs.open(path)
      try {
        var offset = 0
        while (offset < expected.length) {
          OpenIvmSnapshotArchive.checkInterrupted()
          val n = math.min(buffer.length, expected.length - offset)
          in.readFully(buffer, 0, n)
          if (!java.util.Arrays.equals(buffer, 0, n, expected, offset, offset + n))
            throw new IOException("openivm state-sync: V3 object checksum mismatch at " + path)
          offset += n
        }
        if (in.read() != -1) throw new IOException("openivm state-sync: V3 object length mismatch at " + path)
        synchronized { verifiedBytes += expected.length }
      } finally in.close()
    }

    private def install(path: Path, ref: Ref, data: Array[Byte]): Option[String] = {
      // A short write must not poison an immutable name. Install only a closed, verified object.
      val temp      = new Path(path.getParent, "." + UUID.randomUUID().toString + ".pending")
      var installed = false
      try {
        val output = fs.create(temp, false)
        try output.write(data)
        finally output.close()
        val pending = fs.getFileStatus(temp)
        if (!pending.isFile || pending.getLen != ref.length)
          throw new IOException("openivm state-sync: V3 temporary upload length mismatch at " + temp)
        // The temporary path is unique. Check it before installation so a bad upload cannot poison a
        // reusable name. A tag observed only after rename cannot prove the identity of those bytes.
        readBack(temp, data)
        installed = fs.rename(temp, path)
        val value = fs.getFileStatus(path)
        if (!value.isFile || value.getLen != ref.length)
          throw new IOException("openivm state-sync: V3 upload length mismatch at " + path)
        val tag = version(value)
        if (!installed || tag.isEmpty || tag != version(pending)) {
          // A concurrent uploader may have won, or rename may have copied the data. Without
          // matching strong versions, verify the installed bytes before committing the root.
          readBack(path, data)
        }
        tag
      } finally
        if (!installed) {
          try fs.delete(temp, false)
          catch { case NonFatal(_) => () }
        }
    }
  }
}
