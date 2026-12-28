package org.openivm.spark.common.rocksdb

import java.io.{DataInputStream, DataOutputStream, FileNotFoundException, IOException}
import java.security.MessageDigest
import java.util.UUID
import java.util.concurrent.{Callable, ExecutionException, ExecutorCompletionService, Executors, TimeUnit}

import org.apache.hadoop.fs.{EtagSource, FileStatus, FileSystem, Path}

import scala.collection.mutable
import scala.util.control.NonFatal

/** Immutable V3 objects are siblings of snapshots, never owned by any one generation.
  *
  * A publication installs the objects it writes in a namespace of its own, named after its generation, and reuses an
  * existing object only when the generation it descends from references it. No name is written twice, so a delete
  * that lands late, as from a writer that stalled after it confirmed its lease, never removes an object that a later
  * generation references. Builds before namespaces kept every object in one shared namespace; their references still
  * read.
  */
private[rocksdb] object OpenIvmSnapshotObjects {
  val BlockBytes: Int = 8 * 1024 * 1024
  val DigestChars     = 64

  /** A reference to an object of the shared namespace. */
  val LegacyRefBytes: Int = 4 + DigestChars

  /** The longest reference: one to an object of a publication's namespace. */
  val RefBytes: Int = LegacyRefBytes + 24

  /** A publication's namespace: its generation. */
  val Namespace: scala.util.matching.Regex =
    "[0-9]{19}-[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}".r
  private val Namespaced = Int.MinValue
  private val Hex        = "0123456789abcdef"

  def sha256(data: Array[Byte]): String = {
    val digest = MessageDigest.getInstance("SHA-256").digest(data)
    val hex    = new StringBuilder(DigestChars)
    digest.foreach { b =>
      hex.append(Hex.charAt((b & 0xff) >>> 4))
      hex.append(Hex.charAt(b & 0x0f))
    }
    hex.toString
  }

  /** An object: its encoded length and SHA-256, and the namespace of the publication that installed it, or None for the
    * shared namespace of builds before namespaces. A namespaced reference sets the high bit of its length and adds the
    * generation's time stamp and UUID.
    */
  final case class Ref(length: Int, digest: String, namespace: Option[String] = None) {
    def write(out: DataOutputStream): Unit = namespace match {
      case None =>
        out.writeInt(length)
        out.writeBytes(digest)
      case Some(generation) =>
        require(Namespace.pattern.matcher(generation).matches(), "invalid V3 object namespace")
        val id = UUID.fromString(generation.substring(20))
        out.writeInt(length | Namespaced)
        out.writeBytes(digest)
        out.writeLong(generation.substring(0, 19).toLong)
        out.writeLong(id.getMostSignificantBits)
        out.writeLong(id.getLeastSignificantBits)
    }

    /** Where the object is, below `objects-v3`. */
    def name: String = namespace.getOrElse(digest.take(2)) + "/" + digest

    private[rocksdb] def path(control: Path): Path = new Path(new Path(control, "objects-v3"), name)
  }

  def readRef(in: DataInputStream): Ref = {
    val encoded = in.readInt()
    val length  = encoded & Int.MaxValue
    val digest  = new String(in.readNBytes(DigestChars), java.nio.charset.StandardCharsets.US_ASCII)
    val namespace =
      if (encoded >= 0) None
      else {
        val stamp = in.readLong()
        val id    = new UUID(in.readLong(), in.readLong())
        if (stamp < 0) throw new IOException("openivm state-sync: invalid V3 object reference")
        Some(f"$stamp%019d-$id")
      }
    if (length <= 0 || length > BlockBytes || digest.length != DigestChars || !digest.forall(c => Hex.indexOf(c) >= 0))
      throw new IOException("openivm state-sync: invalid V3 object reference")
    Ref(length, digest, namespace)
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

  /** Writes the objects of one publication into `namespace`, its generation, which no earlier publication used. With
    * None it writes the shared namespace of builds before namespaces, as only tests do.
    *
    * Of existing objects it reuses only those of `base`, the references of the generation the publication descends
    * from. With `trusted` it reuses them without a status call or a read-back: that generation is retained, and only
    * collection deletes objects, never one that a retained generation references. Otherwise an object of `base` is
    * reused only once its storage version or its bytes prove it holds the same bytes. Anything else is uploaded into
    * the namespace, never over an existing object, so a delete planned before this publication began, however late it
    * lands, cannot remove an object it references.
    */
  final class Writer(
      fs: FileSystem,
      control: Path,
      namespace: Option[String],
      receipts: Receipts,
      base: Iterable[Ref] = Nil,
      trusted: Boolean = false
  ) {
    require(namespace.forall(Namespace.pattern.matcher(_).matches()), "invalid V3 object namespace")
    private lazy val kept       = base.iterator.map(ref => (ref.length, ref.digest) -> ref).toMap
    private val chosen          = mutable.HashMap.empty[(Int, String), Ref]
    private val seen            = mutable.LinkedHashMap.empty[Ref, Option[String]]
    private val referenced      = mutable.HashSet.empty[Ref]
    private var uploaded        = 0L
    private var created         = 0L
    private var reused          = 0L
    private var hits            = 0L
    private var verifiedBytes   = 0L
    private var statusCalls     = 0L
    private var nanos           = 0L
    private var sealedWriter    = false
    def uploadedBytes: Long     = uploaded
    def uploadedObjects: Long   = created
    def reusedBytes: Long       = reused
    def reusedObjects: Long     = hits
    def readBackBytes: Long     = verifiedBytes
    def objectStatusCalls: Long = statusCalls
    def objectIoNanos: Long     = nanos

    /** Every object this publication's inventory references, whether written, found or carried. */
    def references: collection.Set[Ref] = referenced

    def committed(): Unit = {
      sealedWriter = true
      receipts.replace(seen)
    }

    /** Records objects an unchanged file keeps from the generation this publication descends from. */
    def carried(ref: Ref, nested: Iterable[Ref]): Unit = {
      require(!sealedWriter)
      countReuse(ref)
      nested.foreach(countReuse)
    }

    private def countReuse(ref: Ref): Unit =
      if (referenced.add(ref)) {
        reused += ref.length
        hits += 1
      }

    def put(data: Array[Byte]): Ref = put(data, shared = true)

    /** [[put]]; with `shared` false, an object of the shared namespace is uploaded into this one instead of reused, so
      * that builds before namespaces cannot read a root that references it.
      */
    def put(data: Array[Byte], shared: Boolean, transfers: Option[Transfers] = None): Ref = {
      OpenIvmSnapshotArchive.checkInterrupted()
      require(!sealedWriter && data.nonEmpty && data.length <= BlockBytes)
      val key                       = data.length -> sha256(data)
      def usable(ref: Ref): Boolean = shared || ref.namespace.isDefined || namespace.isEmpty
      chosen.get(key).filter(usable) match {
        case Some(known) => known
        case None =>
          val ref = kept.get(key).filter(usable) match {
            case Some(existing) if trusted => reuse(existing, None)
            case Some(existing) => timed(intact(existing, data)).fold(upload(key, data, transfers))(reuse(existing, _))
            case None           => upload(key, data, transfers)
          }
          chosen.put(key, ref)
          ref
      }
    }

    private def reuse(ref: Ref, tag: Option[String]): Ref = {
      countReuse(ref)
      remember(ref, tag)
      ref
    }

    private def upload(key: (Int, String), data: Array[Byte], transfers: Option[Transfers]): Ref = {
      val ref = Ref(key._1, key._2, namespace)
      referenced += ref
      def transfer(): Unit = remember(ref, timed(install(ref.path(control), ref, data)))
      transfers match {
        case Some(pool) => pool.submit(transfer())
        case None       => transfer()
      }
      ref
    }

    private def timed[A](work: => A): A = {
      val started = System.nanoTime()
      try work
      finally synchronized { nanos += System.nanoTime() - started }
    }

    private def remember(ref: Ref, tag: Option[String]): Unit = synchronized {
      if (seen.size >= receipts.capacity) seen.remove(seen.head._1)
      seen.put(ref, tag)
    }

    /** The storage version of `ref`, an object of the base, once it proves to hold `data`. A missing or different
      * object is left to collection, and `data` is uploaded instead.
      */
    private def intact(ref: Ref, data: Array[Byte]): Option[Option[String]] = {
      val path = ref.path(control)
      synchronized { statusCalls += 1 }
      val existing =
        try Some(fs.getFileStatus(path))
        catch { case _: FileNotFoundException => None }
      existing.filter(value => value.isFile && value.getLen == ref.length).flatMap { value =>
        // A timestamp cannot prove identity. Re-read unless the backend exposes the same strong ETag
        // as the last confirmed publication. No ETag or an evicted receipt is a safe cache miss.
        val tag = version(value)
        if (receipts.contains(ref, tag) || sameBytes(path, data)) Some(tag) else None
      }
    }

    // The writer already has the authenticated bytes. Compare them directly in bounded slices
    // instead of allocating and hashing a second full copy of every block on a cache miss.
    private def sameBytes(path: Path, expected: Array[Byte]): Boolean = {
      val buffer = new Array[Byte](64 * 1024)
      val in     = fs.open(path)
      try {
        var offset = 0
        var same   = true
        while (same && offset < expected.length) {
          OpenIvmSnapshotArchive.checkInterrupted()
          val n = math.min(buffer.length, expected.length - offset)
          in.readFully(buffer, 0, n)
          same = java.util.Arrays.equals(buffer, 0, n, expected, offset, offset + n)
          offset += n
        }
        same = same && in.read() == -1
        if (same) synchronized { verifiedBytes += expected.length }
        same
      } finally in.close()
    }

    private def readBack(path: Path, expected: Array[Byte]): Unit =
      if (!sameBytes(path, expected))
        throw new IOException("openivm state-sync: V3 object checksum mismatch at " + path)

    private def install(path: Path, ref: Ref, data: Array[Byte]): Option[String] = {
      // A short write must not poison an immutable name. Install only a closed, verified object.
      val temp      = new Path(path.getParent, "." + UUID.randomUUID().toString + ".pending")
      var installed = false
      try {
        val output = fs.create(temp, false)
        try output.write(data)
        finally output.close()
        synchronized { statusCalls += 1 }
        val pending = fs.getFileStatus(temp)
        if (!pending.isFile || pending.getLen != ref.length)
          throw new IOException("openivm state-sync: V3 temporary upload length mismatch at " + temp)
        // The temporary path is unique. Check it before installation so a bad upload cannot poison the object's
        // name. A tag observed only after rename cannot prove the identity of those bytes.
        readBack(temp, data)
        installed = fs.rename(temp, path)
        synchronized { statusCalls += 1 }
        val value = fs.getFileStatus(path)
        if (!value.isFile || value.getLen != ref.length)
          throw new IOException("openivm state-sync: V3 upload length mismatch at " + path)
        val tag = version(value)
        if (!installed || tag.isEmpty || tag != version(pending)) {
          // A concurrent uploader may have won, or rename may have copied the data. Without
          // matching strong versions, verify the installed bytes before committing the root.
          readBack(path, data)
        }
        synchronized { uploaded += ref.length; created += 1 }
        tag
      } finally
        if (!installed) {
          try fs.delete(temp, false)
          catch { case NonFatal(_) => () }
        }
    }
  }
}
