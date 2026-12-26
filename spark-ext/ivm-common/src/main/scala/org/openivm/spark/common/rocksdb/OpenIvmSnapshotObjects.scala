package org.openivm.spark.common.rocksdb

import java.io.{DataInputStream, DataOutputStream, FileNotFoundException, IOException}
import java.security.MessageDigest
import java.util.UUID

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

  final class Writer(
      fs: FileSystem,
      control: Path,
      receipts: Receipts,
      confirmed: Ref => Boolean = _ => false
  ) {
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
    def carried(ref: Ref, bytes: Long, nested: Iterable[Ref]): Unit = {
      require(!sealedWriter)
      referenced += ref
      referenced ++= nested
      reused += bytes
      hits += 1
    }

    def put(data: Array[Byte]): Ref = {
      OpenIvmSnapshotArchive.checkInterrupted()
      require(!sealedWriter && data.nonEmpty && data.length <= BlockBytes)
      val ref = Ref(data.length, sha256(data))
      referenced += ref
      // The generation this publication descends from references the object, so it exists and stays.
      if (!seen.contains(ref) && confirmed(ref)) {
        reused += ref.length
        hits += 1
        if (seen.size >= receipts.capacity) seen.remove(seen.head._1)
        seen.put(ref, None)
      }
      if (!seen.contains(ref)) {
        val started = System.nanoTime()
        val path    = ref.path(control)
        statusCalls += 1
        val existing =
          try Some(fs.getFileStatus(path))
          catch { case _: FileNotFoundException => None }
        val tag = existing match {
          case Some(value) if !value.isFile =>
            throw new IOException("openivm state-sync: invalid V3 object at " + path)
          // A timestamp cannot prove identity. Re-read unless the backend exposes the same strong ETag
          // as the last confirmed publication. No ETag or an evicted receipt is a safe cache miss.
          case Some(value)
              if value.getLen == ref.length && (receipts.contains(ref, version(value)) || sameBytes(path, data)) =>
            reused += ref.length
            hits += 1
            version(value)
          case Some(_) =>
            // The name is the digest of these bytes, so other bytes there damage every generation that references
            // them. Replace them.
            fs.delete(path, false)
            install(path, ref, data)
          case None =>
            install(path, ref, data)
        }
        if (seen.size >= receipts.capacity) seen.remove(seen.head._1)
        seen.put(ref, tag)
        nanos += System.nanoTime() - started
      }
      ref
    }

    // The writer already has the authenticated bytes. Compare them directly in bounded slices
    // instead of allocating and hashing a second full copy of every block on a cache miss.
    private lazy val buffer = new Array[Byte](64 * 1024)
    private def sameBytes(path: Path, expected: Array[Byte]): Boolean = {
      val in = fs.open(path)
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
        if (same) verifiedBytes += expected.length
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
        statusCalls += 1
        val pending = fs.getFileStatus(temp)
        if (!pending.isFile || pending.getLen != ref.length)
          throw new IOException("openivm state-sync: V3 temporary upload length mismatch at " + temp)
        // The temporary path is unique. Check it before installation so a bad upload cannot poison a
        // reusable name. A tag observed only after rename cannot prove the identity of those bytes.
        readBack(temp, data)
        installed = fs.rename(temp, path)
        statusCalls += 1
        val value = fs.getFileStatus(path)
        if (!value.isFile || value.getLen != ref.length)
          throw new IOException("openivm state-sync: V3 upload length mismatch at " + path)
        val tag = version(value)
        if (!installed || tag.isEmpty || tag != version(pending)) {
          // A concurrent uploader may have won, or rename may have copied the data. Without
          // matching strong versions, verify the installed bytes before committing the root.
          readBack(path, data)
        }
        uploaded += ref.length
        created += 1
        tag
      } finally
        if (!installed) {
          try fs.delete(temp, false)
          catch { case NonFatal(_) => () }
        }
    }
  }
}
