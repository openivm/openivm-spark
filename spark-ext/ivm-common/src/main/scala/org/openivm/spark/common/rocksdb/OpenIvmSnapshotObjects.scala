package org.openivm.spark.common.rocksdb

import java.io.{DataInputStream, DataOutputStream, FileNotFoundException, IOException}
import java.security.MessageDigest
import java.util.UUID

import org.apache.hadoop.fs.{FileStatus, FileSystem, Path}

import scala.collection.mutable
import scala.util.control.NonFatal

/** Immutable V3 objects are siblings of snapshots, never owned by any one generation. */
private[rocksdb] object OpenIvmSnapshotObjects {
  val BlockBytes: Int = 8 * 1024 * 1024
  private val Hex     = "0123456789abcdef"

  def sha256(data: Array[Byte]): String = {
    val digest = MessageDigest.getInstance("SHA-256").digest(data)
    val hex    = new StringBuilder(64)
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
    val digest = new String(in.readNBytes(64), java.nio.charset.StandardCharsets.US_ASCII)
    if (length <= 0 || length > BlockBytes || digest.length != 64 || !digest.forall(c => Hex.indexOf(c) >= 0))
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
  final class Receipts {
    private var confirmed = Map.empty[Ref, Long]
    def contains(ref: Ref, status: FileStatus): Boolean =
      confirmed.get(ref).contains(status.getModificationTime)
    def replace(next: Map[Ref, Long]): Unit = confirmed = next
  }

  final class Writer(fs: FileSystem, control: Path, receipts: Receipts) {
    private val seen          = mutable.Map.empty[Ref, Long]
    private var uploaded      = 0L
    private var created       = 0L
    private var reused        = 0L
    def uploadedBytes: Long   = uploaded
    def uploadedObjects: Long = created
    def reusedBytes: Long     = reused
    def reusedObjects: Long   = seen.size.toLong - created
    def committed(): Unit     = receipts.replace(seen.toMap)

    def put(data: Array[Byte]): Ref = {
      OpenIvmSnapshotArchive.checkInterrupted()
      require(data.nonEmpty && data.length <= BlockBytes)
      val ref = Ref(data.length, sha256(data))
      seen.getOrElseUpdate(
        ref, {
          val path = ref.path(control)
          val existing =
            try Some(fs.getFileStatus(path))
            catch { case _: FileNotFoundException => None }
          val status = existing match {
            case Some(value) =>
              if (value.getLen != ref.length || !value.isFile)
                throw new IOException("openivm state-sync: invalid V3 object length at " + path)
              // Content identity comes from hashing the captured bytes and verifying the original upload,
              // never from RocksDB filenames, file numbers, or timestamps alone.
              if (!receipts.contains(ref, value)) verified(fs, path, ref)
              reused += ref.length
              value
            case None =>
              // A short write must not poison an immutable name. Install only a closed, verified object.
              val temp      = new Path(path.getParent, "." + UUID.randomUUID().toString + ".pending")
              var installed = false
              try {
                val output = fs.create(temp, false)
                try output.write(data)
                finally output.close()
                verified(fs, temp, ref)
                installed = fs.rename(temp, path)
                if (!installed) verified(fs, path, ref) // A concurrent uploader may have won.
                val value = fs.getFileStatus(path)
                if (!value.isFile || value.getLen != ref.length)
                  throw new IOException("openivm state-sync: V3 upload length mismatch at " + path)
                uploaded += ref.length
                created += 1
                value
              } finally
                if (!installed) {
                  try fs.delete(temp, false)
                  catch { case NonFatal(_) => () }
                }
          }
          status.getModificationTime
        }
      )
      ref
    }
  }
}
