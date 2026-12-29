package org.openivm.spark.common.rocksdb

import java.io.{BufferedInputStream, BufferedOutputStream, File, FileInputStream, FileOutputStream, IOException}
import java.nio.file.attribute.BasicFileAttributes
import java.nio.file.{Files, LinkOption}
import java.security.{DigestOutputStream, MessageDigest}
import java.util.zip.{CRC32, Deflater, ZipEntry, ZipFile, ZipOutputStream}
import org.openivm.spark.common.DirectZlib
import scala.jdk.CollectionConverters._

/** Bounded immutable state archives, verified before recovery is published. */
private[rocksdb] object OpenIvmSnapshotArchive {
  val MaxEntries: Int = 100000
  val MaxBytes: Long  = 64L * 1024L * 1024L * 1024L

  @volatile private var maxEntriesForTesting: Option[Int] = None
  @volatile private var maxBytesForTesting: Option[Long]  = None

  private[rocksdb] def v2MaxEntries: Int = maxEntriesForTesting.getOrElse(MaxEntries)
  private[rocksdb] def v2MaxBytes: Long  = maxBytesForTesting.getOrElse(MaxBytes)

  private[rocksdb] def setV2LimitsForTesting(maxBytes: Option[Long], maxEntries: Option[Int]): Unit = {
    require(maxBytes.forall(limit => limit > 0L && limit <= MaxBytes), "invalid V2 test byte limit")
    require(maxEntries.forall(limit => limit > 0 && limit <= MaxEntries), "invalid V2 test entry limit")
    maxBytesForTesting = maxBytes
    maxEntriesForTesting = maxEntries
  }

  private val BlockBytes = 64 * 1024

  def checkInterrupted(): Unit =
    if (Thread.currentThread().isInterrupted)
      throw new java.io.InterruptedIOException("openivm state-sync: interrupted archive operation")

  private[rocksdb] def safeName(name: String): Unit =
    if (
      name.isEmpty || name.indexOf(0) >= 0 || name.startsWith("/") || name.contains("\\") ||
      name.contains(":") || name.split("/", -1).exists(part => part.isEmpty || part == "." || part == "..")
    )
      throw new IOException(s"openivm state-sync: unsafe archive entry '$name'")

  final class ArchiveTooLarge extends IOException("openivm state-sync: archive size limit exceeded")

  final case class Inventory(files: Long, bytes: Long) {
    def exceedsV2: Boolean = files > v2MaxEntries || bytes > v2MaxBytes
    def nearV2: Boolean    = files >= v2MaxEntries * 4L / 5 || bytes >= v2MaxBytes * 4L / 5

    // Keep the original compressor near the limit. Reserve 1% for DEFLATE framing and
    // two maximum-length ZIP names plus ZIP64 headers per entry, even if nothing shrinks.
    def compressionHeadroom: Boolean =
      bytes <= v2MaxBytes - v2MaxBytes / 100 - files * 132L * 1024
  }

  def inventory(files: Seq[File]): Inventory = {
    val total = files.foldLeft(0L) { (bytes, file) =>
      checkInterrupted()
      val attrs = Files.readAttributes(file.toPath, classOf[BasicFileAttributes], LinkOption.NOFOLLOW_LINKS)
      if (attrs.isSymbolicLink) throw new IOException("openivm state-sync: symbolic state file")
      if (!attrs.isRegularFile || attrs.size() > Long.MaxValue - bytes)
        throw new IOException("openivm state-sync: invalid snapshot file or aggregate size")
      bytes + attrs.size()
    }
    Inventory(files.size.toLong, total)
  }

  /** RocksDB table and blob files, whose blocks RocksDB has already compressed. */
  private def tableFile(name: String): Boolean = name.endsWith(".sst") || name.endsWith(".blob")

  // ZipOutputStream's own deflater pins its arrays for each native call; this one never does (see DirectZlib).
  private class DirectZip(sink: java.io.OutputStream) extends ZipOutputStream(sink) {
    `def`.end()
    `def` = new DirectZlib.Compressor(Deflater.DEFAULT_COMPRESSION, true)

    /** Whether the next entry is written without compression. */
    def storing(stored: Boolean): Unit = ()
  }

  // Every entry stays DEFLATE, which every archive reader inflates; only the level changes. Compressing already
  // compressed table files costs far more time than uploading the few bytes it saves, so their blocks are stored.
  private final class AdaptiveZip(sink: java.io.OutputStream) extends DirectZip(sink) {
    // Drain a whole block on a level change, rather than feeding zlib in 512-byte slices.
    buf = new Array[Byte](2 * BlockBytes)
    private val probe      = new DirectZlib.Compressor(Deflater.BEST_SPEED, true)
    private val sample     = new Array[Byte](4096)
    private val compressor = new CompressionProbe(probe, sample)
    private var level      = Deflater.DEFAULT_COMPRESSION
    private var stored     = false

    override def storing(stored: Boolean): Unit = this.stored = stored

    override def write(bytes: Array[Byte], offset: Int, length: Int): Unit = {
      val next =
        if (stored || (length == BlockBytes && !compressor.compressible(bytes, offset, length))) Deflater.NO_COMPRESSION
        else Deflater.DEFAULT_COMPRESSION
      if (next != level) {
        setLevel(next)
        deflate() // Apply the pending change before zlib sees the next input block.
        level = next
      }
      super.write(bytes, offset, length)
    }

    override def close(): Unit =
      try super.close()
      finally compressor.close()
  }

  /** Probe an evenly distributed 4 KiB sample before spending CPU compressing a whole block. */
  final class CompressionProbe(
      probe: Deflater,
      sample: Array[Byte] = new Array[Byte](4096)
  ) extends AutoCloseable {
    private val compressed = new Array[Byte](sample.length * 98 / 100)

    def compressible(bytes: Array[Byte], offset: Int, length: Int): Boolean = {
      if (length < sample.length) return true
      val part = sample.length / 4
      var i    = 0
      while (i < 4) {
        System.arraycopy(bytes, offset + (i + 1) * length / 4 - part, sample, i * part, part)
        i += 1
      }
      probe.reset()
      probe.setInput(sample)
      probe.finish()
      probe.deflate(compressed)
      probe.finished()
    }

    override def close(): Unit = probe.end()
  }

  def pack(
      root: File,
      files: Seq[File],
      archive: File,
      beforeCopy: File => Unit,
      captured: Option[Inventory] = None
  ): String = {
    if (files.size > v2MaxEntries) throw new IOException("openivm state-sync: archive entry limit exceeded")
    val sizes = captured.getOrElse(inventory(files))
    if (sizes.exceedsV2) throw new ArchiveTooLarge
    val adaptive = sizes.compressionHeadroom
    val digest   = MessageDigest.getInstance("SHA-256")
    val sink     = new BufferedOutputStream(new DigestOutputStream(new FileOutputStream(archive), digest))
    val output   = if (adaptive) new AdaptiveZip(sink) else new DirectZip(sink)
    val buffer   = new Array[Byte](BlockBytes)
    var total    = 0L
    try
      files.sortBy(_.toString).foreach { file =>
        checkInterrupted()
        beforeCopy(file)
        if (Files.isSymbolicLink(file.toPath)) throw new IOException("openivm state-sync: symbolic state file")
        val name = root.toPath.relativize(file.toPath).iterator().asScala.map(_.toString).mkString("/")
        safeName(name)
        output.storing(tableFile(name))
        output.putNextEntry(new ZipEntry(name))
        val input = new BufferedInputStream(new FileInputStream(file))
        try {
          var size = input.read(buffer)
          while (size >= 0) {
            checkInterrupted()
            total += size
            if (total > v2MaxBytes) throw new ArchiveTooLarge
            output.write(buffer, 0, size)
            size = input.read(buffer)
          }
        } finally input.close()
        output.closeEntry()
      }
    finally output.close()
    if (archive.length() > v2MaxBytes) throw new ArchiveTooLarge
    checkInterrupted()
    digest.digest().map(byte => f"${byte & 0xff}%02x").mkString
  }

  def sha256(file: File): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    val input  = new BufferedInputStream(new FileInputStream(file))
    val buffer = new Array[Byte](65536)
    try {
      var size = input.read(buffer)
      while (size >= 0) {
        checkInterrupted()
        digest.update(buffer, 0, size)
        size = input.read(buffer)
      }
    } finally input.close()
    digest.digest().map(byte => f"${byte & 0xff}%02x").mkString
  }

  def extract(archive: File, destination: File, include: String => Boolean = _ => true): Unit = {
    if (archive.length() > MaxBytes) throw new IOException("openivm state-sync: archive size limit exceeded")
    val zip = new ZipFile(archive)
    try {
      val entries = zip.entries().asScala.take(MaxEntries + 1).toVector
      if (entries.size > MaxEntries) throw new IOException("openivm state-sync: archive entry limit exceeded")
      val names    = scala.collection.mutable.Set.empty[String]
      var declared = 0L
      entries.foreach { entry =>
        safeName(entry.getName)
        if (
          entry.isDirectory || !names.add(entry.getName) || entry.getSize < 0 ||
          entry.getSize > MaxBytes - declared
        )
          throw new IOException("openivm state-sync: invalid archive entries or size")
        declared += entry.getSize
      }
      var total = 0L
      entries.iterator.filter(entry => include(entry.getName)).foreach { entry =>
        val file = new File(destination, entry.getName)
        if (!file.toPath.normalize().startsWith(destination.toPath.normalize()))
          throw new IOException("openivm state-sync: archive path escapes destination")
        Files.createDirectories(file.getParentFile.toPath)
        val input    = zip.getInputStream(entry)
        val output   = new BufferedOutputStream(new FileOutputStream(file))
        val checksum = new CRC32()
        val buffer   = new Array[Byte](65536)
        var copied   = 0L
        try {
          var size = input.read(buffer)
          while (size >= 0) {
            checkInterrupted()
            copied += size
            total += size
            if (total > MaxBytes || copied > entry.getSize)
              throw new IOException("openivm state-sync: expanded archive size limit exceeded")
            checksum.update(buffer, 0, size)
            output.write(buffer, 0, size)
            size = input.read(buffer)
          }
        } finally {
          try output.close()
          finally input.close()
        }
        if (copied != entry.getSize || checksum.getValue != entry.getCrc)
          throw new IOException("openivm state-sync: corrupt archive entry")
      }
    } finally zip.close()
  }
}
