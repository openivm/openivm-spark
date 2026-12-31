package org.openivm.spark.common.rocksdb

import org.openivm.spark.common.{RefreshProfileCatalog, RefreshSqlLogCatalog}
import org.rocksdb.{ColumnFamilyDescriptor, ColumnFamilyHandle, CompactRangeOptions, FlushOptions, Options, RocksDB}

import java.io.{ByteArrayOutputStream, DataInputStream, File, IOException}
import java.nio.charset.StandardCharsets.US_ASCII
import java.nio.file.{FileAlreadyExistsException, Files, LinkOption, Path, StandardOpenOption}
import java.security.MessageDigest
import scala.collection.mutable
import scala.jdk.CollectionConverters._

/** Logical projection of two diagnostic catalogs in a private, disposable checkpoint. Never open the live stores here. */
private[common] object DiagnosticHistoryProjection {
  private val SegmentBytes = 1024 * 1024
  private val MaxSlices    = (Int.MaxValue.toLong + SegmentBytes - 1) / SegmentBytes
  private val Prefix       = "openivm-history:1:"
  private val SlicePattern = """([a-f0-9]{64}):(0|[1-9][0-9]{0,6}):([1-9][0-9]{0,6})""".r
  private case class Slice(name: String, offset: Int, length: Int) {
    def encoded: String = s"$name:$offset:$length"
  }

  private def invalid(reason: String): Nothing =
    throw new IOException(s"openivm diagnostic history: $reason")

  private def digest(bytes: Array[Byte]): String =
    MessageDigest.getInstance("SHA-256").digest(bytes).map(b => f"${b & 0xff}%02x").mkString

  // Every native value, even in the legacy single-separator codec, has a NUL. A native first field may be any text.
  private def slices(value: Array[Byte]): Vector[Slice] =
    if (value.contains(0.toByte)) Vector.empty
    else {
      if (value.length > Prefix.length + MaxSlices * 82L) invalid("oversized reference")
      val text = new String(value, US_ASCII)
      if (!text.startsWith(Prefix)) invalid("unrecognized row encoding")
      val parts = text.substring(Prefix.length).split(",", -1)
      if (parts.length > MaxSlices) invalid("too many segment slices")
      val refs = parts.iterator.map {
        case SlicePattern(name, offset, length) if offset.toInt + length.toInt <= SegmentBytes =>
          Slice(name, offset.toInt, length.toInt)
        case _ => invalid("invalid segment slice")
      }.toVector
      if (refs.iterator.map(_.length.toLong).sum > Int.MaxValue) invalid("oversized row")
      refs
    }

  private def readVerified(path: Path, name: String): Array[Byte] = {
    if (!Files.isRegularFile(path, LinkOption.NOFOLLOW_LINKS)) invalid("missing segment")
    val size = Files.size(path)
    if (size <= 0 || size > SegmentBytes) invalid("invalid segment size")
    val bytes = new Array[Byte](size.toInt)
    val in    = new DataInputStream(Files.newInputStream(path, LinkOption.NOFOLLOW_LINKS))
    try {
      in.readFully(bytes)
      if (in.read() != -1 || digest(bytes) != name) invalid("segment checksum mismatch")
      bytes
    } finally in.close()
  }

  /** A scan verifies each consecutive segment once and retains at most one. Inline reads do no file I/O. */
  def reader(readSegment: String => File): Array[Byte] => Array[Byte] = {
    var cachedName  = ""
    var cachedBytes = Array.emptyByteArray
    value => {
      val refs = slices(value)
      if (refs.isEmpty) value
      else {
        val row = new Array[Byte](refs.iterator.map(_.length.toLong).sum.toInt)
        var pos = 0
        refs.foreach { slice =>
          if (slice.name != cachedName) {
            cachedBytes = readVerified(readSegment(slice.name).toPath, slice.name)
            cachedName = slice.name
          }
          if (slice.offset + slice.length > cachedBytes.length) invalid("slice exceeds segment")
          System.arraycopy(cachedBytes, slice.offset, row, pos, slice.length)
          pos += slice.length
        }
        if (!row.contains(0.toByte)) invalid("segment does not contain a native row")
        row
      }
    }
  }

  def expand(value: Array[Byte], readSegment: String => File): Array[Byte] = reader(readSegment)(value)

  /** Small rows share a segment. A single legacy SQL row can exceed the segment bound by any number of chunks. */
  private class Packer(history: Path, live: mutable.Set[String], put: (Array[Byte], Array[Byte]) => Unit) {
    private val bytes   = new ByteArrayOutputStream()
    private val pending = mutable.ArrayBuffer.empty[(Array[Byte], Int, Int)]

    private def publish(chunk: Array[Byte]): String = {
      val name = digest(chunk)
      val path = history.resolve(name)
      try Files.write(path, chunk, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE)
      catch { case _: FileAlreadyExistsException => readVerified(path, name) }
      live += name
      name
    }

    private def replace(key: Array[Byte], refs: Seq[Slice]): Unit =
      put(key, (Prefix + refs.iterator.map(_.encoded).mkString(",")).getBytes(US_ASCII))

    def flush(): Unit = if (pending.nonEmpty) {
      val name = publish(bytes.toByteArray)
      pending.foreach { case (key, offset, length) => replace(key, Seq(Slice(name, offset, length))) }
      bytes.reset()
      pending.clear()
    }

    def add(key: Array[Byte], value: Array[Byte]): Unit = {
      if (bytes.size().toLong + value.length > SegmentBytes || pending.size >= 8192) flush()
      if (value.length > SegmentBytes) {
        val refs = Vector.newBuilder[Slice]
        var pos  = 0
        while (pos < value.length) {
          val size = math.min(value.length - pos, SegmentBytes)
          refs += Slice(publish(java.util.Arrays.copyOfRange(value, pos, pos + size)), 0, size)
          pos += size
        }
        replace(key, refs.result())
      } else {
        pending += ((key, bytes.size(), value.length))
        bytes.write(value)
      }
    }
  }

  private type Families = Map[String, ColumnFamilyHandle]

  private def visit(db: RocksDB, cf: ColumnFamilyHandle)(f: (Array[Byte], Array[Byte]) => Unit): Unit = {
    val it = db.newIterator(cf)
    try {
      it.seekToFirst()
      while (it.isValid) {
        OpenIvmSnapshotArchive.checkInterrupted()
        f(it.key(), it.value())
        it.next()
      }
      it.status()
    } finally it.close()
  }

  private def withStore(capture: File, name: String, indexLegacy: Boolean)(
      use: (RocksDB, Families) => Set[String]
  ): Unit = {
    val catalog = capture.toPath.resolve(name)
    val path    = catalog.resolve("rocksdb")
    if (Files.isSymbolicLink(capture.toPath) || Files.isSymbolicLink(catalog)) invalid("symbolic catalog")
    if (Files.notExists(path, LinkOption.NOFOLLOW_LINKS)) return
    val walk = Files.walk(path)
    try {
      if (walk.iterator().asScala.exists(file => Files.isSymbolicLink(file))) invalid("symbolic checkpoint entry")
    } finally walk.close()
    if (!Files.isRegularFile(path.resolve("CURRENT"))) invalid("missing native manifest pointer")
    RocksDB.loadLibrary()
    val listing = new Options()
    val names =
      try RocksDB.listColumnFamilies(listing, path.toString).asScala.iterator.map(RocksDBCodec.fromUtf8).toVector
      finally listing.close()
    if (!names.contains(name)) invalid("missing historical column family")
    val handles = new java.util.ArrayList[ColumnFamilyHandle]()
    val options = OpenIvmRocksDBMemory.dbOptions().setAllowFAllocate(false).setAtomicFlush(true)
    val identity = path.resolve("IDENTITY")
    val hadIdentity = Files.exists(identity)
    var db: RocksDB = null
    try {
      db = OpenIvmRocksDBMemory.withDescriptors(names)(ds => RocksDB.open(options, path.toString, ds.asJava, handles))
      db.verifyChecksum()
      var families = names.zip(handles.asScala).toMap
      families.get(OpenIvmRocksDB.InternalTxnColumnFamilyName).foreach { internal =>
        visit(db, internal) { (key, _) =>
          if (!java.util.Arrays.equals(key, RocksDBCodec.utf8("state-sync-head"))) invalid("unsettled transaction")
        }
      }
      val latest = RefreshProfileCatalog.LatestEvidenceCfName
      if (indexLegacy && name == RefreshProfileCatalog.CfName && !families.contains(latest)) {
        val cfOptions = OpenIvmRocksDBMemory.familyOptions(latest)
        val handle =
          try db.createColumnFamily(new ColumnFamilyDescriptor(RocksDBCodec.utf8(latest), cfOptions))
          finally cfOptions.close()
        handles.add(handle)
        families += latest -> handle
      }
      val changed = use(db, families)
      val flush   = new FlushOptions().setWaitForFlush(true)
      try db.flush(flush, handles)
      finally flush.close()
      val compact = new CompactRangeOptions()
        .setBottommostLevelCompaction(CompactRangeOptions.BottommostLevelCompaction.kForceOptimized)
      try changed.foreach(cf => db.compactRange(families(cf), null, null, compact))
      finally compact.close()
      db.verifyChecksum()
    } finally {
      handles.asScala.foreach(_.close())
      if (db != null) db.close()
      options.close()
    }
    // Native checkpoints normally have no IDENTITY; do not publish the scratch open's newly generated identifier.
    if (!hadIdentity) Files.deleteIfExists(identity)
  }

  private def historical(name: String, families: Families): Seq[String] =
    if (name == RefreshProfileCatalog.CfName) Seq(name)
    else RefreshSqlLogCatalog.ColumnFamilies.filter(families.contains)

  private val catalogs = Seq(RefreshProfileCatalog.CfName, RefreshSqlLogCatalog.CfName)

  def project(capture: File, history: File): Set[String] = {
    val dir  = Files.createDirectories(history.toPath)
    val live = mutable.Set.empty[String]
    catalogs.foreach { name =>
      withStore(capture, name, indexLegacy = true) { (db, families) =>
        if (name == RefreshProfileCatalog.CfName) {
          val latest = families(RefreshProfileCatalog.LatestEvidenceCfName)
          val marker = RefreshProfileCatalog.IndexedKey
          if (db.get(latest, marker) == null) {
            val missing = RefreshProfileCatalog.earlierEvidence(
              visit(db, families(name)),
              key => db.get(latest, key) != null
            )
            missing.foreach { case (key, value) => db.put(latest, key, value) }
            db.put(latest, marker, Array.emptyByteArray)
          }
        }
        historical(name, families).filter { cf =>
          val handle = families(cf)
          var dirty  = false
          val packer = new Packer(dir, live, (key, value) => db.put(handle, key, value))
          visit(db, handle) { (key, value) =>
            val refs = slices(value)
            if (refs.nonEmpty) refs.foreach(slice => live += slice.name)
            else {
              packer.add(key, value)
              dirty = true
            }
          }
          packer.flush()
          dirty
        }.toSet
      }
    }
    live.toSet
  }

  def rehydrate(capture: File, readSegment: String => File): Unit = {
    val unpack = reader(readSegment)
    catalogs.foreach { name =>
      withStore(capture, name, indexLegacy = false) { (db, families) =>
        historical(name, families).filter { cf =>
          val handle = families(cf)
          var dirty  = false
          visit(db, handle) { (key, value) =>
            val raw = unpack(value)
            if (raw ne value) {
              db.put(handle, key, raw)
              dirty = true
            }
          }
          dirty
        }.toSet
      }
    }
  }
}
