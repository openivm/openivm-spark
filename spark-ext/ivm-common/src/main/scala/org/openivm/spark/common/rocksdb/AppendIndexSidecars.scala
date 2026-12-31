package org.openivm.spark.common.rocksdb

import java.io.{
  BufferedInputStream,
  BufferedOutputStream,
  DataInputStream,
  DataOutputStream,
  File,
  FileNotFoundException,
  IOException,
  InputStream,
  OutputStream
}
import java.nio.file.{Files, LinkOption, Path => LocalPath, StandardOpenOption}
import java.nio.file.attribute.{BasicFileAttributes, FileTime}
import java.security.MessageDigest

import org.apache.hadoop.fs.{FileSystem, Path}

import scala.collection.mutable
import scala.jdk.CollectionConverters._

/** V2 ZIP transport for a captured append-index. The caller owns the immutable capture and discards a failed stage. */
object AppendIndexSidecars {
  private val Descriptor = ".openivm-append-index-sidecars"
  private val Version    = 1
  private val MaxListing = 32L * 1024 * 1024
  private val Inline     = 1024
  private val View       = "(?:[A-Za-z0-9_-]{1,255}|sha256\\.[0-9a-f]{64})".r.pattern
  private val Table      = "[0-9]+\\.(?:sst|blob)".r.pattern
  private val Hex        = "[0-9a-f]{64}".r.pattern

  def descriptor(name: String): Boolean = name == Descriptor

  private def invalid(message: String): Nothing = throw new IOException("openivm append-index: " + message)

  private def index(name: String): Boolean = name.split("/", 5) match {
    case Array("mvs", view, "append-index", "rocksdb", _) => View.matcher(view).matches()
    case _                                                => false
  }

  private def logical(root: LocalPath, path: LocalPath): String = {
    val name = root.relativize(path).iterator().asScala.mkString("/")
    OpenIvmSnapshotArchive.safeName(name)
    name
  }

  private def validate(name: String): Unit = {
    OpenIvmSnapshotArchive.safeName(name)
    if (!index(name) || name.length > 1024 || name.split("/").exists(_.length > 255)) invalid("invalid index path")
  }

  private def budget(count: Long, bytes: Long): Unit =
    if (
      count < 0 || count > OpenIvmSnapshotArchive.v2MaxEntries || bytes < 0 || bytes > OpenIvmSnapshotArchive.v2MaxBytes
    )
      throw new OpenIvmSnapshotArchive.ArchiveTooLarge

  private final case class Scope(fs: FileSystem, root: Path) {
    def path(digest: String): Path = new Path(root, s"append-index-objects-v1/${digest.take(2)}/$digest")
  }
  private final case class Ref(length: Long, digest: String)
  private final case class TableId(
      scope: Scope,
      name: String,
      key: AnyRef,
      birth: FileTime,
      modified: FileTime,
      length: Long
  )

  // Bounded receipts assume the dedicated immutable namespace is not externally deleted or modified. Only RocksDB
  // immutable, numbered table/blob files reuse a local identity. Copied checkpoints fall back to hashing the file.
  private val tables  = mutable.LinkedHashMap.empty[TableId, Ref]
  private val objects = mutable.LinkedHashMap.empty[(Scope, Ref), Unit]

  private def remember[K, V](cache: mutable.LinkedHashMap[K, V], key: K, value: V): Unit = synchronized {
    cache.remove(key)
    cache.put(key, value)
    if (cache.size > OpenIvmSnapshotArchive.MaxEntries) cache.remove(cache.head._1)
    ()
  }

  private def tableId(scope: Scope, name: String, attrs: BasicFileAttributes): Option[TableId] =
    if (!Table.matcher(name.substring(name.lastIndexOf('/') + 1)).matches()) None
    else
      Option(attrs.fileKey()).map(TableId(scope, name, _, attrs.creationTime(), attrs.lastModifiedTime(), attrs.size()))

  /** Never read beyond one byte past the declared length, even if a resident object is unexpectedly enormous. */
  private def transfer(in: InputStream, out: Option[OutputStream], ref: Ref): Unit = {
    val digest = MessageDigest.getInstance("SHA-256")
    val buffer = new Array[Byte](65536)
    var left   = ref.length
    while (left > 0) {
      OpenIvmSnapshotArchive.checkInterrupted()
      val n = in.read(buffer, 0, math.min(left, buffer.length.toLong).toInt)
      if (n <= 0) invalid("truncated object " + ref.digest)
      digest.update(buffer, 0, n)
      out.foreach(_.write(buffer, 0, n))
      left -= n
    }
    if (in.read() != -1 || digest.digest().map(b => f"${b & 0xff}%02x").mkString != ref.digest)
      invalid("object length or digest mismatch: " + ref.digest)
  }

  private def verify(scope: Scope, ref: Ref, out: Option[OutputStream]): Unit = {
    val in = scope.fs.open(scope.path(ref.digest))
    try transfer(in, out, ref)
    finally in.close()
  }

  private def publish(scope: Scope, path: LocalPath, name: String, attrs: BasicFileAttributes): Ref = {
    val identity = tableId(scope, name, attrs)
    identity.flatMap(key => synchronized(tables.get(key))).getOrElse {
      val ref = Ref(attrs.size(), OpenIvmSnapshotArchive.sha256(path.toFile))
      if (!synchronized(objects.contains(scope -> ref))) {
        val target = scope.path(ref.digest)
        val found =
          try Some(scope.fs.open(target))
          catch { case _: FileNotFoundException => None }
        found match {
          case Some(in) =>
            try transfer(in, None, ref)
            finally in.close()
          case None =>
            // No overwrite or retry after an ambiguous create/close. A partial orphan is never referenced or repaired.
            val out = scope.fs.create(target, false)
            try {
              val in = Files.newInputStream(path)
              try transfer(in, Some(out), ref)
              finally in.close()
            } finally out.close()
            verify(scope, ref, None)
        }
        remember(objects, scope -> ref, ())
      }
      identity.foreach(key => remember(tables, key, ref))
      ref
    }
  }

  def pack(fs: FileSystem, control: Path, capture: File, files: Seq[File]): Seq[File] = {
    val root                = capture.toPath
    val named               = files.map(file => logical(root, file.toPath) -> file)
    val (indexes, ordinary) = named.partition(e => index(e._1))
    if (named.exists(e => descriptor(e._1))) invalid("reserved descriptor in capture")
    if (indexes.isEmpty) return files
    if (named.iterator.map(_._1).toSet.size != files.size) invalid("duplicate capture entry")
    val original = OpenIvmSnapshotArchive.inventory(files)
    budget(original.files, original.bytes)
    val rawBytes = ordinary.iterator.map(_._2.length()).sum
    val listing  = root.resolve(Descriptor)
    val scope    = Scope(fs, fs.makeQualified(control))
    val realRoot = root.toRealPath()
    val out = new DataOutputStream(
      new BufferedOutputStream(Files.newOutputStream(listing, StandardOpenOption.CREATE_NEW))
    )
    try {
      out.writeInt(Version)
      out.writeInt(ordinary.size)
      out.writeLong(rawBytes)
      out.writeInt(indexes.size)
      indexes.sortBy(_._1).foreach { case (name, file) =>
        OpenIvmSnapshotArchive.checkInterrupted()
        validate(name)
        val path  = file.toPath
        val attrs = Files.readAttributes(path, classOf[BasicFileAttributes], LinkOption.NOFOLLOW_LINKS)
        if (!attrs.isRegularFile || path.toRealPath() != realRoot.resolve(name)) invalid("non-regular capture path")
        out.writeUTF(name)
        out.writeLong(attrs.size())
        if (attrs.size() <= Inline) {
          val bytes = new Array[Byte](attrs.size().toInt)
          val in    = new DataInputStream(Files.newInputStream(path))
          try {
            in.readFully(bytes)
            if (in.read() != -1) invalid("capture changed")
          } finally in.close()
          out.write(bytes)
        } else out.writeUTF(publish(scope, path, name, attrs).digest)
        if (out.size() > MaxListing) throw new OpenIvmSnapshotArchive.ArchiveTooLarge
      }
    } finally out.close()
    budget(ordinary.size + 1L, rawBytes + Files.size(listing))
    ordinary.map(_._2) :+ listing.toFile
  }

  def restore(fs: FileSystem, control: Path, staged: File, include: String => Boolean): Unit = {
    val root    = staged.toPath
    val listing = root.resolve(Descriptor)
    if (Files.notExists(listing, LinkOption.NOFOLLOW_LINKS)) return
    if (!Files.isRegularFile(listing, LinkOption.NOFOLLOW_LINKS) || Files.size(listing) > MaxListing)
      invalid("invalid descriptor")
    val scope = Scope(fs, fs.makeQualified(control))
    val in    = new DataInputStream(new BufferedInputStream(Files.newInputStream(listing)))
    try {
      if (in.readInt() != Version) invalid("unknown descriptor version")
      val ordinary = in.readInt()
      var bytes    = in.readLong()
      val count    = in.readInt()
      if (ordinary < 0 || count <= 0) invalid("invalid inventory")
      budget(ordinary.toLong + count, bytes)
      var rawCount = 0L
      var rawBytes = 0L
      val walk     = Files.walk(root)
      try
        walk.iterator().asScala.filterNot(_ == root).foreach { path =>
          val attrs = Files.readAttributes(path, classOf[BasicFileAttributes], LinkOption.NOFOLLOW_LINKS)
          if (!attrs.isDirectory) {
            if (!attrs.isRegularFile) invalid("non-regular staged path")
            if (path != listing) {
              if (index(logical(root, path))) invalid("mixed raw and referenced index")
              rawCount += 1
              if (rawCount > ordinary || attrs.size() > bytes - rawBytes) invalid("raw inventory exceeds descriptor")
              rawBytes += attrs.size()
            }
          }
        }
      finally walk.close()
      val names = mutable.Set.empty[String]
      val dirs  = mutable.Set.empty[String]
      var i     = 0
      while (i < count) {
        OpenIvmSnapshotArchive.checkInterrupted()
        val name   = in.readUTF()
        val length = in.readLong()
        validate(name)
        if (length < 0 || length > OpenIvmSnapshotArchive.v2MaxBytes - bytes) invalid("expanded size limit exceeded")
        bytes += length
        if (!names.add(name) || dirs.contains(name)) invalid("duplicate or conflicting path")
        var slash = name.lastIndexOf('/')
        while (slash >= 0 && dirs.add(name.substring(0, slash))) {
          if (names.contains(name.substring(0, slash))) invalid("conflicting parent path")
          slash = name.lastIndexOf('/', slash - 1)
        }
        val inline = if (length <= Inline) {
          val data = new Array[Byte](length.toInt)
          in.readFully(data)
          Some(data)
        } else None
        val ref =
          if (inline.isDefined) None
          else {
            val digest = in.readUTF()
            if (!Hex.matcher(digest).matches()) invalid("invalid object digest")
            Some(Ref(length, digest))
          }
        if (include(name)) {
          val path = root.resolve(name)
          Files.createDirectories(path.getParent)
          val out = Files.newOutputStream(path, StandardOpenOption.CREATE_NEW)
          try {
            inline.foreach(data => out.write(data))
            ref.foreach(value => verify(scope, value, Some(out)))
          } finally out.close()
          ref.foreach { value =>
            remember(objects, scope -> value, ())
            val attrs = Files.readAttributes(path, classOf[BasicFileAttributes], LinkOption.NOFOLLOW_LINKS)
            tableId(scope, name, attrs).foreach(key => remember(tables, key, value))
          }
        }
        i += 1
      }
      if (in.read() != -1) invalid("trailing descriptor bytes")
    } finally in.close()
    Files.delete(listing)
  }
}
