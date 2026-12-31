package org.openivm.spark.common.rocksdb

import java.io.{
  ByteArrayInputStream,
  ByteArrayOutputStream,
  DataInputStream,
  DataOutputStream,
  File,
  IOException,
  OutputStream
}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, LinkOption, StandardOpenOption}
import java.util.zip.{Deflater, DeflaterOutputStream, InflaterInputStream}

import org.apache.hadoop.fs.{FileSystem, Path}
import org.openivm.spark.common.DirectZlib

import scala.collection.mutable

/** A complete V3 file inventory. The commit proves a fixed-size root, and each edge proves the
  * encoded length and SHA-256 of its child. No generation needs an earlier generation to restore.
  *
  * Directory pages split on successive hexadecimal digits of a stable virtual address. The first
  * byte groups files by owner. Further splits spread a large owner by file path. Inserting a file
  * cannot shift the page boundaries of unrelated branches. Small controls live in compressed leaves.
  * Large files use a separate tree of fixed-size blocks, independent of the directory partitioning.
  */
private[rocksdb] object OpenIvmIncrementalSnapshot {
  import OpenIvmSnapshotObjects._

  val ManifestName = "manifest.v3"

  /** The root of an inventory whose top page is in a publication's namespace. */
  val RootBytes: Int = 4 + 8 + 8 + RefBytes

  /** The root of an inventory whose top page is in the shared namespace of builds before namespaces. */
  val LegacyRootBytes: Int = 4 + 8 + 8 + LegacyRefBytes
  private val Magic        = 0x49564d33
  private val InlineBytes  = 8192
  private val PageBytes    = 256 * 1024
  private val PageEntries  = 256
  private val Fanout       = 256
  private val Leaf         = 0
  private val Branch       = 1

  private def check(condition: Boolean, reason: String): Unit =
    if (!condition) throw new IOException("openivm state-sync: invalid V3 " + reason)

  /** The root of the inventory whose SHA-256 is `digest`, read to its end: past the magic, at the totals. */
  private def readRoot(fs: FileSystem, snapshot: Path, digest: String): DataInputStream = {
    OpenIvmSnapshotArchive.checkInterrupted()
    val path  = new Path(snapshot, ManifestName)
    val input = fs.open(path)
    val raw =
      try input.readNBytes(RootBytes + 1)
      finally input.close()
    if ((raw.length != RootBytes && raw.length != LegacyRootBytes) || sha256(raw) != digest)
      throw new IOException("openivm state-sync: V3 object checksum or length mismatch at " + path)
    val root = new DataInputStream(new ByteArrayInputStream(raw))
    check(root.readInt() == Magic, "root magic")
    root
  }

  /** The reference to the top page, which ends the root. */
  private def topPage(root: DataInputStream): Ref = {
    val top = readRef(root)
    check(root.read() == -1, "root length")
    top
  }

  private def address(name: String): String = {
    val index = name.indexOf("rocksdb/")
    val owner = if (index >= 0) name.take(index + "rocksdb".length) else name.take(name.lastIndexOf('/') + 1)
    sha256(owner.getBytes(StandardCharsets.UTF_8)).take(2) + sha256(name.getBytes(StandardCharsets.UTF_8))
  }

  private final case class Entry(name: String, file: Option[File], length: Long, listed: Option[Listed] = None) {
    val route: String = address(name)
    // An upper bound for modified UTF-8, length fields and inline bytes or one object reference.
    val weight: Long = 2L + 3L * name.length + 8 + (if (length <= InlineBytes) length else RefBytes.toLong)
  }

  /** How an inventory holds a file's bytes: inline, or in the object `ref`. For a file larger than a block, `nested`
    * names every object below `ref`.
    */
  sealed trait Content
  final case class Inline(bytes: Array[Byte])            extends Content
  final case class Stored(ref: Ref, nested: Vector[Ref]) extends Content

  /** A file of an inventory: its length and where its bytes are. */
  final case class Listed(length: Long, content: Content)

  /** A complete inventory: every file by name, and every object it references. */
  final case class Inventory(files: Map[String, Listed], objects: Set[Ref], cacheable: Boolean)

  // Drop the entire reuse index on overflow. A partial index cannot prove an unchanged store is complete.
  private final class ReuseIndex(enabled: Boolean) {
    private val files  = mutable.HashMap.empty[String, Listed]
    private var bytes  = 64L * 1024 * 1024
    private var refs   = 1L << 20
    private var active = enabled

    def update(name: String, listed: Listed): Unit = if (active) {
      bytes -= name.length.toLong * 2
      refs -= 1
      listed.content match {
        case Inline(data)      => bytes -= data.length
        case Stored(_, nested) => refs -= 1L + nested.size
      }
      if (bytes < 0 || refs < 0) {
        active = false
        files.clear()
      } else files(name) = listed
    }

    def result(objects: Set[Ref]): Inventory =
      if (active && objects.size <= refs) Inventory(files.toMap, objects, cacheable = true)
      else Inventory(Map.empty, objects, cacheable = false)
  }

  private def encode(write: DataOutputStream => Unit): Array[Byte] = {
    val buffer = new ByteArrayOutputStream()
    val out    = new DataOutputStream(buffer)
    write(out)
    buffer.toByteArray
  }

  private def compress(raw: Array[Byte]): Array[Byte] =
    DirectZlib.compressing { deflater =>
      val buffer = new ByteArrayOutputStream()
      val out    = new DeflaterOutputStream(buffer, deflater, math.min(DirectZlib.SliceBytes, raw.length))
      try out.write(raw)
      finally out.close()
      buffer.toByteArray
    }

  private def inflate(data: Array[Byte], limit: Int): Array[Byte] =
    DirectZlib.decompressing { inflater =>
      val in =
        new InflaterInputStream(new ByteArrayInputStream(data), inflater, math.min(DirectZlib.SliceBytes, data.length))
      val decoded = in.readNBytes(limit + 1)
      check(decoded.length <= limit && inflater.finished() && inflater.getBytesRead == data.length, "page encoding")
      decoded
    }

  // The byte length determines the exact number and depth of blocks, even for files larger than a page of refs.
  private[rocksdb] def fileParts(length: Long)(visit: Long => Unit): Unit = {
    var capacity = BlockBytes.toLong
    while ((length - 1) / capacity >= Fanout) capacity *= Fanout
    var remaining = length
    while (remaining > 0) {
      val bytes = math.min(capacity, remaining)
      visit(bytes)
      remaining -= bytes
    }
  }

  def pack(
      root: File,
      files: Seq[File],
      manifest: File,
      objects: Writer,
      beforeCopy: File => Unit
  ): String = packInventory(root, files, manifest, objects, beforeCopy)._1

  /** Packs `files` below `root`, and the `carried` files of the inventory this one descends from, into a new
    * inventory written to `manifest`. A carried file, and a captured file larger than [[InlineBytes]] that `reuse`
    * identifies by name and length, keep their bytes without being read. Returns the root's SHA-256 and the
    * inventory.
    */
  def packInventory(
      root: File,
      files: Seq[File],
      manifest: File,
      objects: Writer,
      beforeCopy: File => Unit,
      carried: Map[String, Listed] = Map.empty,
      reuse: (String, Long) => Option[Listed] = (_, _) => None,
      remember: Boolean = true
  ): (String, Inventory) = {
    var bytes = 0L
    val captured = files.iterator.map { file =>
      OpenIvmSnapshotArchive.checkInterrupted()
      val name = root.toPath.relativize(file.toPath).toString.replace(File.separatorChar, '/')
      OpenIvmSnapshotArchive.safeName(name)
      val attrs = Files.readAttributes(
        file.toPath,
        classOf[java.nio.file.attribute.BasicFileAttributes],
        LinkOption.NOFOLLOW_LINKS
      )
      check(attrs.isRegularFile, "snapshot file")
      val size = attrs.size()
      check(size <= Long.MaxValue - bytes, "inventory size")
      bytes += size
      Entry(name, Some(file), size)
    }.toVector
    val capturedNames = captured.iterator.map(_.name).toSet
    val entries =
      captured ++ carried.iterator.filterNot(file => capturedNames.contains(file._1)).map { case (name, listed) =>
        OpenIvmSnapshotArchive.safeName(name)
        check(listed.length >= 0 && listed.length <= Long.MaxValue - bytes, "inventory size")
        bytes += listed.length
        Entry(name, None, listed.length, Some(listed))
      }
    val listedFiles = new ReuseIndex(remember)

    val probe = new OpenIvmSnapshotArchive.CompressionProbe(new DirectZlib.Compressor(Deflater.BEST_SPEED, true))
    def writeFile(in: DataInputStream, length: Long, nested: mutable.ArrayBuffer[Ref], transfers: Transfers): Ref = {
      if (length <= BlockBytes) {
        val data = new Array[Byte](length.toInt)
        in.readFully(data)
        // The parent proves the exact expanded size. A strictly shorter reference is DEFLATE,
        // so already compressed SSTs can use the original bytes with no extra framing.
        val encoded = if (probe.compressible(data, 0, data.length)) compress(data) else data
        objects.put(if (encoded.length < data.length) encoded else data, shared = true, transfers = Some(transfers))
      } else
        objects.put(
          encode { out =>
            fileParts(length) { n =>
              val child = writeFile(in, n, nested, transfers)
              nested += child
              child.write(out)
            }
          },
          shared = true,
          transfers = Some(transfers)
        )
    }

    def writeEntry(entry: Entry, out: DataOutputStream, transfers: Transfers): Unit = {
      val known = entry.listed.orElse(reuse(entry.name, entry.length).filter(_.length == entry.length))
      known match {
        case Some(listed @ Listed(length, Inline(data))) =>
          check(length == entry.length && data.length.toLong == length && length <= InlineBytes, "carried file")
          out.write(data)
          listedFiles(entry.name) = listed
        case Some(listed @ Listed(length, Stored(ref, nested))) =>
          check(length == entry.length && length > InlineBytes, "carried file")
          ref.write(out)
          objects.carried(ref, nested)
          listedFiles(entry.name) = listed
        case None =>
          val file = entry.file.getOrElse(throw new IOException("openivm state-sync: invalid V3 carried file"))
          beforeCopy(file)
          val in = new DataInputStream(Files.newInputStream(file.toPath, LinkOption.NOFOLLOW_LINKS))
          try {
            if (entry.length <= InlineBytes) {
              val data = new Array[Byte](entry.length.toInt)
              in.readFully(data)
              out.write(data)
              listedFiles(entry.name) = Listed(entry.length, Inline(data))
            } else {
              val nested = mutable.ArrayBuffer.empty[Ref]
              val ref    = writeFile(in, entry.length, nested, transfers)
              ref.write(out)
              listedFiles(entry.name) = Listed(entry.length, Stored(ref, nested.toVector))
            }
            check(in.read() == -1, "growing snapshot file")
          } finally in.close()
      }
    }

    def writePage(group: Vector[Entry], depth: Int, transfers: Transfers): Ref = {
      val data = encode { out =>
        if (group.size <= PageEntries && group.iterator.map(_.weight).sum + 5 <= PageBytes) {
          out.writeByte(Leaf)
          out.writeInt(group.size)
          var previous = ""
          group.sortBy(_.name).foreach { entry =>
            OpenIvmSnapshotArchive.checkInterrupted()
            check(entry.name > previous, "duplicate file")
            previous = entry.name
            out.writeUTF(entry.name)
            out.writeLong(entry.length)
            writeEntry(entry, out, transfers)
          }
        } else {
          val first = group.head.route
          var split = depth
          while (split < first.length && group.forall(_.route(split) == first(split))) split += 1
          check(split < first.length, "unsplittable directory page")
          val groups = group.groupBy(_.route(split)).toVector.sortBy(_._1)
          out.writeByte(Branch)
          out.writeByte(split)
          out.writeByte(groups.size)
          groups.foreach { case (digit, subset) =>
            out.writeByte(digit.toInt)
            writePage(subset, split + 1, transfers).write(out)
          }
        }
      }
      check(data.length <= PageBytes, "page size")
      // A root always references a top page of this publication's namespace: builds before namespaces refuse it.
      objects.put(compress(data), shared = depth > 0, transfers = Some(transfers))
    }

    val inventory =
      try Transfers.run(16)(writePage(entries, 0, _))
      finally probe.close()
    val raw = encode { out =>
      out.writeInt(Magic)
      out.writeLong(entries.size.toLong)
      out.writeLong(bytes)
      inventory.write(out)
    }
    Files.write(manifest.toPath, raw, StandardOpenOption.CREATE_NEW)
    sha256(raw) -> listedFiles.result(objects.references.toSet)
  }

  /** Extract only into the caller's private staging directory. Even a warm proof checks every object. */
  def extract(
      fs: FileSystem,
      control: Path,
      snapshot: Path,
      digest: String,
      local: File,
      full: Boolean
  )(include: String => Boolean): Unit = {
    extractInventory(fs, control, snapshot, digest, local, full, collect = false)(include)
    ()
  }

  /** [[extract]], also returning the inventory it verified when `collect` is set. */
  def extractInventory(
      fs: FileSystem,
      control: Path,
      snapshot: Path,
      digest: String,
      local: File,
      full: Boolean,
      collect: Boolean
  )(include: String => Boolean): Option[Inventory] =
    readInventory(fs, control, snapshot, digest, local, full, collect, verifyExcluded = true)(include)

  /** Read from a separate immutable history inventory. An ordinary V3 restore, even a selective proof, still verifies
    * all payloads. This path returns neither a trust receipt for an unrequested payload nor a partial reuse index.
    * The caller supplies a private staging directory and installs it only after this call succeeds.
    */
  def extractHistory(
      fs: FileSystem,
      control: Path,
      snapshot: Path,
      digest: String,
      local: File,
      names: Set[String]
  ): Unit = {
    names.foreach(OpenIvmSnapshotArchive.safeName)
    val missing = mutable.HashSet.empty[String] ++ names
    readInventory(fs, control, snapshot, digest, local, full = false, collect = false, verifyExcluded = false) { name =>
      missing.remove(name)
    }
    check(missing.isEmpty, "missing history entry")
  }

  /** Verified directory and block-index metadata, not proof that any deferred payload still exists. */
  def historyIndex(fs: FileSystem, control: Path, snapshot: Path, digest: String, scratch: File): Inventory =
    readInventory(fs, control, snapshot, digest, scratch, full = false, collect = true, verifyExcluded = false)(
      _ => false
    ).getOrElse(throw new IOException("openivm state-sync: history index exceeds the supported metadata limit"))

  private def readInventory(
      fs: FileSystem,
      control: Path,
      snapshot: Path,
      digest: String,
      local: File,
      full: Boolean,
      collect: Boolean,
      verifyExcluded: Boolean
  )(include: String => Boolean): Option[Inventory] = {
    val root  = readRoot(fs, snapshot, digest)
    var files = root.readLong()
    var bytes = root.readLong()
    check(files >= 0 && bytes >= 0, "inventory totals")
    val top = topPage(root)
    Files.createDirectories(local.toPath)
    if (full && bytes > Files.getFileStore(local.toPath).getUsableSpace)
      throw new IOException("openivm state-sync: insufficient local space to restore " + bytes + " bytes")
    val listedFiles = new ReuseIndex(collect)
    val objects     = mutable.HashSet.empty[Ref]

    def get(ref: Ref): Array[Byte] = verified(fs, ref.path(control), ref)
    def readFile(ref: Ref, length: Long, out: OutputStream, nested: mutable.ArrayBuffer[Ref], payload: Boolean): Unit = {
      if (length <= BlockBytes) {
        check(ref.length <= length, "block length")
        if (payload) {
          val data  = get(ref)
          val block = if (ref.length == length) data else inflate(data, length.toInt)
          check(block.length == length, "block expansion")
          out.write(block)
        }
      } else {
        check(ref.length <= Fanout * RefBytes, "file index size")
        val in = new DataInputStream(new ByteArrayInputStream(get(ref)))
        fileParts(length) { n =>
          val child = readRef(in)
          nested += child
          readFile(child, n, out, nested, payload)
        }
        check(in.read() == -1, "trailing block references")
      }
    }

    def readPage(ref: Ref, route: List[(Int, Char)], transfers: Transfers): Unit = {
      check(ref.length <= 2 * PageBytes, "compressed page length")
      if (collect) objects.synchronized { objects += ref }
      val in = new DataInputStream(new ByteArrayInputStream(inflate(get(ref), PageBytes)))
      in.readUnsignedByte() match {
        case Leaf =>
          val count = in.readInt()
          check(count >= 0 && count <= PageEntries && count <= files && (count > 0 || route.isEmpty), "leaf count")
          var previous = ""
          (0 until count).foreach { _ =>
            val name = in.readUTF()
            OpenIvmSnapshotArchive.safeName(name)
            val key = address(name)
            check(
              name > previous && route.forall { case (split, digit) => key(split) == digit },
              "file order or address"
            )
            previous = name
            val length = in.readLong()
            check(length >= 0 && length <= bytes, "file length")
            files -= 1
            bytes -= length
            val selected = include(name)
            def output(): OutputStream =
              if (selected) {
                val path = local.toPath.resolve(name)
                Files.createDirectories(path.getParent)
                Files.newOutputStream(path, StandardOpenOption.CREATE_NEW)
              } else OutputStream.nullOutputStream()
            if (length <= InlineBytes) {
              val data = new Array[Byte](length.toInt)
              in.readFully(data)
              val out = output()
              try out.write(data)
              finally out.close()
              if (collect) objects.synchronized { listedFiles(name) = Listed(length, Inline(data)) }
            } else {
              val fileRef = readRef(in)
              if (selected || verifyExcluded || collect) transfers.submit {
                val out    = output()
                val nested = mutable.ArrayBuffer.empty[Ref]
                try readFile(fileRef, length, out, nested, selected || verifyExcluded)
                finally out.close()
                if (collect) objects.synchronized {
                  listedFiles(name) = Listed(length, Stored(fileRef, nested.toVector))
                  objects += fileRef
                  objects ++= nested
                }
              }
            }
          }
        case Branch =>
          val split = in.readUnsignedByte()
          val count = in.readUnsignedByte()
          check(
            split < DigestChars + 2 && route.forall(_._1 < split) && count >= 2 && count <= 16 && count <= files,
            "branch"
          )
          var previous = 0
          (0 until count).foreach { _ =>
            val digit = in.readUnsignedByte()
            check(digit > previous && "0123456789abcdef".indexOf(digit) >= 0, "partition order")
            previous = digit
            readPage(readRef(in), (split, digit.toChar) :: route, transfers)
          }
        case _ => check(condition = false, "page kind")
      }
      check(in.read() == -1, "trailing directory entries")
    }

    Transfers.run(8)(readPage(top, Nil, _))
    check(files == 0L && bytes == 0L, "inventory totals")
    if (collect) Some(listedFiles.result(objects.toSet)).filter(_.cacheable) else None
  }

  private val MaxRememberedLinks = 1L << 21
  private var rememberedLinks    = 0L
  // The objects each page or block index references. An object never changes, so neither do its references.
  private val links = new java.util.LinkedHashMap[Ref, Vector[(Ref, Long)]](1024, 0.75f, true)

  /** Visits every object the inventory whose root has SHA-256 `digest` references: its pages, block indexes and
    * blocks. Only pages and block indexes are read, and only those no earlier walk read.
    */
  def references(fs: FileSystem, control: Path, snapshot: Path, digest: String)(visit: Ref => Unit): Unit = {
    val root = readRoot(fs, snapshot, digest)
    root.readLong()
    root.readLong()
    val top = topPage(root)
    // A negative length marks a page; any other length is the length of the file an object holds.
    def linksOf(ref: Ref, length: Long): Vector[(Ref, Long)] =
      links.synchronized(Option(links.get(ref))).getOrElse {
        OpenIvmSnapshotArchive.checkInterrupted()
        val found = Vector.newBuilder[(Ref, Long)]
        if (length < 0) {
          check(ref.length <= 2 * PageBytes, "compressed page length")
          val in =
            new DataInputStream(new ByteArrayInputStream(inflate(verified(fs, ref.path(control), ref), PageBytes)))
          in.readUnsignedByte() match {
            case Leaf =>
              val count = in.readInt()
              check(count >= 0 && count <= PageEntries, "leaf count")
              (0 until count).foreach { _ =>
                in.readUTF()
                val size = in.readLong()
                check(size >= 0, "file length")
                if (size <= InlineBytes) in.readFully(new Array[Byte](size.toInt))
                else found += readRef(in) -> size
              }
            case Branch =>
              in.readUnsignedByte()
              val count = in.readUnsignedByte()
              check(count >= 2 && count <= 16, "branch")
              (0 until count).foreach { _ =>
                in.readUnsignedByte()
                found += readRef(in) -> -1L
              }
            case _ => check(condition = false, "page kind")
          }
          check(in.read() == -1, "trailing directory entries")
        } else {
          check(ref.length <= Fanout * RefBytes, "file index size")
          val in = new DataInputStream(new ByteArrayInputStream(verified(fs, ref.path(control), ref)))
          fileParts(length)(n => found += readRef(in) -> n)
          check(in.read() == -1, "trailing block references")
        }
        val result = found.result()
        links.synchronized {
          val prior = links.put(ref, result)
          if (prior != null) rememberedLinks -= 1L + prior.size
          rememberedLinks += 1L + result.size
          val eldest = links.entrySet().iterator()
          while (rememberedLinks > MaxRememberedLinks && eldest.hasNext) {
            rememberedLinks -= 1L + eldest.next().getValue.size
            eldest.remove()
          }
        }
        result
      }
    def walk(ref: Ref, length: Long): Unit = {
      visit(ref)
      if (length < 0 || length > BlockBytes) linksOf(ref, length).foreach { case (child, size) => walk(child, size) }
    }
    walk(top, -1L)
  }

  private[rocksdb] def forgetLinksForTesting(): Unit = links.synchronized {
    links.clear()
    rememberedLinks = 0L
  }
}
