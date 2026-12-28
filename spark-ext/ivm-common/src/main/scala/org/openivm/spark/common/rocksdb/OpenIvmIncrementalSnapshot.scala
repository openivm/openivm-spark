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

  val ManifestName        = "manifest.v3"
  val RootBytes           = 4 + 8 + 8 + RefBytes
  private val Magic       = 0x49564d33
  private val InlineBytes = 8192
  private val PageBytes   = 256 * 1024
  private val PageEntries = 256
  private val Fanout      = 256
  private val Leaf        = 0
  private val Branch      = 1

  private def check(condition: Boolean, reason: String): Unit =
    if (!condition) throw new IOException("openivm state-sync: invalid V3 " + reason)

  private def address(name: String): String = {
    val index = name.indexOf("rocksdb/")
    val owner = if (index >= 0) name.take(index + "rocksdb".length) else name.take(name.lastIndexOf('/') + 1)
    sha256(owner.getBytes(StandardCharsets.UTF_8)).take(2) + sha256(name.getBytes(StandardCharsets.UTF_8))
  }

  private final case class Entry(name: String, file: File, length: Long) {
    val route: String = address(name)
    // An upper bound for modified UTF-8, length fields and inline bytes or one object reference.
    val weight: Long = 2L + 3L * name.length + 8 + (if (length <= InlineBytes) length else RefBytes.toLong)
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
  ): String = {
    var bytes = 0L
    val entries = files.iterator.map { file =>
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
      Entry(name, file, size)
    }.toVector

    val probe = new OpenIvmSnapshotArchive.CompressionProbe(new DirectZlib.Compressor(Deflater.BEST_SPEED, true))
    def writeFile(in: DataInputStream, length: Long, transfers: Transfers): Ref = {
      if (length <= BlockBytes) {
        val data = new Array[Byte](length.toInt)
        in.readFully(data)
        // The parent proves the exact expanded size. A strictly shorter reference is DEFLATE,
        // so already compressed SSTs can use the original bytes with no extra framing.
        val encoded = if (probe.compressible(data, 0, data.length)) compress(data) else data
        objects.put(if (encoded.length < data.length) encoded else data, Some(transfers))
      } else objects.put(encode(out => fileParts(length)(n => writeFile(in, n, transfers).write(out))), Some(transfers))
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
            beforeCopy(entry.file)
            val in = new DataInputStream(Files.newInputStream(entry.file.toPath, LinkOption.NOFOLLOW_LINKS))
            try {
              if (entry.length <= InlineBytes) {
                val data = new Array[Byte](entry.length.toInt)
                in.readFully(data)
                out.write(data)
              } else writeFile(in, entry.length, transfers).write(out)
              check(in.read() == -1, "growing snapshot file")
            } finally in.close()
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
      objects.put(compress(data), Some(transfers))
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
    sha256(raw)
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
    val raw  = verified(fs, new Path(snapshot, ManifestName), Ref(RootBytes, digest))
    val root = new DataInputStream(new ByteArrayInputStream(raw))
    check(root.readInt() == Magic, "root magic")
    var files = root.readLong()
    var bytes = root.readLong()
    check(files >= 0 && bytes >= 0, "inventory totals")
    Files.createDirectories(local.toPath)
    if (full && bytes > Files.getFileStore(local.toPath).getUsableSpace)
      throw new IOException("openivm state-sync: insufficient local space to restore " + bytes + " bytes")

    def get(ref: Ref): Array[Byte] = verified(fs, ref.path(control), ref)
    def readFile(ref: Ref, length: Long, out: OutputStream): Unit = {
      if (length <= BlockBytes) {
        check(ref.length <= length, "block length")
        val data  = get(ref)
        val block = if (ref.length == length) data else inflate(data, length.toInt)
        check(block.length == length, "block expansion")
        out.write(block)
      } else {
        check(ref.length <= Fanout * RefBytes, "file index size")
        val in = new DataInputStream(new ByteArrayInputStream(get(ref)))
        fileParts(length)(n => readFile(readRef(in), n, out))
        check(in.read() == -1, "trailing block references")
      }
    }

    def readPage(ref: Ref, route: List[(Int, Char)], transfers: Transfers): Unit = {
      check(ref.length <= 2 * PageBytes, "compressed page length")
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
            } else {
              val fileRef = readRef(in)
              transfers.submit {
                val out = output()
                try readFile(fileRef, length, out)
                finally out.close()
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

    Transfers.run(8)(readPage(readRef(root), Nil, _))
    check(files == 0L && bytes == 0L, "inventory totals")
  }
}
