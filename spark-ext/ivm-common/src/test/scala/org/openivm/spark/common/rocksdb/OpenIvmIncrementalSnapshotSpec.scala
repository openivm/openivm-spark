package org.openivm.spark.common.rocksdb

import java.io.{ByteArrayInputStream, ByteArrayOutputStream, DataInputStream, DataOutputStream, File, IOException}
import java.nio.file.{Files, Path}
import java.util.UUID
import java.util.zip.DeflaterOutputStream

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{EtagSource, FileStatus, FileSystem, FilterFileSystem, Path => RemotePath}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers
import scala.jdk.CollectionConverters._

class OpenIvmIncrementalSnapshotSpec extends AnyFunSpec with Matchers {
  import OpenIvmIncrementalSnapshot._
  import OpenIvmSnapshotObjects._

  private val fs = FileSystem.getLocal(new Configuration()).getRawFileSystem

  /** A new publication's namespace. */
  private def namespace(): Option[String] = Some(f"${System.currentTimeMillis()}%019d-${UUID.randomUUID()}")

  private class Fixture(val dir: Path) {
    val source: File        = Files.createDirectory(dir.resolve("source")).toFile
    val control: RemotePath = new RemotePath(dir.toUri)
    val receipts            = new Receipts
    val files               = scala.collection.mutable.ArrayBuffer.empty[File]
    private var base        = Option.empty[Writer]

    def writer(): Writer = new Writer(fs, control, namespace(), receipts)

    def write(name: String, data: Array[Byte]): File = {
      val file = new File(source, name)
      Files.createDirectories(file.getParentFile.toPath)
      Files.write(file.toPath, data)
      files += file
      file
    }

    /** Publishes into space, reusing the objects of the previous publication as a confirmed generation's. */
    def publish(name: String, input: Seq[File] = files.toVector, space: Option[String] = namespace()): Writer = {
      val manifest = Files.createDirectory(dir.resolve(name)).resolve(ManifestName).toFile
      val writer =
        new Writer(fs, control, space, receipts, base.fold(Iterable.empty[Ref])(_.references), trusted = true)
      val digest = pack(source, input, manifest, writer, _ => ())
      digest shouldBe OpenIvmSnapshotArchive.sha256(manifest)
      Seq(RootBytes.toLong, LegacyRootBytes.toLong) should contain(manifest.length())
      writer.committed()
      base = Some(writer)
      writer
    }

    def restore(name: String, include: String => Boolean = _ => true): File = {
      val manifest = dir.resolve(name).resolve(ManifestName).toFile
      val local    = new File(dir.toFile, "restore-" + name)
      extract(
        fs,
        control,
        new RemotePath(dir.resolve(name).toUri),
        OpenIvmSnapshotArchive.sha256(manifest),
        local,
        full = true
      )(include)
      local
    }

    // Re-sign the containing proof to exercise structural checks beyond transport corruption.
    def replaceLeaf(name: String)(write: DataOutputStream => Unit): Unit = {
      val buffer = new ByteArrayOutputStream()
      val out    = new DataOutputStream(new DeflaterOutputStream(buffer))
      try write(out)
      finally out.close()
      val ref      = writer().put(buffer.toByteArray)
      val manifest = dir.resolve(name).resolve(ManifestName)
      val old      = Files.readAllBytes(manifest)
      val root     = new DataOutputStream(Files.newOutputStream(manifest))
      try {
        root.write(old, 0, 20)
        ref.write(root)
      } finally root.close()
    }
  }

  private def fixture(test: Fixture => Unit): Unit = {
    val root = Files.createTempDirectory("ivm-v3-")
    try test(new Fixture(root))
    finally {
      val walk = Files.walk(root)
      try walk.iterator().asScala.toVector.reverse.foreach(p => Files.deleteIfExists(p))
      finally walk.close()
    }
  }

  it("uses Long totals at both inclusive V2 limits and well beyond a terabyte") {
    import OpenIvmSnapshotArchive._
    Inventory(MaxEntries - 1, MaxBytes - 1).exceedsV2 shouldBe false
    Inventory(MaxEntries, MaxBytes).exceedsV2 shouldBe false
    Inventory(MaxEntries, MaxBytes + 1).exceedsV2 shouldBe true
    Inventory(MaxEntries + 1, 0L).exceedsV2 shouldBe true
    Inventory(3L, Seq(1L << 35, 1L << 35, 1L).sum).exceedsV2 shouldBe true
    Inventory(1L, 1L << 50).exceedsV2 shouldBe true
    Inventory(1L, Long.MaxValue).compressionHeadroom shouldBe false
  }

  it("bounds each file index page through the 2 GiB split, the V2 cap and petabyte sizes") {
    val block = BlockBytes.toLong
    def parts(size: Long): Vector[Long] = {
      val result = Vector.newBuilder[Long]
      fileParts(size)(n => result += n)
      result.result()
    }
    val page = 256 * block
    parts(page - 1) shouldBe (Vector.fill(255)(block) :+ (block - 1))
    parts(page) shouldBe Vector.fill(256)(block)
    parts(page + 1) shouldBe Vector(page, 1L)

    // Count identical subtrees once. Even Long.MaxValue needs only a handful of distinct page shapes.
    def blocks(size: Long): Long =
      if (size <= block) 1L
      else {
        val children = parts(size)
        children.size should (be >= 2 and be <= 256)
        children.forall(n => n > 0 && n < size) shouldBe true
        children.map(n => BigInt(n)).sum shouldBe BigInt(size)
        children.groupBy(identity).iterator.map { case (n, group) => blocks(n) * group.size }.sum
      }

    val cap = OpenIvmSnapshotArchive.MaxBytes
    Seq(cap - 1, cap, cap + 1, 1L << 50, (1L << 50) + 1, Long.MaxValue).foreach { size =>
      blocks(size) shouldBe (1L + (size - 1) / block)
    }
  }

  it("counts distinct encoded objects across carried and repacked copies of a multi-block file") {
    fixture { f =>
      val bytes     = Array.fill[Byte](BlockBytes + 1024 * 1024)(1)
      val a         = f.write("a", bytes)
      val b         = f.write("b", bytes)
      val initial   = f.writer()
      val inventory = packInventory(f.source, Seq(a, b), f.dir.resolve("initial").toFile, initial, _ => ())._2
      initial.committed()
      Seq(Seq.empty[File], Seq(a), Seq(b)).zipWithIndex.foreach { case (files, i) =>
        val writer = new Writer(fs, f.control, namespace(), f.receipts, inventory.objects, trusted = true)
        packInventory(f.source, files, f.dir.resolve(s"repeat-$i").toFile, writer, _ => (), inventory.files)
        writer.uploadedObjects shouldBe 0L
        writer.reusedObjects shouldBe initial.uploadedObjects
        writer.reusedBytes shouldBe initial.uploadedBytes
      }
    }
  }

  it("round trips a multi-block file, changes just its tail and reuses an identical capture") {
    fixture { f =>
      val bytes = new Array[Byte](BlockBytes + 100)
      new java.util.Random(510L).nextBytes(bytes)
      val file = f.write("mvs/a/rocksdb/000001.sst", bytes)
      f.write("mvs/a/rocksdb/CURRENT", "MANIFEST-00001\n".getBytes("UTF-8"))
      f.write("empty", Array.emptyByteArray)
      val first = f.publish("first")
      first.uploadedObjects shouldBe 4L
      first.readBackBytes shouldBe first.uploadedBytes
      val identical = f.publish("same", f.files.reverse.toVector)
      identical.uploadedBytes shouldBe 0L
      identical.reusedBytes shouldBe first.uploadedBytes
      bytes(bytes.length - 1) = 1.toByte
      Files.write(file.toPath, bytes)
      val changed = f.publish("changed")
      changed.reusedBytes shouldBe BlockBytes.toLong
      changed.uploadedBytes should be < 4096L
      val restored = f.restore("changed")
      OpenIvmSnapshotArchive.sha256(new File(restored, "mvs/a/rocksdb/000001.sst")) shouldBe OpenIvmSnapshotArchive
        .sha256(file)
      new File(restored, "empty").isFile shouldBe true
      val proof = f.restore("same", _.endsWith("/CURRENT"))
      new File(proof, "mvs/a/rocksdb/000001.sst").exists() shouldBe false
      new File(proof, "mvs/a/rocksdb/CURRENT").isFile shouldBe true
    }
  }

  it("reads requested immutable history without fetching unrelated payloads or weakening a V3 restore") {
    fixture { f =>
      val random = new java.util.Random(698L)
      def bytes(size: Int): Array[Byte] = {
        val data = new Array[Byte](size)
        random.nextBytes(data)
        data
      }
      val wanted = bytes(20000)
      val other  = bytes(31000)
      f.write("wanted", wanted)
      f.write("other", other)
      val writer   = f.publish("history")
      val snapshot = new RemotePath(f.dir.resolve("history").toUri)
      val digest   = OpenIvmSnapshotArchive.sha256(f.dir.resolve("history").resolve(ManifestName).toFile)
      val gone     = writer.references.find(_.digest == sha256(other)).get
      fs.delete(gone.path(f.control), false) shouldBe true
      def history(target: String, name: String): Unit =
        extractHistory(fs, f.control, snapshot, digest, f.dir.resolve(target).toFile, Set(name))
      history("selected", "wanted")
      Files.readAllBytes(f.dir.resolve("selected/wanted")).toSeq shouldBe wanted.toSeq
      Files.exists(f.dir.resolve("selected/other")) shouldBe false
      intercept[IOException](history("unavailable", "other"))
      intercept[IOException](history("absent", "never-published"))
      intercept[IOException](f.restore("history", _ == "wanted"))
    }
  }

  it("compresses redundant payloads and enforces the declared expansion before accepting a block") {
    fixture { f =>
      val bytes = Array.fill[Byte](200000)(7)
      f.write("data", bytes)
      val first = f.publish("compressed")
      first.uploadedBytes should be < 1024L
      Files.readAllBytes(f.restore("compressed").toPath.resolve("data")) shouldBe bytes

      val buffer = new ByteArrayOutputStream()
      val stream = new DeflaterOutputStream(buffer)
      try stream.write(bytes ++ Array[Byte](7))
      finally stream.close()
      val oversized = f.writer().put(buffer.toByteArray)
      f.publish("bad")
      f.replaceLeaf("bad") { out =>
        out.writeByte(0)
        out.writeInt(1)
        out.writeUTF("data")
        out.writeLong(bytes.length.toLong)
        oversized.write(out)
      }
      intercept[IOException](f.restore("bad"))
    }
  }

  it("reads legacy DEFLATE blocks across slices and resets the decoder after trailing bytes") {
    fixture { f =>
      val raw = new Array[Byte](1024 * 1024 + 1)
      new java.util.Random(510L).nextBytes(raw)
      raw.indices.foreach(i => raw(i) = (raw(i) & 15).toByte)
      f.write("data", raw)
      val compressed = new ByteArrayOutputStream()
      val stream     = new DeflaterOutputStream(compressed)
      try stream.write(raw)
      finally stream.close()
      compressed.size() should be > (64 * 1024)

      def publish(name: String, data: Array[Byte]): Unit = {
        f.publish(name)
        val ref = f.writer().put(data)
        f.replaceLeaf(name) { out =>
          out.writeByte(0)
          out.writeInt(1)
          out.writeUTF("data")
          out.writeLong(raw.length.toLong)
          ref.write(out)
        }
      }

      publish("legacy", compressed.toByteArray)
      publish("trailing", compressed.toByteArray :+ 0.toByte)
      intercept[IOException](f.restore("trailing")).getMessage should include("page encoding")
      Files.readAllBytes(f.restore("legacy").toPath.resolve("data")) shouldBe raw
    }
  }

  it("partitions a single large owner and bounds a sparse edit by the changed directory path") {
    fixture { f =>
      val prefix = "mvs/a/rocksdb/openivm-manifests/"
      (0 until 600).foreach(i => f.write(prefix + i, Array(i.toByte)))
      val first = f.publish("first")
      first.uploadedObjects should be > 10L
      Files.write(f.files.head.toPath, Array[Byte](42))
      val second = f.publish("second")
      second.uploadedObjects shouldBe 2L
      second.reusedObjects shouldBe first.uploadedObjects - 2
      val result = f.restore("second")
      f.files.foreach { file =>
        Files.readAllBytes(result.toPath.resolve(prefix + file.getName)) shouldBe Files.readAllBytes(file.toPath)
      }
    }
  }

  it("trusts only strong versions from a committed publication and reads back evicted objects") {
    fixture { f =>
      var etag = "immutable-version-1"
      val tagged = new FilterFileSystem(fs) {
        override def getFileStatus(path: RemotePath): FileStatus =
          new FileStatus(super.getFileStatus(path)) with EtagSource {
            override def getEtag: String = etag
          }
      }
      val one = Array[Byte](1, 2, 3)
      val two = Array[Byte](4, 5, 6)
      // Each publication descends from a generation that holds `one`, and checks it before it keeps it.
      val kept     = new Writer(tagged, f.control, namespace(), new Receipts).put(one)
      val receipts = new Receipts(capacity = 1)
      def writer   = new Writer(tagged, f.control, namespace(), receipts, Seq(kept))
      val failed   = writer
      failed.put(one)
      val first = writer
      first.put(one)
      first.readBackBytes shouldBe 3L
      first.committed()
      val second = writer
      second.put(one)
      second.readBackBytes shouldBe 0L
      second.put(two)
      second.committed()
      val third = writer
      third.put(one)
      third.readBackBytes shouldBe 3L
      third.committed()
      etag = "immutable-version-2"
      val changed = writer
      changed.put(one)
      changed.readBackBytes shouldBe 3L
      etag = "W/weak"
      val weak = writer
      weak.put(one)
      weak.committed()
      val last = writer
      last.put(one) shouldBe kept
      last.readBackBytes shouldBe 3L
      last.uploadedObjects shouldBe 0L
    }
  }

  it("round trips references to both namespaces, and restores an inventory that mixes them") {
    val digest = "ab" * 32
    val space  = namespace()
    Seq(Ref(100, digest) -> LegacyRefBytes, Ref(100, digest, space) -> RefBytes).foreach { case (ref, size) =>
      val data = new ByteArrayOutputStream()
      ref.write(new DataOutputStream(data))
      data.size() shouldBe size
      readRef(new DataInputStream(new ByteArrayInputStream(data.toByteArray))) shouldBe ref
    }
    Ref(100, digest).name shouldBe "ab/" + digest
    Ref(100, digest, space).name shouldBe space.get + "/" + digest
    fixture { f =>
      val bytes = new Array[Byte](BlockBytes + 100)
      new java.util.Random(7L).nextBytes(bytes)
      val large = f.write("mvs/a/rocksdb/000001.sst", bytes)
      f.write("mvs/a/rocksdb/CURRENT", "MANIFEST-00001\n".getBytes("UTF-8"))
      // As builds before namespaces published it.
      f.publish("shared", space = None).references.map(_.namespace) shouldBe Set(None)
      val added = new Array[Byte](20000)
      new java.util.Random(8L).nextBytes(added)
      f.write("mvs/a/rocksdb/000002.sst", added)
      // The next publication keeps the shared objects of the unchanged file, and writes the rest into its namespace.
      val next = f.publish("next")
      next.uploadedBytes should be < 64L * 1024L
      next.references.map(_.namespace.isDefined) shouldBe Set(false, true)
      val restored = f.restore("next")
      OpenIvmSnapshotArchive.sha256(new File(restored, "mvs/a/rocksdb/000001.sst")) shouldBe OpenIvmSnapshotArchive
        .sha256(large)
      Files.readAllBytes(new File(restored, "mvs/a/rocksdb/000002.sst").toPath) shouldBe added
    }
  }

  it("rejects replaced legacy bytes after rename with changed, absent or weak storage versions") {
    Seq("replaced", "", "W/weak").foreach { tag =>
      fixture { f =>
        val replaced = new FilterFileSystem(fs) {
          override def getFileStatus(path: RemotePath): FileStatus =
            new FileStatus(super.getFileStatus(path)) with EtagSource {
              override def getEtag: String =
                if (tag == "replaced" && getPath.getName.endsWith(".pending")) "pending" else tag
            }
          override def rename(src: RemotePath, dst: RemotePath): Boolean = {
            val installed = super.rename(src, dst)
            if (installed) {
              val out = super.create(dst, true)
              try out.write(Array[Byte](9, 9, 9))
              finally out.close()
            }
            installed
          }
        }
        intercept[IOException](
          new Writer(replaced, f.control, None, f.receipts).put(Array[Byte](1, 2, 3))
        ).getMessage should include("checksum")
      }
    }
  }

  it("installs generation-private objects without renames and never overwrites an occupied name") {
    fixture { f =>
      val remote = new FilterFileSystem(fs) {
        override def rename(src: RemotePath, dst: RemotePath): Boolean =
          throw new IOException("unexpected object rename")
      }
      val space = namespace()
      val data  = Array[Byte](1, 2, 3)
      val first = new Writer(remote, f.control, space, f.receipts)
      val ref   = first.put(data)
      first.readBackBytes shouldBe data.length.toLong
      verified(fs, ref.path(f.control), ref) shouldBe data
      intercept[IOException](new Writer(remote, f.control, space, new Receipts).put(data))
      verified(fs, ref.path(f.control), ref) shouldBe data
    }
  }

  it("rejects corrupt private uploads with strong, absent and weak storage versions before exposing a manifest") {
    Seq("strong", "", "W/weak").foreach { tag =>
      fixture { f =>
        val remote = new FilterFileSystem(fs) {
          override def getFileStatus(path: RemotePath): FileStatus = {
            val status = super.getFileStatus(path)
            if (path.getName.length == DigestChars) {
              val out = this.fs.create(path, true)
              try out.write(new Array[Byte](status.getLen.toInt))
              finally out.close()
            }
            new FileStatus(status) with EtagSource {
              override def getEtag: String = tag
            }
          }
        }
        f.write("payload", Array.fill[Byte](10000)(1))
        val manifest = f.dir.resolve("failed").toFile
        intercept[IOException] {
          pack(f.source, f.files.toVector, manifest, new Writer(remote, f.control, namespace(), f.receipts), _ => ())
        }.getMessage should include("checksum")
        manifest.exists() shouldBe false
        f.publish("retry")
        Files.readAllBytes(f.restore("retry").toPath.resolve("payload")) shouldBe Array.fill[Byte](10000)(1)
      }
    }
  }

  it("resolves a lost rename reply only for the exact published commit record") {
    fixture { f =>
      val pending   = new RemotePath(f.control, ".generation.pending")
      val committed = new RemotePath(f.control, "generation.commit")
      val record    = Array[Byte](1, 2, 3)
      val lost      = new IOException("lost commit response")
      Seq(false, true).foreach { throwOnRename =>
        val remote = new FilterFileSystem(fs) {
          override def rename(src: RemotePath, dst: RemotePath): Boolean = {
            if (exists(src)) require(super.rename(src, dst))
            if (throwOnRename) throw lost
            false
          }
        }
        def promote(): Unit = OpenIvmStateSync.promoteCommit(remote, pending, committed, record)
        Files.write(f.dir.resolve(pending.getName), record)
        promote()
        Files.readAllBytes(f.dir.resolve(committed.getName)) shouldBe record
        Seq(Array[Byte](1, 2, 4), record.take(2), record ++ Array[Byte](0)).foreach { different =>
          Files.write(f.dir.resolve(committed.getName), different)
          intercept[IOException](promote())
        }
        Files.delete(f.dir.resolve(committed.getName))
        val failure = intercept[IOException](promote())
        if (throwOnRename) failure shouldBe lost
      }
    }
  }

  it("overlaps independent uploads and drains a failed transfer before exposing a manifest") {
    fixture { f =>
      val entered = new java.util.concurrent.CountDownLatch(2)
      val active  = new java.util.concurrent.atomic.AtomicInteger()
      val failure = new IOException("injected V3 failure")
      val remote = new FilterFileSystem(fs) {
        override def getFileStatus(path: RemotePath): FileStatus = {
          if (path.getName.length == DigestChars) {
            active.incrementAndGet()
            try {
              entered.countDown()
              if (!entered.await(5, java.util.concurrent.TimeUnit.SECONDS))
                throw new IOException("serialized V3 writes")
              throw failure
            } finally active.decrementAndGet()
          }
          super.getFileStatus(path)
        }
      }
      f.write("one", Array.fill[Byte](10000)(1))
      f.write("two", Array.fill[Byte](10000)(2))
      val manifest = f.dir.resolve("failed").toFile
      val writer   = new Writer(remote, f.control, namespace(), f.receipts)
      intercept[IOException](pack(f.source, f.files.toVector, manifest, writer, _ => ())) shouldBe failure
      active.get() shouldBe 0
      manifest.exists() shouldBe false
      f.publish("retry")
      Files.readAllBytes(f.restore("retry").toPath.resolve("two")) shouldBe Array.fill[Byte](10000)(2)
    }
  }

  it("overlaps verified file reads while checking excluded objects before restore returns") {
    fixture { f =>
      f.write("one", Array.fill[Byte](10000)(1))
      f.write("two", Array.fill[Byte](10000)(2))
      f.publish("snapshot")
      val entered = new java.util.concurrent.CountDownLatch(2)
      val reads   = new java.util.concurrent.atomic.AtomicInteger()
      val remote = new FilterFileSystem(fs) {
        override def open(path: RemotePath, size: Int): org.apache.hadoop.fs.FSDataInputStream = {
          if (path.getName.length == DigestChars && reads.incrementAndGet() > 1) {
            entered.countDown()
            if (!entered.await(5, java.util.concurrent.TimeUnit.SECONDS)) throw new IOException("serialized V3 reads")
          }
          super.open(path, size)
        }
      }
      val manifest = f.dir.resolve("snapshot").resolve(ManifestName).toFile
      val local    = f.dir.resolve("copy")
      extract(
        remote,
        f.control,
        new RemotePath(manifest.getParentFile.toURI),
        OpenIvmSnapshotArchive.sha256(manifest),
        local.toFile,
        full = false
      )(_ == "two")
      entered.getCount shouldBe 0L
      Files.exists(local.resolve("one")) shouldBe false
      Files.readAllBytes(local.resolve("two")) shouldBe Array.fill[Byte](10000)(2)
    }
  }

  it("represents an empty generation without relying on a previous generation") {
    fixture { f =>
      f.publish("empty")
      f.restore("empty").listFiles() shouldBe empty
    }
  }

  it("rejects unsafe and duplicate names even with matching root and page checksums") {
    Seq("../escape", "a//b", "a\u0000b", "/tmp/bad", "a").foreach { invalid =>
      fixture { f =>
        f.write("a", Array.emptyByteArray)
        f.write("b", Array.emptyByteArray)
        f.publish("bad")
        f.replaceLeaf("bad") { out =>
          out.writeByte(0)
          out.writeInt(2)
          Seq("a", invalid).foreach { path =>
            out.writeUTF(path)
            out.writeLong(0L)
          }
        }
        intercept[IOException](f.restore("bad", _ => false))
        Files.exists(f.dir.resolve("escape")) shouldBe false
      }
    }
  }

  it("rejects unbounded compressed pages and invalid object references") {
    fixture { f =>
      f.publish("bomb")
      f.replaceLeaf("bomb")(_.write(new Array[Byte](256 * 1024 + 1)))
      intercept[IOException](f.restore("bomb")).getMessage should include("page encoding")
    }
    Seq(
      Ref(0, "0" * 64),
      Ref(BlockBytes + 1, "0" * 64),
      Ref(100, "../" + "0" * 61),
      Ref(0, "0" * 64, namespace()),
      Ref(100, "../" + "0" * 61, namespace())
    ).foreach { ref =>
      val data = new ByteArrayOutputStream()
      ref.write(new DataOutputStream(data))
      intercept[IOException](readRef(new DataInputStream(new ByteArrayInputStream(data.toByteArray))))
    }
    // A namespace whose time stamp is negative, and one cut short.
    val negative = new ByteArrayOutputStream()
    val out      = new DataOutputStream(negative)
    out.writeInt(100 | Int.MinValue)
    out.writeBytes("0" * 64)
    Seq(-1L, 0L, 0L).foreach(out.writeLong)
    Seq(negative.toByteArray, negative.toByteArray.dropRight(1)).foreach { bytes =>
      intercept[IOException](readRef(new DataInputStream(new ByteArrayInputStream(bytes))))
    }
  }

  it("rejects a short local capture and interruptions before publishing any root") {
    fixture { f =>
      val file     = f.write("file", Array[Byte](1, 2, 3))
      val manifest = new File(f.dir.toFile, "manifest")
      val writer   = f.writer()
      intercept[IOException](pack(f.source, Seq(file), manifest, writer, p => Files.write(p.toPath, Array[Byte](1))))
      manifest.exists() shouldBe false
      Thread.currentThread().interrupt()
      try {
        intercept[java.io.InterruptedIOException](pack(f.source, Seq(file), manifest, writer, _ => ()))
        Thread.currentThread().isInterrupted shouldBe true
      } finally Thread.interrupted()
      manifest.exists() shouldBe false
    }
  }
}
