package org.openivm.spark.common.rocksdb

import org.openivm.spark.common.rocksdb.OpenIvmRocksDB.ManifestPersistence
import org.rocksdb.{ColumnFamilyDescriptor, ColumnFamilyHandle, ColumnFamilyOptions, Options, RocksDB}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.{File, IOException}
import java.nio.file.{FileAlreadyExistsException, Files, Path, StandardCopyOption}
import java.nio.file.attribute.BasicFileAttributes
import java.util.UUID
import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Try

private final case class ImageState(meta: Map[String, String], undoRows: Int)

/** Models the persistence order of the external commit manifest. A manifest survives a power loss only if its bytes
  * were fsynced and its directory entry was fsynced afterwards; every other write is lost.
  *
  * `fileSyncPersists` is what a file sync makes durable. The previous protocol never synced the file, and a journalled
  * rename can then outlive the data: the entry is durable with none, or only part, of the bytes.
  */
private final class PowerLossModel(manifestsDir: Path, dbDir: Path) extends ManifestPersistence {
  var readFailure: Option[IOException]             = None
  var fileSyncFailure: Option[IOException]         = None
  var directorySyncFailure: Option[IOException]    = None
  var fileSyncPersists: Array[Byte] => Array[Byte] = identity
  var onFileSync: Path => Unit                     = (_: Path) => ()
  var ignoreSyncs                                  = false
  var fileSyncs                                    = 0
  var directorySyncs                               = 0

  private val syncedBytes   = mutable.Map.empty[AnyRef, Array[Byte]]
  private val durable       = mutable.LinkedHashMap.empty[String, Array[Byte]]
  private var parentDurable = false

  private def inode(path: Path): AnyRef = Files.readAttributes(path, classOf[BasicFileAttributes]).fileKey()

  /** Declare a file whose bytes were fsynced before this model was attached, such as a manifest from an earlier run. */
  def alreadySynced(path: Path): Unit = syncedBytes(inode(path)) = Files.readAllBytes(path)

  override def read(path: Path): Array[Byte] = {
    readFailure.foreach(throw _)
    Files.readAllBytes(path)
  }

  override def syncFile(path: Path): Unit = {
    fileSyncFailure.foreach(throw _)
    onFileSync(path)
    fileSyncs += 1
    if (!ignoreSyncs) syncedBytes(inode(path)) = fileSyncPersists(Files.readAllBytes(path))
  }

  override def syncDirectory(directory: Path): Unit = {
    directorySyncFailure.foreach(throw _)
    directorySyncs += 1
    if (!ignoreSyncs) {
      if (directory == manifestsDir) {
        durable.clear()
        val entries = Files.newDirectoryStream(manifestsDir, "MANIFEST-*")
        try
          entries.iterator().asScala.foreach { entry =>
            durable(entry.getFileName.toString) = syncedBytes.getOrElse(inode(entry), Array.emptyByteArray)
          }
        finally entries.close()
      } else if (directory == dbDir) parentDurable = true
    }
  }

  private def copyRocksDbFiles(target: File): Unit = {
    target.mkdirs()
    val files = Files.newDirectoryStream(dbDir)
    try
      files.iterator().asScala.filter(Files.isRegularFile(_)).foreach { file =>
        val name = file.getFileName.toString
        if (name != "LOCK" && name != "openivm-jvm.lock")
          Files.copy(file, target.toPath.resolve(name), StandardCopyOption.REPLACE_EXISTING)
      }
    finally files.close()
  }

  /** The files a restart would find: the live RocksDB files plus only the manifests that were durably published. */
  def powerLossImage(target: File): File = {
    copyRocksDbFiles(target)
    if (parentDurable) {
      val manifests = Files.createDirectories(target.toPath.resolve("openivm-manifests"))
      durable.foreach { case (name, bytes) => Files.write(manifests.resolve(name), bytes) }
    }
    target
  }

  /** A process crash keeps the page cache, so every manifest survives, synced or not. */
  def liveImage(target: File): File = {
    copyRocksDbFiles(target)
    val manifests = Files.createDirectories(target.toPath.resolve("openivm-manifests"))
    val entries   = Files.newDirectoryStream(manifestsDir, "MANIFEST-*")
    try entries.iterator().asScala.foreach(entry => Files.copy(entry, manifests.resolve(entry.getFileName)))
    finally entries.close()
    target
  }
}

class OpenIvmRocksDBManifestDurabilitySpec extends AnyFunSpec with Matchers {

  private final class Fixture(val walEnabled: Boolean, maxWriteBatchBytes: Long = 16L * 1024L * 1024L) {
    val dir: File  = new File(s"target/test-rocksdb-manifest-${UUID.randomUUID().toString.take(8)}")
    val conf       = OpenIvmRocksDBConf.default.copy(walEnabled = walEnabled, maxWriteBatchBytes = maxWriteBatchBytes)
    val db         = new OpenIvmRocksDB(dir.getAbsolutePath, conf, Seq("meta"))
    val manifests  = new File(dir.getAbsoluteFile, "openivm-manifests")
    val model      = new PowerLossModel(manifests.toPath, dir.getAbsoluteFile.toPath)
    var images     = Vector.empty[File]
    private val id = UUID.randomUUID().toString.take(8)
    private var scratchDirs = Vector.empty[File]

    dir.mkdirs()
    db.setManifestPersistenceForTesting(model)
    db.load()

    def scratch(name: String): File = {
      val file = new File(s"${dir.getPath}-$name-$id")
      scratchDirs :+= file
      file
    }

    def commit(entries: (String, String)*): Long =
      db.withBatch { batch =>
        entries.foreach { case (key, value) => db.put(batch, "meta", RocksDBCodec.utf8(key), RocksDBCodec.utf8(value)) }
      }

    def read(key: String): Option[String] = db.get("meta", RocksDBCodec.utf8(key)).map(RocksDBCodec.fromUtf8)

    def manifestBytes(version: Long): Array[Byte] = Files.readAllBytes(new File(manifests, s"MANIFEST-$version").toPath)

    /** Capture the durable state at the moment of the next acknowledgement point, after publication. */
    def powerLossAfterPublication(): Unit =
      db.setAfterManifestHookForTesting(() => images :+= model.powerLossImage(new File(s"${dir.getPath}-image-$id")))

    def powerLossNow(): File = model.powerLossImage(new File(s"${dir.getPath}-image-$id-now"))

    /** Capture what a crash leaves while the manifest is being written: the WAL is synced, nothing is published, and
      * the temporary file holds whatever `written` makes of its bytes.
      */
    def crashBeforePublication(written: Array[Byte] => Array[Byte] = identity): Unit =
      model.onFileSync = { temporary =>
        model.onFileSync = _ => ()
        val image = model.liveImage(scratch("unpublished").getAbsoluteFile)
        Files.write(
          new File(image, s"openivm-manifests/${temporary.getFileName}").toPath,
          written(Files.readAllBytes(temporary))
        )
        images :+= image
      }

    /** Open the image with recovery and report its version. */
    def reopen(image: File): Long = {
      val reopened = new OpenIvmRocksDB(image.getAbsolutePath, conf, Seq("meta"))
      try reopened.load()
      finally reopened.close()
    }

    def recover(image: File)(keys: String*): (Long, Seq[Option[String]]) = {
      val reopened = new OpenIvmRocksDB(image.getAbsolutePath, conf, Seq("meta"))
      try {
        val version = reopened.load()
        reopened.prefixScan(OpenIvmRocksDB.InternalTxnColumnFamilyName, Array.emptyByteArray).toList shouldBe empty
        version -> keys.map(key => reopened.get("meta", RocksDBCodec.utf8(key)).map(RocksDBCodec.fromUtf8))
      } finally reopened.close()
    }

    def close(): Unit = {
      try db.close()
      catch { case _: Throwable => () }
      deleteRecursively(dir)
      deleteRecursively(new File(s"${dir.getPath}-image-$id"))
      deleteRecursively(new File(s"${dir.getPath}-image-$id-now"))
      scratchDirs.foreach(deleteRecursively)
    }
  }

  /** The logical content of a store image, read without recovery and without writing to it. */
  private def stateOf(image: File): ImageState = {
    val options       = new Options()
    val familyOptions = new ColumnFamilyOptions()
    val handles       = new java.util.ArrayList[ColumnFamilyHandle]()
    val names         = RocksDB.listColumnFamilies(options, image.getAbsolutePath).asScala
    val descriptors   = names.map(name => new ColumnFamilyDescriptor(name, familyOptions)).asJava
    val db            = RocksDB.openReadOnly(image.getAbsolutePath, descriptors, handles)
    def rowsOf(family: String): Seq[(Array[Byte], Array[Byte])] = {
      val it = db.newIterator(handles.get(names.indexWhere(name => RocksDBCodec.fromUtf8(name) == family)))
      try {
        it.seekToFirst()
        val rows = Vector.newBuilder[(Array[Byte], Array[Byte])]
        while (it.isValid) {
          rows += (it.key() -> it.value())
          it.next()
        }
        it.status()
        rows.result()
      } finally it.close()
    }
    try
      ImageState(
        rowsOf("meta").map { case (key, value) => RocksDBCodec.fromUtf8(key) -> RocksDBCodec.fromUtf8(value) }.toMap,
        rowsOf(OpenIvmRocksDB.InternalTxnColumnFamilyName).size
      )
    finally {
      handles.asScala.foreach(_.close())
      db.close()
      familyOptions.close()
      options.close()
    }
  }

  private def deleteRecursively(file: File): Unit = {
    if (file.isDirectory) Option(file.listFiles()).foreach(_.foreach(deleteRecursively))
    file.delete()
    ()
  }

  private def withFixture(walEnabled: Boolean, maxWriteBatchBytes: Long = 16L * 1024L * 1024L)(
      body: Fixture => Unit
  ): Unit = {
    val fixture = new Fixture(walEnabled, maxWriteBatchBytes)
    try body(fixture)
    finally fixture.close()
  }

  describe("OpenIvmRocksDB commit manifest durability") {
    Seq(true, false).foreach { walEnabled =>
      it(s"keeps an acknowledged commit after power loss with walEnabled=$walEnabled") {
        withFixture(walEnabled, maxWriteBatchBytes = 32L) { f =>
          val value = "v" * 32
          f.commit("k1" -> value) shouldBe 1L
          val fileSyncsAfterFirst      = f.model.fileSyncs
          val directorySyncsAfterFirst = f.model.directorySyncs
          f.powerLossAfterPublication()
          f.commit((2 to 6).map(i => s"k$i" -> value): _*) shouldBe 2L

          f.recover(f.images.head)("k1", "k2", "k6") shouldBe (2L -> Seq(Some(value), Some(value), Some(value)))
          // One manifest fsync per logical commit, however many streamed chunks it wrote.
          f.model.fileSyncs - fileSyncsAfterFirst shouldBe 1
          f.model.directorySyncs - directorySyncsAfterFirst shouldBe 1
        }
      }
    }

    it("loses an acknowledged commit only when the manifest was never synced, as the model must show") {
      withFixture(walEnabled = true) { f =>
        f.commit("k1" -> "v1") shouldBe 1L
        f.model.ignoreSyncs = true
        f.powerLossAfterPublication()
        f.commit("k2" -> "v2") shouldBe 2L
        f.recover(f.images.head)("k1", "k2") shouldBe (1L -> Seq(Some("v1"), None))
      }
    }

    it("fails visibly and rolls streamed writes back when the manifest cannot be synced before publication") {
      withFixture(walEnabled = true, maxWriteBatchBytes = 32L) { f =>
        f.commit("k1" -> "v1") shouldBe 1L
        f.model.fileSyncFailure = Some(new IOException("manifest fsync failed"))
        val failure = intercept[IOException](f.commit((2 to 6).map(i => s"k$i" -> ("v" * 32)): _*))
        failure.getMessage shouldBe "manifest fsync failed"

        f.db.currentVersion shouldBe 1L
        f.db.manifestVersions shouldBe Seq(1L)
        f.manifests.list().sorted.toSeq shouldBe Seq("MANIFEST-1")
        (2 to 6).foreach(i => f.read(s"k$i") shouldBe None)
        f.recover(f.powerLossNow())("k1", "k2", "k6") shouldBe (1L -> Seq(Some("v1"), None, None))

        f.model.fileSyncFailure = None
        f.commit("k2" -> "v2") shouldBe 2L
        f.read("k2") shouldBe Some("v2")
      }
    }

    it("refuses to replace an existing manifest and rolls the commit back") {
      withFixture(walEnabled = true) { f =>
        f.commit("k1" -> "v1") shouldBe 1L
        val foreign = RocksDBCodec.utf8("""{"version":2,"timestampMs":1,"sstCount":0,"txnId":"other-writer"}""")
        Files.write(new File(f.manifests, "MANIFEST-2").toPath, foreign)

        intercept[FileAlreadyExistsException](f.commit("k2" -> "v2"))
        f.manifestBytes(2L) shouldBe foreign
        f.manifests.list().sorted.toSeq shouldBe Seq("MANIFEST-1", "MANIFEST-2")
        f.read("k2") shouldBe None
        f.db.currentVersion shouldBe 1L
      }
    }

    it("makes a manifest left unsynced by a process crash durable before recovery discards its undo rows") {
      withFixture(walEnabled = true) { f =>
        f.commit("k1" -> "v1") shouldBe 1L
        f.model.ignoreSyncs = true
        val crashed = f.scratch("crashed").getAbsoluteFile
        // The process dies after publication: the page cache, and so the unsynced manifest, survives.
        f.db.setAfterManifestHookForTesting(() => f.model.liveImage(crashed))
        f.commit("k2" -> "v2") shouldBe 2L

        val restart = new OpenIvmRocksDB(crashed.getAbsolutePath, f.conf, Seq("meta"))
        val model   = new PowerLossModel(new File(crashed, "openivm-manifests").toPath, crashed.toPath)
        model.alreadySynced(new File(crashed, "openivm-manifests/MANIFEST-1").toPath)
        try {
          restart.setManifestPersistenceForTesting(model)
          restart.load() shouldBe 2L
          f.recover(model.powerLossImage(f.scratch("restarted")))("k1", "k2") shouldBe (2L -> Seq(
            Some("v1"),
            Some("v2")
          ))
        } finally restart.close()
      }
    }

    it("never overwrites a published manifest whose directory sync failed and resolves it before the next commit") {
      withFixture(walEnabled = true) { f =>
        f.commit("k1" -> "v1") shouldBe 1L
        f.model.directorySyncFailure = Some(new IOException("directory fsync failed"))
        intercept[IOException](f.commit("k2" -> "v2")).getMessage shouldBe "directory fsync failed"

        val published = f.manifestBytes(2L)
        f.db.manifestVersions shouldBe Seq(1L, 2L)
        f.db.currentVersion shouldBe 2L
        // Unacknowledged and not yet durable: a power loss here must leave one consistent outcome.
        f.recover(f.powerLossNow())("k1", "k2") shouldBe (1L -> Seq(Some("v1"), None))

        // Until its durability is confirmed, no later commit may build on or replace it.
        intercept[IOException](f.commit("k3" -> "v3")).getMessage shouldBe "directory fsync failed"
        f.read("k3") shouldBe None
        f.manifestBytes(2L) shouldBe published
        f.db.manifestVersions shouldBe Seq(1L, 2L)

        f.model.directorySyncFailure = None
        f.powerLossAfterPublication()
        f.commit("k3" -> "v3") shouldBe 3L
        f.manifestBytes(2L) shouldBe published
        f.db.manifestVersions shouldBe Seq(1L, 2L, 3L)
        f.recover(f.images.head)("k1", "k2", "k3") shouldBe (3L -> Seq(Some("v1"), Some("v2"), Some("v3")))
      }
    }

    it("fails recovery visibly instead of rolling back a transaction whose manifest cannot be read") {
      withFixture(walEnabled = true) { f =>
        f.commit("k1" -> "v1") shouldBe 1L
        f.powerLossAfterPublication()
        f.commit("k2" -> "v2") shouldBe 2L

        // The image holds the durable manifest and the synchronized undo rows, as after a crash before cleanup.
        val image = f.images.head.getAbsoluteFile
        val model = new PowerLossModel(new File(image, "openivm-manifests").toPath, image.toPath)
        model.readFailure = Some(new IOException("manifest unreadable"))
        val restart = new OpenIvmRocksDB(image.getAbsolutePath, f.conf, Seq("meta"))
        restart.setManifestPersistenceForTesting(model)
        try {
          val first = Try(restart.load())
          model.readFailure = None
          restart.load() shouldBe 2L
          restart.get("meta", RocksDBCodec.utf8("k2")).map(RocksDBCodec.fromUtf8) shouldBe Some("v2")
          restart.prefixScan(OpenIvmRocksDB.InternalTxnColumnFamilyName, Array.emptyByteArray).toList shouldBe empty
          first.failed.map(_.getMessage).toOption shouldBe Some("manifest unreadable")
        } finally restart.close()
      }
    }

    it("keeps blocking commits while recovering a published manifest fails, and never rolls it back") {
      withFixture(walEnabled = true) { f =>
        f.commit("k1" -> "v1") shouldBe 1L
        f.model.directorySyncFailure = Some(new IOException("directory fsync failed"))
        intercept[IOException](f.commit("k2" -> "v2"))
        val published = f.manifestBytes(2L)
        f.model.directorySyncFailure = None
        f.model.readFailure = Some(new IOException("manifest unreadable"))

        val attempts = Seq("k3", "k4").map(key => Try(f.commit(key -> "v")))
        f.model.readFailure = None
        f.read("k2") shouldBe Some("v2")
        Seq("k3", "k4").foreach(key => f.read(key) shouldBe None)
        attempts.map(_.failed.map(_.getMessage).toOption) shouldBe Seq.fill(2)(Some("manifest unreadable"))
        f.manifestBytes(2L) shouldBe published

        f.commit("k3" -> "v3") shouldBe 3L
        f.read("k2") shouldBe Some("v2")
        f.db.manifestVersions shouldBe Seq(1L, 2L, 3L)
      }
    }

    it("still recovers a store whose manifests predate transaction ids") {
      withFixture(walEnabled = true) { f =>
        f.commit("k1" -> "v1") shouldBe 1L
        // Before transaction ids, a manifest held only the version, the time and the sst count.
        val legacy = new File(f.manifests, "MANIFEST-1").toPath
        Files.write(legacy, RocksDBCodec.utf8("""{"version":1,"timestampMs":1,"sstCount":0}"""))
        f.model.alreadySynced(legacy)
        f.powerLossAfterPublication()
        f.commit("k2" -> "v2") shouldBe 2L

        f.recover(f.images.head)("k1", "k2") shouldBe (2L -> Seq(Some("v1"), Some("v2")))
      }
    }

    Seq[(String, Array[Byte] => Array[Byte])](
      ("an empty file", (_: Array[Byte]) => Array.emptyByteArray),
      ("a zero-filled file of the full size", (bytes: Array[Byte]) => new Array[Byte](bytes.length)),
      ("a record cut inside its fields", (bytes: Array[Byte]) => bytes.take(30)),
      ("a record cut before its closing brace", (bytes: Array[Byte]) => bytes.dropRight(1)),
      ("a record followed by zero-fill", (bytes: Array[Byte]) => bytes ++ new Array[Byte](16))
    ).foreach { case (shape, persisted) =>
      it(s"fails recovery visibly and changes nothing when the newest manifest is $shape") {
        withFixture(walEnabled = true) { f =>
          f.commit("k1" -> "v1") shouldBe 1L
          f.model.fileSyncPersists = persisted
          f.powerLossAfterPublication()
          f.commit("k2" -> "v2") shouldBe 2L

          val image  = f.images.head.getAbsoluteFile
          val torn   = new File(image, "openivm-manifests/MANIFEST-2").toPath
          val stored = Files.readAllBytes(torn)
          stored should not equal f.manifestBytes(2L)
          val before   = stateOf(image)
          val attempts = Seq(1, 2).map(_ => Try(f.reopen(image)))

          stateOf(image) shouldBe before
          Files.readAllBytes(torn) shouldBe stored
          attempts.map(_.failed.toOption.map(_.getMessage.contains("MANIFEST-2"))) shouldBe Seq.fill(2)(Some(true))

          // The evidence recovers: the same image now yields the acknowledged commit.
          Files.write(torn, f.manifestBytes(2L))
          f.recover(image)("k1", "k2") shouldBe (2L -> Seq(Some("v1"), Some("v2")))
        }
      }
    }

    it("rolls the transaction back once an operator removes the torn newest manifest") {
      withFixture(walEnabled = true) { f =>
        f.commit("k1" -> "v1") shouldBe 1L
        f.model.fileSyncPersists = _ => Array.emptyByteArray
        f.powerLossAfterPublication()
        f.commit("k2" -> "v2") shouldBe 2L

        val image = f.images.head.getAbsoluteFile
        val torn  = new File(image, "openivm-manifests/MANIFEST-2").toPath
        Try(f.reopen(image)).isFailure shouldBe true

        Files.delete(torn)
        f.recover(image)("k1", "k2") shouldBe (1L -> Seq(Some("v1"), None))
      }
    }

    it("never lets a stray file named like a manifest decide whether a transaction committed") {
      withFixture(walEnabled = true) { f =>
        f.commit("k1" -> "v1") shouldBe 1L
        f.crashBeforePublication()
        f.commit("k2" -> "v2") shouldBe 2L

        val image = f.images.head.getAbsoluteFile
        val stray = new File(image, "openivm-manifests/MANIFEST-2.bak").toPath
        Files.write(stray, f.manifestBytes(2L))
        val before  = stateOf(image)
        val attempt = Try(f.reopen(image))

        stateOf(image) shouldBe before
        attempt.failed.toOption.map(_.getMessage.contains("MANIFEST-2.bak")) shouldBe Some(true)

        Files.delete(stray)
        f.recover(image)("k1", "k2") shouldBe (1L -> Seq(Some("v1"), None))
      }
    }

    it("rolls an unpublished transaction back beside a legacy newest manifest and an in-flight temporary file") {
      withFixture(walEnabled = true) { f =>
        f.commit("k1" -> "v1") shouldBe 1L
        Files.write(
          new File(f.manifests, "MANIFEST-1").toPath,
          RocksDBCodec.utf8("""{"version":1,"timestampMs":1,"sstCount":0}""")
        )
        f.crashBeforePublication()
        f.commit("k2" -> "v2") shouldBe 2L

        val image = f.images.head.getAbsoluteFile
        // The complete record is still under its temporary name: it was never published, so it decides nothing.
        new File(image, "openivm-manifests")
          .list()
          .count(name => name.startsWith(".MANIFEST-2.") && name.endsWith(".tmp")) shouldBe 1
        new File(image, "openivm-manifests/MANIFEST-2").exists() shouldBe false
        f.recover(image)("k1", "k2") shouldBe (1L -> Seq(Some("v1"), None))
      }
    }

    it("rolls an unpublished transaction back when only an older manifest is torn") {
      withFixture(walEnabled = true) { f =>
        f.commit("k1" -> "v1") shouldBe 1L
        f.commit("k2" -> "v2") shouldBe 2L
        f.crashBeforePublication()
        f.commit("k3" -> "v3") shouldBe 3L

        val image = f.images.head.getAbsoluteFile
        // A store the previous protocol already recovered can keep a zero-length record in its history.
        Files.write(new File(image, "openivm-manifests/MANIFEST-1").toPath, Array.emptyByteArray)
        f.recover(image)("k2", "k3") shouldBe (2L -> Seq(Some("v2"), None))
      }
    }
  }
}
