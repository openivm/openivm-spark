package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.OpenIvmStatePaths
import org.rocksdb.RocksDBException
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.nio.file.{Files, Path}
import java.util.UUID
import java.util.concurrent.{Callable, ConcurrentLinkedQueue, CyclicBarrier, Executors, TimeUnit}
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

class OpenIvmStateIsolationSpec extends AnyFunSpec with BeforeAndAfterEach with Matchers {
  private val dirs   = ArrayBuffer.empty[File]
  private val sparks = ArrayBuffer.empty[SparkSession]
  private val Key    = RocksDBCodec.utf8("name")

  override def afterEach(): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    sparks.foreach(_.stop())
    sparks.clear()
    dirs.foreach(deleteRecursively)
    dirs.clear()
  }

  private def deleteRecursively(file: File): Unit = {
    if (file.isDirectory) Option(file.listFiles()).foreach(_.foreach(deleteRecursively))
    file.delete()
    ()
  }

  private def newDir(prefix: String): File = {
    val dir = new File(s"target/test-state-isolation-$prefix-${UUID.randomUUID().toString.take(8)}").getAbsoluteFile
    dir.mkdirs()
    dirs += dir
    dir
  }

  /** The store directory of view `view` under a state root, as the catalogs lay it out. */
  private def viewStore(root: File, view: String): String =
    root.toPath.resolve("_openivm/mvs").resolve(RocksDBCodec.safePathSegment(view)).resolve("rocksdb").toString

  /** Every file of a store with its size and modification time. */
  private def files(store: String): Map[String, (Long, Long)] = {
    val paths = Files.walk(java.nio.file.Paths.get(store))
    try
      paths
        .iterator()
        .asScala
        .filter(Files.isRegularFile(_))
        .map((p: Path) => p.toString -> (Files.size(p) -> Files.getLastModifiedTime(p).toMillis))
        .toMap
    finally paths.close()
  }

  private def put(db: OpenIvmRocksDB, family: String, key: Array[Byte], value: String): Unit = {
    db.withBatch(batch => OpenIvmRocksDBBatchOps.put(db, batch, family, key, RocksDBCodec.utf8(value)))
    ()
  }

  private def readName(store: String): OpenIvmRocksDB.CommittedRead[Option[String]] =
    OpenIvmRocksDB.readCommitted(store, Set("meta"))(_.get("meta", Key).map(RocksDBCodec.fromUtf8))

  /** Moves aside the RocksDB MANIFEST that the store's CURRENT names, as its owner deletes it after writing the next
    * one. Running the result moves it back.
    */
  private def removeManifest(store: String): () => Unit = {
    val manifests = Option(new File(store).listFiles()).toSeq.flatten.filter(_.getName.startsWith("MANIFEST-"))
    manifests should not be empty
    val moved = manifests.map(m => m.toPath -> Files.move(m.toPath, m.toPath.resolveSibling(s"${m.getName}.aside")))
    () => moved.foreach { case (manifest, aside) => Files.move(aside, manifest) }
  }

  describe("A committed read of a store another handle holds") {
    it("takes no lock and writes nothing to the store") {
      val store = viewStore(newDir("snapshot"), "db.owned")
      val owner = new OpenIvmRocksDB(store, OpenIvmRocksDBConf.default, Seq("meta"))
      try {
        put(owner, "meta", Key, "first")
        val before = files(store)
        readName(store) shouldBe OpenIvmRocksDB.CommittedRead.Read(Some("first"))
        files(store) shouldBe before
        put(owner, "meta", Key, "second")
        readName(store) shouldBe OpenIvmRocksDB.CommittedRead.Read(Some("second"))
      } finally owner.close()
    }

    it("waits only for an unpublished transaction that changed a family it reads") {
      val store = viewStore(newDir("in-flight"), "db.busy")
      // Every change reaches RocksDB in its own physical batch, before the transaction publishes its manifest.
      val owner = new OpenIvmRocksDB(store, OpenIvmRocksDBConf.default.copy(maxWriteBatchBytes = 1L), Seq("meta"))
      try {
        put(owner, "meta", Key, "committed")
        owner.withBatch { batch =>
          OpenIvmRocksDBBatchOps.put(owner, batch, "default", RocksDBCodec.utf8("bulk"), RocksDBCodec.utf8("state"))
          readName(store) shouldBe OpenIvmRocksDB.CommittedRead.Read(Some("committed"))
          OpenIvmRocksDBBatchOps.put(owner, batch, "meta", Key, RocksDBCodec.utf8("unpublished"))
          readName(store) shouldBe an[OpenIvmRocksDB.CommittedRead.InFlight]
        }
        readName(store) shouldBe OpenIvmRocksDB.CommittedRead.Read(Some("unpublished"))
      } finally owner.close()
    }
  }

  // RocksJava lists no column family, instead of failing, while the MANIFEST that CURRENT names is being replaced.
  describe("A committed read of a store whose owner replaces its MANIFEST") {
    it("fails with a RocksDBException, which a later read outlasts, never an IllegalArgumentException") {
      val store = viewStore(newDir("manifest"), "db.replaced")
      val owner = new OpenIvmRocksDB(store, OpenIvmRocksDBConf.default, Seq("meta"))
      try put(owner, "meta", Key, "kept")
      finally owner.close()
      val restore = removeManifest(store)
      intercept[RocksDBException](readName(store))
      restore()
      readName(store) shouldBe OpenIvmRocksDB.CommittedRead.Read(Some("kept"))
    }
  }

  describe("A read-write open of a view store that is already held") {
    it("fails with a typed, retryable error that names the view and leaves the holder working") {
      val store = viewStore(newDir("held"), "db.held_view")
      val owner = new OpenIvmRocksDB(store, OpenIvmRocksDBConf.default, Seq("meta"))
      try {
        put(owner, "meta", Key, "kept")
        val error = intercept[OpenIvmStateLockedException] {
          new OpenIvmRocksDB(store, OpenIvmRocksDBConf.default, Seq("meta"), lockWait = 50L).load()
        }
        error.condition shouldBe OpenIvmStateLockedException.Locked
        error.view shouldBe Some("db.held_view")
        error.retryable shouldBe true
        error.getMessage should include("materialized view db.held_view")
        put(owner, "meta", Key, "still writable")
        owner.get("meta", Key).map(RocksDBCodec.fromUtf8) shouldBe Some("still writable")
      } finally owner.close()
    }
  }

  private def registrySpark(prefix: String): SparkSession = {
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("state-isolation")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "localhost")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.sql.warehouse.dir", newDir(prefix).getAbsolutePath)
      .getOrCreate()
    sparks += spark
    spark
  }

  /** A closed view store holding one committed value, with the SST file that holds it. */
  private def closedStoreWithSst(spark: SparkSession, view: String): (String, File) = {
    val store = OpenIvmStatePaths.perMvDbPath(spark, view)
    put(OpenIvmRocksDBRegistry.getOrOpen(spark, store, Seq("meta")), "meta", Key, "kept")
    OpenIvmRocksDBRegistry.close(store)
    val ssts = Option(new File(store).listFiles()).toSeq.flatten.filter(_.getName.endsWith(".sst"))
    ssts should not be empty
    store -> ssts.minBy(_.getName)
  }

  private def readKept(spark: SparkSession, store: String): Option[Option[String]] =
    OpenIvmRocksDBRegistry.read(spark, store, Set("meta"), None, Some(30000L)) { reader =>
      reader.get("meta", Key).map(RocksDBCodec.fromUtf8)
    }

  describe("A registry read") {
    it("keeps no handle open and reuses its result until the store commits") {
      val warehouse = newDir("registry")
      val spark = SparkSession
        .builder()
        .master("local[1]")
        .appName("state-isolation")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "localhost")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.warehouse.dir", warehouse.getAbsolutePath)
        .getOrCreate()
      sparks += spark
      val store = OpenIvmStatePaths.perMvDbPath(spark, "db.read_only")
      put(OpenIvmRocksDBRegistry.getOrOpen(spark, store, Seq("meta")), "meta", Key, "first")
      OpenIvmRocksDBRegistry.close(store)

      var decoded = 0
      def read(): Option[Option[String]] =
        OpenIvmRocksDBRegistry.read(spark, store, Set("meta"), Some("isolation-test")) { reader =>
          decoded += 1
          reader.get("meta", Key).map(RocksDBCodec.fromUtf8)
        }

      read() shouldBe Some(Some("first"))
      read() shouldBe Some(Some("first"))
      decoded shouldBe 1
      OpenIvmRocksDBRegistry.handleSnapshotForTesting.liveHandleCount shouldBe 0

      OpenIvmRocksDBRegistry.withTransient(spark, store, Seq("meta"))(put(_, "meta", Key, "second"))
      OpenIvmRocksDBRegistry.handleSnapshotForTesting.liveHandleCount shouldBe 0
      read() shouldBe Some(Some("second"))
      decoded shouldBe 2
    }

    it("reads a store whose MANIFEST is being replaced once it is back, and fails typed if its patience ends first") {
      val spark = SparkSession
        .builder()
        .master("local[1]")
        .appName("state-isolation")
        .config("spark.ui.enabled", "false")
        .config("spark.driver.host", "localhost")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.warehouse.dir", newDir("registry-manifest").getAbsolutePath)
        .getOrCreate()
      sparks += spark
      val store = OpenIvmStatePaths.perMvDbPath(spark, "db.replaced")
      put(OpenIvmRocksDBRegistry.getOrOpen(spark, store, Seq("meta")), "meta", Key, "kept")
      OpenIvmRocksDBRegistry.close(store)
      def read(patienceMs: Long): Option[Option[String]] =
        OpenIvmRocksDBRegistry.read(spark, store, Set("meta"), None, Some(patienceMs)) { reader =>
          reader.get("meta", Key).map(RocksDBCodec.fromUtf8)
        }

      val restore = removeManifest(store)
      val busy    = intercept[OpenIvmStateLockedException](read(200L))
      busy.condition shouldBe OpenIvmStateLockedException.Busy
      busy.getCause shouldBe a[RocksDBException]
      val owner = new Thread(() => {
        Thread.sleep(300L)
        restore()
      })
      owner.start()
      try read(30000L) shouldBe Some(Some("kept"))
      finally owner.join()
    }

    it("opens each closed store once however many threads read it cold, and again only after a failed read") {
      val spark  = registrySpark("registry-cold-readers")
      val stores = (1 to 4).map(i => OpenIvmStatePaths.perMvDbPath(spark, s"db.cold$i"))
      stores.foreach { store =>
        put(OpenIvmRocksDBRegistry.getOrOpen(spark, store, Seq("meta")), "meta", Key, store)
        OpenIvmRocksDBRegistry.close(store)
      }
      val opens   = new ConcurrentLinkedQueue[String]()
      val start   = new CyclicBarrier(8)
      val threads = Executors.newFixedThreadPool(8)
      OpenIvmRocksDB.beforeSnapshotOpenHookForTesting = store => {
        opens.add(store)
        Thread.sleep(50L)
        if (opens.size == 1) throw new RocksDBException("first read failed")
      }
      try {
        val reads = (1 to 8).map { _ =>
          val read: Callable[Seq[String]] = () => {
            start.await(30, TimeUnit.SECONDS)
            stores.map { store =>
              OpenIvmRocksDBRegistry
                .read(spark, store, Set("meta"), Some("cold"))(r => RocksDBCodec.fromUtf8(r.get("meta", Key).get))
                .get
            }
          }
          threads.submit(read)
        }
        reads.foreach(_.get(60, TimeUnit.SECONDS) shouldBe stores)
        opens.size shouldBe stores.size + 1
      } finally {
        OpenIvmRocksDB.beforeSnapshotOpenHookForTesting = (_ => ())
        threads.shutdownNow()
      }
    }

    it("reads again when an SST its MANIFEST names disappears before the snapshot opens") {
      val spark        = registrySpark("registry-sst-race")
      val (store, sst) = closedStoreWithSst(spark, "db.compacted")
      val aside        = sst.toPath.resolveSibling(s"${sst.getName}.aside")
      var opens        = 0
      // The owner deletes the file after the snapshot lists the MANIFEST; the next MANIFEST no longer misses it.
      OpenIvmRocksDB.beforeSnapshotOpenHookForTesting = _ => {
        opens += 1
        if (opens == 1) Files.move(sst.toPath, aside) else if (Files.exists(aside)) Files.move(aside, sst.toPath)
      }
      try readKept(spark, store) shouldBe Some(Some("kept"))
      finally OpenIvmRocksDB.beforeSnapshotOpenHookForTesting = (_ => ())
      opens shouldBe 2
    }

    it("reports corrupt state when an SST stays missing from an unchanged MANIFEST") {
      val spark        = registrySpark("registry-sst-lost")
      val (store, sst) = closedStoreWithSst(spark, "db.lost")
      Files.move(sst.toPath, sst.toPath.resolveSibling(s"${sst.getName}.aside"))
      var opens = 0
      OpenIvmRocksDB.beforeSnapshotOpenHookForTesting = (_ => opens += 1)
      val error =
        try intercept[OpenIvmStateCorruptException](readKept(spark, store))
        finally OpenIvmRocksDB.beforeSnapshotOpenHookForTesting = (_ => ())
      error.getCause shouldBe a[RocksDBException]
      error.getMessage should include(sst.getName.stripSuffix(".sst"))
      opens shouldBe 2
    }
  }
}
