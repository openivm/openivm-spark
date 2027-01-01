package org.openivm.spark.common

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.types._
import org.openivm.spark.common.rocksdb.{
  OpenIvmMetadataSnapshot,
  OpenIvmRocksDBConf,
  OpenIvmRocksDBRegistry,
  OpenIvmStateLockedException,
  RocksDBCodec
}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.nio.file.{Files, Paths}
import java.sql.Timestamp
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import java.util.concurrent.{CountDownLatch, CyclicBarrier, Executors, TimeUnit}
import java.util.UUID
import java.util.Base64
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, ExecutionContextExecutorService, Future}
import scala.jdk.CollectionConverters._

object DependencyPublisher {
  def main(args: Array[String]): Unit = {
    val Array(root, source) = args
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("dependency-publisher")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.warehouse.dir", root)
      .getOrCreate()
    try {
      OpenIvmRocksDBRegistry.withSerializedOperation(
        spark,
        OpenIvmStatePaths.sourceDependencyDbPath(spark, source),
        OpenIvmStatePaths.SourceDependencyColumnFamilies,
        30000L
      ) { _ =>
        MvCatalog.protectLoad(spark, TableIdentifier("other_driver"), Seq(source), "first")
        Files.createFile(Paths.get(root, "published"))
        require(System.in.read() == 1)
      }
      Files.createFile(Paths.get(root, "released"))
      require(System.in.read() == 2)
    } finally spark.stop()
  }
}

class MvCatalogSpec extends AnyFunSpec with BeforeAndAfterAll with BeforeAndAfterEach with Matchers {

  private var spark: SparkSession = _

  private val warehouseDir: String = {
    val d = new File(s"target/test-warehouse-mv-${UUID.randomUUID().toString.take(8)}")
    d.mkdirs()
    d.getAbsolutePath
  }

  override def beforeAll(): Unit = {
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()
    spark = SparkSession
      .builder()
      .master("local[1]")
      .appName("openivm-spark-MvCatalogSpec")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.warehouse.dir", warehouseDir)
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    MvCatalog.ensureTables(spark)
  }

  override def beforeEach(): Unit = {
    super.beforeEach()
    MvCatalog.list(spark).foreach(meta => MvCatalog.remove(spark, meta.name))
  }

  override def afterAll(): Unit = {
    try {
      if (spark != null) spark.stop()
    } finally {
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
      deleteDir(new File(warehouseDir))
    }
  }

  private def deleteDir(f: File): Unit = {
    if (f.isDirectory) Option(f.listFiles()).foreach(_.foreach(deleteDir))
    f.delete()
    ()
  }

  private def withNewSession[A](f: SparkSession => A): A = {
    val session = spark.newSession()
    SparkSession.setActiveSession(session)
    try f(session)
    finally SparkSession.clearActiveSession()
  }

  private def sampleMeta(suffix: String, sources: Seq[String] = Seq("orders")): MvMetadata =
    MvMetadata(
      name = CatalystSqlParser.parseTableIdentifier(s"db.mv_$suffix"),
      querySql = s"SELECT count(*) FROM ${sources.headOption.getOrElse("orders")} WHERE id = '$suffix'",
      refreshType = 0,
      refreshTypeName = "SIMPLE_PROJECTION",
      lastVersion = 0L,
      sourceTables = sources,
      sourceSchemaFingerprint =
        MvCatalog.schemaFingerprint(sources.map(_ -> StructType(Seq(StructField("id", StringType)))).toMap),
      location = s"$warehouseDir/mv_$suffix",
      createdAt = new Timestamp(1700000000000L),
      properties = Map("owner" -> "alice", "tier" -> "gold")
    )

  private def withTestExecutionContext[A](threadCount: Int)(body: ExecutionContextExecutorService => A): A = {
    val executor = ExecutionContext.fromExecutorService(Executors.newFixedThreadPool(threadCount))
    try body(executor)
    finally {
      executor.shutdown()
      try {
        if (!executor.awaitTermination(5, TimeUnit.SECONDS)) {
          executor.shutdownNow()
          executor.awaitTermination(5, TimeUnit.SECONDS) shouldBe true
        }
      } catch {
        case interrupted: InterruptedException =>
          executor.shutdownNow()
          Thread.currentThread().interrupt()
          throw interrupted
      }
    }
  }

  it("publishes every dependency across 48 concurrent CREATEs without retaining the source lock") {
    val source = "shared_orders"
    val views  = (1 to 48).map(i => sampleMeta(s"shared_$i", Seq(source)))
    val start  = new CyclicBarrier(views.size)
    withTestExecutionContext(views.size) { pool =>
      implicit val ec: ExecutionContext = pool
      val writes = views.map { meta =>
        Future {
          start.await(30, TimeUnit.SECONDS)
          MvCatalog.prepareCreateAsync(spark, meta.name, meta.sourceTables).await()
          MvCatalog.upsert(spark, meta)
        }
      }
      Await.result(Future.sequence(writes), 120.seconds)
    }
    OpenIvmRocksDBRegistry.holds(spark, OpenIvmStatePaths.sourceDependencyDbPath(spark, source)) shouldBe false
    MvCatalog.viewsForSource(spark, source).map(_.name).toSet shouldBe views.map(_.name).toSet
  }

  it("waits for another driver's dependency publication, not for its Spark application to stop") {
    val source = "two_driver_orders"
    val local  = sampleMeta("local_driver", Seq(source))
    val log    = new File(warehouseDir, "publisher.log")
    val jvm = java.lang.management.ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .filter(arg => arg.startsWith("--add-opens=") || arg.startsWith("--add-exports="))
    val args = Seq(
      "-cp",
      System.getProperty("java.class.path"),
      "org.openivm.spark.common.DependencyPublisher",
      warehouseDir,
      source
    )
    val child = new ProcessBuilder(
      (Seq(new File(System.getProperty("java.home"), "bin/java").getAbsolutePath) ++ jvm ++ args): _*
    )
      .redirectErrorStream(true)
      .redirectOutput(log)
      .start()
    def awaitMarker(name: String): Unit = {
      val deadline = 60.seconds.fromNow
      val marker   = Paths.get(warehouseDir, name)
      while (!Files.exists(marker) && child.isAlive && deadline.hasTimeLeft()) Thread.sleep(25)
      if (!Files.exists(marker)) fail(RocksDBCodec.fromUtf8(Files.readAllBytes(log.toPath)).takeRight(2048))
    }
    def signal(n: Int): Unit = {
      child.getOutputStream.write(n)
      child.getOutputStream.flush()
    }
    try {
      awaitMarker("published")
      val short = spark.newSession()
      short.conf.set(OpenIvmRocksDBConf.LockTimeoutKey, "100ms")
      val started = System.nanoTime()
      val failure = intercept[OpenIvmStateLockedException] {
        MvCatalog.prepareCreateAsync(short, local.name, local.sourceTables).await()
      }
      (System.nanoTime() - started) should be >= 100.millis.toNanos
      failure.condition shouldBe OpenIvmStateLockedException.Locked
      failure.getMessage should include(OpenIvmRocksDBConf.LockTimeoutKey)
      failure.retryable shouldBe true
      RocksDbMvCatalogBackend.indexedDependents(spark, source) shouldBe Seq("other_driver")
      val preparation = MvCatalog.prepareCreateAsync(spark, local.name, local.sourceTables)
      withTestExecutionContext(1) { pool =>
        val result = Future(preparation.await())(pool)
        // Outlast the ordinary two-second native-open grace period.
        intercept[java.util.concurrent.TimeoutException](Await.ready(result, 3.seconds))
        signal(1)
        awaitMarker("released")
        Await.result(result, 30.seconds)
      }
      child.isAlive shouldBe true
      MvCatalog.protectsLoad(spark, TableIdentifier("other_driver"), Seq(source), "first") shouldBe true
      RocksDbMvCatalogBackend.indexedDependents(spark, source).toSet shouldBe Set("other_driver", "db.mv_local_driver")
      signal(2)
      child.waitFor(30, TimeUnit.SECONDS) shouldBe true
      child.exitValue() shouldBe 0
    } finally
      if (child.isAlive) {
        child.destroyForcibly()
        child.waitFor(30, TimeUnit.SECONDS) shouldBe true
      }
  }

  it("serializes same-app CREATEs sharing a dependency index and bounds lock waits") {
    withTestExecutionContext(4) { executorContext =>
      implicit val executionContext: ExecutionContext = executorContext

      Seq("create-create", "create-refresh", "refresh-refresh").foreach { shape =>
        val key      = shape.replace('-', '_')
        val source   = s"concurrent_$key"
        val existing = sampleMeta(s"${key}_existing", Seq(source))
        MvCatalog.upsert(spark, existing)
        val path    = OpenIvmStatePaths.sourceDependencyDbPath(spark, source)
        val entered = new CountDownLatch(1)
        val release = new CountDownLatch(1)
        val holder = Future {
          OpenIvmRocksDBRegistry.withSerializedOperation(
            spark,
            path,
            OpenIvmStatePaths.SourceDependencyColumnFamilies,
            1000L
          ) { _ =>
            entered.countDown()
            if (!release.await(10, TimeUnit.SECONDS)) throw new AssertionError("dependency-index holder timed out")
          }
        }

        try {
          entered.await(5, TimeUnit.SECONDS) shouldBe true

          val timeout = Future {
            OpenIvmRocksDBRegistry.withSerializedOperation(
              spark,
              path,
              OpenIvmStatePaths.SourceDependencyColumnFamilies,
              25L
            )(_ => ())
          }
          val timeoutError = intercept[OpenIvmStateLockedException](Await.result(timeout, 5.seconds))
          timeoutError.condition shouldBe OpenIvmStateLockedException.Busy
          timeoutError.retryable shouldBe true

          val first   = sampleMeta(s"${key}_first", Seq(source))
          val second  = sampleMeta(s"${key}_second", Seq(source))
          val start   = new CyclicBarrier(3)
          val started = new CountDownLatch(2)
          def create(meta: MvMetadata): Future[Unit] = Future {
            start.await(5, TimeUnit.SECONDS)
            started.countDown()
            MvCatalog.prepareCreateAsync(spark, meta.name, meta.sourceTables).await()
            MvCatalog.upsert(spark, meta)
          }
          def refresh(): Future[Unit] = Future {
            start.await(5, TimeUnit.SECONDS)
            started.countDown()
            MvCatalog.viewsForSource(spark, source).map(_.name) should contain(existing.name)
          }
          val operations = shape match {
            case "create-create"  => Seq(create(first), create(second))
            case "create-refresh" => Seq(create(first), refresh())
            case _                => Seq(refresh(), refresh())
          }
          start.await(5, TimeUnit.SECONDS)
          started.await(5, TimeUnit.SECONDS) shouldBe true
          release.countDown()
          Await.result(Future.sequence(operations), 30.seconds)

          val expected = shape match {
            case "create-create"  => Set(existing.name, first.name, second.name)
            case "create-refresh" => Set(existing.name, first.name)
            case _                => Set(existing.name)
          }
          MvCatalog.viewsForSource(spark, source).map(_.name).toSet shouldBe expected
        } finally {
          release.countDown()
          Await.result(holder, 10.seconds)
        }
      }
    }
  }

  it("bounds a CREATE dependency-index timeout without publishing partial edges and permits retry") {
    val source   = "catalog_timeout_source"
    val existing = sampleMeta("catalog_timeout_existing", Seq(source))
    val pending  = sampleMeta("catalog_timeout_pending", Seq(source))
    MvCatalog.upsert(spark, existing)

    val testSpark = spark.newSession()
    testSpark.conf.set(OpenIvmRocksDBConf.LockTimeoutKey, "25ms")
    val path = OpenIvmStatePaths.sourceDependencyDbPath(testSpark, source)

    withTestExecutionContext(3) { executorContext =>
      implicit val executionContext: ExecutionContext = executorContext
      val entered                                     = new CountDownLatch(1)
      val release                                     = new CountDownLatch(1)
      val holder = Future {
        OpenIvmRocksDBRegistry.withSerializedOperation(
          testSpark,
          path,
          OpenIvmStatePaths.SourceDependencyColumnFamilies,
          1000L
        ) { _ =>
          entered.countDown()
          if (!release.await(10, TimeUnit.SECONDS)) throw new AssertionError("dependency-index holder timed out")
        }
      }

      try {
        entered.await(5, TimeUnit.SECONDS) shouldBe true
        val create = Future {
          MvCatalog.prepareCreateAsync(testSpark, pending.name, pending.sourceTables).await()
          ()
        }
        val timeoutError = intercept[OpenIvmStateLockedException](Await.result(create, 5.seconds))
        timeoutError.condition shouldBe OpenIvmStateLockedException.Busy
        timeoutError.retryable shouldBe true
        RocksDbMvCatalogBackend.indexedDependents(testSpark, source).toSet shouldBe Set(
          RocksDbMvCatalogBackend.serializeName(existing.name)
        )

        release.countDown()
        Await.result(holder, 10.seconds)
        MvCatalog.prepareCreateAsync(testSpark, pending.name, pending.sourceTables).await()
        MvCatalog.upsert(testSpark, pending)
        RocksDbMvCatalogBackend.indexedDependents(testSpark, source).toSet shouldBe Set(
          RocksDbMvCatalogBackend.serializeName(existing.name),
          RocksDbMvCatalogBackend.serializeName(pending.name)
        )

        val nested = sampleMeta("catalog_timeout_nested", Seq(source))
        val proof  = "nested-mutation-proof"
        OpenIvmRocksDBRegistry.withSerializedOperation(
          testSpark,
          path,
          OpenIvmStatePaths.SourceDependencyColumnFamilies,
          1000L
        ) { _ => MvCatalog.protectLoad(testSpark, nested.name, Seq(source), proof) }
        MvCatalog.protectsLoad(testSpark, nested.name, Seq(source), proof) shouldBe true
      } finally {
        release.countDown()
        Await.result(holder, 10.seconds)
      }
    }
  }

  it("atomically advances the MV version and retains monotonic CDF watermarks") {
    val entry = sampleMeta("atomic_cdf", Seq("atomic_source"))
    MvCatalog.upsert(spark, entry)
    MvCatalog.advanceWithCdfWatermarks(spark, entry.name, 5L, Map("atomic_source" -> 9L))
    MvCatalog.advanceWithCdfWatermarks(spark, entry.name, 4L, Map("atomic_source" -> 20L))
    MvCatalog.advanceWithCdfWatermarks(spark, entry.name, 6L, Map("atomic_source" -> 7L))

    val updated = MvCatalog.lookup(spark, entry.name).get
    updated.lastVersion shouldBe 6L
    updated.properties("owner") shouldBe "alice"
    updated.changeWatermarks("atomic_source") shouldBe ChangeWatermark.DeltaVersion(9L)
  }

  it("prepares metadata shards without publishing a view or dependency") {
    val meta = sampleMeta("prepared", Seq("prepared_orders"))
    MvCatalog.prepareCreate(spark, meta.name)
    MvCatalog.lookup(spark, meta.name) shouldBe None
    MvCatalog.list(spark) shouldBe empty
    MvCatalog.viewsForSource(spark, "prepared_orders") shouldBe empty

    MvCatalog.upsert(spark, meta)
    MvCatalog.prepareCreate(spark, meta.name)
    MvCatalog.lookup(spark, meta.name) shouldBe Some(meta)
    MvCatalog.viewsForSource(spark, "prepared_orders").map(_.name) should contain(meta.name)
  }

  it("keeps legacy reverse-dependency discovery available during preparation") {
    val source = "prepared_legacy_orders"
    val legacy = sampleMeta("prepared_legacy", Seq(source))
    MvCatalog.upsert(spark, legacy)
    val path = OpenIvmStatePaths.sourceDependencyDbPath(spark, source)
    OpenIvmRocksDBRegistry.closeAndDelete(path)(p => deleteDir(new File(p)))
    val pending = sampleMeta("prepared_pending", Seq(source))
    MvCatalog.prepareCreate(spark, pending.name)
    Files.exists(Paths.get(path).resolve("CURRENT")) shouldBe false
    MvCatalog.viewsForSource(spark, source).map(_.name) shouldBe Seq(legacy.name)
    MvCatalog.lookup(spark, pending.name) shouldBe None
  }

  it("prepares shards and dependency entries in the background without publishing the view") {
    val meta     = sampleMeta("async_prepared", Seq("async_orders", "async_items"))
    val prepared = MvCatalog.prepareCreateAsync(spark, meta.name, meta.sourceTables)
    prepared.await() should be >= 0L
    meta.sourceTables.foreach { source =>
      Files.exists(Paths.get(OpenIvmStatePaths.sourceDependencyDbPath(spark, source)).resolve("CURRENT")) shouldBe true
      MvCatalog.viewsForSource(spark, source) shouldBe empty
    }
    MvCatalog.lookup(spark, meta.name) shouldBe None
    MvCatalog.list(spark) shouldBe empty

    val serializedName = meta.name.database.fold(meta.name.identifier)(db => s"$db.${meta.name.identifier}")
    val sourceDbs = meta.sourceTables.map(source =>
      OpenIvmRocksDBRegistry.getOrOpen(
        spark,
        OpenIvmStatePaths.sourceDependencyDbPath(spark, source),
        OpenIvmStatePaths.SourceDependencyColumnFamilies
      )
    )
    val perMvDb = OpenIvmRocksDBRegistry.getOrOpen(
      spark,
      OpenIvmStatePaths.perMvDbPath(spark, serializedName),
      OpenIvmStatePaths.PerMvColumnFamilies
    )
    val syncs = new AtomicInteger(0)
    try {
      (perMvDb +: sourceDbs).foreach(_.setBeforeSyncWalHookForTesting(() => syncs.incrementAndGet()))
      MvCatalog.upsert(spark, meta)
      // The dependency entries are already durable; publication commits only the view shard.
      syncs.get() shouldBe 1
    } finally (perMvDb +: sourceDbs).foreach(_.setBeforeSyncWalHookForTesting(() => ()))
    MvCatalog.lookup(spark, meta.name) shouldBe Some(meta)
    meta.sourceTables.foreach(source => MvCatalog.viewsForSource(spark, source).map(_.name) shouldBe Seq(meta.name))
  }

  it("adopts legacy dependents when background preparation creates a source shard") {
    val source = "async_legacy_orders"
    val legacy = sampleMeta("async_legacy", Seq(source))
    MvCatalog.upsert(spark, legacy)
    val path = OpenIvmStatePaths.sourceDependencyDbPath(spark, source)
    OpenIvmRocksDBRegistry.closeAndDelete(path)(p => deleteDir(new File(p)))
    val pending = sampleMeta("async_pending", Seq(source))
    MvCatalog.prepareCreateAsync(spark, pending.name, pending.sourceTables).await()
    Files.exists(Paths.get(path).resolve("CURRENT")) shouldBe true
    MvCatalog.viewsForSource(spark, source).map(_.name) shouldBe Seq(legacy.name)
    MvCatalog.lookup(spark, pending.name) shouldBe None

    MvCatalog.upsert(spark, pending)
    MvCatalog.viewsForSource(spark, source).map(_.name).sortBy(_.identifier) shouldBe Seq(legacy.name, pending.name)
  }

  it("commits a CDF advance and its consumed watermarks together when they share the view shard") {
    val entry          = sampleMeta("cdf_finalize", Seq("cdf_finalize_source"))
    val serializedName = entry.name.database.fold(entry.name.identifier)(db => s"$db.${entry.name.identifier}")
    MvCatalog.upsert(spark, entry)
    val perMvDb = OpenIvmRocksDBRegistry.getOrOpen(
      spark,
      OpenIvmStatePaths.perMvDbPath(spark, serializedName),
      OpenIvmStatePaths.PerMvColumnFamilies
    )
    val syncs = new AtomicInteger(0)
    try {
      perMvDb.setBeforeSyncWalHookForTesting(() => syncs.incrementAndGet())
      MvCatalog.advanceStoredWithCdfWatermarksAndConsumed(
        spark,
        entry.name,
        serializedName,
        7L,
        Map("cdf_finalize_source" -> 12L),
        Map("cdf_finalize_source" -> 12L)
      ) shouldBe true
      syncs.get() shouldBe 1
      // A version that does not advance still records consumption, as the separate writes did.
      MvCatalog.advanceStoredWithCdfWatermarksAndConsumed(
        spark,
        entry.name,
        serializedName,
        7L,
        Map("cdf_finalize_source" -> 30L),
        Map("cdf_finalize_source" -> 15L)
      ) shouldBe true
    } finally perMvDb.setBeforeSyncWalHookForTesting(() => ())
    val updated = MvCatalog.lookup(spark, entry.name).get
    updated.lastVersion shouldBe 7L
    updated.changeWatermarks("cdf_finalize_source") shouldBe ChangeWatermark.DeltaVersion(12L)
    CdfWatermarkCatalog.get(spark, serializedName, "cdf_finalize_source") shouldBe Some(15L)

    MvCatalog.advanceStoredWithCdfWatermarksAndConsumed(
      spark,
      entry.name,
      "db.other_view",
      8L,
      Map("cdf_finalize_source" -> 20L),
      Map("cdf_finalize_source" -> 20L)
    ) shouldBe false
    MvCatalog.lookup(spark, entry.name).get.lastVersion shouldBe 7L
    CdfWatermarkCatalog.get(spark, serializedName, "cdf_finalize_source") shouldBe Some(15L)
  }

  // ---------------------------------------------------------------------------
  // Test 1: ensureTables is idempotent
  // ---------------------------------------------------------------------------
  describe("reverse-index writes") {
    def dropShard(source: String): Unit = {
      val path = OpenIvmStatePaths.sourceDependencyDbPath(spark, source)
      OpenIvmRocksDBRegistry.closeAndDelete(path)(p => deleteDir(new File(p)))
    }

    def serialized(meta: MvMetadata): String = s"${meta.name.database.get}.${meta.name.table}"

    // Another command holds a load of `name` and publishes its edge while `pausedWrite` is paused.
    def assertEdgeSurvives(name: TableIdentifier, source: String)(
        publish: String => Unit
    )(pausedWrite: => Unit): Unit = {
      val loadId = UUID.randomUUID().toString
      val edge =
        InterceptLoadEdge.encode(UUID.randomUUID().toString, loadId, s"$warehouseDir/load_$loadId", Seq(source), false)
      val lease = CreateLoadLease.acquire(spark, loadId)
      try {
        val fired = new AtomicBoolean(false)
        ReverseIndexWriteInjection
          .withBeforeWrite(() => if (fired.compareAndSet(false, true)) publish(edge))(pausedWrite)
        fired.get shouldBe true
        MvCatalog.protectsLoad(spark, name, Seq(source), edge) shouldBe true
        RocksDbMvCatalogBackend.currentReaders(spark, source) shouldBe None
      } finally lease.release()
    }

    it("keeps a load edge written while a dependency lookup backfills a legacy source") {
      val source   = "backfill_lookup_orders"
      val reader   = sampleMeta("backfill_lookup_reader", Seq(source))
      val promoted = sampleMeta("backfill_lookup_promoted", Seq(source))
      Seq(reader, promoted).foreach(MvCatalog.upsert(spark, _))
      dropShard(source)
      assertEdgeSurvives(promoted.name, source)(MvCatalog.protectLoad(spark, promoted.name, Seq(source), _)) {
        MvCatalog.viewsForSource(spark, source).map(_.name) should contain theSameElementsAs Seq(
          reader.name,
          promoted.name
        )
      }
    }

    it("keeps a load edge written while a preparation backfills a legacy source") {
      val source  = "backfill_prepare_orders"
      val legacy  = sampleMeta("backfill_prepare_legacy", Seq(source))
      val pending = sampleMeta("backfill_prepare_pending", Seq(source))
      MvCatalog.upsert(spark, legacy)
      dropShard(source)
      assertEdgeSurvives(legacy.name, source)(MvCatalog.protectLoad(spark, legacy.name, Seq(source), _)) {
        MvCatalog.prepareCreateAsync(spark, pending.name, pending.sourceTables, "pending").await()
      }
      MvCatalog.protectsLoad(spark, pending.name, Seq(source), "pending") shouldBe true
    }

    it("keeps a newer load edge of the same name while a rollback removes its own edge") {
      val source     = "rollback_orders"
      val failed     = sampleMeta("rollback_failed", Seq(source))
      val rolledBack = sampleMeta("rollback_plain", Seq(source))
      MvCatalog.prepareCreateAsync(spark, failed.name, failed.sourceTables, "failed").await()
      assertEdgeSurvives(failed.name, source)(
        MvCatalog.prepareCreateAsync(spark, failed.name, failed.sourceTables, _).await()
      )(MvCatalog.discardPreparation(spark, failed.name, failed.sourceTables, "failed"))
      MvCatalog.prepareCreateAsync(spark, rolledBack.name, rolledBack.sourceTables, "plain").await()
      MvCatalog.discardPreparation(spark, rolledBack.name, rolledBack.sourceTables, "plain")
      RocksDbMvCatalogBackend.indexedDependents(spark, source) should not contain serialized(rolledBack)
    }

    it("keeps a newer load edge of the same name while a DROP removes its own entries") {
      val source  = "drop_orders"
      val dropped = sampleMeta("drop_registered", Seq(source))
      val plain   = sampleMeta("drop_plain", Seq(source))
      Seq(dropped, plain).foreach(MvCatalog.upsert(spark, _))
      assertEdgeSurvives(dropped.name, source)(
        MvCatalog.prepareCreateAsync(spark, dropped.name, dropped.sourceTables, _).await()
      )(MvCatalog.remove(spark, dropped.name))
      MvCatalog.lookup(spark, dropped.name) shouldBe None
      MvCatalog.remove(spark, plain.name)
      RocksDbMvCatalogBackend.indexedDependents(spark, source) should not contain serialized(plain)
    }
  }

  describe("MvCatalog.ensureTables") {
    it("is idempotent — calling twice does not throw") {
      // ensureTables already called in beforeAll; calling again must not throw
      MvCatalog.ensureTables(spark)
    }
  }

  // ---------------------------------------------------------------------------
  // Test 2: upsert insert + lookup round-trip
  // ---------------------------------------------------------------------------
  describe("MvCatalog.upsert + lookup") {
    it("uses bounded Fabric shard paths throughout metadata, backlinks, CDF, staging and reopen/drop") {
      val root =
        "delta.abfss://11111111-1111-1111-1111-111111111111@test-onelake.dfs.fabric.microsoft.com/" +
          "22222222-2222-2222-2222-222222222222/Tables/synthetic_schema_012345678901/"
      val source      = root + "synthetic_" + ("r" * 50) + "__ivm_data"
      val otherSource = source.replace("22222222", "33333333")
      val short       = sampleMeta("bounded_fabric", Seq(source, otherSource))
      // This first upsert exercises the observed source-dependency opening
      // failure before testing an independently oversized MV name.
      MvCatalog.upsert(spark, short)
      val long = sampleMeta("bounded_" + ("m" * 190), Seq(source)).copy(
        properties = Map(MvMetadata.BackingDataTableKey -> "true"),
        location = root.stripPrefix("delta.") + "synthetic_" + ("v" * 50) + "__ivm_data"
      )
      MvCatalog.upsert(spark, long)
      val longName  = s"${long.name.database.get}.${long.name.table}"
      val shortName = s"${short.name.database.get}.${short.name.table}"

      val dependencyPath      = OpenIvmStatePaths.sourceDependencyDbPath(spark, source)
      val otherDependencyPath = OpenIvmStatePaths.sourceDependencyDbPath(spark, otherSource)
      val mvPath              = OpenIvmStatePaths.perMvDbPath(spark, longName)
      val stagingPath         = OpenIvmStatePaths.baseTableDbPath(spark, source)
      dependencyPath should not be otherDependencyPath
      Seq(dependencyPath, otherDependencyPath, mvPath, stagingPath).foreach { path =>
        val segment = Paths.get(path).getParent.getFileName.toString
        segment should fullyMatch regex "sha256\\.[0-9a-f]{64}"
        segment.length shouldBe 71
      }
      MvCatalog.lookup(spark, long.name) shouldBe Some(long)
      MvCatalog.lookup(spark, short.name) shouldBe Some(short)
      MvCatalog.list(spark).map(_.name).toSet shouldBe Set(short.name, long.name)
      MvCatalog.viewsForSource(spark, source).map(_.name).toSet shouldBe Set(short.name, long.name)
      MvCatalog.viewsForSource(spark, otherSource).map(_.name).toSet shouldBe Set(short.name)
      MvCatalog.lookup(spark, long.name).get.usesBackingDataTable shouldBe true

      CdfWatermarkCatalog.put(spark, longName, source, 7L)
      CdfWatermarkCatalog.putAll(spark, shortName, Map(source -> 11L, otherSource -> 13L))
      val delta =
        StagingDelta(source, "INSERT", s"$warehouseDir/staged-bounded-fabric", new Timestamp(1700000000000L), Seq.empty)
      StagingCatalog.record(spark, delta)
      StagingCatalog.collectFor(spark, longName, Seq(source)).map(_.stagingPath) shouldBe Seq(delta.stagingPath)
      StagingCatalog.markConsumed(spark, longName, Seq(delta.stagingPath))
      StagingCatalog.collectFor(spark, longName, Seq(source)) shouldBe empty

      OpenIvmRocksDBRegistry.closeAllForSparkContext(spark.sparkContext.applicationId)
      MvCatalog.lookup(spark, long.name) shouldBe Some(long)
      CdfWatermarkCatalog.get(spark, longName, source) shouldBe Some(7L)
      CdfWatermarkCatalog.getAll(spark, shortName, Seq(source, otherSource)) shouldBe Map(
        source      -> 11L,
        otherSource -> 13L
      )
      StagingCatalog.collectFor(spark, longName, Seq(source)) shouldBe empty
      StagingCatalog.collectFor(spark, shortName, Seq(source)).map(_.baseTable) shouldBe Seq(source)
      val snapshot = new com.fasterxml.jackson.databind.ObjectMapper()
        .readTree(OpenIvmMetadataSnapshot.captureIfOpenJson(spark, mvPath))
      snapshot.path("available").asBoolean() shouldBe true
      snapshot.path("column_families").has("consumed") shouldBe true

      val updated = long.copy(sourceTables = Seq(otherSource), properties = long.properties + ("revision" -> "two"))
      MvCatalog.upsert(spark, updated)
      MvCatalog.advance(spark, long.name, 42L)
      MvCatalog.lookup(spark, long.name) shouldBe Some(updated.copy(lastVersion = 42L))
      MvCatalog.viewsForSource(spark, source).map(_.name).toSet shouldBe Set(short.name)
      MvCatalog.viewsForSource(spark, otherSource).map(_.name).toSet shouldBe Set(short.name, long.name)
      CdfWatermarkCatalog.removeForBaseTable(spark, source)
      CdfWatermarkCatalog.get(spark, shortName, source) shouldBe None
      CdfWatermarkCatalog.get(spark, shortName, otherSource) shouldBe Some(13L)
      StagingCatalog.removeForBaseTable(spark, source)
      Files.exists(Paths.get(stagingPath)) shouldBe false

      CdfWatermarkCatalog.removeForView(spark, longName)
      MvCatalog.remove(spark, long.name)
      MvCatalog.lookup(spark, long.name) shouldBe None
      Files.exists(Paths.get(mvPath)) shouldBe false
      MvCatalog.viewsForSource(spark, otherSource).map(_.name).toSet shouldBe Set(short.name)
      MvCatalog.lookup(spark, short.name) shouldBe Some(short)
    }

    it("keeps valid 255-byte legacy shard locations readable without renaming state") {
      val serialized = "v" * 191
      val legacy     = Base64.getUrlEncoder.withoutPadding.encodeToString(RocksDBCodec.utf8(serialized))
      legacy.length shouldBe 255
      val expectedPath = Paths.get(warehouseDir, "_openivm", "mvs", legacy, "rocksdb").toString
      val metadata     = sampleMeta("legacy_bounded").copy(name = TableIdentifier(serialized))
      MvCatalog.upsert(spark, metadata)
      OpenIvmStatePaths.perMvDbPath(spark, serialized) shouldBe expectedPath
      Files.exists(Paths.get(expectedPath, "CURRENT")) shouldBe true
      OpenIvmRocksDBRegistry.closeAllForSparkContext(spark.sparkContext.applicationId)
      MvCatalog.lookup(spark, metadata.name) shouldBe Some(metadata)
      MvCatalog.viewsForSource(spark, "orders").map(_.name) should contain(metadata.name)
      MvCatalog.remove(spark, metadata.name)
      Files.exists(Paths.get(expectedPath)) shouldBe false
    }

    it("preserves every field including properties map and source_tables order") {
      val original = sampleMeta("rt", sources = Seq("orders", "products", "customers"))
      MvCatalog.upsert(spark, original)

      val result = MvCatalog.lookup(spark, original.name)
      result shouldBe defined
      val m = result.get
      m.querySql shouldBe original.querySql
      m.refreshType shouldBe original.refreshType
      m.refreshTypeName shouldBe original.refreshTypeName
      m.lastVersion shouldBe original.lastVersion
      m.sourceTables shouldBe Seq("orders", "products", "customers")
      m.sourceSchemaFingerprint shouldBe original.sourceSchemaFingerprint
      m.location shouldBe original.location
      m.createdAt shouldBe original.createdAt
      m.properties shouldBe Map("owner" -> "alice", "tier" -> "gold")
      Files.exists(Paths.get(OpenIvmStatePaths.indexDbPath(spark), "CURRENT")) shouldBe false
      OpenIvmStatePaths.isExistingDb(OpenIvmStatePaths.sourceDependencyDbPath(spark, "orders")) shouldBe true
    }
  }

  // ---------------------------------------------------------------------------
  // Test 3: upsert on existing name updates fields without duplicating rows
  // ---------------------------------------------------------------------------
  describe("MvCatalog.upsert (update path)") {
    it("updates last_version and other mutable fields without duplicating the row") {
      val original = sampleMeta("upd")
      MvCatalog.upsert(spark, original)

      val updated = original.copy(lastVersion = 42L, refreshTypeName = "AGGREGATE_GROUP")
      MvCatalog.upsert(spark, updated)

      val allRows = MvCatalog.list(spark).filter(_.name == original.name)
      allRows should have size 1
      allRows.head.lastVersion shouldBe 42L
      allRows.head.refreshTypeName shouldBe "AGGREGATE_GROUP"
    }

    it("syncs each touched RocksDB shard once while publishing metadata") {
      val meta           = sampleMeta("wal_sync", sources = Seq("orders", "products", "customers"))
      val serializedName = meta.name.database.fold(meta.name.identifier)(db => s"$db.${meta.name.identifier}")
      val perMvDb = OpenIvmRocksDBRegistry.getOrOpen(
        spark,
        OpenIvmStatePaths.perMvDbPath(spark, serializedName),
        OpenIvmStatePaths.PerMvColumnFamilies
      )
      val sourceDbs = meta.sourceTables.map(source =>
        OpenIvmRocksDBRegistry.getOrOpen(
          spark,
          OpenIvmStatePaths.sourceDependencyDbPath(spark, source),
          OpenIvmStatePaths.SourceDependencyColumnFamilies
        )
      )
      val touchedDbs    = (perMvDb +: sourceDbs).distinct
      val syncCountByDb = touchedDbs.map(_ -> new AtomicInteger(0)).toMap

      try {
        touchedDbs.foreach { db =>
          db.setBeforeSyncWalHookForTesting(() => syncCountByDb(db).incrementAndGet())
        }

        MvCatalog.upsert(spark, meta)

        MvCatalog.lookup(spark, meta.name) shouldBe Some(meta)
        touchedDbs.foreach(db => syncCountByDb(db).get() shouldBe 1)
      } finally {
        touchedDbs.foreach(_.setBeforeSyncWalHookForTesting(() => ()))
      }
    }
  }

  // ---------------------------------------------------------------------------
  // Test 4: viewsForSource filters correctly
  // ---------------------------------------------------------------------------
  describe("MvCatalog.viewsForSource") {
    it("returns only MVs whose source_tables contains the given table") {
      val mvOrders   = sampleMeta("src_o", sources = Seq("orders"))
      val mvProducts = sampleMeta("src_p", sources = Seq("products"))
      val mvBoth     = sampleMeta("src_b", sources = Seq("orders", "products"))
      Seq(mvOrders, mvProducts, mvBoth).foreach(MvCatalog.upsert(spark, _))

      Seq("orders", "products").foreach { source =>
        OpenIvmRocksDBRegistry.close(OpenIvmStatePaths.sourceDependencyDbPath(spark, source))
      }
      def readers(source: String)          = RocksDbMvCatalogBackend.currentReaders(spark, source).get.keySet
      def serializedName(meta: MvMetadata) = RocksDbMvCatalogBackend.serializeName(meta.name)

      val forOrders = MvCatalog.viewsForSource(spark, "orders")
      forOrders.map(_.name).toSet shouldBe Set(mvOrders.name, mvBoth.name)
      readers("orders") shouldBe Set(serializedName(mvOrders), serializedName(mvBoth))

      readers("products") shouldBe Set(serializedName(mvProducts), serializedName(mvBoth))
      val forProducts = MvCatalog.viewsForSource(spark, "products")
      forProducts.map(_.name).toSet shouldBe Set(mvProducts.name, mvBoth.name)
    }
  }

  // ---------------------------------------------------------------------------
  // Test 5: advance bumps last_version for the named MV only
  // ---------------------------------------------------------------------------
  describe("MvCatalog.advance") {
    it("bumps last_version for the named MV only") {
      val mv1 = sampleMeta("adv1")
      val mv2 = sampleMeta("adv2")
      MvCatalog.upsert(spark, mv1)
      MvCatalog.upsert(spark, mv2)

      MvCatalog.advance(spark, mv1.name, newVersion = 99L)

      MvCatalog.lookup(spark, mv1.name).get.lastVersion shouldBe 99L
      MvCatalog.lookup(spark, mv2.name).get.lastVersion shouldBe 0L
    }
  }

  // ---------------------------------------------------------------------------
  // Test 6: remove is idempotent
  // ---------------------------------------------------------------------------
  describe("MvCatalog.remove") {
    it("is idempotent — no error when removing a non-existent MV") {
      val mv = sampleMeta("rem")
      MvCatalog.upsert(spark, mv)

      MvCatalog.remove(spark, mv.name)
      MvCatalog.lookup(spark, mv.name) shouldBe None

      // Second call must not throw
      noException should be thrownBy MvCatalog.remove(spark, mv.name)
    }
  }

  // ---------------------------------------------------------------------------
  // Test 7: schemaFingerprint determinism and sensitivity
  // ---------------------------------------------------------------------------
  describe("MvCatalog.schemaFingerprint") {
    it("is deterministic across calls with the same input") {
      val sources = Map(
        "orders" -> StructType(Seq(StructField("id", IntegerType), StructField("amount", DoubleType)))
      )
      MvCatalog.schemaFingerprint(sources) shouldBe MvCatalog.schemaFingerprint(sources)
    }

    it("changes when a column type changes") {
      val before = Map(
        "orders" -> StructType(Seq(StructField("id", IntegerType), StructField("amount", DoubleType)))
      )
      val after = Map(
        "orders" -> StructType(Seq(StructField("id", LongType), StructField("amount", DoubleType)))
      )
      MvCatalog.schemaFingerprint(before) should not equal MvCatalog.schemaFingerprint(after)
    }
  }

  // ---------------------------------------------------------------------------
  // Test 8: persisted cascade-delta capability override
  // ---------------------------------------------------------------------------
  describe("MvMetadata.emitsCascadeViewDelta") {
    it("falls back to the refresh-type capability when no property is stored") {
      sampleMeta("cascade_default")
        .copy(
          refreshType = RefreshTypeCode.WindowPartition,
          refreshTypeName = "WINDOW_PARTITION",
          properties = Map.empty
        )
        .emitsCascadeViewDelta shouldBe true

      sampleMeta("cascade_full")
        .copy(
          refreshType = RefreshTypeCode.FullRefresh,
          refreshTypeName = "FULL_REFRESH",
          properties = Map.empty
        )
        .emitsCascadeViewDelta shouldBe false

      sampleMeta("cascade_scalar")
        .copy(
          refreshType = RefreshTypeCode.SimpleAggregate,
          refreshTypeName = "SIMPLE_AGGREGATE",
          properties = Map.empty
        )
        .emitsCascadeViewDelta shouldBe true
    }

    it("honors the persisted per-MV override when present") {
      sampleMeta("cascade_override")
        .copy(
          refreshType = RefreshTypeCode.WindowPartition,
          refreshTypeName = "WINDOW_PARTITION",
          properties = MvMetadata.cascadeViewDeltaProperties(false)
        )
        .emitsCascadeViewDelta shouldBe false
    }

    it("honors a verified FULL_REFRESH cascade capability recorded at CREATE") {
      sampleMeta("cascade_full_verified")
        .copy(
          refreshType = RefreshTypeCode.FullRefresh,
          refreshTypeName = "FULL_REFRESH",
          properties = MvMetadata.cascadeViewDeltaProperties(true)
        )
        .emitsCascadeViewDelta shouldBe true

      sampleMeta("cascade_full_unverified")
        .copy(
          refreshType = RefreshTypeCode.FullRefresh,
          refreshTypeName = "FULL_REFRESH",
          properties = MvMetadata.cascadeViewDeltaProperties(false)
        )
        .emitsCascadeViewDelta shouldBe false
    }
  }

  describe("MvMetadata.queryHasJoin") {
    it("fails closed for legacy or malformed metadata") {
      sampleMeta("join_shape_legacy").copy(properties = Map.empty).queryHasJoin shouldBe true
      sampleMeta("join_shape_malformed")
        .copy(properties = Map(MvMetadata.QueryHasJoinKey -> "unknown"))
        .queryHasJoin shouldBe true
    }

    it("uses the analyzed-plan fact persisted at CREATE") {
      sampleMeta("join_shape_false")
        .copy(properties = MvMetadata.queryShapeProperties(hasJoin = false))
        .queryHasJoin shouldBe false
      sampleMeta("join_shape_true")
        .copy(properties = MvMetadata.queryShapeProperties(hasJoin = true))
        .queryHasJoin shouldBe true
    }
  }

  describe("MvMetadata refresh policy") {
    it("defaults legacy records to AUTO and reads policy changes without altering the compiler classification") {
      val entry = sampleMeta("policy_rt")
      MvCatalog.upsert(spark, entry)
      MvCatalog.lookup(spark, entry.name).get.refreshPolicy shouldBe RefreshPolicy.Auto
      val changed = entry.properties ++ MvMetadata.refreshPolicyProperties(RefreshPolicy.IncrementalStrict)
      MvCatalog.updateProperties(spark, entry.name, changed)
      val stored = MvCatalog.lookup(spark, entry.name).get
      stored.refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
      stored.refreshType shouldBe entry.refreshType
      MvCatalog.updateProperties(spark, entry.name, entry.properties.updated(MvMetadata.RefreshPolicyKey, "UNKNOWN"))
      intercept[IllegalArgumentException](MvCatalog.lookup(spark, entry.name).get.refreshPolicy)
    }
  }

  describe("MvMetadata time-travel pin telemetry") {
    it("round-trips the pin status, reason and identity through the catalog") {
      val pins = Seq(
        "db.customer_address=VERSION AS OF 7",
        "db.customer=VERSION AS OF 3"
      )
      val original = sampleMeta("pin_rt").copy(
        properties = MvMetadata.timeTravelPinProperties(
          TimeTravelPinStatus.Applied,
          pins,
          TimeTravelPinReason.PinsResolved
        )
      )
      MvCatalog.upsert(spark, original)

      val stored = MvCatalog.lookup(spark, original.name).get
      stored.timeTravelPinStatus shouldBe Some(TimeTravelPinStatus.Applied)
      stored.timeTravelPinReason shouldBe Some(TimeTravelPinReason.PinsResolved)
      stored.timeTravelPins shouldBe Seq("db.customer=VERSION AS OF 3", "db.customer_address=VERSION AS OF 7")
      stored.properties(MvMetadata.TimeTravelPinsKey) shouldBe
        "db.customer=VERSION AS OF 3;db.customer_address=VERSION AS OF 7"
    }

    it("stores a quoted clause verbatim so REFRESH can compare it byte for byte") {
      val pins = Seq("db.events=TIMESTAMP AS OF '2024-01-01'")
      val props = MvMetadata.timeTravelPinProperties(
        TimeTravelPinStatus.Applied,
        pins,
        TimeTravelPinReason.PinsResolved
      )
      val original = sampleMeta("pin_quoted").copy(properties = props)
      MvCatalog.upsert(spark, original)

      MvCatalog.lookup(spark, original.name).get.timeTravelPins shouldBe pins
    }

    it("omits the pin list when the view has no resolved pin") {
      val props = MvMetadata.timeTravelPinProperties(
        TimeTravelPinStatus.NotApplicable,
        Seq.empty,
        TimeTravelPinReason.NoUserPin
      )
      props shouldBe Map(
        MvMetadata.TimeTravelPinStatusKey -> TimeTravelPinStatus.NotApplicable,
        MvMetadata.TimeTravelPinReasonKey -> TimeTravelPinReason.NoUserPin
      )
      sampleMeta("pin_none").copy(properties = props).timeTravelPins shouldBe empty
    }

    it("treats a legacy status as absent but a corrupt one as refused") {
      sampleMeta("pin_legacy").copy(properties = Map.empty).timeTravelPinStatus shouldBe None

      // Fail-closed: a property outside the vocabulary must not read as
      // "not persisted" (which silently re-derives) nor as NOT_APPLICABLE.
      val corrupt = sampleMeta("pin_bogus")
        .copy(properties = Map(MvMetadata.TimeTravelPinStatusKey -> "MAYBE"))
      corrupt.timeTravelPinStatus shouldBe Some(TimeTravelPinStatus.CompileFailed)
      corrupt.timeTravelPinStatusRaw shouldBe Some("MAYBE")

      MvMetadata.timeTravelPinProperties(
        "MAYBE",
        Seq("db.t=VERSION AS OF 1"),
        "who_knows"
      ) shouldBe Map(MvMetadata.TimeTravelPinsKey -> "db.t=VERSION AS OF 1")
    }
  }

  // ---------------------------------------------------------------------------
  // Test 11: concurrent writers don't double-insert
  // ---------------------------------------------------------------------------
  describe("MvCatalog concurrent writers") {
    it("4 synchronized writers on distinct MV and source shards produce exactly 4 rows") {
      implicit val executionContext: ExecutionContext = ExecutionContext.global
      val barrier                                     = new CyclicBarrier(4)
      val futures = (1 to 4).map { i =>
        Future {
          barrier.await()
          withNewSession(session => MvCatalog.upsert(session, sampleMeta(s"conc_$i", sources = Seq(s"orders_conc_$i"))))
        }
      }
      futures.foreach(Await.result(_, 30.seconds))

      val concRows = MvCatalog
        .list(spark)
        .filter(m => m.name.identifier.startsWith("mv_conc_"))
      concRows should have size 4
    }

    it("keeps lastVersion monotonic while properties race on the same MV") {
      implicit val executionContext: ExecutionContext = ExecutionContext.global
      val barrier                                     = new CyclicBarrier(2)
      val entry                                       = sampleMeta("property_race")
      MvCatalog.upsert(spark, entry)

      val advances = Future {
        barrier.await()
        withNewSession(session => (2L to 20L).foreach(version => MvCatalog.advance(session, entry.name, version)))
      }
      val propertyUpdates = Future {
        barrier.await()
        withNewSession(session =>
          (1 to 20).foreach(index => MvCatalog.updateProperties(session, entry.name, Map("revision" -> index.toString)))
        )
      }

      Await.result(Future.sequence(Seq(advances, propertyUpdates)), 2.minutes)

      val updated = MvCatalog.lookup(spark, entry.name).get
      updated.lastVersion shouldBe 20L
      updated.properties.keySet shouldBe Set("revision")
    }
  }
  describe("MvMetadata compile cache keys") {
    it("key compiled SQL by schema fingerprint and facts tier") {
      val fp1 = MvCatalog.schemaFingerprint(
        Map("orders" -> StructType(Seq(StructField("id", IntegerType))))
      )
      val fp2 = MvCatalog.schemaFingerprint(
        Map("orders" -> StructType(Seq(StructField("id", LongType))))
      )
      val tier1 = MvMetadata.compileCacheTier(WorkloadFacts(deltaShape = Map("orders" -> DeltaShape.InsertOnly)))
      val tier2 = MvMetadata.compileCacheTier(WorkloadFacts(deltaShape = Map("orders" -> DeltaShape.General)))

      val runningWindowTier = MvMetadata.compileCacheTier(WorkloadFacts(runningWindowIncremental = true))
      MvMetadata.compileCacheTier(WorkloadFacts()) should not equal runningWindowTier
      tier1 should not equal tier2
      val props = MvMetadata.compiledProperties(fp1, tier1, "SQL", "INIT", 0, "AGGREGATE_GROUP")

      MvMetadata.cachedCompiledSql(props, fp1, tier1) shouldBe Some("SQL")
      MvMetadata.cachedInitialLoadSql(props, fp1, tier1) shouldBe Some("INIT")
      MvMetadata.cachedCompiledClassification(props, fp1, tier1) shouldBe Some(0 -> "AGGREGATE_GROUP")
      MvMetadata.cachedCompiledClassification(
        props - MvMetadata.compileCacheRefreshTypeKey(fp1, tier1),
        fp1,
        tier1
      ) shouldBe None
      MvMetadata.cachedCompiledSql(props, fp2, tier1) shouldBe None
      MvMetadata.cachedCompiledSql(props, fp1, tier2) shouldBe None
    }

    it("keys every structural fact while allowing quantitative statistics to change") {
      val facts = WorkloadFacts()
      val tier  = MvMetadata.compileCacheTier(facts)
      MvMetadata.compileCacheTier(facts.copy(runningWindowIncremental = true)) should not equal tier
      MvMetadata.compileCacheTier(facts.copy(schemaVersion = facts.schemaVersion + 1)) should not equal tier
      MvMetadata.compileCacheTier(
        facts.copy(
          tableStats = Map("orders" -> WorkloadTableStats(rowCount = Some(100))),
          columnStats = Map("orders.id" -> WorkloadColumnStats(ndv = Some(100))),
          deltaStats = Map("orders" -> WorkloadDeltaStats(rowCount = Some(5)))
        )
      ) shouldBe tier
    }

    it("retires obsolete compiler generations without losing MV properties or current tiers") {
      val initial = MvMetadata.withCompileCacheGeneration(Map("user_property" -> "keep"), "first") ++
        MvMetadata.compiledProperties("schema", "first:tier", "old SQL", "old INIT", 2, "SIMPLE_PROJECTION") ++
        Map(MvMetadata.CompiledInitialLoadSqlKey -> "authoritative INIT")
      MvMetadata.withCompileCacheGeneration(initial, "first") shouldBe initial
      val next = MvMetadata.withCompileCacheGeneration(initial, "second") ++
        MvMetadata.compiledProperties("schema", "second:tier", "new SQL", "new INIT", 2, "SIMPLE_PROJECTION")
      MvMetadata.cachedCompiledSql(next, "schema", "first:tier") shouldBe None
      MvMetadata.cachedInitialLoadSql(next, "schema", "first:tier") shouldBe None
      MvMetadata.cachedCompiledSql(next, "schema", "second:tier") shouldBe Some("new SQL")
      next("user_property") shouldBe "keep"
      next(MvMetadata.CompiledInitialLoadSqlKey) shouldBe "authoritative INIT"
      MvMetadata.withCompileCacheGeneration(next, "second") shouldBe next
    }
  }

}
