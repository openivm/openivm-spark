package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}
import org.openivm.spark.testkit.TestPools
import org.scalatest.concurrent.Eventually.{eventually, interval, timeout}
import org.scalatest.time.{Millis, Seconds, Span}

import java.io.File
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.UUID
import java.util.concurrent.{Executors, TimeUnit}
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters._

/** Another Spark application's writer: holds the writer lease of a state-sync root and renews it until its stdin
  * closes, then releases it. Killing the process models a lost driver.
  */
object StateSyncWriterLeaseHolder {
  def main(args: Array[String]): Unit = {
    val lease = StateSyncWriterLeaseSpec.lease(Paths.get(args(0)), "holder-app", args(1).toLong)
    lease.acquire(None)
    val renewal = Executors.newSingleThreadScheduledExecutor()
    renewal.scheduleWithFixedDelay(() => lease.renew(), lease.marginMs, lease.marginMs, TimeUnit.MILLISECONDS)
    println(s"HELD ${lease.tenure}")
    Console.flush()
    while (System.in.read() != -1) {}
    renewal.shutdownNow()
    lease.release()
    println("RELEASED")
    Console.flush()
  }
}

object StateSyncWriterLeaseSpec {

  /** A short writer lease TTL for drivers that a spec halts, so that a fresh driver may soon take their root over. */
  val CrashTtl: String = "2s"

  def lease(root: Path, app: String, ttlMs: Long, clock: () => Long = () => System.currentTimeMillis()) =
    new StateSyncWriterLease(
      root.toString,
      new StateSyncWriterLease.LocalStore(root.resolve(".openivm-state-sync").resolve(StateSyncWriterLease.Folder)),
      StateSyncWriterLease.owner(app, app, "localhost", s"/$app/_openivm"),
      ttlMs,
      clock
    )

  /** Makes the next command take the writer lease of the local state-sync root `root` over from a driver that never
    * released it.
    */
  def loseDriver(root: Path): Unit = {
    OpenIvmStateSync.releaseWriterLeases(None)
    lease(root, "lost", 1000L, () => System.currentTimeMillis() - 3600000L).acquire(None)
  }

  /** Waits until the writer lease that a halted driver left on the local state-sync root `root` has expired, as a
    * fresh driver must before it writes there.
    */
  def awaitExpiry(root: Path): Unit = {
    val store =
      new StateSyncWriterLease.LocalStore(root.resolve(".openivm-state-sync").resolve(StateSyncWriterLease.Folder))
    store.sequences().sorted.lastOption.foreach { sequence =>
      store.read(sequence).map(StateSyncWriterLease.decode(_, sequence, root.toString)).filter(_.held).foreach {
        record => while (!StateSyncWriterLease.expired(record, System.currentTimeMillis())) Thread.sleep(50L)
      }
    }
  }
}

class StateSyncWriterLeaseSpec extends IvmParitySpecBase("state-sync-writer-lease") with InterceptMode {
  import StateSyncWriterException._

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey            -> new File(warehouseDir, "wl-default").getAbsoluteFile.toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey   -> "false",
    FeatureGate.StateSyncWriterLeaseTtlKey -> "2s",
    FeatureGate.StateSyncIncrementalEnabledKey ->
      Option(System.getenv("OPENIVM_TEST_STATE_SYNC_INCREMENTAL_ENABLED")).getOrElse("false")
  )

  private final class Holder(process: Process, log: Path) {
    def pid: Long = process.pid()

    def tenure: Long = output.linesIterator.collectFirst {
      case line if line.startsWith("HELD ") => line.drop(5).toLong
    }.get

    def output: String = new String(Files.readAllBytes(log), UTF_8)

    def release(): Unit = {
      process.getOutputStream.close()
      process.waitFor(60, TimeUnit.SECONDS) shouldBe true
      output should include("RELEASED")
    }

    def crash(): Unit = {
      process.destroyForcibly()
      process.waitFor(60, TimeUnit.SECONDS) shouldBe true
    }
  }

  /** Runs `body` while a process holds the writer lease of `root`, renewing it with its own TTL. */
  private def withHolder[A](root: Path, ttlMs: Long)(body: Holder => A): A = {
    val log  = Files.createTempFile(Paths.get("target").toAbsolutePath, "writer-lease-holder-", ".log")
    val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    val process = new ProcessBuilder(
      java,
      "-Xmx256m",
      "-cp",
      System.getProperty("java.class.path"),
      "org.openivm.spark.common.rocksdb.StateSyncWriterLeaseHolder",
      root.toString,
      ttlMs.toString
    ).redirectErrorStream(true).redirectOutput(log.toFile).start()
    try {
      val holder = new Holder(process, log)
      eventually(timeout(Span(60, Seconds)), interval(Span(100, Millis))) { holder.output should include("HELD") }
      body(holder)
    } finally if (process.isAlive) process.destroyForcibly()
  }

  /** Points this application at its own state-sync root, as a fresh application that restored it before any other
    * writer appeared. The configured URI only marks state sync as enabled; the hook names each test's root.
    */
  private def withRoot[A](slug: String)(body: Path => A): A = {
    val root = Files.createDirectories(new File(warehouseDir, s"wl-$slug").getAbsoluteFile.toPath).toRealPath()
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()
    OpenIvmStateSync.setStateSyncUriHookForTesting(_ => Some(root.toUri.toString))
    try {
      OpenIvmStateSync.maybeRestore(spark)
      body(root)
    } finally {
      OpenIvmStateSync.releaseWriterLeases(None)
      OpenIvmStateSync.setStateSyncUriHookForTesting(null)
    }
  }

  private def refusal(statement: => Any): StateSyncWriterException = {
    val failure = intercept[Exception](statement)
    Iterator
      .iterate[Throwable](failure)(_.getCause)
      .takeWhile(_ != null)
      .collectFirst { case refused: StateSyncWriterException => refused }
      .getOrElse(fail("expected a state-sync writer refusal", failure))
  }

  private def commits(root: Path): Seq[String] = {
    val directory = root.resolve(".openivm-state-sync").resolve("commits")
    if (!Files.isDirectory(directory)) Seq.empty
    else {
      val entries = Files.list(directory)
      try entries.iterator().asScala.map(_.getFileName.toString).filter(_.endsWith(".commit")).toVector.sorted
      finally entries.close()
    }
  }

  private def cutFile: Path = new File(warehouseDir, "_openivm/lease-cut").toPath

  private def writeCut(value: String): Unit =
    OpenIvmStateBarrier.withMutation(spark) {
      Files.write(cutFile, value.getBytes(UTF_8))
      ()
    }

  private def readCut: String = new String(Files.readAllBytes(cutFile), UTF_8)

  /** Prepare a real snapshot with distinct contents, but expose its commit only at the acquisition interleaving. */
  private def delayedSuccessor(root: Path, value: String): () => String = {
    writeCut(value)
    OpenIvmStateSync.backupNow(spark)
    val name      = commits(root).last
    val committed = root.resolve(".openivm-state-sync").resolve("commits").resolve(name)
    val held      = root.resolveSibling(s"held-$name")
    Files.move(committed, held)
    () => {
      Files.move(held, committed)
      name.stripSuffix(".commit")
    }
  }

  private def newestRecord(root: Path): StateSyncWriterLease.Record = {
    val store    = new StateSyncWriterLease.LocalStore(root.resolve(".openivm-state-sync").resolve("writer"))
    val sequence = store.sequences().max
    StateSyncWriterLease.decode(store.read(sequence).get, sequence, "test")
  }

  private def ownLease: StateSyncWriterLease =
    OpenIvmStateSync.writerLeaseForTesting(spark).getOrElse(fail("this application holds no writer lease"))

  /** Runs `body` while this session's commands wait up to `wait` for a lost driver's writer lease. */
  private def withWait[A](wait: String)(body: => A): A = {
    spark.conf.set(FeatureGate.StateSyncWriterLeaseWaitKey, wait)
    try body
    finally spark.conf.unset(FeatureGate.StateSyncWriterLeaseWaitKey)
  }

  private def millisSince(start: Long): Long = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - start)

  it("refuses a second writer of a root before it changes anything, and proceeds once the first releases") {
    withRoot("conflict") { root =>
      sql("CREATE TABLE wl_conflict_src (id INT) USING DELTA")
      sql("INSERT INTO wl_conflict_src VALUES (1), (2)")
      val create = "CREATE MATERIALIZED VIEW wl_conflict_mv AS SELECT id FROM wl_conflict_src"
      val token = withHolder(root, ttlMs = 30000L) { holder =>
        val refused = refusal(sql(create).collect())
        refused.errorClass shouldBe WriterConflict
        refused.sqlState shouldBe "55P03"
        refused.retryable shouldBe true
        refused.getMessage should include(refused.root)
        refused.root should endWith(root.getFileName.toString)
        refused.holder.map(h => h.applicationId -> h.pid) shouldBe Some("holder-app" -> holder.pid)
        MvCatalog.lookup(spark, TableIdentifier("wl_conflict_mv")) shouldBe empty
        spark.catalog.tableExists("wl_conflict_mv") shouldBe false
        commits(root) shouldBe empty
        holder.release()
        holder.tenure
      }
      sql(create).collect()
      assertMvCorrect("wl_conflict_mv", "SELECT id FROM wl_conflict_src")
      commits(root) should not be empty
      ownLease.tenure should be > token
    }
  }

  it("refuses a second writer's DML on a tracked table before the table changes") {
    withRoot("dml") { root =>
      sql("CREATE TABLE wl_dml_src (id INT) USING DELTA")
      sql("INSERT INTO wl_dml_src VALUES (1)")
      sql("CREATE MATERIALIZED VIEW wl_dml_mv AS SELECT id FROM wl_dml_src").collect()
      // This application stops writing the root and another one starts.
      OpenIvmStateSync.releaseWriterLeases(None)
      withHolder(root, ttlMs = 30000L) { holder =>
        refusal(sql("INSERT INTO wl_dml_src VALUES (2)").collect()).errorClass shouldBe WriterConflict
        spark.table("wl_dml_src").count() shouldBe 1L
        holder.release()
      }
      sql("INSERT INTO wl_dml_src VALUES (2)").collect()
      refreshMv("wl_dml_mv")
      assertMvCorrect("wl_dml_mv", "SELECT id FROM wl_dml_src")
    }
  }

  it("takes over a lost writer's lease on the first command after the crash, once the lease expires") {
    withRoot("crash") { root =>
      sql("CREATE TABLE wl_crash_src (id INT) USING DELTA")
      sql("INSERT INTO wl_crash_src VALUES (1)")
      val create = "CREATE MATERIALIZED VIEW wl_crash_mv AS SELECT id FROM wl_crash_src"
      val crashed = withHolder(root, ttlMs = 8000L) { holder =>
        holder.crash()
        newestRecord(root)
      }
      crashed.held shouldBe true
      // Rerun at once, its first command waits for the lost driver's lease to expire, then takes it over.
      withWait("60s")(sql(create).collect())
      System.currentTimeMillis() should be > crashed.expiresAtMs + crashed.ttlMs / 4L
      assertMvCorrect("wl_crash_mv", "SELECT id FROM wl_crash_src")
      ownLease.tenure shouldBe crashed.sequence + 1L
      newestRecord(root).applicationId shouldBe spark.sparkContext.applicationId
    }
  }

  it("refuses a running writer at its next renewal, long before the wait runs out, and then at once") {
    withRoot("running") { root =>
      sql("CREATE TABLE wl_running_src (id INT) USING DELTA")
      sql("INSERT INTO wl_running_src VALUES (1)")
      val create = "CREATE MATERIALIZED VIEW wl_running_mv AS SELECT id FROM wl_running_src"
      withHolder(root, ttlMs = 8000L) { holder =>
        withWait("60s") {
          // It renews every 2 s, so the command is refused at a renewal, not after the minute it may wait.
          val start   = System.nanoTime()
          val refused = refusal(sql(create).collect())
          millisSince(start) should be < 20000L
          refused.errorClass shouldBe WriterConflict
          refused.holder.map(h => h.applicationId -> h.pid) shouldBe Some("holder-app" -> holder.pid)
          refused.getMessage should include("still running")
          val again = System.nanoTime()
          refusal(sql(create).collect()).getMessage should include("still running")
          millisSince(again) should be < 10000L
        }
        MvCatalog.lookup(spark, TableIdentifier("wl_running_mv")) shouldBe empty
        commits(root) shouldBe empty
        holder.release()
      }
      sql(create).collect()
      assertMvCorrect("wl_running_mv", "SELECT id FROM wl_running_src")
    }
  }

  it("refuses once the wait runs out, naming the lost writer and when its lease expires, and at once without one") {
    withRoot("timeout") { root =>
      sql("CREATE TABLE wl_timeout_src (id INT) USING DELTA")
      sql("INSERT INTO wl_timeout_src VALUES (1)")
      val create = "CREATE MATERIALIZED VIEW wl_timeout_mv AS SELECT id FROM wl_timeout_src"
      withHolder(root, ttlMs = 120000L) { holder =>
        holder.crash()
        val start   = System.nanoTime()
        val refused = withWait("2s")(refusal(sql(create).collect()))
        millisSince(start) should be >= 2000L
        refused.errorClass shouldBe WriterConflict
        refused.holder.map(h => h.applicationId -> h.pid) shouldBe Some("holder-app" -> holder.pid)
        refused.getMessage should include(s"valid until ${refused.holder.get.validUntil}")
        refused.getMessage should include("as spark.openivm.stateSync.writerLease.wait allows")
        withWait("0")(refusal(sql(create).collect())).getMessage should not include ("waited")
        MvCatalog.lookup(spark, TableIdentifier("wl_timeout_mv")) shouldBe empty
        commits(root) shouldBe empty
      }
    }
  }

  it("converges 32 waiting threads of one application on a single takeover of a lost writer's lease") {
    withRoot("threads") { root =>
      sql("CREATE TABLE wl_threads_src (id INT) USING DELTA")
      sql(s"INSERT INTO wl_threads_src VALUES ${(0 until 64).map(id => s"($id)").mkString(", ")}")
      val views = (0 until 32).map(i => s"wl_threads_mv_$i" -> s"SELECT id FROM wl_threads_src WHERE id % 32 = $i")
      val crashed = withHolder(root, ttlMs = 8000L) { holder =>
        holder.crash()
        newestRecord(root)
      }
      // Like a dbt run with 32 threads, each thread's first command waits for the lost driver's lease.
      withWait("60s") {
        TestPools.withPool(32) { implicit ec: ExecutionContext =>
          val creates = views.map { case (view, query) =>
            Future(sql(s"CREATE MATERIALIZED VIEW $view AS $query").collect())
          }
          Await.result(Future.sequence(creates), 300.seconds)
        }
      }
      ownLease.tenure shouldBe crashed.sequence + 1L
      views.foreach { case (view, query) => assertMvCorrect(view, query) }
    }
  }

  it("renews its lease while a refresh outlasts the lease's TTL") {
    withRoot("renew") { root =>
      sql("CREATE TABLE wl_renew_src (id INT) USING DELTA")
      sql("INSERT INTO wl_renew_src VALUES (1)")
      sql("CREATE MATERIALIZED VIEW wl_renew_mv AS SELECT id FROM wl_renew_src").collect()
      sql("INSERT INTO wl_renew_src VALUES (2)")
      val token  = ownLease.tenure
      val before = newestRecord(root).sequence
      // Hold the refresh's publication for 2.5 times the 2 s TTL.
      OpenIvmStateSync.setBeforeCaptureHookForTesting(() => Thread.sleep(5000L))
      try refreshMv("wl_renew_mv")
      finally OpenIvmStateSync.setBeforeCaptureHookForTesting(null)
      assertMvCorrect("wl_renew_mv", "SELECT id FROM wl_renew_src")
      ownLease.tenure shouldBe token
      newestRecord(root).sequence should be >= before + 4L
      intercept[StateSyncWriterException](
        StateSyncWriterLeaseSpec.lease(root, "challenger", 2000L).acquire(None)
      ).errorClass shouldBe WriterConflict
    }
  }

  it("refuses to publish after another writer took its lease over") {
    withRoot("lost") { root =>
      sql("CREATE TABLE wl_lost_src (id INT) USING DELTA")
      sql("INSERT INTO wl_lost_src VALUES (1)")
      sql("CREATE MATERIALIZED VIEW wl_lost_mv AS SELECT id FROM wl_lost_src").collect()
      sql("INSERT INTO wl_lost_src VALUES (2)")
      val published = commits(root)
      // Just before the commit, a successor whose clock reads this lease as expired takes it over.
      val successor =
        StateSyncWriterLeaseSpec.lease(root, "successor", 60000L, () => System.currentTimeMillis() + 3600000L)
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => successor.acquire(None))
      val refused =
        try refusal(refreshMv("wl_lost_mv"))
        finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
      refused.errorClass shouldBe LeaseLost
      refused.sqlState shouldBe "40001"
      refused.holder.map(_.applicationId) shouldBe Some("successor")
      refused.getMessage should include("Nothing was published.")
      commits(root) shouldBe published
      val pending = Files.list(root.resolve(".openivm-state-sync").resolve("commits"))
      try pending.iterator().asScala.map(_.getFileName.toString).filter(_.endsWith(".pending")).toVector shouldBe empty
      finally pending.close()
      refusal(sql("INSERT INTO wl_lost_src VALUES (3)").collect()).errorClass shouldBe WriterConflict
      successor.release()
    }
  }

  it("restores the newest cut on retry after two acquisition races under V2 and V3") {
    val incremental = FeatureGate.stateSyncIncrementalEnabled(spark)
    val format      = if (incremental) "v3" else "v2"
    withRoot(s"stale-$format") { root =>
      val source = s"wl_stale_${format}_src"
      val view   = s"wl_stale_${format}_mv"
      sql(s"CREATE TABLE $source (id INT) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1)")
      sql(s"CREATE MATERIALIZED VIEW $view AS SELECT id FROM $source").collect()
      writeCut("initial")
      OpenIvmStateSync.backupNow(spark)
      val publishFirst  = delayedSuccessor(root, "first")
      val publishSecond = delayedSuccessor(root, "second")
      OpenIvmStateSync.releaseWriterLeases(None)
      OpenIvmRocksDBRegistry.closeAll()
      deleteDir(new File(warehouseDir, "_openivm"))
      OpenIvmStateSync.resetForTesting()
      OpenIvmStateSync.setStateSyncUriHookForTesting(_ => Some(root.toUri.toString))
      OpenIvmStateSync.maybeRestore(spark)
      readCut shouldBe "initial"
      val restored        = commits(root).last.stripSuffix(".commit")
      val firstGeneration = publishFirst()
      val objectName      = if (incremental) OpenIvmIncrementalSnapshot.ManifestName else "snapshot.zip"
      Files.isRegularFile(
        root.resolve(".openivm-state-sync").resolve("snapshots").resolve(firstGeneration).resolve(objectName)
      ) shouldBe true

      val statement = s"INSERT INTO $source VALUES (2)"
      val first     = refusal(sql(statement).collect())
      first.errorClass shouldBe StaleState
      first.sqlState shouldBe "40001"
      first.retryable shouldBe true
      first.getMessage should include(firstGeneration)
      first.getMessage should include(restored)
      commits(root).last shouldBe s"$firstGeneration.commit"
      spark.table(source).count() shouldBe 1L

      val secondGeneration = new java.util.concurrent.atomic.AtomicReference[String]()
      val published        = new java.util.concurrent.atomic.AtomicBoolean(false)
      OpenIvmStateSync.setBeforeWriterAcquireHookForTesting { () =>
        if (published.compareAndSet(false, true)) secondGeneration.set(publishSecond())
        ()
      }
      val second =
        try refusal(sql(statement).collect())
        finally OpenIvmStateSync.setBeforeWriterAcquireHookForTesting(null)
      second.errorClass shouldBe StaleState
      second.sqlState shouldBe "40001"
      second.retryable shouldBe true
      published.get shouldBe true
      second.getMessage should include(secondGeneration.get())
      commits(root).last shouldBe s"${secondGeneration.get()}.commit"
      spark.table(source).count() shouldBe 1L
      newestRecord(root).held shouldBe false
      readCut shouldBe "first"

      sql(statement).collect()
      readCut shouldBe "second"
      spark.table(source).count() shouldBe 2L
      refreshMv(view)
      assertMvCorrect(view, s"SELECT id FROM $source")
      commits(root).last.stripSuffix(".commit") should be > secondGeneration.get()
    }
  }

  it("keeps dirty local state and refuses publication after a generation commits between check and acquisition") {
    withRoot("raced") { root =>
      sql("CREATE TABLE wl_raced_src (id INT) USING DELTA")
      sql("INSERT INTO wl_raced_src VALUES (1)")
      sql("CREATE MATERIALIZED VIEW wl_raced_mv AS SELECT id FROM wl_raced_src").collect()
      writeCut("initial")
      OpenIvmStateSync.backupNow(spark)
      val publish = delayedSuccessor(root, "successor")
      OpenIvmStateSync.releaseWriterLeases(None)
      OpenIvmRocksDBRegistry.closeAll()
      deleteDir(new File(warehouseDir, "_openivm"))
      OpenIvmStateSync.resetForTesting()
      OpenIvmStateSync.setStateSyncUriHookForTesting(_ => Some(root.toUri.toString))
      OpenIvmStateSync.maybeRestore(spark)
      readCut shouldBe "initial"
      writeCut("unpublished-local")
      OpenIvmStateSync.releaseWriterLeases(None)
      // Between this application's check and its takeover, the writer it replaces publishes once more.
      val published = new java.util.concurrent.atomic.AtomicBoolean(false)
      val next      = new java.util.concurrent.atomic.AtomicReference[String]()
      OpenIvmStateSync.setBeforeWriterAcquireHookForTesting { () =>
        if (published.compareAndSet(false, true)) {
          next.set(publish())
        }
        ()
      }
      val refused =
        try refusal(sql("INSERT INTO wl_raced_src VALUES (2)").collect())
        finally OpenIvmStateSync.setBeforeWriterAcquireHookForTesting(null)
      published.get shouldBe true
      refused.errorClass shouldBe StaleState
      refused.getMessage should include(next.get())
      newestRecord(root).held shouldBe false
      spark.table("wl_raced_src").count() shouldBe 1L
      val committed = commits(root)
      OpenIvmStateSync.maybeRestore(spark)
      readCut shouldBe "unpublished-local"
      refusal(sql("INSERT INTO wl_raced_src VALUES (2)").collect()).errorClass shouldBe StaleState
      refusal(OpenIvmStateSync.backupNow(spark)).errorClass shouldBe StaleState
      readCut shouldBe "unpublished-local"
      commits(root) shouldBe committed
      assertMvCorrect("wl_raced_mv", "SELECT 1 AS id")
    }
  }

  it("names a generation above every generation whose publication began, committed or not") {
    withRoot("ahead") { root =>
      sql("CREATE TABLE wl_ahead_src (id INT) USING DELTA")
      sql("INSERT INTO wl_ahead_src VALUES (1)")
      sql("CREATE MATERIALIZED VIEW wl_ahead_mv AS SELECT id FROM wl_ahead_src").collect()
      // A publication that began on a clock a day ahead, and has not committed.
      val newest = commits(root).last.stripSuffix(".commit")
      val ahead  = f"${newest.takeWhile(_ != '-').toLong + 86400000L}%019d-${UUID.randomUUID()}"
      Files.createDirectories(root.resolve(".openivm-state-sync").resolve("snapshots").resolve(ahead))
      sql("INSERT INTO wl_ahead_src VALUES (2)")
      refreshMv("wl_ahead_mv")
      commits(root).last.stripSuffix(".commit") should be > ahead
      assertMvCorrect("wl_ahead_mv", "SELECT id FROM wl_ahead_src")
    }
  }

  it("keeps a single writer's create, refresh, restart and drop, and takes no lease to restore") {
    withRoot("single") { root =>
      sql("CREATE TABLE wl_single_src (id INT) USING DELTA")
      sql("INSERT INTO wl_single_src VALUES (1)")
      sql("CREATE MATERIALIZED VIEW wl_single_mv AS SELECT id FROM wl_single_src").collect()
      sql("INSERT INTO wl_single_src VALUES (2)")
      refreshMv("wl_single_mv")
      assertMvCorrect("wl_single_mv", "SELECT id FROM wl_single_src")
      newestRecord(root).held shouldBe true
      OpenIvmStateSync.writerToken(spark) shouldBe Some(newestRecord(root).tenure)

      // The application ends; a new one restores the root without taking the lease.
      OpenIvmStateSync.releaseWriterLeases(None)
      val released = newestRecord(root)
      released.held shouldBe false
      OpenIvmRocksDBRegistry.closeAll()
      deleteDir(new File(warehouseDir, "_openivm"))
      OpenIvmStateSync.resetForTesting()
      OpenIvmStateSync.setStateSyncUriHookForTesting(_ => Some(root.toUri.toString))
      OpenIvmStateSync.maybeRestore(spark)
      MvCatalog.lookup(spark, TableIdentifier("wl_single_mv")) should not be empty
      spark.table("wl_single_mv").count() shouldBe 2L
      newestRecord(root) shouldBe released
      OpenIvmStateSync.writerToken(spark) shouldBe None

      sql("INSERT INTO wl_single_src VALUES (3)")
      refreshMv("wl_single_mv")
      assertMvCorrect("wl_single_mv", "SELECT id FROM wl_single_src")
      newestRecord(root).held shouldBe true
      newestRecord(root).tenure should be > released.tenure
      OpenIvmStateSync.writerToken(spark) shouldBe Some(newestRecord(root).tenure)
      sql("DROP MATERIALIZED VIEW wl_single_mv").collect()
      MvCatalog.lookup(spark, TableIdentifier("wl_single_mv")) shouldBe empty
    }
  }
}
