package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.commands.CommandConcurrencyInjection
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog, MvMetadata, RetainedDeltaRows}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.util.UUID
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{CopyOnWriteArrayList, CountDownLatch, Executors, TimeUnit}
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters._

abstract class StateSyncPublicationCutScenarios(incremental: Boolean)
    extends IvmParitySpecBase(s"state-sync-publication-cut-$incremental")
    with CdfMode {
  private val tag      = UUID.randomUUID().toString.take(8)
  private val state    = new File(s"target/publication-cut-state-$tag").getAbsoluteFile
  private val remote   = new File(s"target/publication-cut-remote-$tag").getAbsoluteFile
  private val receipts = new CopyOnWriteArrayList[OpenIvmStateSync.StateSyncRequestReceipt]()

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                -> remote.toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey       -> "false",
    FeatureGate.StateSyncIncrementalEnabledKey -> incremental.toString,
    FeatureGate.StatePathKey                   -> state.getPath,
    FeatureGate.ProfileRefreshKey              -> "true"
  )

  override def afterAll(): Unit =
    try {
      OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(null)
      super.afterAll()
    } finally {
      OpenIvmRocksDBRegistry.closeAll()
      OpenIvmStateSync.resetForTesting()
      deleteDir(state)
      deleteDir(remote)
    }

  private def restore(restart: Boolean): Unit = {
    if (restart) stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(state, "_openivm"))
    OpenIvmStateSync.resetForTesting()
    if (restart) startSpark(extraSparkConf)
    OpenIvmStateSync.maybeRestore(spark)
  }

  private def exercise(
      step: Int,
      crash: Boolean,
      metadataChange: Boolean = false,
      cold: Boolean = false,
      journaled: Boolean = false
  ): Unit = {
    val prefix = s"sspc_${format.toLowerCase}_${step}_${if (crash) "crash" else "commit"}_${metadataChange}_$cold" +
      (if (journaled) "_journaled" else "")
    val names = Seq("a", "b", "fast").map { suffix =>
      val name = s"${prefix}_$suffix"
      sql(s"CREATE TABLE ${name}_src (id INT, v INT) USING DELTA")
      sql(s"INSERT INTO ${name}_src VALUES (1, 10)")
      sql(s"CREATE MATERIALIZED VIEW $name AS SELECT id, v FROM ${name}_src")
      val registered = MvCatalog.lookup(spark, TableIdentifier(name)).get.name
      registered.database.fold(registered.identifier)(db => s"$db.${registered.identifier}")
    }
    names.take(2).foreach(name => CdfWatermarkCatalog.put(spark, name, "cut_probe", 7L))
    OpenIvmStateSync.backupNow(spark)
    if (cold) {
      restore(restart = true)
      names.take(2).foreach(name => CdfWatermarkCatalog.get(spark, name, "cut_probe") shouldBe Some(7L))
    } else sql(s"INSERT INTO ${prefix}_fast_src VALUES (2, 20)")
    receipts.clear()
    OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(receipt => { receipts.add(receipt); () })
    val parked                        = new CountDownLatch(1)
    val release                       = new CountDownLatch(1)
    val pool                          = Executors.newFixedThreadPool(2)
    implicit val ec: ExecutionContext = ExecutionContext.fromExecutor(pool)
    val failure                       = new IllegalStateException("simulated writer crash")
    val slow = Future {
      OpenIvmStateBarrier.withMeasuredMutation(spark)((_, _, _, _, _, _) => ()) {
        names.take(step).foreach(name => CdfWatermarkCatalog.put(spark, name, "cut_probe", 91L))
        if (metadataChange) {
          val meta = MvCatalog.lookup(spark, TableIdentifier(s"${prefix}_a")).get
          MvCatalog.updateProperties(
            spark,
            meta.name,
            (if (journaled) meta.properties ++ journal else meta.properties).updated("cut_probe", "changed")
          )
        }
        parked.countDown()
        require(release.await(60, TimeUnit.SECONDS), "cut writer was not released")
        if (crash) throw failure
      }
      OpenIvmStateSync.backupNow(spark)
    }
    try {
      parked.await(30, TimeUnit.SECONDS) shouldBe true
      val fast = Future { if (cold) OpenIvmStateSync.backupNow(spark) else refreshMv(s"${prefix}_fast") }
      try {
        if (metadataChange) {
          val deadline = System.nanoTime() + 30.seconds.toNanos
          val root     = org.openivm.spark.common.OpenIvmStatePaths.openIvmRoot(spark)
          while (
            !OpenIvmStateBarrier.captureQueuedForTesting(root) && !fast.isCompleted &&
            System.nanoTime() < deadline
          ) Thread.sleep(10L)
          OpenIvmStateBarrier.captureQueuedForTesting(root) shouldBe true
          fast.isCompleted shouldBe false
          receipts.asScala.exists(_.acknowledged) shouldBe false
        } else {
          Await.result(fast, 30.seconds)
          slow.isCompleted shouldBe false
          receipts.asScala.exists(r => r.acknowledged && r.coverageProven) shouldBe true
        }
      } finally {
        release.countDown()
        if (crash) intercept[IllegalStateException](Await.result(slow, 60.seconds)) shouldBe failure
        else Await.result(slow, 60.seconds)
        Await.result(fast, 60.seconds)
      }
    } finally {
      release.countDown()
      pool.shutdown()
    }
    restore(restart = cold)
    names.take(2).zipWithIndex.foreach { case (name, index) =>
      CdfWatermarkCatalog.get(spark, name, "cut_probe") shouldBe Some(if (crash || index >= step) 7L else 91L)
    }
    if (!cold) Seq("a", "b", "fast").foreach { suffix =>
      assertMvCorrect(s"${prefix}_$suffix", s"SELECT id, v FROM ${prefix}_${suffix}_src")
    }
  }

  private val format = if (incremental) "V3" else "V2"
  private val journal = Map(
    MvMetadata.SourceVersionAdvancePreMvVersionKey -> "0",
    MvMetadata.SourceVersionAdvanceCascadePathKey  -> "unused"
  )
  (0 to 2).foreach { step =>
    it(s"$format restores one coherent cut after a writer crashes at multi-shard step $step") {
      exercise(step, crash = true)
    }
  }
  it(s"$format publishes unrelated work before a multi-shard writer and later covers all its shards") {
    exercise(2, crash = false)
  }
  it(s"$format waits when a catalog projection read by the fast command differs from the committed cut") {
    exercise(2, crash = false, metadataChange = true)
  }
  it(s"$format waits when a journaled view's projection also changed in another property") {
    exercise(2, crash = false, metadataChange = true, journaled = true)
  }
  Seq(false, true).foreach { crash =>
    it(s"$format publishes a REFRESH before another view's full recompute ${if (crash) "crashes" else "finishes"}") {
      val prefix       = s"sspc_${format.toLowerCase}_full_$crash"
      val (full, fast) = (s"${prefix}_slow", s"${prefix}_fast")
      Seq(full, fast).foreach { view =>
        sql(s"CREATE TABLE ${view}_src (id INT, v INT) USING DELTA")
        sql(s"INSERT INTO ${view}_src VALUES (1, 10)")
        sql(s"CREATE MATERIALIZED VIEW $view AS SELECT id, v FROM ${view}_src")
      }
      sql(s"ALTER MATERIALIZED VIEW $full SET REFRESH POLICY FULL")
      Seq(full, fast).foreach(view => sql(s"INSERT INTO ${view}_src VALUES (2, 20)"))
      val before                        = MvCatalog.lookup(spark, TableIdentifier(full)).get
      val parked                        = new CountDownLatch(1)
      val release                       = new CountDownLatch(1)
      val owner                         = new AtomicReference[Thread]()
      val pool                          = Executors.newFixedThreadPool(2)
      implicit val ec: ExecutionContext = ExecutionContext.fromExecutor(pool)
      receipts.clear()
      OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(receipt => { receipts.add(receipt); () })
      try
        CommandConcurrencyInjection.withBeforeRefreshFinalize {
          if (Thread.currentThread() == owner.get()) {
            parked.countDown()
            require(release.await(90, TimeUnit.SECONDS), "full recompute was not released")
            if (crash) throw new CommandConcurrencyInjection.SimulatedCrash("recompute")
          }
        } {
          val recompute = Future {
            owner.set(Thread.currentThread())
            refreshMv(full)
          }
          try {
            parked.await(60, TimeUnit.SECONDS) shouldBe true
            MvCatalog.lookup(spark, before.name).get.properties.keySet should contain allElementsOf journal.keySet
            Await.result(Future(refreshMv(fast)), 30.seconds)
            recompute.isCompleted shouldBe false
            receipts.asScala.exists(r => r.acknowledged && r.coverageProven) shouldBe true
          } finally {
            release.countDown()
            if (crash) intercept[CommandConcurrencyInjection.SimulatedCrash](Await.result(recompute, 60.seconds))
            else Await.result(recompute, 60.seconds)
          }
        }
      finally {
        release.countDown()
        pool.shutdown()
      }
      restore(restart = false)
      val restored = MvCatalog.lookup(spark, before.name).get
      if (crash) restored shouldBe before
      else {
        restored.lastVersion should be > before.lastVersion
        restored.properties.keySet should contain noElementsOf journal.keySet
      }
      assertMvCorrect(fast, s"SELECT id, v FROM ${fast}_src")
      if (crash) refreshMv(full)
      assertMvCorrect(full, s"SELECT id, v FROM ${full}_src")
      sql(s"INSERT INTO ${full}_src VALUES (3, 30)")
      refreshMv(full)
      assertMvCorrect(full, s"SELECT id, v FROM ${full}_src")
    }
  }
  it(s"$format installs a restored committed cut before its first synchronous publication") {
    exercise(1, crash = false, cold = true)
  }
  it(s"$format publishes a CREATE and REFRESH while another subscription has an unfinalized write") {
    val prefix = s"sspc_${format.toLowerCase}_subscription"
    Seq("slow", "fast").foreach { suffix =>
      sql(s"CREATE TABLE ${prefix}_${suffix}_src (id INT, v INT) USING DELTA")
      sql(s"INSERT INTO ${prefix}_${suffix}_src VALUES (1, 10)")
      sql(
        s"CREATE MATERIALIZED VIEW ${prefix}_$suffix AS SELECT id, v FROM " +
          s"${prefix}_${suffix}_src WITH ('changeFeedMode'='cdf')"
      )
      sql(s"INSERT INTO ${prefix}_${suffix}_src VALUES (2, 20)")
    }
    val before                        = MvCatalog.lookup(spark, TableIdentifier(s"${prefix}_slow")).get
    val key                           = before.name.database.fold(before.name.table)(db => s"$db.${before.name.table}")
    val parked                        = new CountDownLatch(1)
    val release                       = new CountDownLatch(1)
    val owner                         = new AtomicReference[Thread]()
    val pool                          = Executors.newFixedThreadPool(2)
    implicit val ec: ExecutionContext = ExecutionContext.fromExecutor(pool)
    val stopped                       = new IllegalStateException("stopped subscription before finalization")
    receipts.clear()
    OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(receipt => { receipts.add(receipt); () })
    try
      CommandConcurrencyInjection.withBeforeRefreshFinalize {
        if (Thread.currentThread() == owner.get()) {
          parked.countDown()
          require(release.await(90, TimeUnit.SECONDS), "subscription writer was not released")
          throw stopped
        }
      } {
        val slow = Future {
          owner.set(Thread.currentThread())
          refreshMv(s"${prefix}_slow")
        }
        var created = Option.empty[Future[Unit]]
        try {
          parked.await(30, TimeUnit.SECONDS) shouldBe true
          RetainedDeltaRows.pending(spark, key).isDefined shouldBe true
          Await.result(Future { refreshMv(s"${prefix}_fast") }, 30.seconds)
          slow.isCompleted shouldBe false
          receipts.clear()
          created = Some(Future {
            sql(
              s"CREATE MATERIALIZED VIEW ${prefix}_new AS SELECT id, v FROM " +
                s"${prefix}_fast_src WITH ('changeFeedMode'='cdf')"
            )
            ()
          })
          Await.result(created.get, 30.seconds)
          slow.isCompleted shouldBe false
          receipts.asScala.exists(r => r.acknowledged && r.coverageProven) shouldBe true
        } finally {
          release.countDown()
          intercept[IllegalStateException](Await.result(slow, 60.seconds)) shouldBe stopped
          created.foreach(Await.result(_, 60.seconds))
        }
      }
    finally {
      release.countDown()
      pool.shutdown()
    }
    val catalog = spark.sessionState.catalog.externalCatalog
    val tables  = catalog.listTables("default").map(catalog.getTable("default", _))
    restore(restart = true)
    tables.foreach(spark.sessionState.catalog.createTable(_, ignoreIfExists = false, validateLocation = false))
    MvCatalog.lookup(spark, before.name).get shouldBe before
    RetainedDeltaRows.pending(spark, key) shouldBe None
    refreshMv(s"${prefix}_slow")
    Seq("slow", "fast", "new").foreach { suffix =>
      val source = if (suffix == "new") "fast" else suffix
      assertMvCorrect(s"${prefix}_$suffix", s"SELECT id, v FROM ${prefix}_${source}_src")
    }
  }
}

class StateSyncPublicationCutV2Spec extends StateSyncPublicationCutScenarios(false)
class StateSyncPublicationCutV3Spec extends StateSyncPublicationCutScenarios(true)
