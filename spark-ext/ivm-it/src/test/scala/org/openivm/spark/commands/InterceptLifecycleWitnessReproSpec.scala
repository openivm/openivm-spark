package org.openivm.spark.commands

import java.io.File
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{CountDownLatch, TimeUnit}

import org.apache.hadoop.fs.Path
import org.openivm.spark.common.{FeatureGate, OpenIvmGarbageCollector, StagingCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}
import org.openivm.spark.testkit.TestPools

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}

class InterceptLifecycleWitnessReproSpec extends IvmParitySpecBase("intercept-lifecycle-witness") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.catalog.backend"      -> "rocksdb",
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "sync").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.GcOrphanGracePeriodKey   -> "2s"
  )

  private def exists(location: String): Boolean = {
    val path = new Path(location)
    path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path)
  }

  it("does not replay an intercepted insert racing CREATE's initial read") {
    val query = "SELECT id FROM default.ilw_race"
    sql("CREATE TABLE default.ilw_race (id INT) USING DELTA")
    sql("INSERT INTO default.ilw_race VALUES (1)")
    sql(s"CREATE MATERIALIZED VIEW ilw_first AS $query")
    val writer = spark.newSession()
    TestPools.withPool(1) { implicit ec: ExecutionContext =>
      val worker   = new AtomicReference[Thread]()
      val finished = new CountDownLatch(1)
      var insert   = Option.empty[Future[Unit]]
      CommandConcurrencyInjection.withBeforeCreateDataWrite {
        if (insert.isEmpty) {
          insert = Some(Future {
            worker.set(Thread.currentThread())
            try {
              writer.sql("INSERT INTO default.ilw_race VALUES (5)").collect()
              ()
            } finally finished.countDown()
          })
          // Wait for an actual contender or a completed insert, not a scheduling delay.
          def queued = Option(worker.get()).exists(RefreshMutex.hasQueuedThread("intercept-source:default.ilw_race", _))
          val deadline = 60.seconds.fromNow
          while (!queued && !finished.await(20, TimeUnit.MILLISECONDS) && deadline.hasTimeLeft()) ()
          (queued || finished.getCount == 0L) shouldBe true
        }
      }(sql(s"CREATE MATERIALIZED VIEW ilw_second AS $query").collect())
      Await.result(insert.getOrElse(fail("CREATE never reached its data write")), 120.seconds)
    }
    refreshMv("ilw_second")
    assertMvCorrect("ilw_second", query)
    refreshMv("ilw_first")
    assertMvCorrect("ilw_first", query)
  }

  it("keeps a live stage published after the orphan scan even if the sweep is delayed") {
    val query = "SELECT id FROM default.ilw_gc"
    sql("CREATE TABLE default.ilw_gc (id INT) USING DELTA")
    sql(s"CREATE MATERIALIZED VIEW ilw_gc_mv AS $query")
    val plan = OpenIvmGarbageCollector.prepare(spark).get
    spark.newSession().sql("INSERT INTO default.ilw_gc VALUES (2)").collect()
    val stage = StagingCatalog.collectFor(spark, "ilw_gc_mv", Seq("default.ilw_gc")).head.stagingPath
    OpenIvmGarbageCollector.sweepNow(spark, plan, System.currentTimeMillis() + 60000L)
    exists(stage) shouldBe true
    refreshMv("ilw_gc_mv")
    assertMvCorrect("ilw_gc_mv", query)
  }

  it("prunes a parent stage once the original child consumes it, despite a later child's baseline") {
    val query = "SELECT id FROM ilw_parent"
    sql("CREATE TABLE default.ilw_orders (id INT) USING DELTA")
    sql("INSERT INTO default.ilw_orders VALUES (1)")
    sql("CREATE MATERIALIZED VIEW ilw_parent AS SELECT id FROM default.ilw_orders")
    sql(s"CREATE MATERIALIZED VIEW ilw_fast AS $query")
    sql("INSERT INTO default.ilw_orders VALUES (2)")
    refreshMv("ilw_parent")
    val stage = StagingCatalog.collectFor(spark, "ilw_fast", Seq("default.ilw_parent")).head.stagingPath
    sql(s"CREATE MATERIALIZED VIEW ilw_late AS $query")
    refreshMv("ilw_late")
    StagingCatalog.referencedStagingPaths(spark) should contain(stage)
    exists(stage) shouldBe true
    refreshMv("ilw_fast")
    assertMvCorrect("ilw_fast", query)
    assertMvCorrect("ilw_late", query)
    StagingCatalog.referencedStagingPaths(spark) should not contain stage
    OpenIvmGarbageCollector.collect(spark, OpenIvmGarbageCollector.prepare(spark))
    exists(stage) shouldBe false
  }
}
