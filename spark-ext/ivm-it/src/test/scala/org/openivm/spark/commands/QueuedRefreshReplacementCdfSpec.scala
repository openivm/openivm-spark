package org.openivm.spark.commands

import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import java.util.concurrent.{CountDownLatch, TimeUnit}

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{CdfWatermarkCatalog, ChangeWatermark, DeltaTableVersion, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.openivm.spark.testkit.TestPools

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}

class QueuedRefreshReplacementCdfSpec extends IvmParitySpecBase("queued-refresh-replacement") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.CatalogBackendKey -> "rocksdb", FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"
  private val budget = 120.seconds

  private def metadata(name: String) = MvCatalog.lookup(spark, TableIdentifier(name)).get
  private def tableId(name: String)  = DeltaTableVersion.requireSnapshot(spark, mvDataLocation(name)).metadata.id
  private def dependencies(name: String) =
    MvCommandHelper.resolveUpstreamMvDependencyLockKeys(spark, TableIdentifier(name))._1
  private def state(name: String) = {
    val meta = metadata(name)
    val cdf  = CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(meta.name), meta.sourceTables)
    (tableId(name), mvDataVersion(name), meta, cdf)
  }

  private def queued[A](key: String)(body: => A)(implicit ec: ExecutionContext): Future[A] = {
    val worker   = new AtomicReference[Thread]()
    val finished = new CountDownLatch(1)
    val task = Future {
      worker.set(Thread.currentThread())
      try body
      finally finished.countDown()
    }
    def waiting  = Option(worker.get()).exists(RefreshMutex.hasQueuedThread(key, _))
    val deadline = budget.fromNow
    while (!waiting && !finished.await(10, TimeUnit.MILLISECONDS) && deadline.hasTimeLeft()) ()
    withClue(s"not queued on $key: ${task.value}") { waiting shouldBe true }
    task
  }

  Seq("ordinary", "guarded").foreach { mode =>
    it(s"refuses a queued $mode refresh when the replacement needs a new upstream lock") {
      val source = s"qrr_${mode}_orders"
      val parent = s"qrr_${mode}_parent"
      val child  = s"qrr_${mode}_child"
      val query  = s"SELECT id, cls FROM $source"
      sql(s"CREATE TABLE $source (id INT, cls STRING) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1,'a'), (2,'a'), (3,'b')")
      sql(s"CREATE MATERIALIZED VIEW $parent $strict AS $query")
      sql(s"CREATE MATERIALIZED VIEW $child $strict AS $query")
      val oldId     = tableId(child)
      val parentKey = MvCommandHelper.metaName(metadata(parent).name)
      val session   = spark.newSession()
      val guard     = if (mode == "guarded") s" EXPECT QUERY HASH '$hash' IF EXISTS" else ""
      def run()     = session.sql(s"REFRESH MATERIALIZED VIEW $child$guard").collect().toList

      TestPools.withPool(1) { implicit ec =>
        val retry = RefreshMutex.withLock(parentKey) {
          val applied = new AtomicBoolean(false)
          val (stale, replacement) = RefreshMutex.withLock(s"default.$child") {
            val pending = queued(s"default.$child") {
              val thread = Thread.currentThread()
              CommandConcurrencyInjection.withBeforeRefreshApply {
                if (Thread.currentThread() == thread) applied.set(true)
              }(run())
            }
            dependencies(child) shouldBe empty
            sql(s"DROP MATERIALIZED VIEW $child")
            sql(s"CREATE MATERIALIZED VIEW $child $strict AS SELECT id, cls FROM $parent")
            tableId(child) should not be oldId
            dependencies(child) shouldBe Seq(parentKey)
            val before = state(child)
            // The parent is a fully published projection. No intermediate COUNT row is needed for this race.
            sql(s"DELETE FROM $source WHERE id=3")
            refreshMv(parent)
            assertMvCorrect(parent, query)
            pending -> before
          }
          val error = intercept[IllegalStateException](Await.result(stale, budget))
          error.getMessage should include("dependencies changed while acquiring locks")
          applied.get() shouldBe false
          state(child) shouldBe replacement
          assertMvCorrect(child, "SELECT * FROM VALUES (1,'a'),(2,'a'),(3,'b') AS t(id,cls)")
          queued(parentKey)(run())
        }
        val rows = Await.result(retry, budget)
        if (mode == "guarded") rows.head.getAs[String]("target_table_id") shouldBe tableId(child)
        else rows shouldBe empty
      }
      assertMvCorrect(child, query)
      metadata(child).changeWatermarks.values.toSet shouldBe Set(ChangeWatermark.DeltaVersion(mvDataVersion(parent)))
      val settled = state(child)
      run()
      state(child) shouldBe settled
    }
  }

  it("rejects a new incarnation with identical SQL and dependencies but allows progress on the same incarnation") {
    val source  = "qrr_source"
    val view    = "qrr_same"
    val query   = s"SELECT id FROM $source"
    val create  = s"CREATE MATERIALIZED VIEW $view $strict AS $query"
    val session = spark.newSession()
    sql(s"CREATE TABLE $source (id INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1)")
    sql(create)
    val oldId = tableId(view)
    TestPools.withPool(1) { implicit ec =>
      def waitForTarget() = queued(s"default.$view")(session.sql(s"REFRESH MATERIALIZED VIEW $view").collect())
      val (stale, replacement) = RefreshMutex.withLock(s"default.$view") {
        val pending = waitForTarget()
        sql(s"DROP MATERIALIZED VIEW $view")
        sql(create)
        tableId(view) should not be oldId
        dependencies(view) shouldBe empty
        sql(s"INSERT INTO $source VALUES (2)")
        pending -> state(view)
      }
      intercept[IllegalStateException](Await.result(stale, budget)).getMessage should include(
        "changed while acquiring locks"
      )
      state(view) shouldBe replacement
      assertMvCorrect(view, "SELECT 1 AS id")

      val retry = RefreshMutex.withLock(s"default.$view") {
        val waiting = waitForTarget()
        refreshMv(view)
        sql(s"INSERT INTO $source VALUES (3)")
        waiting
      }
      Await.result(retry, budget) shouldBe empty
      assertMvCorrect(view, query)
    }
  }
}
