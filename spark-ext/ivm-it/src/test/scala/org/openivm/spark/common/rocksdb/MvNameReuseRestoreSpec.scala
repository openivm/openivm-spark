package org.openivm.spark.common.rocksdb

import java.io.IOException
import java.util.concurrent.atomic.AtomicBoolean

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata}

/** A materialized view child of a managed parent dropped and re-created under its name while asynchronous state
  * publications are lost (#271, Specular MC-1). The re-CREATE publishes the DROP first, so a restored row never
  * names a dropped generation over the new one.
  */
class MvNameReuseRestoreSpec extends StreamingDependencySpecBase("mv-name-reuse") {
  private def tableId(name: String): Option[String] =
    MvCatalog.lookupStored(spark, TableIdentifier(name)).flatMap(_.properties.get(MvMetadata.TargetDeltaTableIdKey))

  private def setup(prefix: String): String = {
    sql(s"CREATE TABLE ${prefix}_orders USING DELTA AS SELECT id, id * 10 AS amt FROM range(5)")
    sql(s"CREATE MATERIALIZED VIEW ${prefix}_p AS SELECT id, amt FROM ${prefix}_orders").collect()
    sql(s"CREATE MATERIALIZED VIEW ${prefix}_c AS SELECT id, amt FROM ${prefix}_p").collect()
    runStream(s"CREATE STREAMING TABLE ${prefix}_s AS SELECT id FROM STREAM ${prefix}_p")
    drain()
    tableId(s"${prefix}_c").get
  }

  private def create(prefix: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW ${prefix}_c AS SELECT id, amt FROM ${prefix}_p").collect()

  private def refusedCreate(prefix: String): Unit = {
    val failure = intercept[Exception](create(prefix))
    Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).exists(_.isInstanceOf[IOException]) shouldBe
      true
    spark.catalog.tableExists(s"${prefix}_c") shouldBe false
  }

  private def exactThroughParentDrop(prefix: String): Unit = {
    assertMvCorrect(s"${prefix}_c", s"SELECT id, amt FROM ${prefix}_p")
    sql(s"INSERT INTO ${prefix}_orders VALUES (7, 70)")
    refreshMv(s"${prefix}_p")
    refreshMv(s"${prefix}_c")
    assertMvCorrect(s"${prefix}_c", s"SELECT id, amt FROM ${prefix}_p")
    val live = tableId(s"${prefix}_c")
    restore()
    tableId(s"${prefix}_c") shouldBe live
    refreshMv(s"${prefix}_c")
    assertMvCorrect(s"${prefix}_c", s"SELECT id, amt FROM ${prefix}_p")
    sql(s"DROP MATERIALIZED VIEW ${prefix}_p CASCADE").collect()
    Seq("p", "c").foreach(suffix => tableId(s"${prefix}_$suffix") shouldBe None)
    Seq("p", "c", "s").foreach(suffix => spark.catalog.tableExists(s"${prefix}_$suffix") shouldBe false)
  }

  it("refuses a re-CREATE until the lost DROP is published and recovers the name after a restart") {
    val dropped = setup("mnr_lost")
    loseAsyncPublications {
      sql("DROP MATERIALIZED VIEW mnr_lost_c").collect()
      refusedCreate("mnr_lost")
    }
    restore()
    tableId("mnr_lost_c") shouldBe Some(dropped)
    intercept[Exception](refreshMv("mnr_lost_c"))
    spark.catalog.tableExists("mnr_lost_c") shouldBe false
    sql("DROP MATERIALIZED VIEW mnr_lost_c").collect()
    tableId("mnr_lost_c") shouldBe None
    create("mnr_lost")
    tableId("mnr_lost_c").get should not be dropped
    exactThroughParentDrop("mnr_lost")
  }

  it("retries a refused re-CREATE on the same driver") {
    val dropped = setup("mnr_retry")
    loseAsyncPublications {
      sql("DROP MATERIALIZED VIEW mnr_retry_c").collect()
      refusedCreate("mnr_retry")
    }
    create("mnr_retry")
    tableId("mnr_retry_c").get should not be dropped
    exactThroughParentDrop("mnr_retry")
  }

  it("publishes the DROP before a re-CREATE whose own publication is lost") {
    setup("mnr_fence")
    drain()
    val caller = Thread.currentThread()
    val lost   = new AtomicBoolean()
    spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "true")
    // One failed asynchronous pass parks the re-CREATE's publication; discarding it models a driver lost before any
    // retry or session-end drain could publish it.
    spark.conf.set(FeatureGate.StateSyncAsyncRetryMaxAttemptsKey, "1")
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() =>
      if (Thread.currentThread() ne caller) {
        lost.set(true)
        throw new IOException("injected async failure before marker rename")
      }
    )
    try {
      sql("DROP MATERIALIZED VIEW mnr_fence_c").collect()
      create("mnr_fence")
      drain()
      OpenIvmStateSync.pendingPublicationCountForTesting should be > 0
    } finally {
      OpenIvmStateSync.discardPendingPublicationsForTesting()
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
      spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "false")
      spark.conf.unset(FeatureGate.StateSyncAsyncRetryMaxAttemptsKey)
    }
    lost.get() shouldBe true
    restore()
    tableId("mnr_fence_c") shouldBe None
    // A load whose protection was never published stays unadoptable, as for any lost intercept CREATE.
    intercept[Exception](create("mnr_fence")).getMessage should include("unprotected intercept CREATE")
    sql("INSERT INTO mnr_fence_orders VALUES (7, 70)")
    refreshMv("mnr_fence_p")
    assertMvCorrect("mnr_fence_p", "SELECT id, amt FROM mnr_fence_orders")
  }
}
