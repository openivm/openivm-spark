package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog}

import java.io.IOException
import java.util.concurrent.{CountDownLatch, TimeUnit}

import scala.concurrent.{Await, Future}
import scala.concurrent.ExecutionContext.Implicits.global
import scala.concurrent.duration._

class BackgroundPublicationCdfSpec extends LookupCacheTwins("background-publication") {
  override protected def sparkMaster: String = "local[4]"

  private val Key = FeatureGate.BackgroundPublicationEnabledKey

  private def background[A](body: => A): A = {
    spark.conf.set(Key, "true")
    try body
    finally spark.conf.unset(Key)
  }

  private def publications(): Seq[String] = sql("WAIT FOR PUBLICATIONS").collect().map(_.getString(0)).toSeq

  private def published(p: String): Unit = {
    assertMvCorrect(s"${p}_view", query(p))
    assertMvCorrect(s"${p}_out", query(p))
  }

  /** Runs `body` while the publications into `p`'s table wait. They go on when it calls its argument or ends. */
  private def held[A](p: String)(body: (() => Unit) => A): A = {
    val table  = PublishedTable.destinationLock(spark, TableIdentifier(s"${p}_view"), s"${p}_out")
    val locked = new CountDownLatch(1)
    val go     = new CountDownLatch(1)
    val holder = Future(RefreshMutex.withLock(table) { locked.countDown(); go.await(5L, TimeUnit.MINUTES) })
    locked.await()
    try body(() => go.countDown())
    finally {
      go.countDown()
      Await.ready(holder, 1.minute)
    }
  }

  private def withoutStorage[A](p: String)(body: => A): A =
    LookupCacheTwins.seeing { path =>
      if (path.toString.contains(s"${p}_out") && Thread.currentThread().getName.startsWith("openivm-publish-"))
        throw new IOException("no storage")
    }(body)

  /** Refreshes `p` while its table cannot be published. */
  private def refreshedOnly(p: String): Unit = withoutStorage(p) {
    refresh(p) shouldBe "incremental_executed"
    BackgroundPublication.awaitTables(spark, Seq(s"${p}_out"))
  }

  it("returns before the table is published, and lets the views that read the view refresh") {
    createPublished("bp_first")
    sql("CREATE MATERIALIZED VIEW bp_first_reader AS SELECT id, amount FROM bp_first_view WHERE amount > 50")
    change("bp_first")
    val before = spark.table("bp_first_out").collect().toSet
    background(held("bp_first") { go =>
      refresh("bp_first") shouldBe "incremental_executed"
      sql("REFRESH MATERIALIZED VIEW bp_first_reader")
      assertMvCorrect("bp_first_reader", "SELECT id, amount FROM bp_first_fact WHERE amount > 50")
      spark.table("bp_first_out").collect().toSet shouldBe before
      go()
      publications() shouldBe Seq("bp_first_view")
    })
    published("bp_first")
  }

  it("publishes each version of a view in turn") {
    createPublished("bp_turn")
    background(held("bp_turn") { go =>
      change("bp_turn")
      refresh("bp_turn")
      change("bp_turn")
      val next = Future(refresh("bp_turn"))
      an[java.util.concurrent.TimeoutException] should be thrownBy Await.ready(next, 3.seconds)
      go()
      Await.result(next, 5.minutes) shouldBe "incremental_executed"
      publications() should have size 2
    })
    published("bp_turn")
  }

  it("fails the wait while a table cannot be published, and publishes once it can") {
    createPublished("bp_fail")
    change("bp_fail")
    background(withoutStorage("bp_fail") {
      refresh("bp_fail") shouldBe "incremental_executed"
      the[IllegalStateException] thrownBy publications() should have message
        "1 published tables lack rows that their views have. The next refresh of each view publishes them. " +
        "bp_fail_view into bp_fail_out: no storage"
    })
    publications() shouldBe Seq("bp_fail_view")
    published("bp_fail")
  }

  it("publishes in the wait what a driver that stopped did not") {
    createPublished("bp_stop")
    change("bp_stop")
    background(refreshedOnly("bp_stop"))
    BackgroundPublication.forgetForTesting(spark)
    publications() shouldBe Seq("bp_stop_view")
    published("bp_stop")
  }

  it("publishes a view whose registration changed meanwhile") {
    createPublished("bp_gap")
    change("bp_gap")
    background(held("bp_gap") { _ =>
      refresh("bp_gap")
      val view = MvCatalog.lookup(spark, TableIdentifier("bp_gap_view")).get
      MvCatalog.updateProperties(spark, view.name, view.properties + ("bp_gap" -> "changed"))
    })
    publications() should have size 1
    published("bp_gap")
  }

  it("refuses a drop that would leave the table without rows of the view") {
    createPublished("bp_keep")
    change("bp_keep")
    background(refreshedOnly("bp_keep"))
    (the[IllegalStateException] thrownBy sql("DROP MATERIALIZED VIEW bp_keep_view")).getMessage should include(
      "bp_keep_view is not published into bp_keep_out yet"
    )
    publications() should have size 1
    sql("DROP MATERIALIZED VIEW bp_keep_view")
    assertMvCorrect("bp_keep_out", query("bp_keep"))
  }

  it("repairs a table that another writer changed") {
    createPublished("bp_repair")
    repeatRow("bp_repair_out")
    change("bp_repair")
    background {
      refresh("bp_repair")
      publications() should have size 1
    }
    published("bp_repair")
  }

  it("lets a drop wait for the publication") {
    createPublished("bp_drop")
    change("bp_drop")
    background(held("bp_drop") { go =>
      refresh("bp_drop")
      val drop = Future(sql("DROP MATERIALIZED VIEW bp_drop_view"))
      an[java.util.concurrent.TimeoutException] should be thrownBy Await.ready(drop, 3.seconds)
      go()
      Await.result(drop, 5.minutes)
      publications() should have size 1
    })
    assertMvCorrect("bp_drop_out", query("bp_drop"))
  }

  it("names the views that are still being published when the wait takes too long") {
    createPublished("bp_long")
    change("bp_long")
    background(held("bp_long") { _ =>
      refresh("bp_long")
      val hour = BackgroundPublication.waitMs
      BackgroundPublication.waitMs = 1000L
      try
        the[IllegalStateException] thrownBy publications() should have message
          "Publications still run after 1 seconds, of bp_long_view"
      finally BackgroundPublication.waitMs = hour
    })
    publications() shouldBe Seq("bp_long_view")
    published("bp_long")
  }

  it("refuses a handoff at the version before the publication it waited for") {
    createPublished("bp_hand")
    val head     = DeltaLog.forTable(spark, TableIdentifier("bp_hand_out")).update()
    val owner    = head.metadata.configuration("openivm.publication.generation")
    val previous = s"$owner@${head.metadata.id}@${head.version}"
    change("bp_hand")
    background(held("bp_hand") { go =>
      refresh("bp_hand")
      val next = Future(
        sql(
          "CREATE MATERIALIZED VIEW bp_hand_next TBLPROPERTIES ('openivm.publish.table'='bp_hand_out'," +
            s"'openivm.publish.previous'='$previous') AS ${query("bp_hand")}"
        )
      )
      an[java.util.concurrent.TimeoutException] should be thrownBy Await.ready(next, 3.seconds)
      go()
      (the[Exception] thrownBy Await.result(next, 5.minutes)).getMessage should include("version")
    })
    publications() should have size 1
    published("bp_hand")
  }

  it("lets a refresh that reads the table, OPTIMIZE and VACUUM wait for the publication") {
    createPublished("bp_wait")
    sql("CREATE MATERIALIZED VIEW bp_wait_reader AS SELECT id, amount FROM bp_wait_out")
    change("bp_wait")
    background(held("bp_wait") { go =>
      refresh("bp_wait")
      val waiting = Seq("REFRESH MATERIALIZED VIEW bp_wait_reader", "OPTIMIZE bp_wait_out", "VACUUM bp_wait_out")
        .map(statement => Future(sql(statement).collect()))
      Thread.sleep(3000L)
      waiting.exists(_.isCompleted) shouldBe false
      go()
      waiting.foreach(Await.result(_, 5.minutes))
      publications() should have size 1
    })
    published("bp_wait")
    assertMvCorrect("bp_wait_reader", "SELECT id, amount FROM bp_wait_fact")
  }

  it("fails the wait when another table took the place of the published one") {
    create("bp_taken", query("bp_taken"), ",'openivm.publish.table'='bp_taken_out'")
    change("bp_taken")
    background(held("bp_taken") { _ =>
      refresh("bp_taken") shouldBe "incremental_executed"
      sql("CREATE OR REPLACE TABLE bp_taken_out USING DELTA AS SELECT 1 AS id, 2 AS amount, 3 AS v")
    })
    (the[IllegalStateException] thrownBy publications()).getMessage should include("bp_taken_view into bp_taken_out")
  }

  it("publishes before it returns unless it is enabled") {
    createPublished("bp_off")
    change("bp_off")
    refresh("bp_off")
    publications() shouldBe empty
    published("bp_off")
  }
}
