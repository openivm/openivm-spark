package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, LookupCache, MvCatalog}

import java.util.concurrent.ConcurrentLinkedQueue

import scala.jdk.CollectionConverters._

/** A refresh after a rehearsal of it returns what it does without one. */
class RefreshRehearsalSpec extends LookupCacheTwins("refresh-rehearsal") {

  private def rehearse(p: String): Option[String] = {
    spark.conf.set(FeatureGate.LookupCacheEnabledKey, "true")
    RefreshMaterializedViewCommand(TableIdentifier(s"${p}_view")).rehearse(spark, () => false)
  }

  // A rehearsal leaves a log alone that changed less than two seconds ago.
  private def settle(): Unit = Thread.sleep(2100L)

  private def commitsRead(body: => Unit): Seq[String] = {
    val read = new ConcurrentLinkedQueue[String]()
    LookupCacheTwins.seeing(path => if (path.getName.matches("[0-9]{20}\\.json")) read.add(path.toString))(body)
    read.asScala.toSeq
  }

  private def after(name: String, setUp: String => Unit = create)(between: String => Unit)(
      refreshes: String => Seq[String] = p => Seq(refresh(p))
  ): Seq[String] =
    same(name, setUp = setUp) { p =>
      change(p)
      settle()
      if (p.endsWith("_on")) rehearse(p) should not be empty
      between(p)
      refreshes(p)
    }

  it("leaves the refresh no commit of a source to read") {
    val p = "rr_warm"
    create(p)
    change(p)
    settle()
    rehearse(p) should not be empty
    try commitsRead(refresh(p) shouldBe "incremental_executed").filter(_.matches(".*_(fact|dim)/.*")) shouldBe empty
    finally spark.conf.unset(FeatureGate.LookupCacheEnabledKey)
    assertMvCorrect(s"${p}_view", query(p))
  }

  it("changes nothing") {
    val p = "rr_still"
    createPublished(p)
    change(p)
    foreign(p)
    settle()
    def state = (
      Seq(s"${p}_fact", s"${p}_dim", s"${p}_out").map(table => sql(s"DESCRIBE HISTORY $table").count()),
      MvCatalog.lookup(spark, TableIdentifier(s"${p}_view")),
      MvCatalog.list(spark).size
    )
    val before = state
    scala.util.Try(rehearse(p))
    spark.conf.unset(FeatureGate.LookupCacheEnabledKey)
    state shouldBe before
  }

  it("does not hide a later commit")(after("later")(change)() shouldBe Seq("incremental_executed"))

  it("does not hide another table at the same path")(after("again")(again)() should have size 1)

  it("does not lend a right that was taken since") {
    after("denied")(_ => ()) { p =>
      Seq(LookupCacheTwins.withoutRights(s"${p}_dim")(refresh(p)), refresh(p))
    }.head should include("No rights")
  }

  it("ends before it asks whether the changes cancel out") {
    same("zero") { p =>
      sql(s"INSERT INTO ${p}_fact VALUES (900, 1, 5)")
      sql(s"DELETE FROM ${p}_fact WHERE id = 900")
      settle()
      if (p.endsWith("_on")) rehearse(p) should not be empty
      Seq(refresh(p))
    } shouldBe Seq("cdf_net_zero_skip")
  }

  it("keeps no log that changed just now") {
    val p = "rr_young"
    create(p)
    change(p)
    rehearse(p).get should include("has just changed")
    spark.conf.unset(FeatureGate.LookupCacheEnabledKey)
  }

  it("reads again what another thread was stopped at") {
    val read    = LookupCache.once[String]("rr-stopped", 1L) { Thread.sleep(200L); throw new InterruptedException }._1
    val another = new Thread(() => try read.run() catch { case _: InterruptedException => () })
    another.start()
    Thread.sleep(50L)
    read.answer() shouldBe None
    another.join()
  }
}
