package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate

import scala.jdk.CollectionConverters._

class LookAheadSpec extends LookupCacheTwins("look-ahead") {

  private def chain(p: String): Unit = {
    sql(s"CREATE TABLE ${p}_fact USING DELTA AS SELECT id, id % 4 AS k, id * 10 AS amount FROM range(20)")
    sql(s"CREATE MATERIALIZED VIEW ${p}_first AS SELECT id, k, amount FROM ${p}_fact WHERE id > 1")
    sql(s"CREATE MATERIALIZED VIEW ${p}_second AS SELECT k, SUM(amount) AS total FROM ${p}_first GROUP BY k")
  }

  private def refreshed(views: String*): Unit = views.foreach(view => sql(s"REFRESH MATERIALIZED VIEW $view"))

  private def looking[A](body: => A): A = {
    val keys = Seq(FeatureGate.LookupCacheEnabledKey, FeatureGate.LookAheadEnabledKey)
    keys.foreach(spark.conf.set(_, "true"))
    try body
    finally keys.foreach(spark.conf.unset)
  }

  private def workers = Thread.getAllStackTraces.keySet.asScala.count(_.getName.startsWith("openivm-look-ahead"))

  it("starts nothing unless it is enabled") {
    chain("la_off")
    spark.conf.set(FeatureGate.LookupCacheEnabledKey, "true")
    try refreshed("la_off_first", "la_off_second")
    finally spark.conf.unset(FeatureGate.LookupCacheEnabledKey)
    workers shouldBe 0
  }

  it("rehearses a view once what it reads has refreshed, and again only after its own refresh") {
    chain("la_due")
    looking {
      sql("INSERT INTO la_due_fact VALUES (100, 1, 7)")
      refreshed("la_due_first")
      LookAhead.rehearsedForTesting(spark) shouldBe Set("default.la_due_second")
      refreshed("la_due_second")
      LookAhead.rehearsedForTesting(spark) shouldBe empty
      sql("INSERT INTO la_due_fact VALUES (101, 1, 7)")
      refreshed("la_due_first")
      LookAhead.rehearsedForTesting(spark) shouldBe Set("default.la_due_second")
      refreshed("la_due_second")
    }
    assertMvCorrect("la_due_second", "SELECT k, SUM(amount) AS total FROM la_due_fact WHERE id > 1 GROUP BY k")
  }

  it("leaves a refresh alone when its rehearsal fails") {
    chain("la_fail")
    looking {
      sql("INSERT INTO la_fail_fact VALUES (100, 1, 7)")
      LookupCacheTwins.seeing { path =>
        if (Thread.currentThread().getName.startsWith("openivm-look-ahead")) throw new java.io.IOException(s"$path")
      }(refreshed("la_fail_first", "la_fail_second"))
    }
    assertMvCorrect("la_fail_second", "SELECT k, SUM(amount) AS total FROM la_fail_fact WHERE id > 1 GROUP BY k")
  }
}
