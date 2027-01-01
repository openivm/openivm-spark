package org.openivm.spark.commands

import org.apache.spark.scheduler.{SparkListener, SparkListenerStageSubmitted}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable

/** A refresh caches the few keys that changed and reads them several times. Cached with one block per shuffle
  * partition, each read runs a task per block. Each case counts the stages over such a cache with a task per
  * shuffle partition, first in a session that forbids Spark to coalesce cached plans. Spark 3.5 coalesces none,
  * whatever the session says, so there the refresh caches the output of an ordinary query, which no session forbids.
  */
class SmallKeyCacheTasksSpec extends IvmParitySpecBase("small-key-cache-tasks") with CdfMode {
  private val Partitions  = 64
  private val CoalesceKey = "spark.sql.optimizer.canChangeCachedPlanOutputPartitioning"

  override protected def extraSparkConf: Map[String, String] = Map(
    // Keep both runs on the distributed cache path. A tiny local repair can otherwise avoid
    // the shuffle altogether, even when Spark cannot coalesce a cached plan.
    "spark.sql.files.openCostInBytes"    -> "1",
    "spark.sql.session.timeZone"         -> "UTC",
    "spark.sql.shuffle.partitions"       -> Partitions.toString,
    "spark.sql.adaptive.enabled"         -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val wide = mutable.Buffer.empty[String]

  private lazy val listener: SparkListener = {
    val l = new SparkListener {
      override def onStageSubmitted(e: SparkListenerStageSubmitted): Unit = {
        val cached = e.stageInfo.rddInfos.filter(r => r.storageLevel.useMemory && !r.name.contains("Delta Table State"))
        if (cached.nonEmpty && e.stageInfo.numTasks >= Partitions)
          wide.synchronized(wide += s"${e.stageInfo.numTasks} tasks over ${cached.map(_.name.take(80)).mkString(", ")}")
      }
    }
    spark.sparkContext.addSparkListener(l)
    l
  }

  /** The stages of `view`'s refresh that ran a task per shuffle partition over a cache. */
  private def wideStages(view: String): Seq[String] = {
    listener
    org.apache.spark.OpenIvmCostCountBus.drain(spark.sparkContext)
    wide.synchronized(wide.clear())
    refreshMv(view)
    org.apache.spark.OpenIvmCostCountBus.drain(spark.sparkContext)
    wide.synchronized(wide.toList)
  }

  // Other views read each view, so its refresh publishes its changes. A refresh under other SQL settings than its view
  // was created with recomputes the view.
  private def check(name: String, upstream: Seq[String], query: String, plain: String)(change: Int => Unit): Unit = {
    def refreshed(view: String, round: Int): Seq[String] = {
      sql(s"CREATE MATERIALIZED VIEW $view AS $query")
      sql(s"CREATE MATERIALIZED VIEW ${view}_count AS SELECT k, COUNT(*) AS n FROM $view GROUP BY k")
      IvmParitySpecBase.keepCompiledProgram(spark, view)
      change(round)
      upstream.foreach(refreshMv)
      val stages = wideStages(view)
      assertMvCorrect(view, plain)
      stages
    }
    spark.conf.set(CoalesceKey, "false")
    try {
      val forbidden = refreshed(s"${name}_wide", 1)
      if (spark.version.startsWith("3.")) forbidden shouldBe empty else forbidden should not be empty
    } finally spark.conf.unset(CoalesceKey)
    refreshed(name, 2) shouldBe empty
  }

  it("reads the changed keys of a union of joins without a task per shuffle partition") {
    sql("CREATE TABLE facts (id BIGINT, k STRING, day DATE, ts TIMESTAMP) USING DELTA")
    sql("CREATE TABLE members (k STRING, mode STRING) USING DELTA")
    sql(
      "INSERT INTO facts SELECT id, CONCAT('k', id % 40), DATE'2002-01-01', TIMESTAMP'2002-01-02 03:00:00' FROM range(2000)"
    )
    sql("INSERT INTO members SELECT CONCAT('k', id), IF(id % 2 = 0, 'observed', 'reported') FROM range(40)")
    sql("CREATE MATERIALIZED VIEW raw_facts AS SELECT * FROM facts")
    sql("CREATE MATERIALIZED VIEW eligible AS SELECT k, mode FROM members")
    def query(facts: String, members: String) =
      s"""SELECT f.k, f.day AS d, f.ts, f.id FROM $facts f INNER JOIN $members m ON f.k = m.k WHERE m.mode = 'observed'
         |UNION ALL
         |SELECT f.k, CAST(f.ts AS DATE) AS d, f.ts, f.id FROM $facts f INNER JOIN $members m ON f.k = m.k
         |WHERE m.mode = 'reported'""".stripMargin
    check("status", Seq("raw_facts", "eligible"), query("raw_facts", "eligible"), query("facts", "members")) { round =>
      sql(s"UPDATE members SET mode = 'reported' WHERE k = 'k${2 * round}'")
      sql(s"INSERT INTO facts SELECT 5000 + $round, 'k3', DATE'2002-02-01', TIMESTAMP'2002-02-02 03:00:00'")
      ()
    }
  }

  it("reads the changed keys of a latest-row view without a task per shuffle partition") {
    sql("CREATE TABLE readings (id BIGINT, k STRING, v INT, ts TIMESTAMP) USING DELTA")
    sql(
      """INSERT INTO readings SELECT id, CONCAT('k', id % 400), CAST(id AS INT),
        |  TIMESTAMP'2002-01-01 00:00:00' + make_interval(0, 0, 0, 0, 0, CAST(id AS INT), 0) FROM range(4000)""".stripMargin
    )
    sql("CREATE MATERIALIZED VIEW raw_readings AS SELECT * FROM readings")
    def query(readings: String) =
      s"""SELECT DISTINCT k, FIRST_VALUE(v, TRUE) OVER (PARTITION BY k ORDER BY ts DESC, id DESC, v DESC
         |  ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS v FROM $readings""".stripMargin
    check("latest", Seq("raw_readings"), query("raw_readings"), query("readings")) { round =>
      sql(
        s"INSERT INTO readings SELECT 9000 + id, CONCAT('k', id), 7, TIMESTAMP'2003-01-0$round 00:00:00' FROM range(5)"
      )
      sql(s"DELETE FROM readings WHERE id = ${3990 + round}")
      ()
    }
  }
}
