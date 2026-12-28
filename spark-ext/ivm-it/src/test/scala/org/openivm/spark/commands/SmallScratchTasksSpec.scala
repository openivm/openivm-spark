package org.openivm.spark.commands

import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerJobStart, SparkListenerTaskEnd}
import org.apache.spark.sql.execution.ui.{SparkListenerSQLExecutionEnd, SparkListenerSQLExecutionStart}
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable

/** A view delta of a few rows is read by its MERGE as rows the driver holds. Cached as its plan computed it, a delta
  * keeps one block per partition of a union of joins, and each pass of the MERGE runs a task per block. Each case
  * counts the tasks of the jobs that start while the view's MERGE runs, after inserts, updates and deletes.
  */
class SmallScratchTasksSpec extends IvmParitySpecBase("small-scratch-tasks") with CdfMode {
  private val Partitions = 16

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.buffer.pageSize"                -> "1m",
    "spark.sql.session.timeZone"           -> "UTC",
    "spark.sql.shuffle.partitions"         -> Partitions.toString,
    "spark.sql.adaptive.enabled"           -> "true",
    "spark.sql.autoBroadcastJoinThreshold" -> "10485760",
    FeatureGate.ProfileRefreshKey          -> "true",
    FeatureGate.StateSyncAsyncEnabledKey   -> "false"
  )

  private val merges = mutable.Set.empty[Long]
  private val stages = mutable.Set.empty[Int]
  private var tasks  = 0
  private var ran    = 0

  private lazy val listener: SparkListener = {
    val l = new SparkListener {
      override def onJobStart(e: SparkListenerJobStart): Unit =
        merges.synchronized(if (merges.nonEmpty) stages ++= e.stageIds)
      override def onTaskEnd(e: SparkListenerTaskEnd): Unit =
        merges.synchronized(if (stages(e.stageId)) tasks += 1)
      override def onOtherEvent(e: SparkListenerEvent): Unit = e match {
        case s: SparkListenerSQLExecutionStart if s.physicalPlanDescription.contains("Execute MergeIntoCommand") =>
          merges.synchronized {
            merges += s.executionId
            ran += 1
          }
        case s: SparkListenerSQLExecutionEnd => merges.synchronized(merges -= s.executionId)
        case _                               => ()
      }
    }
    spark.sparkContext.addSparkListener(l)
    l
  }

  /** The MERGEs the refresh of `view` ran, and the tasks they ran. */
  private def mergeTasks(view: String): (Int, Int) = {
    listener
    org.apache.spark.OpenIvmCostCountBus.drain(spark.sparkContext)
    merges.synchronized {
      stages.clear()
      tasks = 0
      ran = 0
    }
    refreshMv(view)
    org.apache.spark.OpenIvmCostCountBus.drain(spark.sparkContext)
    merges.synchronized((ran, tasks))
  }

  private def localized(view: String): Int =
    RefreshProfileCatalog
      .scanAll(spark)
      .count(s =>
        s.stepName == "fused_scratch_local" && s.viewName.split('.').last.stripPrefix("`").stripSuffix("`") == view
      )

  private def load(from: Int, to: Int): Unit = {
    sql(
      s"""INSERT INTO events SELECT id, id % 50, DATE'2002-01-01' + CAST(id % 30 AS INT),
         |  TIMESTAMP'2002-01-01 00:00:00' + make_interval(0, 0, 0, CAST(id % 28 AS INT), CAST(id % 24 AS INT), 0, 0),
         |  CAST(id % 7 AS INT)
         |FROM range($from, $to)""".stripMargin
    )
    ()
  }

  private def status(rows: String, members: String) =
    s"""SELECT r.key, r.day AS effective_date, r.obs, r.val FROM $rows r
       |INNER JOIN $members e ON r.key = e.key WHERE e.mode = 'observed'
       |UNION ALL
       |SELECT r.key, CAST(r.obs AS DATE) AS effective_date, r.obs, r.val FROM $rows r
       |INNER JOIN $members e ON r.key = e.key WHERE e.mode = 'reported'""".stripMargin

  private def units(rows: String) =
    s"SELECT effective_date, COUNT(*) AS members, SUM(val) AS units FROM $rows GROUP BY effective_date"

  it("merges a small delta of a union of joins without a task per partition of its plan") {
    sql("CREATE TABLE events (id BIGINT, key BIGINT, day DATE, obs TIMESTAMP, val INT) USING DELTA")
    sql("CREATE TABLE members (key BIGINT, mode STRING) USING DELTA")
    load(0, 2000)
    sql(
      """INSERT INTO members SELECT id, CASE WHEN id % 3 = 0 THEN 'observed' WHEN id % 3 = 1 THEN 'reported'
        |  ELSE 'none' END FROM range(40)""".stripMargin
    )
    sql("CREATE MATERIALIZED VIEW raw_status AS SELECT * FROM events")
    sql("CREATE MATERIALIZED VIEW eligible AS SELECT key, mode FROM members")
    sql(s"CREATE MATERIALIZED VIEW eligible_status AS ${status("raw_status", "eligible")}")
    sql(s"CREATE MATERIALIZED VIEW daily AS ${units("eligible_status")}")
    // A refresh recomputes a view whose load took less time than its program would, so a slow analysis could skip it.
    IvmParitySpecBase.keepCompiledProgram(spark, "eligible_status")

    // Exercise the compiled scratch MERGE rather than the timing-dependent recompute-and-diff alternative.
    IvmParitySpecBase.keepCompiledProgram(spark, "eligible_status")

    val changes = Seq[(String, () => Unit)](
      "inserts and updates" -> (() => {
        load(2000, 2020)
        sql("UPDATE members SET mode = 'reported' WHERE key = 3")
        sql("INSERT INTO members VALUES (41, 'observed'), (42, 'reported'), (NULL, 'reported')")
        ()
      }),
      "updates" -> (() => { sql("UPDATE members SET mode = 'observed' WHERE key IN (4, 5)"); () }),
      "deletes" -> (() => {
        sql("DELETE FROM members WHERE key = 6")
        sql("DELETE FROM events WHERE id % 97 = 3")
        ()
      })
    )
    changes.foreach { case (change, apply) =>
      apply()
      refreshMv("raw_status")
      refreshMv("eligible")
      val before       = localized("eligible_status")
      val (ran, tasks) = mergeTasks("eligible_status")
      refreshMv("daily")
      info(s"after $change: $ran MERGE, $tasks tasks")
      withClue(s"after $change: ") {
        ran should be > 0
        localized("eligible_status") shouldBe before + 1
        // Fewer than two passes over one shuffle's partitions.
        tasks should be < 2 * Partitions
        assertMvCorrect("eligible_status", status("events", "members"))
        assertMvCorrect("daily", units(s"(${status("events", "members")})"))
      }
    }
  }
}
