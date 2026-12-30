package org.openivm.spark.commands

import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerJobStart}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{AddFile, CommitInfo}
import org.apache.spark.sql.execution.ui.{SparkListenerSQLExecutionEnd, SparkListenerSQLExecutionStart}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable

/** A compiled MERGE into a view of a few megabytes rewrites the files it touches. With deletion vectors Delta runs
  * the MERGE source once more to mark the rows it replaces, which on a small view costs more jobs than the rewrite
  * saves. Each case counts the Spark jobs that start while the view's MERGE runs, after inserts, updates and deletes.
  */
class SmallTargetMergeJobsSpec extends IvmParitySpecBase("small-target-merge-jobs") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map("spark.sql.session.timeZone" -> "UTC")

  // Jobs the MERGE into a small grouped view may run: its scans' file listings, the join that finds the files to
  // rewrite, and the write. The deletion-vector pass ran more.
  private val GroupedCeiling = 12

  // The same for a join projection whose rows were retracted.
  private val ProjectionCeiling = 7

  private val merges = mutable.Set.empty[Long]
  private var jobs   = 0
  private var ran    = 0

  private lazy val listener: SparkListener = {
    val l = new SparkListener {
      override def onJobStart(e: SparkListenerJobStart): Unit =
        merges.synchronized(if (merges.nonEmpty) jobs += 1)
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

  /** Whether the refresh of `view` ran a MERGE, and the Spark jobs that started while one ran. */
  private def mergeJobs(view: String): (Boolean, Int) = {
    listener
    org.apache.spark.OpenIvmCostCountBus.drain(spark.sparkContext)
    merges.synchronized {
      jobs = 0
      ran = 0
    }
    refreshMv(view)
    org.apache.spark.OpenIvmCostCountBus.drain(spark.sparkContext)
    merges.synchronized((ran > 0, jobs))
  }

  /** Files with a deletion vector that the view's MERGE commits added. */
  private def mergedDeletionVectors(view: String): Int =
    DeltaLog
      .forTable(spark, mvDataLocation(view))
      .getChanges(0L, failOnDataLoss = false)
      .filter(_._2.exists { case c: CommitInfo => c.operation == "MERGE"; case _ => false })
      .map(_._2.count { case a: AddFile => a.deletionVector != null; case _ => false })
      .sum

  private def load(from: Int, to: Int): Unit =
    sql(
      s"""INSERT INTO history SELECT DATE'2002-01-01' + CAST(id % 9 AS INT),
         |  CASE WHEN id % 2 = 0 THEN 'store' ELSE 'web' END, concat('r', id % 3), id % 40, CAST(id % 7 AS DOUBLE)
         |FROM range($from, $to)""".stripMargin
    )

  private val changes = Seq[(String, () => Unit)](
    "inserts" -> (() => load(400, 440)),
    "updates" -> (() => { sql("UPDATE history SET units = units + 2 WHERE member % 8 = 1"); () }),
    "deletes" -> (() => { sql("DELETE FROM history WHERE member = 3 AND day = DATE'2002-01-04'"); () })
  )

  private def grouped(source: String) =
    s"SELECT channel, SUM(COALESCE(units, 0)) AS units FROM $source WHERE role = 'r1' GROUP BY channel"

  private def joined(dates: String, rows: String) =
    s"SELECT d.day, h.member, h.units FROM $dates d INNER JOIN $rows h ON h.day = d.day WHERE d.lag < 7"

  it("merges into small views without a deletion-vector pass") {
    sql("CREATE TABLE history (day DATE, channel STRING, role STRING, member BIGINT, units DOUBLE) USING DELTA")
    sql("CREATE TABLE dates (day DATE, lag INT) USING DELTA")
    sql("INSERT INTO dates SELECT DATE'2002-01-01' + CAST(id AS INT), CAST(id AS INT) FROM range(12)")
    load(0, 400)
    sql("CREATE MATERIALIZED VIEW history_rows REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM history")
    sql("CREATE MATERIALIZED VIEW date_rows REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM dates")
    sql(s"CREATE MATERIALIZED VIEW alloc REFRESH POLICY INCREMENTAL STRICT AS ${grouped("history_rows")}")
    sql(s"CREATE MATERIALIZED VIEW recent REFRESH POLICY INCREMENTAL STRICT AS ${joined("date_rows", "history_rows")}")
    val counted = changes.map { case (change, apply) =>
      apply()
      refreshMv("history_rows")
      val (groupedMerge, groupedJobs)       = mergeJobs("alloc")
      val (projectionMerge, projectionJobs) = mergeJobs("recent")
      info(s"after $change: MERGE jobs alloc $groupedJobs recent $projectionJobs")
      withClue(s"after $change: ") {
        groupedMerge shouldBe true
        assertMvCorrect("alloc", grouped("history"))
        assertMvCorrect("recent", joined("dates", "history"))
      }
      (change, groupedJobs, projectionMerge, projectionJobs)
    }
    // Updates and deletes retract rows, which the projection applies with a MERGE.
    counted.count(_._3) should be >= 2
    counted.foreach { case (change, groupedJobs, _, projectionJobs) =>
      withClue(s"after $change: ") {
        groupedJobs should be <= GroupedCeiling
        projectionJobs should be <= ProjectionCeiling
      }
    }
    mergedDeletionVectors("alloc") shouldBe 0
    mergedDeletionVectors("recent") shouldBe 0
  }
}
