package org.openivm.spark.commands

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.time.Instant
import java.util.concurrent.atomic.AtomicLong

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerTaskEnd}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.util.DeltaFileOperations
import org.apache.spark.sql.execution.SparkPlanInfo
import org.apache.spark.sql.execution.ui.{
  SparkListenerDriverAccumUpdates,
  SparkListenerSQLAdaptiveExecutionUpdate,
  SparkListenerSQLExecutionStart
}
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable

class SlidingClockCostSpec extends IvmParitySpecBase("sliding-clock-cost") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"         -> "UTC",
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private final class Reads extends SparkListener {
    val rows                = new AtomicLong()
    val bytes               = new AtomicLong()
    private val fileMetrics = mutable.Set.empty[Long]
    private val values      = mutable.Map.empty[Long, Long]
    private def register(plan: SparkPlanInfo): Unit = {
      plan.metrics.filter(_.name == "number of files read").foreach(m => fileMetrics += m.accumulatorId)
      plan.children.foreach(register)
    }
    override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
      Option(event.taskMetrics).foreach { metrics =>
        rows.addAndGet(metrics.inputMetrics.recordsRead)
        bytes.addAndGet(metrics.inputMetrics.bytesRead)
      }
    override def onOtherEvent(event: SparkListenerEvent): Unit = synchronized {
      event match {
        case start: SparkListenerSQLExecutionStart           => register(start.sparkPlanInfo)
        case update: SparkListenerSQLAdaptiveExecutionUpdate => register(update.sparkPlanInfo)
        case update: SparkListenerDriverAccumUpdates =>
          update.accumUpdates.foreach { case (id, value) => values.update(id, value) }
        case _ => ()
      }
    }
    def files: Long = synchronized { fileMetrics.toSeq.map(id => values.getOrElse(id, 0L)).sum }
  }

  private final class Measurement(
      view: String,
      val rowsRead: Long,
      filesRead: Long,
      bytesRead: Long,
      rowsWritten: Long,
      bytesWritten: Long,
      targetFilesWritten: Int,
      wallMs: Long
  ) {
    def tsv: String =
      Seq(view, rowsRead, filesRead, bytesRead, rowsWritten, bytesWritten, targetFilesWritten, wallMs).mkString("\t")
  }

  it("reads only boundary partitions for a clock-only projection instead of its long window") {
    val source = "slcost_source"
    val policy = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    val clock  = "current_timestamp()"
    val hash   = "4b692b649ba7489c57211529d35ce04c"
    val query = s"""SELECT id,stamp FROM $source $policy
      |WHERE ym BETWEEN date_format($clock - INTERVAL 89 DAYS,'yyyyMM') AND date_format($clock,'yyyyMM')
      |AND stamp BETWEEN $clock - INTERVAL 89 DAYS AND $clock""".stripMargin
    sql(s"""CREATE TABLE $source USING DELTA PARTITIONED BY (ym,stamp) AS
      |SELECT id,cast(date_add(DATE '2026-01-01',cast(id % 92 AS INT)) AS TIMESTAMP) AS stamp,
      |date_format(date_add(DATE '2026-01-01',cast(id % 92 AS INT)),'yyyyMM') AS ym FROM range(92000)""".stripMargin)
    val views = Seq("slcost_compare", "slcost_slide")
    views.foreach { view =>
      EvaluationClock.withFixedClock(Instant.parse("2026-03-31T00:00:00Z")) {
        sql(s"""CREATE MATERIALIZED VIEW $view USING DELTA
          |TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')
          |PARTITIONED BY (stamp)
          |REFRESH POLICY INCREMENTAL STRICT AS $query""".stripMargin).collect()
      }
    }
    val measurements = views.zipWithIndex.map { case (view, index) =>
      val log                      = DeltaLog.forTable(spark, mvDataLocation(view))
      def targetFiles: Set[String] = log.update().allFiles.select("path").collect().map(_.getString(0)).toSet
      val oldFiles                 = targetFiles
      val scans                    = new Reads
      val sc                       = spark.sparkContext
      OpenIvmCostCountBus.drain(sc)
      sc.addSparkListener(scans)
      val start = System.nanoTime()
      try {
        MvCommandHelper.withSessionConf(
          spark,
          Map(FeatureGate.ClockWindowClockDeltaEnabledKey -> (index == 1).toString)
        ) {
          EvaluationClock.withFixedClock(Instant.parse("2026-04-01T00:00:00Z")) {
            sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").collect()
          }
        }
        OpenIvmCostCountBus.drain(sc)
      } finally {
        sc.removeSparkListener(scans)
      }
      val elapsed   = (System.nanoTime() - start) / 1000000L
      val readRows  = scans.rows.get()
      val readFiles = scans.files
      val readBytes = scans.bytes.get()
      val added     = log.update().allFiles.collect().filterNot(file => oldFiles(file.path))
      val addedRows =
        if (added.isEmpty) 0L
        else
          spark.read
            .parquet(
              added.toIndexedSeq.map(file =>
                DeltaFileOperations.absolutePath(log.dataPath.toString, file.path).toString
              ): _*
            )
            .count()
      val result =
        new Measurement(view, readRows, readFiles, readBytes, addedRows, added.map(_.size).sum, added.length, elapsed)
      assertMvCorrect(view, query.replace(policy, "").replace(clock, "TIMESTAMP '2026-04-01 00:00:00'"))
      result
    }
    val report = Paths.get(s"target/sliding-clock-cost-${spark.version}.tsv")
    Files.createDirectories(report.getParent)
    Files.write(
      report,
      ("view\trows_read\tfiles_read\tbytes_read\ttarget_rows_written\ttarget_bytes_written\ttarget_files_written\twall_ms\n" +
        measurements.map(_.tsv).mkString("\n")).getBytes(StandardCharsets.UTF_8)
    )
    val before = measurements.head.rowsRead
    val after  = measurements.last.rowsRead
    val steps = RefreshProfileCatalog
      .scanAll(spark)
      .filter(r =>
        r.viewName
          .endsWith("slcost_slide") && (r.stepName.startsWith("clock_window") || r.stepName == "stored_rows_proof")
      )
      .map(r => r.stepName -> r.detail)
    withClue((measurements.map(_.tsv), steps)) { after should be < before / 4L }
  }
}
