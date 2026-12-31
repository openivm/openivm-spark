package org.openivm.spark.commands

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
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
import org.openivm.spark.parity.base.IvmParitySpecBase

import scala.collection.mutable

private[commands] trait ClockRefreshCost { self: IvmParitySpecBase =>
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

  protected final class Measurement(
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

  protected def measure(view: String)(refresh: => Unit): Measurement = {
    val log                      = DeltaLog.forTable(spark, mvDataLocation(view))
    def targetFiles: Set[String] = log.update().allFiles.select("path").collect().map(_.getString(0)).toSet
    val oldFiles                 = targetFiles
    val scans                    = new Reads
    val sc                       = spark.sparkContext
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(scans)
    val start = System.nanoTime()
    try {
      refresh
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
    new Measurement(view, readRows, readFiles, readBytes, addedRows, added.map(_.size).sum, added.length, elapsed)
  }

  protected def writeCostReport(name: String, measurements: Seq[Measurement]): Unit = {
    val report = Paths.get(s"target/$name-${spark.version}.tsv")
    Files.createDirectories(report.getParent)
    Files.write(
      report,
      ("view\trows_read\tfiles_read\tbytes_read\ttarget_rows_written\ttarget_bytes_written\ttarget_files_written\twall_ms\n" +
        measurements.map(_.tsv).mkString("\n")).getBytes(StandardCharsets.UTF_8)
    )
    ()
  }
}
