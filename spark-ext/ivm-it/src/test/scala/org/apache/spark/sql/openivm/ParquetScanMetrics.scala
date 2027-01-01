package org.apache.spark.sql.openivm

import java.util.concurrent.ConcurrentLinkedQueue

import org.apache.hadoop.fs.Path
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd

object ParquetScanMetrics {
  def measure(spark: SparkSession, tablePath: Path)(run: => Unit): (Long, Long) = {
    val path    = tablePath.toUri.getPath
    val metrics = new ConcurrentLinkedQueue[(Long, Long)]
    def scans(plan: SparkPlan): Seq[FileSourceScanExec] = plan match {
      case scan: FileSourceScanExec        => Seq(scan)
      case adaptive: AdaptiveSparkPlanExec => scans(adaptive.executedPlan)
      case stage: QueryStageExec           => scans(stage.plan)
      case other                           => other.children.flatMap(scans)
    }
    val listener = new SparkListener {
      override def onOtherEvent(e: SparkListenerEvent): Unit = e match {
        case event: SparkListenerSQLExecutionEnd if event.qe != null =>
          scans(event.qe.executedPlan).foreach { scan =>
            if (scan.relation.location.rootPaths.exists(_.toUri.getPath == path)) {
              val files = scan.metrics("numFiles").value
              val bytes = scan.metrics("filesSize").value
              if (files > 0 && bytes > 0) metrics.add((files, bytes))
            }
          }
        case _ => ()
      }
    }
    spark.sparkContext.addSparkListener(listener)
    try {
      run
      spark.sparkContext.listenerBus.waitUntilEmpty(10000L)
      Iterator.continually(metrics.poll()).takeWhile(_ != null).foldLeft((0L, 0L)) {
        case ((files, bytes), (additionalFiles, additionalBytes)) =>
          (files + additionalFiles, bytes + additionalBytes)
      }
    } finally spark.sparkContext.removeSparkListener(listener)
  }
}
