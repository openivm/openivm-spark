package org.openivm.spark.commands

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.time.Instant
import java.util.{Collections, IdentityHashMap}
import java.util.concurrent.atomic.AtomicLong

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerTaskEnd}
import org.apache.spark.sql.WindowNettedFeedReadsAccess
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.common.rocksdb.OpenIvmRocksDBRegistry
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.Try

class ClockRankingIndexCostSpec extends IvmParitySpecBase("clock-ranking-index-cost") with CdfMode {
  override protected def sparkMaster: String = "local[2]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                             -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                      -> "false",
    FeatureGate.DeltaAutoCompactKey                           -> "false",
    FeatureGate.AppendStateEnabledKey                         -> "true",
    "spark.databricks.delta.stats.collect"                    -> "true",
    "spark.databricks.delta.merge.deletionVectors.persistent" -> "true",
    "spark.openivm.delta.enableDeletionVectors"               -> "true",
    "spark.sql.session.timeZone"                              -> "UTC"
  )

  private val anchor = Instant.parse("2026-11-15T12:00:00Z")
  private val policy = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
  private val hash   = "daaf2cfe9822405f8d6979612893c94e"

  private final class ScanCounts {
    val rows  = new AtomicLong()
    val files = new AtomicLong()
    val bytes = new AtomicLong()
    def add(scan: FileSourceScanExec): Unit = {
      rows.addAndGet(scan.metrics.get("numOutputRows").fold(0L)(_.value))
      files.addAndGet(scan.metrics.get("numFiles").fold(0L)(_.value))
      bytes.addAndGet(scan.metrics.get("filesSize").fold(0L)(_.value))
    }
    def columns: Seq[Long] = Seq(rows.get(), files.get(), bytes.get())
  }

  private final class Reads(source: String, target: String) extends SparkListener {
    val sourceScans  = new ScanCounts
    val targetScans  = new ScanCounts
    val taskRows     = new AtomicLong()
    val taskBytes    = new AtomicLong()
    private val seen = Collections.newSetFromMap(new IdentityHashMap[SparkPlan, java.lang.Boolean]())
    private def visit(plan: SparkPlan): Unit = plan match {
      case p: AdaptiveSparkPlanExec => visit(p.executedPlan)
      case p: QueryStageExec        => visit(p.plan)
      case _: ReusedExchangeExec    => ()
      case p: InMemoryTableScanExec => visit(p.relation.cacheBuilder.cachedPlan)
      case scan: FileSourceScanExec if seen.add(scan) =>
        val paths = scan.relation.location.rootPaths.map(_.toUri.getPath).filterNot(_.contains("/_delta_log"))
        if (paths.exists(p => p == target || p.startsWith(target + "/"))) targetScans.add(scan)
        if (paths.exists(_.split("/").contains(source))) sourceScans.add(scan)
      case p =>
        p.children.foreach(visit)
        p.subqueries.foreach(visit)
    }
    override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
      case end: SparkListenerSQLExecutionEnd =>
        WindowNettedFeedReadsAccess.qe(end).flatMap(qe => Try(qe.executedPlan).toOption).foreach(visit)
      case _ => ()
    }
    override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
      Option(event.taskMetrics).foreach { metrics =>
        taskRows.addAndGet(metrics.inputMetrics.recordsRead)
        taskBytes.addAndGet(metrics.inputMetrics.bytesRead)
      }
  }

  it("bounds warm target scans over twelve clock cuts without relying on target maintenance") {
    val source = "cric_source"
    val views  = Seq("cric_baseline", "cric_index")
    val query = s"SELECT k,id,event_date FROM (SELECT *, ROW_NUMBER() OVER " +
      s"(PARTITION BY k ORDER BY id DESC,struct(*)) AS rn FROM $source $policy " +
      "WHERE event_date >= date_sub(current_date(),90)) r WHERE rn=1"
    def at[A](day: Int)(body: => A): A =
      EvaluationClock.withFixedClock(anchor.plusSeconds(day * 86400L))(body)
    def oracle(day: Int): String =
      query
        .replace(policy, "")
        .replace("current_date()", s"DATE '${anchor.plusSeconds(day * 86400L).toString.take(10)}'")
    sql(
      s"CREATE TABLE $source USING DELTA PARTITIONED BY (event_date) AS " +
        "SELECT CASE WHEN id < 120000 THEN id ELSE id-120000 END AS k,id," +
        "CASE WHEN id < 120000 THEN DATE '2026-08-16' " +
        "ELSE date_add(DATE '2026-08-17',CAST((id-120000)%91 AS INT)) END AS event_date FROM range(1320000)"
    ).collect()
    views.foreach { view =>
      at(0) {
        sql(
          s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
            s"REFRESH POLICY INCREMENTAL STRICT AS $query"
        ).collect()
      }
    }
    val report = Paths.get(s"target/clock-ranking-index-cost-${spark.version}.tsv")
    Files.createDirectories(report.getParent)
    val header = "day\tphase\tview\ttarget_scan_rows\ttarget_scan_files\ttarget_scan_file_bytes\t" +
      "source_scan_rows\tsource_scan_files\tsource_scan_file_bytes\ttask_input_rows\ttask_input_bytes\t" +
      "new_target_rows\tnew_target_files\tnew_target_bytes\tcdf_bytes\tdv_descriptor_bytes\twall_ms\n"
    Files.write(report, header.getBytes(StandardCharsets.UTF_8))
    def measure(day: Int, phase: String, view: String)(body: => Unit): Long = {
      val log    = DeltaLog.forTable(spark, mvDataLocation(view))
      val before = log.update()
      val old    = before.allFiles.collect().map(_.path).toSet
      val reads  = new Reads(source, log.dataPath.toUri.getPath.stripSuffix("/"))
      val sc     = spark.sparkContext
      OpenIvmCostCountBus.drain(sc)
      sc.addSparkListener(reads)
      val start = System.nanoTime()
      try {
        body
        OpenIvmCostCountBus.drain(sc)
      } finally sc.removeSparkListener(reads)
      val wall  = (System.nanoTime() - start) / 1000000L
      val after = log.update()
      val added = after.allFiles.collect().filterNot(f => old(f.path))
      val json  = new ObjectMapper()
      val actions = (before.version + 1L to after.version).flatMap { version =>
        log.store
          .read(new Path(log.logPath, f"$version%020d.json"), spark.sessionState.newHadoopConf())
          .map(line => json.readTree(line))
      }
      val cdfBytes = actions.map(_.path("cdc").path("size").asLong(0L)).sum
      val dvBytes  = actions.map(_.path("add").path("deletionVector").path("sizeInBytes").asLong(0L)).sum
      val columns = Seq(day.toString, phase, view) ++
        (reads.targetScans.columns ++ reads.sourceScans.columns ++
          Seq(
            reads.taskRows.get(),
            reads.taskBytes.get(),
            added.map(_.numPhysicalRecords.getOrElse(0L)).sum,
            added.length.toLong,
            added.map(_.size).sum,
            cdfBytes,
            dvBytes,
            wall
          )).map(_.toString)
      Files.write(
        report,
        (columns.mkString("\t") + "\n").getBytes(StandardCharsets.UTF_8),
        java.nio.file.StandardOpenOption.APPEND
      )
      reads.targetScans.rows.get()
    }
    val indexed = views.last
    measure(0, "seed", indexed) {
      val location = mvDataLocation(indexed)
      AppendStateTargetIndex.loadOrSeed(
        spark,
        MvCommandHelper.metaName(TableIdentifier(indexed, None)),
        location,
        DeltaLog.forTable(spark, location).update(),
        sql(oracle(0)).schema,
        Seq("k"),
        Some("event_date")
      ) shouldBe true
    }
    def refresh(day: Int, phase: String): Seq[Long] = views.zipWithIndex.map { case (view, index) =>
      val read = measure(day, phase, view) {
        MvCommandHelper.withSessionConf(spark, Map(FeatureGate.AppendStateEnabledKey -> (index == 1).toString)) {
          at(day) { sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").collect() }
        }
      }
      assertMvCorrect(view, oracle(day))
      read
    }
    (0 to 12).foreach { day =>
      if (day > 0) {
        if (day == 6) OpenIvmRocksDBRegistry.closeAll()
        val rows = refresh(day, "clock")
        withClue(s"day=$day baseline=${rows.head} indexed=${rows.last}; report=$report: ") {
          rows.head should be > 0L
          rows.last should be < rows.head / 4L
        }
      }
      sql(
        s"INSERT INTO $source SELECT CASE WHEN id < 20000 THEN id ELSE ${1200000 + day * 20000}+id-20000 END AS k," +
          s"${2000000 + day * 40000}+id AS id, DATE '${anchor.plusSeconds(day * 86400L).toString.take(10)}' AS event_date " +
          "FROM range(40000)"
      ).collect()
      val rows = refresh(day, "append")
      withClue(s"day=$day append baseline=${rows.head} indexed=${rows.last}; report=$report: ") {
        rows.head should be > 0L
        rows.last should be < rows.head / 4L
      }
    }
  }
}
