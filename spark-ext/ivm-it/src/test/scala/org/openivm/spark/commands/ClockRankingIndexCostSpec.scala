package org.openivm.spark.commands

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.time.Instant
import java.util.{Collections, IdentityHashMap}
import java.util.concurrent.atomic.AtomicLong

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{
  SparkListener,
  SparkListenerEvent,
  SparkListenerStageCompleted,
  SparkListenerStageSubmitted,
  SparkListenerTaskEnd
}
import org.apache.spark.sql.WindowNettedFeedReadsAccess
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.execution.{FileSourceScanExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.exchange.ReusedExchangeExec
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd
import org.openivm.spark.common.{AppendStateTargetIndexStore, FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.common.rocksdb.{
  OpenIvmRocksDBRegistry,
  OpenIvmRocksDBTelemetry,
  OpenIvmRocksDBTelemetrySummary,
  OpenIvmStateSync
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.Try
import scala.collection.mutable

class ClockRankingIndexCostSpec extends IvmParitySpecBase("clock-ranking-index-cost") with CdfMode {
  private val arm                             = sys.env.getOrElse("OPENIVM_CLOCK_INDEX_COST_ARM", "paired")
  private val indexState                      = sys.env.getOrElse("OPENIVM_CLOCK_INDEX_COST_STATE", "seeded")
  private val application                     = sys.env.getOrElse("OPENIVM_CLOCK_INDEX_COST_APP", "warm")
  private val stateSync                       = sys.env.getOrElse("OPENIVM_CLOCK_INDEX_COST_SYNC", "v2")
  private def driverState(epoch: Int): String = s"$warehouseDir/driver-$epoch"

  override protected def sparkMaster: String = "local[2]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                             -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                      -> "false",
    FeatureGate.StateSyncIncrementalEnabledKey                -> (stateSync == "v3").toString,
    FeatureGate.DeltaAutoCompactKey                           -> "false",
    FeatureGate.AppendStateEnabledKey                         -> "true",
    "spark.databricks.delta.stats.collect"                    -> "true",
    "spark.databricks.delta.merge.deletionVectors.persistent" -> "true",
    "spark.openivm.delta.enableDeletionVectors"               -> "true",
    "spark.sql.session.timeZone"                              -> "UTC",
    "spark.sql.catalogImplementation"                         -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" ->
      s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true",
    FeatureGate.StatePathKey                  -> driverState(0),
    FeatureGate.StateSyncUriKey               -> Paths.get(warehouseDir, "published-state").toUri.toString,
    FeatureGate.StateSyncRetainGenerationsKey -> "2"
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

  private final class Reads(source: String, target: Option[String]) extends SparkListener {
    val sourceScans  = new ScanCounts
    val targetScans  = new ScanCounts
    val taskRows     = new AtomicLong()
    val taskBytes    = new AtomicLong()
    val stages       = mutable.Map.empty[(Int, Int), (String, Seq[(String, String)])]
    val stageInputs  = mutable.Map.empty[(Int, Int), (Long, Long)]
    val stageTimes   = mutable.Map.empty[(Int, Int), (Option[Long], Option[Long])]
    val taskTimes    = mutable.Map.empty[(Int, Int), (Long, Long, Long)]
    private val seen = Collections.newSetFromMap(new IdentityHashMap[SparkPlan, java.lang.Boolean]())
    private def visit(plan: SparkPlan): Unit = plan match {
      case p: AdaptiveSparkPlanExec => visit(p.executedPlan)
      case p: QueryStageExec        => visit(p.plan)
      case _: ReusedExchangeExec    => ()
      case p: InMemoryTableScanExec => visit(p.relation.cacheBuilder.cachedPlan)
      case scan: FileSourceScanExec if seen.add(scan) =>
        val paths = scan.relation.location.rootPaths.map(_.toUri.getPath).filterNot(_.contains("/_delta_log"))
        if (target.exists(root => paths.exists(p => p == root || p.startsWith(root + "/")))) targetScans.add(scan)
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
    override def onStageSubmitted(event: SparkListenerStageSubmitted): Unit = {
      val info = event.stageInfo
      stages.update(
        info.stageId -> info.attemptNumber(),
        info.name    -> info.rddInfos.map(r => r.name -> r.callSite).toSeq
      )
    }
    override def onStageCompleted(event: SparkListenerStageCompleted): Unit = {
      val info = event.stageInfo
      stageTimes.update(info.stageId -> info.attemptNumber(), info.submissionTime -> info.completionTime)
    }
    override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
      Option(event.taskMetrics).foreach { metrics =>
        taskRows.addAndGet(metrics.inputMetrics.recordsRead)
        taskBytes.addAndGet(metrics.inputMetrics.bytesRead)
        val key           = event.stageId -> event.stageAttemptId
        val (rows, bytes) = stageInputs.getOrElse(key, 0L -> 0L)
        stageInputs.update(key, (rows + metrics.inputMetrics.recordsRead) -> (bytes + metrics.inputMetrics.bytesRead))
        val (run, cpu, gc) = taskTimes.getOrElse(key, (0L, 0L, 0L))
        taskTimes.update(key, (run + metrics.executorRunTime, cpu + metrics.executorCpuTime, gc + metrics.jvmGCTime))
      }
  }

  it("measures exact clock and append refreshes with independently selected cache and application states") {
    val days = sys.env.get("OPENIVM_CLOCK_INDEX_COST_DAYS").map(_.toInt).getOrElse(12)
    require(days >= 1 && days <= 12)
    require(Set("paired", "baseline", "index")(arm))
    require(Set("seeded", "unseeded")(indexState))
    require(Set("warm", "cold")(application))
    require(Set("v2", "v3")(stateSync))
    val source = "cric_source"
    val views = arm match {
      case "baseline" => Seq("cric_baseline")
      case "index"    => Seq("cric_index")
      case _          => Seq("cric_baseline", "cric_index")
    }
    val seeded = indexState == "seeded"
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
    val scenario = s"${spark.version}-$arm-$indexState-$application-$stateSync"
    val report   = Paths.get(s"target/clock-ranking-index-cost-$scenario.tsv")
    val trace    = Paths.get(s"target/clock-ranking-index-stages-$scenario.jsonl")
    Files.createDirectories(report.getParent)
    val header = "day\tphase\tview\ttarget_sql_scan_rows\ttarget_sql_scan_files\ttarget_sql_scan_file_bytes\t" +
      "source_sql_scan_rows\tsource_sql_scan_files\tsource_sql_scan_file_bytes\ttask_input_rows\ttask_input_bytes\t" +
      "new_target_rows\tnew_target_files\tnew_target_bytes\tcdf_bytes\tdv_descriptor_bytes\twall_ms\t" +
      "app_start_ms\tfirst_refresh_total_ms\tapplication_id\n"
    Files.write(report, header.getBytes(StandardCharsets.UTF_8))
    Files.write(trace, Array.emptyByteArray)
    var epoch = 0
    def coldStart(view: String): Long = {
      val name        = MvCommandHelper.metaName(TableIdentifier(view, None))
      val before      = AppendStateTargetIndexStore.manifest(spark, name).map(_.toVector)
      val previousApp = spark.sparkContext.applicationId
      OpenIvmStateSync.backupNow(spark)
      stopSpark()
      OpenIvmRocksDBRegistry.closeAll()
      epoch += 1
      val nextRoot = driverState(epoch)
      Files.exists(Paths.get(nextRoot)) shouldBe false
      val started = System.nanoTime()
      startSpark(extraSparkConf + (FeatureGate.StatePathKey -> nextRoot))
      OpenIvmStateSync.maybeRestore(spark)
      spark.sparkContext.applicationId should not be previousApp
      OpenIvmStateSync.publicationBinding(spark).localRoot should startWith(new java.io.File(nextRoot).getCanonicalPath)
      AppendStateTargetIndexStore.manifest(spark, name).map(_.toVector) shouldBe before
      (System.nanoTime() - started) / 1000000L
    }
    def measure(day: Int, phase: String, view: String, creating: Boolean = false, cold: Boolean = false)(
        body: => Unit
    ): (Long, Long) = {
      val previous   = if (creating) None else Some(DeltaLog.forTable(spark, mvDataLocation(view)).update())
      val old        = previous.toSeq.flatMap(_.allFiles.collect().map(_.path)).toSet
      val appStartMs = if (cold) coldStart(view) else 0L
      val reads      = new Reads(source, previous.map(_.deltaLog.dataPath.toUri.getPath.stripSuffix("/")))
      val sc         = spark.sparkContext
      OpenIvmCostCountBus.drain(sc)
      sc.addSparkListener(reads)
      val startedAt = System.currentTimeMillis()
      val start     = System.nanoTime()
      try {
        body
        OpenIvmCostCountBus.drain(sc)
      } finally sc.removeSparkListener(reads)
      val wall    = (System.nanoTime() - start) / 1000000L
      val endedAt = System.currentTimeMillis()
      val log     = DeltaLog.forTable(spark, mvDataLocation(view))
      val after   = log.update()
      val added   = after.allFiles.collect().filterNot(f => old(f.path))
      val json    = new ObjectMapper()
      val stageLines = reads.stageInputs.toSeq.sortBy(_._1).map { case ((id, attempt), (rows, bytes)) =>
        val (name, rdds)   = reads.stages(id -> attempt)
        val (run, cpu, gc) = reads.taskTimes(id -> attempt)
        val node = json
          .createObjectNode()
          .put("day", day)
          .put("phase", phase)
          .put("view", view)
          .put("stage", id)
          .put("attempt", attempt)
          .put("name", name)
          .put("rows", rows)
          .put("bytes", bytes)
          .put("executor_run_ms", run)
          .put("executor_cpu_ns", cpu)
          .put("jvm_gc_ms", gc)
          .put("phase_start_ms", startedAt)
          .put("phase_end_ms", endedAt)
          .put("application_id", sc.applicationId)
          .put("index_state", indexState)
          .put("application_state", application)
          .put("state_sync_format", stateSync)
        reads.stageTimes.get(id -> attempt).foreach { case (submitted, completed) =>
          submitted.foreach(value => node.put("stage_submission_ms", value))
          completed.foreach(value => node.put("stage_completion_ms", value))
        }
        val lineage = node.putArray("rdds")
        rdds.foreach { case (rdd, site) => lineage.addObject().put("name", rdd).put("callSite", site) }
        node.toString
      }
      Files.write(
        trace,
        (stageLines.mkString("\n") + "\n").getBytes(StandardCharsets.UTF_8),
        java.nio.file.StandardOpenOption.APPEND
      )
      val actions = (previous.fold(0L)(_.version + 1L) to after.version).flatMap { version =>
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
          )).map(_.toString) ++ Seq(appStartMs.toString, (wall + appStartMs).toString, sc.applicationId)
      Files.write(
        report,
        (columns.mkString("\t") + "\n").getBytes(StandardCharsets.UTF_8),
        java.nio.file.StandardOpenOption.APPEND
      )
      reads.targetScans.rows.get() -> reads.taskRows.get()
    }
    views.foreach { view =>
      measure(0, "create", view, creating = true) {
        at(0) {
          sql(
            s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
              s"REFRESH POLICY INCREMENTAL STRICT AS $query"
          ).collect()
        }
      }
    }
    val indexed        = "cric_index"
    val seedTelemetry  = OpenIvmRocksDBTelemetry.start()
    var seedOperations = Seq.empty[OpenIvmRocksDBTelemetrySummary]
    try
      if (seeded && views.contains(indexed)) {
        val identifier = TableIdentifier(indexed, None)
        val before     = MvCatalog.lookup(spark, identifier).get
        val version    = mvDataVersion(indexed)
        val maintenance =
          s"ALTER MATERIALIZED VIEW $indexed REBUILD APPEND STATE INDEX FOR KEYS (k) ORDER BY event_date"
        measure(0, "seed", indexed) {
          sql(maintenance).collect()
        }
        val name       = MvCommandHelper.metaName(identifier)
        val manifest   = AppendStateTargetIndexStore.manifest(spark, name).get.toVector
        val readyReads = measure(0, "seed_ready", indexed) { sql(maintenance).collect() }
        readyReads shouldBe (0L -> 0L)
        AppendStateTargetIndexStore.manifest(spark, name).get.toVector shouldBe manifest
        MvCatalog.lookup(spark, identifier).get shouldBe before
        mvDataVersion(indexed) shouldBe version
      }
    finally seedOperations = seedTelemetry.finish()
    def refresh(day: Int, phase: String): Seq[(Long, Long)] = views.map { view =>
      val read = measure(day, phase, view, cold = application == "cold") {
        MvCommandHelper.withSessionConf(spark, Map(FeatureGate.AppendStateEnabledKey -> (view == indexed).toString)) {
          at(day) { sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").collect() }
        }
      }
      assertMvCorrect(view, oracle(day))
      if (view == indexed) {
        val name = MvCommandHelper.metaName(TableIdentifier(view, None))
        if (seeded) {
          val location = mvDataLocation(view)
          AppendStateTargetIndex
            .lookupAt(
              spark,
              name,
              location,
              DeltaLog.forTable(spark, location).update(),
              sql(oracle(day)).schema,
              Seq("k"),
              Seq.empty
            )
            .isDefined shouldBe true
        } else AppendStateTargetIndexStore.manifest(spark, name) shouldBe None
      }
      read
    }
    (0 to days).foreach { day =>
      if (day > 0) {
        if (day == 6) OpenIvmRocksDBRegistry.closeAll()
        val rows = refresh(day, "clock")
        if (arm == "paired" && seeded)
          withClue(s"day=$day baseline=${rows.head} indexed=${rows.last}; report=$report: ") {
            rows.head._1 should be > 0L
            rows.last._1 should be < rows.head._1 / 4L
            rows.last._2 should be < rows.head._2 / 2L
          }
      }
      sql(
        s"INSERT INTO $source SELECT CASE WHEN id < 20000 THEN id ELSE ${1200000 + day * 20000}+id-20000 END AS k," +
          s"${2000000 + day * 40000}+id AS id, DATE '${anchor.plusSeconds(day * 86400L).toString.take(10)}' AS event_date " +
          "FROM range(40000)"
      ).collect()
      val rows = refresh(day, "append")
      if (arm == "paired" && seeded)
        withClue(s"day=$day append baseline=${rows.head} indexed=${rows.last}; report=$report: ") {
          rows.head._1 should be > 0L
          rows.last._1 should be < rows.head._1 / 4L
          rows.last._2 should be < rows.head._2 / 2L
        }
    }
    val json = new ObjectMapper()
    val seedProfiles = seedOperations.map { summary =>
      json
        .createObjectNode()
        .put("refresh_id", s"${indexed}_seed")
        .put("view", indexed)
        .put("step", "rocksdb_operation")
        .put("duration_ms", summary.totalNanos / 1000000L)
        .put(
          "detail",
          s"db_scope=${summary.dbScope};operation=${summary.operation};operation_count=${summary.operationCount};" +
            s"failed_count=${summary.failedCount};body_ns=${summary.bodyNanos};" +
            s"jvm_lock_wait_ns=${summary.jvmLockWaitNanos};external_lock_wait_ns=${summary.externalLockWaitNanos};" +
            s"native_open_ns=${summary.nativeOpenNanos};native_close_ns=${summary.nativeCloseNanos}"
        )
        .toString
    }
    val profiles = RefreshProfileCatalog.scanAll(spark).map { row =>
      json
        .createObjectNode()
        .put("refresh_id", row.refreshId)
        .put("view", row.viewName)
        .put("timestamp", row.profileTimestamp.toString)
        .put("step_order", row.stepOrder)
        .put("step", row.stepName)
        .put("duration_ms", row.durationMs)
        .put("detail", row.detail)
        .toString
    }
    Files.write(
      Paths.get(s"target/clock-ranking-index-profile-$scenario.jsonl"),
      ((seedProfiles ++ profiles).mkString("\n") + "\n").getBytes(StandardCharsets.UTF_8)
    )
  }
}
