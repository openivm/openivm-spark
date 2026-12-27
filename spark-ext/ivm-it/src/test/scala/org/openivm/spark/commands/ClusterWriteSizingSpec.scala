package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.Path
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart, SparkListenerStageCompleted}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{CommitInfo, RemoveFile}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.lang.management.ManagementFactory
import java.util.concurrent.atomic.AtomicInteger

/** On a master that isn't local, where `SparkContext.isLocal` is false, a refresh writes a file per target size of
  * its rows rather than one per shuffle partition or per file it read, whether or not AQE may change a cached plan's
  * partitioning (#578).
  */
class ClusterWriteSizingSpec extends IvmParitySpecBase("cluster-write-sizing") with CdfMode {
  // A worker whose executor runs in its own JVM on the test classpath, so no Spark distribution is needed. Shuffle
  // partitions and default parallelism are those of the product's Fabric pool.
  override protected def sparkMaster: String = "local-cluster[1,2,1024]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey          -> "true",
    FeatureGate.StateSyncAsyncEnabledKey   -> "false",
    FeatureGate.DeltaAutoCompactKey        -> "false",
    "spark.sql.session.timeZone"           -> "UTC",
    "spark.sql.shuffle.partitions"         -> "500",
    "spark.default.parallelism"            -> "192",
    "spark.sql.adaptive.enabled"           -> "true",
    "spark.sql.autoBroadcastJoinThreshold" -> "10485760",
    "spark.executor.extraClassPath"        -> sys.props("java.class.path"),
    "spark.executor.extraJavaOptions"      -> moduleOptions,
    "spark.executorEnv.JAVA_HOME"          -> sys.props("java.home"),
    "spark.executorEnv.SPARK_SCALA_VERSION" -> scala.util.Properties.versionNumberString
      .split('.')
      .take(2)
      .mkString("."),
    "spark.executorEnv.SPARK_SQL_TESTING" -> "1"
  )

  private def moduleOptions: String =
    ManagementFactory.getRuntimeMXBean.getInputArguments.toArray
      .map(_.toString)
      .filter(a => a.startsWith("--add-opens") || a.startsWith("--add-exports"))
      .mkString(" ")

  // The worker keeps each application's executor logs under ./work.
  override def afterAll(): Unit = {
    val app = Option(spark).map(_.sparkContext.applicationId)
    try super.afterAll()
    finally
      app.foreach { id =>
        val work = new File("work")
        deleteDir(new File(work, id))
        if (Option(work.list()).exists(_.isEmpty)) work.delete()
      }
  }

  private val json    = new ObjectMapper()
  private val hash    = "3f8a1c5e7b9d0f2a4c6e8b1d3f5a7c9e"
  private val options = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"

  // Fabric doesn't let AQE change a cached plan's partitioning; open-source Spark does.
  private val profiles = Seq("fabric" -> false, "oss" -> true)

  private def withConf[A](settings: (String, String)*)(body: => A): A = {
    settings.foreach { case (k, v) => spark.conf.set(k, v) }
    try body
    finally settings.foreach { case (k, _) => spark.conf.unset(k) }
  }

  private def withCachedPartitioning[A](changes: Boolean)(body: => A): A =
    withConf("spark.sql.optimizer.canChangeCachedPlanOutputPartitioning" -> changes.toString)(body)

  private def create(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()

  private def refresh(view: String): JsonNode = {
    val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
  }

  private def appendState(evidence: JsonNode): String = {
    val node = evidence.path("append_state")
    if (node.path("applied").asBoolean(false)) node.path("shape").asText()
    else s"kept:${node.path("reason").asText()}"
  }

  /** The data files `body` added to `view`'s table. A file that only gained a deletion vector keeps its path. */
  private def filesAdded(view: String)(body: => Unit): Int = {
    val log    = DeltaLog.forTable(spark, new Path(mvDataLocation(view)))
    val before = log.update().allFiles.collect().map(_.path).toSet
    body
    (log.update().allFiles.collect().map(_.path).toSet -- before).size
  }

  /** The most tasks a stage of `body`'s jobs ran, among jobs whose description `matches`. */
  private def widestStage(matches: String => Boolean = _ => true)(body: => Unit): Int = {
    val sc       = spark.sparkContext
    val selected = java.util.concurrent.ConcurrentHashMap.newKeySet[Integer]()
    val widest   = new AtomicInteger()
    val listener = new SparkListener {
      override def onJobStart(event: SparkListenerJobStart): Unit =
        if (
          matches(Option(event.properties).flatMap(p => Option(p.getProperty("spark.job.description"))).getOrElse(""))
        )
          event.stageIds.foreach(id => selected.add(id))
      override def onStageCompleted(event: SparkListenerStageCompleted): Unit =
        if (selected.contains(event.stageInfo.stageId))
          widest.accumulateAndGet(event.stageInfo.numTasks, (a: Int, b: Int) => math.max(a, b))
    }
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    try {
      body
      OpenIvmCostCountBus.drain(sc)
      widest.get()
    } finally sc.removeSparkListener(listener)
  }

  private def seed(table: String, nullableKey: Boolean = true): Unit = {
    sql(
      s"CREATE TABLE $table (k STRING${if (nullableKey) "" else " NOT NULL"}, ts BIGINT, v STRING, x BIGINT) USING DELTA"
    )
    val key =
      if (nullableKey) "CASE WHEN id % 997 = 0 THEN NULL ELSE concat('k', CAST(id % 1000 AS STRING)) END"
      else "concat('k', CAST(id % 1000 AS STRING))"
    sql(s"INSERT INTO $table SELECT $key, id, concat('v', CAST(id AS STRING)), id % 89 FROM range(0, 4000)").collect()
  }

  // `keys` even keys, each with a later row than any it holds: up to `k998` they are stored, after it new.
  private def appendKeys(table: String, keys: Int, from: Long): Unit =
    sql(
      s"INSERT INTO $table SELECT concat('k', CAST(id * 2 AS STRING)), $from + id, concat('v', CAST(id AS STRING)), " +
        s"id % 97 FROM range(0, $keys)"
    ).collect()

  // `rows` events in `files` files, dated over the last 120 days.
  private def events(table: String, from: Long, rows: Int, files: Int): Unit =
    spark
      .range(from, from + rows, 1, files)
      .selectExpr(
        "id",
        "date_sub(current_date(), CAST(id % 120 AS INT)) AS event_date",
        "concat('k', CAST(id % 1000 AS STRING)) AS k",
        "CASE WHEN id % 3 = 0 THEN 'noise' ELSE 'signal' END AS kind",
        "repeat('p', 64) AS payload"
      )
      .write
      .format("delta")
      .mode("append")
      .saveAsTable(table)

  private def eventTable(table: String): Unit =
    sql(s"CREATE TABLE $table (id BIGINT, event_date DATE, k STRING, kind STRING, payload STRING) USING DELTA")

  for ((profile, changes) <- profiles)
    it(s"keeps the latest row per key in one file per refresh of 1, 50 and 1,000 keys ($profile)") {
      withCachedPartitioning(changes) {
        val table = s"cws_latest_src_$profile"
        val view  = s"cws_latest_$profile"
        seed(table)
        val query =
          s"SELECT k, ts, v, x FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC, struct(*)) " +
            s"AS rn FROM $table %s) WHERE rn = 1"
        create(view, query.format(options))
        assertMvCorrect(view, query.format(""))
        val files = Seq(1 -> 10000L, 50 -> 20000L, 1000 -> 30000L).map { case (keys, from) =>
          appendKeys(table, keys, from)
          var evidence: JsonNode = null
          val added              = filesAdded(view) { evidence = refresh(view) }
          assertMvCorrect(view, query.format(""))
          (keys, added, appendState(evidence))
        }
        files shouldBe Seq((1, 1, "ranked"), (50, 1, "ranked"), (1000, 1, "ranked"))
      }
    }

  for ((profile, changes) <- profiles)
    it(s"keeps counts, sums and extremes per key in one file per refresh of 1, 50 and 1,000 keys ($profile)") {
      withCachedPartitioning(changes) {
        val table = s"cws_grouped_src_$profile"
        val view  = s"cws_grouped_$profile"
        seed(table)
        val query = s"SELECT k, count(*) AS n, sum(x) AS total, max(ts) AS latest FROM $table %s GROUP BY k"
        create(view, query.format(options))
        assertMvCorrect(view, query.format(""))
        val files = Seq(1 -> 10000L, 50 -> 20000L, 1000 -> 30000L).map { case (keys, from) =>
          appendKeys(table, keys, from)
          var evidence: JsonNode = null
          val added              = filesAdded(view) { evidence = refresh(view) }
          assertMvCorrect(view, query.format(""))
          (keys, added, appendState(evidence))
        }
        files shouldBe Seq((1, 1, "grouped"), (50, 1, "grouped"), (1000, 1, "grouped"))
      }
    }

  it("replaces a window view's changed partitions in one file per refresh") {
    for ((profile, changes) <- profiles) withCachedPartitioning(changes) {
      val table = s"cws_window_src_$profile"
      val view  = s"cws_window_$profile"
      sql(s"CREATE TABLE $table (k STRING, ts BIGINT, v BIGINT) USING DELTA")
      sql(s"INSERT INTO $table SELECT concat('w', CAST(id % 300 AS STRING)), id, id % 13 FROM range(0, 3000)")
        .collect()
      val query =
        "SELECT k, ts, v, SUM(v) OVER (PARTITION BY k ORDER BY ts, struct(*) ROWS BETWEEN UNBOUNDED PRECEDING " +
          s"AND CURRENT ROW) AS running FROM $table"
      create(view, query)
      assertMvCorrect(view, query)
      // As in a refresh on Fabric that wrote 188 files for 240 rows, then 104 for 114.
      Seq(240 -> 10000L, 114 -> 20000L).foreach { case (rows, from) =>
        sql(
          s"INSERT INTO $table SELECT concat('w', CAST(id % 40 AS STRING)), $from + id, id % 7 FROM range(0, $rows)"
        ).collect()
        withClue(s"$profile, $rows rows: ") {
          filesAdded(view)(refresh(view)) shouldBe 1
        }
        assertMvCorrect(view, query)
      }
    }
  }

  it("appends a projection's rows from an append of many files in one file") {
    for ((profile, changes) <- profiles) withCachedPartitioning(changes) {
      val table = s"cws_events_$profile"
      val view  = s"cws_projection_$profile"
      eventTable(table)
      events(table, 0L, 3000, files = 24)
      val query = s"SELECT id, event_date, k, kind, payload FROM $table %s WHERE kind = 'signal'"
      create(view, query.format(options))
      assertMvCorrect(view, query.format(""))
      Seq(10000L, 20000L).foreach { from =>
        events(table, from, 900, files = 192)
        withClue(s"$profile from $from: ") {
          filesAdded(view)(refresh(view)) shouldBe 1
        }
        assertMvCorrect(view, query.format(""))
      }
    }
  }

  it("appends a clock window's changed rows in one file") {
    for ((profile, changes) <- profiles) withCachedPartitioning(changes) {
      val table = s"cws_clock_src_$profile"
      val view  = s"cws_clock_$profile"
      eventTable(table)
      events(table, 0L, 3000, files = 24)
      val query = s"SELECT id, event_date, k, payload FROM $table %s WHERE event_date >= date_sub(current_date(), 90)"
      create(view, query.format(options))
      assertMvCorrect(view, query.format(""))
      Seq(10000L, 20000L).foreach { from =>
        events(table, from, 1000, files = 192)
        withClue(s"$profile from $from: ") {
          filesAdded(view)(refresh(view)) shouldBe 1
        }
        assertMvCorrect(view, query.format(""))
      }
    }
  }

  it("sizes a MERGE into a view too large to broadcast after its join") {
    // The view can't be broadcast, and AQE splits the join over every slot, as for a large view on a large pool.
    withConf(
      "spark.sql.optimizer.canChangeCachedPlanOutputPartitioning" -> "false",
      "spark.sql.autoBroadcastJoinThreshold"                      -> "-1",
      "spark.sql.adaptive.coalescePartitions.minPartitionSize"    -> "1"
    ) {
      val table = "cws_joined_src"
      val view  = "cws_joined"
      seed(table)
      val query =
        s"SELECT k, ts, v, x FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC, struct(*)) " +
          s"AS rn FROM $table %s) WHERE rn = 1"
      create(view, query.format(options))
      appendKeys(table, 1000, 30000L)
      var evidence: JsonNode = null
      filesAdded(view) { evidence = refresh(view) } shouldBe 1
      appendState(evidence) shouldBe "ranked"
      assertMvCorrect(view, query.format(""))
    }
  }

  it("keeps a large MERGE's source on every task and bins its rows after the join") {
    // A 1-byte target makes this view larger than every shuffle partition's share; without AQE coalescing the
    // 1,000-key result spans every shuffle partition.
    withConf(
      "spark.sql.optimizer.canChangeCachedPlanOutputPartitioning" -> "false",
      "spark.sql.adaptive.coalescePartitions.enabled"             -> "false",
      "spark.databricks.delta.autoCompact.maxFileSize"            -> "1"
    ) {
      val table = "cws_wide_src"
      val view  = "cws_wide"
      seed(table, nullableKey = false)
      val query = s"SELECT k, count(*) AS n, sum(x) AS total, max(ts) AS latest FROM $table %s GROUP BY k"
      create(view, query.format(options))
      appendKeys(table, 1000, 30000L)
      var files              = 0
      var evidence: JsonNode = null
      val widest             = widestStage() { files = filesAdded(view) { evidence = refresh(view) } }
      appendState(evidence) shouldBe "grouped"
      widest shouldBe 500
      files shouldBe 1
      assertMvCorrect(view, query.format(""))
    }
  }

  it("writes a small change into a view of many target files as one file") {
    // At a 1 MiB target this view spans many target files, as a view of a few GB does at 128 MB; its MERGE joins in a
    // shuffle and writes only the changed rows, with deletion vectors.
    withConf(
      "spark.sql.optimizer.canChangeCachedPlanOutputPartitioning" -> "false",
      "spark.sql.autoBroadcastJoinThreshold"                      -> "-1",
      "spark.databricks.delta.autoCompact.maxFileSize"            -> "1048576"
    ) {
      val table = "cws_many_src"
      val view  = "cws_many"
      sql(s"CREATE TABLE $table (k STRING NOT NULL, ts BIGINT, v STRING, x BIGINT) USING DELTA")
      sql(
        s"INSERT INTO $table SELECT concat('k', CAST(id AS STRING)), id, sha2(CAST(id AS STRING), 256), id % 89 " +
          "FROM range(0, 200000, 1, 8)"
      ).collect()
      val query = s"SELECT k, count(*) AS n, sum(x) AS total, max(ts) AS latest, max(v) AS v FROM $table %s GROUP BY k"
      create(view, query.format(options))
      DeltaLog.forTable(spark, new Path(mvDataLocation(view))).update().sizeInBytes should be > 4L * 1048576L
      appendKeys(table, 50, 1000000L)
      var evidence: JsonNode = null
      filesAdded(view) { evidence = refresh(view) } shouldBe 1
      appendState(evidence) shouldBe "grouped"
      assertMvCorrect(view, query.format(""))
    }
  }

  it("replaces a ranked view's changed keys in one file when AQE coalesces no shuffle") {
    // As on Fabric, where AQE effectively coalesces nothing: the rows a ranked view stages keep every shuffle partition.
    withConf(
      "spark.sql.optimizer.canChangeCachedPlanOutputPartitioning" -> "false",
      "spark.sql.adaptive.coalescePartitions.enabled"             -> "false"
    ) {
      val table = "cws_ranked_src"
      val view  = "cws_ranked"
      sql(s"CREATE TABLE $table (k STRING, ts BIGINT, status STRING, v BIGINT) USING DELTA")
      sql(
        s"INSERT INTO $table SELECT concat('r', CAST(id % 400 AS STRING)), id, " +
          "CASE WHEN id % 5 = 0 THEN 'void' WHEN id % 2 = 0 THEN 'ok' ELSE 'retry' END, id % 13 FROM range(0, 4000)"
      ).collect()
      val query = s"SELECT k, ts, status, v FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC, " +
        s"CASE WHEN status = 'ok' THEN 0 ELSE 1 END, v, struct(*)) AS rn FROM $table WHERE status <> 'void') WHERE rn = 1"
      create(view, query)
      assertMvCorrect(view, query)
      // 240 rows that each take rank 1 of their key, as a refresh on Fabric that wrote 188 files did.
      sql(s"INSERT INTO $table SELECT concat('r', CAST(id AS STRING)), 100000 + id, 'ok', id % 7 FROM range(0, 240)")
        .collect()
      filesAdded(view)(refresh(view)) should be <= 2
      assertMvCorrect(view, query)
    }
  }

  // A clocked key slice, a program's suffix INSERT and a program's MERGE, with nothing to size them by: AQE coalesces no
  // shuffle, as on Fabric; Delta 3.2 writes no checksum to size a key slice from, and a 1 KiB partition makes Delta 4.2's
  // inputs larger than a partition, as a production input is.
  for (
    (shape, template) <- Seq(
      "numbered window" -> "SELECT k, id, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY id, struct(*)) AS rn FROM %s",
      "running window" -> ("SELECT k, id, v, SUM(v) OVER (PARTITION BY k ORDER BY id, struct(*) ROWS BETWEEN " +
        "UNBOUNDED PRECEDING AND CURRENT ROW) AS total FROM %s"),
      "grouped" -> "SELECT k, COUNT(*) AS n, SUM(v) AS total FROM %s GROUP BY k"
    )
  )
    it(s"writes a $shape view's changed keys in one file when no input size bounds them") {
      withConf(
        "spark.sql.optimizer.canChangeCachedPlanOutputPartitioning" -> "false",
        "spark.sql.adaptive.coalescePartitions.enabled"             -> "false",
        "spark.sql.files.maxPartitionBytes"                         -> "1024"
      ) {
        val name  = shape.takeWhile(_ != ' ')
        val table = s"cws_keys_src_$name"
        val view  = s"cws_keys_$name"
        val query = template.format(table)
        sql(s"CREATE TABLE $table (k STRING, id BIGINT, v BIGINT) USING DELTA")
        sql(s"INSERT INTO $table SELECT concat('w', CAST(id % 1000 AS STRING)), id, id % 13 FROM range(0, 10000)")
          .collect()
        create(view, query)
        assertMvCorrect(view, query)
        // 240 of 1,000 keys, as a refresh on Spark 3.5 that wrote 185 files: rows after each key's, then before them.
        Seq((100000L, 0, 1L), (-1L, 500, -1L)).foreach { case (from, first, step) =>
          sql(
            s"INSERT INTO $table SELECT concat('w', CAST($first + id AS STRING)), $from + $step * id, id % 7 " +
              "FROM range(0, 240)"
          ).collect()
          withClue(s"from $from: ") {
            filesAdded(view)(refresh(view)) should be <= 2
          }
          assertMvCorrect(view, query)
        }
      }
    }

  // A daily snapshot input and a view of the latest snapshot row per key over a calendar window, as in #582.
  it("replaces a calendar window's changed partitions in one file, writing in fewer tasks than shuffle partitions") {
    // AQE splits the copying MERGE's join over every slot, as for a larger view on a large pool.
    withConf(
      "spark.sql.optimizer.canChangeCachedPlanOutputPartitioning" -> "false",
      "spark.sql.adaptive.coalescePartitions.minPartitionSize"    -> "1"
    ) {
      val table = "cws_snapshots"
      val view  = "cws_calendar"
      sql(s"CREATE TABLE $table (d DATE, k STRING, v BIGINT) USING DELTA PARTITIONED BY (d)")
      def snapshot(daysAgo: Int): Unit =
        sql(
          s"INSERT INTO $table SELECT date_sub(current_date(), $daysAgo), concat('s', CAST(id AS STRING)), " +
            s"id * 7 + $daysAgo FROM range(0, 1000)"
        ).collect()
      (5 to 1 by -1).foreach(snapshot)
      val query = s"SELECT d, k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY d DESC, struct(*)) AS rn FROM $table " +
        "%s WHERE d >= date_sub(current_date(), 30)"
      create(view, query.format(options))
      assertMvCorrect(view, query.format(""))
      snapshot(0)
      var files = 0
      val widest = widestStage(d => d.contains("MERGE") && d.contains("Writing")) {
        files = filesAdded(view)(refresh(view))
      }
      files shouldBe 1
      widest should be < 500
      assertMvCorrect(view, query.format(""))
    }
  }

  it("writes a CREATE's load by its bytes, so a later driver's first refresh compacts at most two files") {
    val table = "cws_load_src"
    val view  = "cws_load"
    eventTable(table)
    events(table, 0L, 6000, files = 300)
    val query = s"SELECT id, event_date, k, kind, payload FROM $table %s WHERE kind = 'signal'"
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash', " +
        s"'delta.autoOptimize.autoCompact'='true') REFRESH POLICY INCREMENTAL STRICT AS ${query.format(options)}"
    ).collect()
    val log     = DeltaLog.forTable(spark, new Path(mvDataLocation(view)))
    val created = log.update()
    created.numOfFiles shouldBe 1L
    assertMvCorrect(view, query.format(""))
    // The test build pins Delta's switch off, so nothing has compacted the view in this driver: its first commit under
    // the table's own property compacts the view's small files, as a later driver's first refresh does.
    val compaction = "spark.databricks.delta.autoCompact.enabled"
    val pinned     = spark.conf.getOption(compaction)
    spark.conf.unset(compaction)
    try {
      events(table, 10000L, 900, files = 192)
      refresh(view)
    } finally pinned.foreach(spark.conf.set(compaction, _))
    val compacted = log
      .getChanges(created.version + 1, failOnDataLoss = false)
      .map { case (_, actions) =>
        if (actions.exists { case c: CommitInfo => c.operation == "OPTIMIZE"; case _ => false })
          actions.count(_.isInstanceOf[RemoveFile])
        else 0
      }
      .sum
    compacted should be <= 2
    assertMvCorrect(view, query.format(""))
  }
}
