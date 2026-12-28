package org.openivm.spark.common.rocksdb

import java.io.{File, FileFilter}
import java.util.concurrent.atomic.AtomicBoolean

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.commons.io.FileUtils
import org.apache.hadoop.fs.{FileUtil, Path}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.delta.actions.{CommitInfo, SetTransaction}
import org.apache.spark.sql.execution.LogicalRDD
import org.openivm.spark.commands.{
  CommandConcurrencyInjection,
  DeltaInputPlan,
  MaterializedViewLifecycle,
  RefreshEvidence
}
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog, OpenIvmStatePaths, RetainedDeltaRows}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.openivm.spark.streaming.StreamingTableMetadata

import scala.concurrent.duration._

class RetainedDeltaRecoverySpec extends IvmParitySpecBase("retained-delta-recovery") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                      -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey             -> "false",
    FeatureGate.ProfileRefreshKey                    -> "true",
    FeatureGate.StrictRepairEnabledKey               -> "true",
    FeatureGate.DeltaAutoCompactKey                  -> "true",
    "spark.databricks.delta.autoCompact.minNumFiles" -> "1",
    "spark.sql.ansi.enabled"                         -> "false",
    // Keep the two appends on the same calendar day even in a suite started near UTC midnight.
    "spark.sql.session.timeZone" -> java.time.ZoneOffset
      .ofHours(12 - java.time.LocalTime.now(java.time.ZoneOffset.UTC).getHour)
      .getId
  )

  private val hash    = "20e295026e2a1f39c3916b6fa67fa374"
  private val options = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
  private val json    = new ObjectMapper()

  private def create(name: String, body: String): Unit = {
    sql(
      s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $body"
    ).collect()
  }
  private def guarded(name: String) =
    sql(s"REFRESH MATERIALIZED VIEW $name EXPECT QUERY HASH '$hash' IF EXISTS").head()

  it("publishes a compacted partitioned append once, including after interrupted publication") {
    val sources         = Seq("rdr_east", "rdr_west")
    val mv              = "rdr_partitioned"
    val child           = "rdr_by_region"
    def date(days: Int) = s"date_format(date_sub(current_date(), $days),'yyyyMMdd')"
    def append(days: Int): Unit = sources.foreach { table =>
      sql(s"INSERT INTO $table VALUES ($days,${date(days)}), (181,${date(181)})")
    }
    def approved(statement: String) = {
      val plan   = json.readTree(DeltaInputPlan.explain(spark, statement))
      val ticket = DeltaInputPlan.approve(spark, statement, plan.get("approval_sha256").asText())
      try spark.sql(statement).collect()
      finally DeltaInputPlan.release(spark, ticket)
    }
    val compact = "spark.databricks.delta.autoCompact.enabled"
    val saved   = spark.conf.getOption(compact)
    spark.conf.unset(compact)
    try {
      sources.foreach(t => spark.sql(s"CREATE TABLE $t USING DELTA AS SELECT 1 AS id, ${date(1)} AS day_key"))
      sql(
        "CREATE VIEW rdr_regions AS SELECT 'east' AS region, * FROM rdr_east UNION ALL SELECT 'west', * FROM rdr_west"
      )
      val expected = "SELECT region, id, day_key FROM rdr_regions " +
        s"WHERE region IN ('east','west') AND day_key BETWEEN ${date(179)} AND ${date(0)}"
      val statement = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $mv TBLPROPERTIES " +
        s"('${MaterializedViewLifecycle.QueryHashKey}'='$hash') PARTITIONED BY (day_key) REFRESH POLICY INCREMENTAL STRICT AS " +
        expected.replace("rdr_regions", s"rdr_regions $options")
      val refresh = s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS"
      approved(statement)
      create(child, s"SELECT region, COUNT(*) AS n FROM $mv GROUP BY region")
      val log = DeltaLog.forTable(spark, mvDataLocation(mv))
      Seq(12 -> false, 14 -> true).foreach { case (days, interrupt) =>
        if (interrupt) sql(s"VACUUM delta.`${log.dataPath}` RETAIN 168 HOURS").collect()
        val base = mvDataVersion(mv)
        append(days)
        approved(statement)
        if (interrupt) {
          val failure = intercept[IllegalStateException] {
            CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("after optimize")) {
              approved(refresh)
            }
          }
          failure.getMessage should include("after optimize")
          OpenIvmRocksDBRegistry.closeAll()
        }
        val receipt = approved(refresh).head
        receipt.getString(5) shouldBe "incremental_executed"
        val end     = mvDataVersion(mv)
        val commits = log.getChanges(base + 1L, failOnDataLoss = true).map(_._2.toVector).toVector
        commits.flatMap(_.collect { case i: CommitInfo => i.operation }) shouldBe Vector("WRITE", "OPTIMIZE")
        commits.flatten.count(_.isInstanceOf[SetTransaction]) shouldBe 1
        json.readTree(RefreshEvidence.evidence(spark, mv, receipt.getString(4))).get("mv_version").asLong() shouldBe end
        assertMvCorrect(mv, expected)
        guarded(child).getString(5) shouldBe "incremental_executed"
        assertMvCorrect(child, s"SELECT region, COUNT(*) AS n FROM ($expected) GROUP BY region")
        approved(refresh).head.getString(5) shouldBe "no_pending_deltas"
        mvDataVersion(mv) shouldBe end
      }
    } finally saved.foreach(spark.conf.set(compact, _))
  }

  it("rejects foreign data, metadata drift and duplicate transactions immediately and on retry") {
    def reject(suffix: String)(interfere: DeltaLog => Unit): Unit = withClue(suffix) {
      val src = s"rdr_${suffix}_src"
      val mv  = s"rdr_${suffix}_mv"
      spark.sql(s"CREATE TABLE $src USING DELTA AS SELECT 1 AS id")
      create(mv, s"SELECT id FROM $src $options")
      val initial = MvCatalog.lookup(spark, TableIdentifier(mv)).get
      val log     = DeltaLog.forTable(spark, initial.location)
      sql(s"INSERT INTO $src VALUES (2)")
      val failed = intercept[IllegalArgumentException] {
        CommandConcurrencyInjection.withBeforeRefreshFinalize(interfere(log)) {
          guarded(mv)
        }
      }
      failed.getMessage should include("unique transaction proof")
      val written = mvDataVersion(mv)
      intercept[IllegalArgumentException](guarded(mv)).getMessage should include("Unproven Delta input publication")
      mvDataVersion(mv) shouldBe written
      CdfWatermarkCatalog.get(spark, mv, initial.sourceTables.head) shouldBe Some(0L)
    }
    reject("foreign")(log => spark.sql(s"INSERT INTO delta.`${log.dataPath}` VALUES (3)").collect())
    reject("alter")(log =>
      spark.sql(s"ALTER TABLE delta.`${log.dataPath}` SET TBLPROPERTIES ('recovery.test'='1')").collect()
    )
    reject("duplicate") { log =>
      val marker = log
        .getChanges(log.update().version, failOnDataLoss = true)
        .next()
        ._2
        .collectFirst { case txn: SetTransaction =>
          txn
        }
        .get
      log.startTransaction(None, None).commit(Seq(marker), DeltaOperations.ManualUpdate)
    }
  }

  it("repairs only a lagging Delta watermark from the published cut after a crash and target compaction") {
    val saved = spark.conf.getOption(FeatureGate.CatalogBackendKey)
    spark.conf.set(FeatureGate.CatalogBackendKey, "delta")
    try {
      val src = "rdr_delta_source"
      val mv  = "rdr_delta_cut"
      spark.sql(s"CREATE TABLE $src USING DELTA AS SELECT 1 AS id")
      create(mv, s"SELECT id FROM $src $options")
      val meta   = MvCatalog.lookup(spark, TableIdentifier(mv)).get
      val source = meta.sourceTables.head
      sql(s"INSERT INTO $src VALUES (2),(2)")
      var intent = Option.empty[String]
      CommandConcurrencyInjection.withBeforeRefreshFinalize {
        intent = RetainedDeltaRows.pending(spark, mv)
      } {
        guarded(mv).getString(5) shouldBe "incremental_executed"
      }
      RetainedDeltaRows.pending(spark, mv) shouldBe None
      val written = mvDataVersion(mv)
      // Recreate the cut after the metadata merge and before markConsumed and intent retirement.
      CdfWatermarkCatalog.removeForView(spark, mv)
      CdfWatermarkCatalog.put(spark, mv, source, 0L)
      RetainedDeltaRows.prepare(spark, mv, intent.get)
      OpenIvmRocksDBRegistry.closeAll()
      sql(s"OPTIMIZE delta.`${meta.location}`").collect()
      val compacted = mvDataVersion(mv)
      compacted should be > written
      sql(s"INSERT INTO $src VALUES (3)")
      guarded(mv).getString(5) shouldBe "incremental_executed"
      mvDataVersion(mv) shouldBe compacted
      CdfWatermarkCatalog.get(spark, mv, source) shouldBe Some(1L)
      RetainedDeltaRows.pending(spark, mv) shouldBe None
      assertMvCorrect(mv, "SELECT * FROM VALUES (1),(2),(2) AS t(id)")
      guarded(mv).getString(5) shouldBe "incremental_executed"
      assertMvCorrect(mv, s"SELECT id FROM $src")
      val end = mvDataVersion(mv)
      CdfWatermarkCatalog.removeForView(spark, mv)
      CdfWatermarkCatalog.put(spark, mv, source, 1L)
      guarded(mv).getString(5) shouldBe "no_pending_deltas"
      CdfWatermarkCatalog.get(spark, mv, source) shouldBe Some(2L)
      CdfWatermarkCatalog.put(spark, mv, source, 3L)
      intercept[IllegalArgumentException](guarded(mv)).getMessage should include("watermark")
      mvDataVersion(mv) shouldBe end
    } finally
      saved.fold(spark.conf.unset(FeatureGate.CatalogBackendKey))(spark.conf.set(FeatureGate.CatalogBackendKey, _))
  }

  it("republishes an approved refresh after sync fails without applying newly arrived rows in its retry") {
    val src = "rdr_observer_source"
    val mv  = "rdr_observer"
    spark.sql(s"CREATE TABLE $src (k INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1)")
    create(mv, s"SELECT k FROM $src $options")
    sql(s"INSERT INTO $src VALUES (2)")
    val statement = s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS"
    val plan      = json.readTree(DeltaInputPlan.explain(spark, statement))
    val ticket    = DeltaInputPlan.approve(spark, statement, plan.get("approval_sha256").asText())
    try {
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() =>
        throw new java.io.IOException("injected before sync")
      )
      try {
        val failure = intercept[Exception](spark.sql(statement).collect())
        Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).map(_.getMessage).toList should contain(
          "injected before sync"
        )
      } finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
      val written = mvDataVersion(mv)
      sql(s"INSERT INTO $src VALUES (3)")
      spark.sql(statement).head().getString(5) shouldBe "incremental_executed"
      mvDataVersion(mv) shouldBe written
      intercept[IllegalArgumentException](spark.sql(statement))
      assertMvCorrect(mv, "SELECT * FROM VALUES (1),(2) AS t(k)")
    } finally DeltaInputPlan.release(spark, ticket)
    guarded(mv).getString(5) shouldBe "incremental_executed"
    assertMvCorrect(mv, s"SELECT * FROM $src")
  }

  it("replays the projected accepted bag, not the raw table or MV, after vacuum and state restore") {
    // A copy of the input outlives the VACUUM of the rows it accepted.
    spark.conf.set(FeatureGate.RetainedCopyEnabledKey, "true")
    try replayAfterVacuum()
    finally spark.conf.unset(FeatureGate.RetainedCopyEnabledKey)
  }

  private def replayAfterVacuum(): Unit = {
    val src = "rdr_history"
    val mv  = "rdr_rollup"
    spark.sql(s"CREATE TABLE $src (k INT, v BIGINT, ignored STRING) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,3,'x'),(1,3,'x'),(2,NULL,'y')")
    create(mv, s"SELECT k, SUM(v) AS total, COUNT(*) AS n FROM $src $options GROUP BY k")
    val created = RefreshEvidence.createRefreshId(spark, mv)
    sql(s"DELETE FROM $src WHERE k=1")
    val skipped = guarded(mv).getString(4)
    sql(s"INSERT INTO $src VALUES (1,4,'z')")
    val last = guarded(mv).getString(4)
    assertMvCorrect(mv, "SELECT * FROM VALUES (1,10L,3L),(2,NULL,1L) AS t(k,total,n)")

    val vacuum = spark.newSession()
    vacuum.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    vacuum.sql(s"VACUUM $src RETAIN 0 HOURS").collect()
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()
    Seq(created, skipped, last).foreach { id =>
      val source = json.readTree(RefreshEvidence.evidence(spark, mv, id)).get("sources").get(0)
      source.get("retained_columns").toString shouldBe """["k","v"]"""
      val replay = RefreshEvidence.expected(spark, mv, id)
      val leaf   = replay.queryExecution.analyzed.collect { case r: LogicalRDD => r }.head
      leaf.rdd.name shouldBe source.get("retained_scan").asText()
      RefreshEvidence.verifyRetainedInput(spark, mv, id, source.get("name").asText(), leaf.rdd) shouldBe true
      RefreshEvidence.verifyRetainedInput(
        spark,
        mv,
        id,
        source.get("name").asText(),
        spark.sparkContext.emptyRDD[Int]
      ) shouldBe false
      val actual = RefreshEvidence.actual(spark, mv, id)
      actual.exceptAll(replay).count() shouldBe 0L
      replay.exceptAll(actual).count() shouldBe 0L
    }
    sql(s"INSERT INTO $src VALUES (1,5,'w')")
    guarded(mv).getString(5) shouldBe "incremental_executed"
    assertMvCorrect(mv, "SELECT * FROM VALUES (1,15L,4L),(2,NULL,1L) AS t(k,total,n)")
  }

  it("recovers exactly the interrupted transaction without replaying its rows or consuming later commits") {
    val src = "rdr_publish"
    val mv  = "rdr_resume"
    spark.sql(s"CREATE TABLE $src (k INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1)")
    create(mv, s"SELECT k FROM $src $options")
    val initial = MvCatalog.lookup(spark, TableIdentifier(mv)).get
    val source  = initial.sourceTables.head
    sql(s"INSERT INTO $src VALUES (2),(2)")
    val failed = intercept[IllegalStateException] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize(
        throw new IllegalStateException("injected publication failure")
      ) {
        guarded(mv)
      }
    }
    failed.getMessage should include("injected publication failure")
    CdfWatermarkCatalog.get(spark, mv, source) shouldBe Some(1L)
    val written = mvDataVersion(mv)
    OpenIvmRocksDBRegistry.closeAll()
    sql(s"INSERT INTO $src VALUES (3)")
    guarded(mv).getString(5) shouldBe "incremental_executed"
    mvDataVersion(mv) shouldBe written
    assertMvCorrect(mv, "SELECT * FROM VALUES (1),(2),(2) AS t(k)")
    CdfWatermarkCatalog.get(spark, mv, source) shouldBe Some(2L)
    guarded(mv).getString(5) shouldBe "incremental_executed"
    assertMvCorrect(mv, s"SELECT k FROM $src")
    guarded(mv).getString(5) shouldBe "no_pending_deltas"
    spark.sql(s"INSERT INTO delta.`${initial.location}` VALUES (42)")
    intercept[IllegalStateException](guarded(mv)).getMessage should include("state_lag")
    CdfWatermarkCatalog.get(spark, mv, source) shouldBe Some(3L)
  }

  it("preserves nested signed zeros at the exact reset cut and defers a later append") {
    val src = "rdr_reset_signs"
    val mv  = "rdr_reset_labels"
    sql(s"CREATE TABLE $src (payload STRUCT<x:DOUBLE>) USING DELTA")
    sql(s"INSERT INTO $src SELECT named_struct('x', 7D)")
    val projection = s"SELECT CAST(payload.x AS STRING) AS label FROM $src"
    create(mv, s"$projection WITH ('changeFeedMode'='cdf')")
    sql(s"INSERT OVERWRITE TABLE $src SELECT named_struct('x', 0D)")
    sql(s"INSERT INTO $src SELECT named_struct('x', CAST('-0.0' AS DOUBLE))")
    val reset = CommandConcurrencyInjection.withAfterRefreshCollect {
      sql(s"INSERT INTO $src SELECT named_struct('x', 9D)").collect()
    } {
      guarded(mv)
    }
    reset.getString(6) shouldBe "whole_source_overwrite"
    assertMvCorrect(mv, "SELECT * FROM VALUES ('0.0'), ('-0.0') AS t(label)")
    val cut = json.readTree(RefreshEvidence.evidence(spark, mv, reset.getString(4))).get("sources").get(0)
    cut.get("baseline_version").asLong() shouldBe 2L
    cut.get("version").asLong() shouldBe 3L
    guarded(mv).getString(5) shouldBe "incremental_executed"
    assertMvCorrect(mv, projection)
    guarded(mv).getString(5) shouldBe "no_pending_deltas"
  }

  it("applies an exact reset suffix without grouping unused maps or losing a skipping sibling") {
    val src  = "rdr_reset_map"
    val side = "rdr_reset_retained"
    val mv   = "rdr_reset_mixed"
    spark.sql(
      s"CREATE TABLE $src (id INT, extras MAP<STRING,INT>) USING DELTA " +
        "TBLPROPERTIES ('delta.enableDeletionVectors'='false')"
    )
    sql(s"CREATE TABLE $side (id INT) USING DELTA")
    sql(s"INSERT INTO $src SELECT 1, map('n', 1)")
    sql(s"INSERT INTO $side VALUES (10)")
    create(
      mv,
      s"""SELECT id FROM $src WITH ('changeFeedMode'='log')
         |UNION ALL SELECT id FROM $side WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')""".stripMargin
    )
    sql(s"INSERT OVERWRITE TABLE $src SELECT id, map('n', id) FROM VALUES (2),(3),(3),(4) AS t(id)")
    sql(s"INSERT INTO $src SELECT 5, map('n',5)")
    sql(s"UPDATE $src SET id=6 WHERE id=4")
    sql(s"DELETE FROM $src WHERE id=2")
    sql(s"DELETE FROM $side WHERE id=10")
    sql(s"INSERT INTO $side VALUES (11)")
    val reset = guarded(mv)
    reset.getString(5) shouldBe "correctness_repair_executed"
    reset.getString(6) shouldBe "whole_source_overwrite"
    assertMvCorrect(mv, "SELECT * FROM VALUES (3),(3),(5),(6),(10),(11) AS t(id)")
    guarded(mv).getString(5) shouldBe "no_pending_deltas"
  }

  it("pins an accepted end before the next append and refuses settings drift even on an overwrite") {
    val src = "rdr_cut_src"
    val mv  = "rdr_cut_mv"
    spark.sql(s"CREATE TABLE $src (id INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1)")
    create(mv, s"SELECT id FROM $src $options")
    sql(s"INSERT INTO $src VALUES (2)")
    CommandConcurrencyInjection.withAfterRefreshCollect(sql(s"INSERT INTO $src VALUES (3)").collect()) {
      guarded(mv)
    }
    assertMvCorrect(mv, "SELECT * FROM VALUES (1),(2) AS t(id)")
    guarded(mv)
    assertMvCorrect(mv, s"SELECT id FROM $src")
    sql(s"INSERT OVERWRITE TABLE $src VALUES (4)")
    val key  = "spark.sql.session.timeZone"
    val zone = spark.conf.get(key)
    spark.conf.set(key, if (zone == "America/New_York") "UTC" else "America/New_York")
    try intercept[IllegalArgumentException](guarded(mv)).getMessage should include("settings changed")
    finally spark.conf.set(key, zone)
    assertMvCorrect(mv, "SELECT * FROM VALUES (1),(2),(3) AS t(id)")
    guarded(mv).getString(6) shouldBe "whole_source_overwrite"
    assertMvCorrect(mv, s"SELECT id FROM $src")
  }

  it("reclaims reset lookup ancestors after restoring the pre-cut backup, including partial retirement") {
    val events = "rdr_lookup_events"
    val labels = "rdr_lookup_labels"
    val other  = "rdr_lookup_sibling"
    val target = "rdr_lookup_output"
    val owner  = RetainedDeltaRows.streamOwner(StreamingTableMetadata.canonicalIdentity(spark, Seq(target)))
    val remote = new File(warehouseDir, "state-sync-remote")
    val image  = new File(warehouseDir, "lookup-before-cut")
    val statement =
      s"""CREATE STREAMING TABLE $target AS SELECT e.id, l.label, s.code FROM STREAM($events) e
         |JOIN $labels $options l ON e.id=l.id JOIN $other $options s ON e.id=s.id""".stripMargin

    def start() = {
      val id = spark.sql(statement).head().getAs[String]("query_id")
      Option(spark.streams.get(id)).getOrElse(fail("Lookup stream did not start"))
    }
    def segments(): Set[String] = {
      val path = RetainedDeltaRows.statePath(spark, owner)
      val db   = OpenIvmRocksDBRegistry.getOrOpen(spark, path, OpenIvmStatePaths.PerMvColumnFamilies)
      db.withSession {
        db.prefixScan("default", RocksDBCodec.utf8("accepted_input:v1:"))
          .map { case (key, _) => RocksDBCodec.fromUtf8(key).split(":", 4)(2) }
          .toSet
      }
    }
    def restore(from: File): Unit = {
      val deadline = 30.seconds.fromNow
      while (!OpenIvmStateSync.allBackupStatesIdleForTesting && deadline.hasTimeLeft()) Thread.sleep(20L)
      OpenIvmStateSync.allBackupStatesIdleForTesting shouldBe true
      OpenIvmRocksDBRegistry.closeAll()
      deleteDir(new File(warehouseDir, "_openivm"))
      OpenIvmStateSync.resetForTesting()
      if (from != remote) {
        // The pre-cut snapshot must be the latest publication, not a stale local copy beside a newer remote.
        val conf = spark.sessionState.newHadoopConf()
        val src  = new Path(from.toURI)
        val fs   = src.getFileSystem(conf)
        deleteDir(remote)
        FileUtil.copy(fs, src, fs, new Path(remote.toURI), false, conf) shouldBe true
      }
      OpenIvmStateSync.maybeRestore(spark)
    }

    spark.sql(s"CREATE TABLE $events USING DELTA AS SELECT 1 AS id")
    spark.sql(s"CREATE TABLE $labels USING DELTA AS SELECT 1 AS id, 'old' AS label")
    spark.sql(s"CREATE TABLE $other USING DELTA AS SELECT * FROM VALUES (1, 'x'), (2, 'y'), (3, 'z') AS t(id,code)")
    val first = start()
    val (old, oldHead) =
      try {
        first.processAllAvailable()
        val initial = segments()
        spark.sql(s"INSERT INTO $labels VALUES (2, 'append')")
        spark.sql(s"INSERT INTO $events VALUES (2)")
        first.processAllAvailable()
        val prior = segments()
        (prior -- initial).size shouldBe 1
        spark.sql(s"INSERT OVERWRITE TABLE $labels VALUES (3, 'reset')")
        val captured = new AtomicBoolean(false)
        val lease    = new File(remote, ".openivm-state-sync/writer")
        // Save the actual committed archive while the lookup still has its previous checkpoint.
        OpenIvmStateSync.setAfterSnapshotCommitHookForTesting { () =>
          val inBatch = spark.sparkContext.getLocalProperty("sql.streaming.queryId") == first.id.toString
          if (inBatch && captured.compareAndSet(false, true))
            FileUtils.copyDirectory(remote, image, ((entry: File) => entry != lease): FileFilter)
        }
        spark.sql(s"INSERT INTO $events VALUES (3)")
        first.processAllAvailable()
        captured.get() shouldBe true
        new File(image, ".openivm-state-sync/writer").exists() shouldBe false
        prior -> (prior -- initial).head
      } finally {
        OpenIvmStateSync.setAfterSnapshotCommitHookForTesting(null)
        first.stop()
      }
    val published = segments()
    (old intersect published).size shouldBe 1
    (old -- published).size shouldBe 2
    (published -- old).size shouldBe 1

    val leaked = Seq(false, true).map { partial =>
      restore(image)
      segments() shouldBe (old ++ published)
      // Once the superseded head is gone, following its link can no longer find the parent.
      if (partial) RetainedDeltaRows.discard(spark, owner, oldHead)
      val resumed = start()
      try {
        resumed.id shouldBe first.id
        spark.sql(s"INSERT INTO $events VALUES (1), (2), (3)")
        resumed.processAllAvailable()
      } finally resumed.stop()
      val local = segments()
      restore(remote)
      val restored = segments()
      published.subsetOf(local) shouldBe true
      published.subsetOf(restored) shouldBe true
      (local -- published).size -> (restored -- published).size
    }
    val expected = spark.sql(
      """SELECT * FROM VALUES (1,'old','x'), (2,'append','y'),
        |(3,'reset','z'), (3,'reset','z'), (3,'reset','z')""".stripMargin
    )
    val actual = spark.table(target)
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
    leaked shouldBe Seq(0 -> 0, 0 -> 0)
  }
}
