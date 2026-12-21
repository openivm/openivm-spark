package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog, StreamingDependencyCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}
import org.openivm.spark.streaming.{StreamingDependencyWitness, StreamingTableMetadata}

import java.io.{File, IOException}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.duration._

abstract class StreamingDependencySpecBase(slug: String) extends IvmParitySpecBase(slug) with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                  -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey         -> "false",
    FeatureGate.StreamingCheckpointArchiveUriKey -> new File(warehouseDir, "archive").toURI.toString
  )

  protected def drain(): Unit = {
    val deadline = 30.seconds.fromNow
    while (!OpenIvmStateSync.allBackupStatesIdleForTesting && deadline.hasTimeLeft()) Thread.sleep(20L)
    OpenIvmStateSync.allBackupStatesIdleForTesting shouldBe true
  }

  protected def restore(): Unit = {
    drain()
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()
  }

  protected def target(name: String) =
    StreamingTableMetadata.resolveDeltaTarget(spark, Seq(name), requireTableIdMarker = true)

  protected def runStream(statement: String): String = {
    val id    = sql(statement).head().getAs[String]("query_id")
    val query = Option(spark.streams.get(id)).getOrElse(fail("Stream did not start"))
    try query.processAllAvailable()
    finally query.stop()
    id
  }

  protected def failPublication(statement: String, onCommit: Int = 1): Unit = {
    val error    = new IOException("injected failure before marker rename")
    val attempts = new AtomicInteger()
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() =>
      if (attempts.incrementAndGet() == onCommit) throw error
    )
    try {
      val failure = intercept[Exception](sql(statement).collect())
      Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).toList should contain(error)
    } finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
  }

  protected def loseAsyncPublications[A](operation: => A): A = {
    drain()
    val failed = new AtomicBoolean()
    spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "true")
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => {
      failed.set(true)
      throw new IOException("injected async failure before marker rename")
    })
    val result =
      try operation
      finally {
        try drain()
        finally {
          OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
          spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "false")
        }
      }
    failed.get() shouldBe true
    result
  }
}

class StreamingDependencyRecoverySpec extends StreamingDependencySpecBase("streaming-dependency-recovery") {
  it("publishes before starting a writer, retries failure, and restores on first child access") {
    sql("CREATE TABLE sdr_first_source USING DELTA AS SELECT 1 AS id")
    runStream("CREATE STREAMING TABLE sdr_first_parent AS SELECT id FROM STREAM sdr_first_source")
    val create = "CREATE STREAMING TABLE sdr_first_child AS SELECT id FROM STREAM sdr_first_parent"
    failPublication(create)
    val child    = target("sdr_first_child")
    val metadata = new Path(child.checkpointLocation, "metadata")
    metadata.getFileSystem(spark.sessionState.newHadoopConf()).exists(metadata) shouldBe false
    spark.streams.active shouldBe empty
    failPublication(create)

    val id    = sql(create).head().getAs[String]("query_id")
    val query = spark.streams.get(id)
    try {
      query.processAllAvailable()
      val requests = OpenIvmStateSync.synchronousRequestCountForTesting(spark)
      sql(create).head().getAs[String]("run_id") shouldBe query.runId.toString
      OpenIvmStateSync.synchronousRequestCountForTesting(spark) shouldBe requests
    } finally query.stop()
    restore()
    runStream(create) shouldBe id
    assertMvCorrect("sdr_first_child", "SELECT 1 AS id")

    val drop = "DROP STREAMING TABLE IF EXISTS sdr_first_child"
    failPublication(drop)
    sql(drop).collect()
    restore()
    StreamingDependencyCatalog.lookup(spark, child.identity) shouldBe empty
    sql("DROP STREAMING TABLE sdr_first_parent").collect()
  }

  private def interruptBeforeManifest(statement: String): Unit = {
    val error = new IllegalStateException("interrupted before manifest publication")
    StreamingTableMetadata.setAfterTargetBoundHookForTesting(_ => throw error)
    try {
      val failure = intercept[Exception](sql(statement).collect())
      Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).toList should contain(error)
    } finally StreamingTableMetadata.setAfterTargetBoundHookForTesting(_ => ())
  }

  it("refuses an older parent-only archive after an async child commit, then cascades after repair") {
    sql("CREATE TABLE sdr_source USING DELTA AS SELECT 1 AS id")
    runStream("CREATE STREAMING TABLE sdr_parent AS SELECT id FROM STREAM sdr_source")
    val parent = target("sdr_parent")
    val create = "CREATE STREAMING TABLE sdr_child AS SELECT id FROM STREAM sdr_parent"
    val id     = loseAsyncPublications(runStream(create))
    val child  = target("sdr_child")
    val log    = DeltaLog.forTable(spark, new Path(child.dataPath))
    log.update().transactions.get(id) shouldBe Some(0L)
    val commit = new Path(child.checkpointLocation, "commits/0")
    commit.getFileSystem(spark.sessionState.newHadoopConf()).exists(commit) shouldBe true
    assertMvCorrect("sdr_child", "SELECT 1 AS id")
    restore()
    StreamingDependencyCatalog.lookup(spark, parent.identity) should not be empty
    StreamingDependencyCatalog.directChildren(spark, parent.identity) shouldBe empty
    val rebuild = "CREATE STREAMING TABLE sdr_parent OPTIONS ('onQueryChange'='rebuild') " +
      "AS SELECT id + 10 AS id FROM STREAM sdr_source"
    Seq(rebuild, "DROP STREAMING TABLE sdr_parent").foreach { statement =>
      intercept[AnalysisException](sql(statement).collect()).getMessage should include(
        "Incomplete streaming dependencies"
      )
    }
    target("sdr_parent") shouldBe parent
    target("sdr_child") shouldBe child
    StreamingTableMetadata.pendingResetIntent(spark, parent) shouldBe empty
    intercept[AnalysisException](sql("DROP STREAMING TABLE sdr_child").collect()).getMessage should
      include("Missing streaming dependencies")

    runStream(create) shouldBe id
    restore()
    // The first snapshot covers the reset plan. Lose the second, after deleting the child.
    failPublication(rebuild, onCommit = 2)
    spark.catalog.tableExists("sdr_child") shouldBe false
    commit.getFileSystem(spark.sessionState.newHadoopConf()).exists(commit) shouldBe false
    restore()
    failPublication(rebuild)
    StreamingTableMetadata.pendingResetIntent(spark, parent.identity) should not be empty
    restore()
    runStream(rebuild)
    assertMvCorrect("sdr_parent", "SELECT 11 AS id")
    restore()
    StreamingDependencyCatalog.directChildren(spark, parent.identity) shouldBe empty
    sql("DROP STREAMING TABLE sdr_parent").collect()
  }

  it("does not replay a reset plan that omits a child created after interruption") {
    sql("CREATE TABLE sdr_retry_source USING DELTA AS SELECT 1 AS id")
    runStream("CREATE STREAMING TABLE sdr_retry_parent AS SELECT id FROM STREAM sdr_retry_source")
    val parent = target("sdr_retry_parent")
    val rebuild = "CREATE STREAMING TABLE sdr_retry_parent OPTIONS ('onQueryChange'='rebuild') " +
      "AS SELECT id + 10 AS id FROM STREAM sdr_retry_source"
    failPublication(rebuild)
    StreamingTableMetadata.pendingResetIntent(spark, parent) should not be empty
    sql("CREATE MATERIALIZED VIEW sdr_retry_mv AS SELECT id FROM sdr_retry_parent").collect()
    intercept[AnalysisException](sql(rebuild).collect()).getMessage should include("Incomplete streaming dependencies")
    target("sdr_retry_parent") shouldBe parent
    sql("DROP MATERIALIZED VIEW sdr_retry_mv").collect()
    runStream("CREATE STREAMING TABLE sdr_retry_child AS SELECT id FROM STREAM sdr_retry_parent")
    intercept[AnalysisException](sql(rebuild).collect()).getMessage should include("Incomplete streaming dependencies")
    target("sdr_retry_parent") shouldBe parent
    assertMvCorrect("sdr_retry_child", "SELECT 1 AS id")
  }

  it("resumes a staged replacement with its old registration and child restored") {
    sql("CREATE TABLE sdr_bound_source USING DELTA AS SELECT 1 AS id")
    runStream("CREATE STREAMING TABLE sdr_bound_parent AS SELECT id FROM STREAM sdr_bound_source")
    runStream("CREATE STREAMING TABLE sdr_bound_child AS SELECT id FROM STREAM sdr_bound_parent")
    val old   = target("sdr_bound_parent")
    val child = target("sdr_bound_child")
    val rebuild = "CREATE STREAMING TABLE sdr_bound_parent OPTIONS ('onQueryChange'='rebuild') " +
      "AS SELECT id + 10 AS id FROM STREAM sdr_bound_source"
    interruptBeforeManifest(rebuild)
    val staged = StreamingTableMetadata.interruptedCreation(spark, Seq("sdr_bound_parent")).get
    staged.deltaTableId should not be old.deltaTableId
    restore()
    StreamingDependencyCatalog.lookup(spark, old.identity).map(_.deltaTableId) shouldBe Some(old.deltaTableId)
    StreamingDependencyCatalog.directChildren(spark, old.identity).map(_.deltaTableId) shouldBe Seq(child.deltaTableId)
    intercept[AnalysisException](sql(rebuild.replace("+ 10", "+ 20")).collect())
    StreamingDependencyCatalog.lookup(spark, old.identity).map(_.deltaTableId) shouldBe Some(old.deltaTableId)
    runStream(rebuild)
    target("sdr_bound_parent") shouldBe staged
    assertMvCorrect("sdr_bound_parent", "SELECT 11 AS id")
    restore()
    StreamingDependencyCatalog.lookup(spark, old.identity).map(_.deltaTableId) shouldBe Some(staged.deltaTableId)
    StreamingDependencyCatalog.directChildren(spark, old.identity) shouldBe empty
    StreamingTableMetadata.pendingResetIntent(spark, old.identity) shouldBe empty
    sql("DROP STREAMING TABLE sdr_bound_parent").collect()
  }

  it("retires a completed materialized generation from an older restored archive") {
    sql("CREATE TABLE sdr_mv_source USING DELTA AS SELECT 1 AS id")
    runStream("CREATE STREAMING TABLE sdr_mv_parent AS SELECT id FROM STREAM sdr_mv_source")
    sql("CREATE MATERIALIZED VIEW sdr_mv_child AS SELECT id FROM sdr_mv_parent").collect()
    val name = TableIdentifier("sdr_mv_child")
    val rebuild = "CREATE STREAMING TABLE sdr_mv_parent OPTIONS ('onQueryChange'='rebuild') " +
      "AS SELECT id + 10 AS id FROM STREAM sdr_mv_source"

    failPublication(rebuild, onCommit = 2)
    spark.catalog.tableExists("sdr_mv_child") shouldBe false
    restore()
    MvCatalog.lookup(spark, name).isDefined shouldBe true

    runStream(rebuild)
    spark.catalog.tableExists("sdr_mv_child") shouldBe false
    restore()
    MvCatalog.lookup(spark, name) shouldBe None
    assertMvCorrect("sdr_mv_parent", "SELECT 11 AS id")
    sql("DROP STREAMING TABLE sdr_mv_parent").collect()
  }

  it("retires a materialized view's exact parent edge on explicit DROP") {
    sql("CREATE TABLE sdr_mv_drop_source USING DELTA AS SELECT 1 AS id")
    runStream("CREATE STREAMING TABLE sdr_mv_drop_parent AS SELECT id FROM STREAM sdr_mv_drop_source")
    sql("CREATE MATERIALIZED VIEW sdr_mv_drop_child AS SELECT id FROM sdr_mv_drop_parent").collect()

    sql("DROP MATERIALIZED VIEW sdr_mv_drop_child").collect()
    MvCatalog.lookup(spark, TableIdentifier("sdr_mv_drop_child")) shouldBe None
    sql("DROP STREAMING TABLE sdr_mv_drop_parent").collect()
  }

  it("preserves the staged static lookup version when first CREATE is retried") {
    sql("CREATE TABLE sdr_lookup_events USING DELTA AS SELECT 1 AS id")
    sql("CREATE TABLE sdr_lookup_labels USING DELTA AS SELECT 1 AS id, 'original' AS label")
    val path     = spark.sql("DESCRIBE DETAIL sdr_lookup_labels").select("location").head().getString(0)
    val baseline = DeltaLog.forTable(spark, new Path(path)).update().version
    val create = "CREATE STREAMING TABLE sdr_lookup_child AS " +
      "SELECT e.id, d.label FROM STREAM(sdr_lookup_events) WITH ('changeFeedMode'='log') AS e " +
      "JOIN sdr_lookup_labels WITH ('changeFeedMode'='log', 'skipChangeCommits'='true') AS d ON e.id = d.id"
    interruptBeforeManifest(create)
    StreamingTableMetadata.interruptedCreation(spark, Seq("sdr_lookup_child")) should not be empty
    sql("UPDATE sdr_lookup_labels SET label = 'updated' WHERE id = 1").collect()
    DeltaLog.forTable(spark, new Path(path)).update().version should be > baseline

    runStream(create)
    val manifest = StreamingTableMetadata.readOwnedManifest(spark, Seq("sdr_lookup_child"))
    manifest.lookupVersions.values.toSet shouldBe Set(baseline)
    assertMvCorrect("sdr_lookup_child", "SELECT 1 AS id, 'original' AS label")
    sql("DROP STREAMING TABLE sdr_lookup_child").collect()
    sql("DROP TABLE sdr_lookup_events").collect()
    sql("DROP TABLE sdr_lookup_labels").collect()
  }

  it("refuses a missing stream to MV to stream branch and a new child of its unregistered MV") {
    sql("CREATE TABLE sdr_missing_mv_source USING DELTA AS SELECT 1 AS id")
    runStream("CREATE STREAMING TABLE sdr_missing_mv_parent AS SELECT id FROM STREAM sdr_missing_mv_source")
    val parent  = target("sdr_missing_mv_parent")
    val name    = TableIdentifier("sdr_missing_mv_child")
    val leafSql = "CREATE STREAMING TABLE sdr_missing_mv_leaf AS SELECT id FROM STREAM sdr_missing_mv_child"
    val meta = loseAsyncPublications {
      sql("CREATE MATERIALIZED VIEW sdr_missing_mv_child AS SELECT id FROM sdr_missing_mv_parent").collect()
      runStream(leafSql)
      MvCatalog.lookup(spark, name).get
    }
    val leaf = target("sdr_missing_mv_leaf")
    restore()
    StreamingDependencyCatalog.lookup(spark, parent.identity) should not be empty
    MvCatalog.lookup(spark, name) shouldBe None
    StreamingDependencyCatalog.lookup(spark, leaf.identity) shouldBe empty
    val rebuild = "CREATE STREAMING TABLE sdr_missing_mv_parent OPTIONS ('onQueryChange'='rebuild') " +
      "AS SELECT id + 10 AS id FROM STREAM sdr_missing_mv_source"
    intercept[AnalysisException](sql(rebuild).collect()).getMessage should include("Incomplete streaming dependencies")

    intercept[AnalysisException](sql("DROP STREAMING TABLE sdr_missing_mv_parent").collect()).getMessage should
      include("Incomplete streaming dependencies")
    target("sdr_missing_mv_parent") shouldBe parent
    target("sdr_missing_mv_leaf") shouldBe leaf
    assertMvCorrect("sdr_missing_mv_leaf", "SELECT 1 AS id")
    StreamingTableMetadata.pendingResetIntent(spark, parent) shouldBe empty
    val fresh = leafSql.replace("sdr_missing_mv_leaf", "sdr_missing_mv_new")
    intercept[AnalysisException](sql(fresh).collect()).getMessage should include(
      "missing its restored OpenIVM catalog row"
    )
    spark.catalog.tableExists("sdr_missing_mv_new") shouldBe false
    spark.streams.active shouldBe empty

    MvCatalog.upsert(spark, meta)
    runStream(leafSql)
    runStream(fresh)
    sql("DROP STREAMING TABLE sdr_missing_mv_parent").collect()
    spark.catalog.tableExists("sdr_missing_mv_leaf") shouldBe false
    spark.catalog.tableExists("sdr_missing_mv_new") shouldBe false
  }

  it("retries generation-bound child marker retirement after the table is already missing") {
    sql("CREATE TABLE sdr_retire_source USING DELTA AS SELECT 1 AS id")
    runStream("CREATE STREAMING TABLE sdr_retire_parent AS SELECT id FROM STREAM sdr_retire_source")
    runStream("CREATE STREAMING TABLE sdr_retire_child AS SELECT id FROM STREAM sdr_retire_parent")
    val child    = target("sdr_retire_child")
    val parent   = target("sdr_retire_parent")
    val injected = new AtomicBoolean()
    StreamingDependencyWitness.setBeforeMarkerRetirementHookForTesting(() =>
      if (injected.compareAndSet(false, true)) throw new IOException("injected marker retirement failure")
    )
    try intercept[Exception](sql("DROP STREAMING TABLE sdr_retire_child").collect())
    finally StreamingDependencyWitness.setBeforeMarkerRetirementHookForTesting(null)

    injected.get() shouldBe true
    spark.catalog.tableExists("sdr_retire_child") shouldBe false
    StreamingDependencyCatalog.lookup(spark, child.identity) should not be empty
    sql("DROP STREAMING TABLE IF EXISTS sdr_retire_child").collect()
    StreamingDependencyCatalog.lookup(spark, child.identity) shouldBe empty
    StreamingDependencyCatalog.directChildren(spark, parent.identity) shouldBe empty
    sql("DROP STREAMING TABLE sdr_retire_parent").collect()
  }

  it("does not certify a legacy generation by resuming its writer") {
    sql("CREATE TABLE sdr_legacy_source USING DELTA AS SELECT 1 AS id")
    val create = "CREATE STREAMING TABLE sdr_legacy AS SELECT id FROM STREAM sdr_legacy_source"
    val id     = runStream(create)
    val parent = target("sdr_legacy")
    val dir    = new Path(parent.dataPath, "_openivm-streaming-children-v1")
    val fs     = dir.getFileSystem(spark.sessionState.newHadoopConf())
    fs.rename(dir, new Path(dir.getParent, "_saved")) shouldBe true
    restore()
    runStream(create) shouldBe id
    intercept[AnalysisException](sql("DROP STREAMING TABLE sdr_legacy").collect()).getMessage should
      include("missing generation witness")
    assertMvCorrect("sdr_legacy", "SELECT 1 AS id")
  }
}
