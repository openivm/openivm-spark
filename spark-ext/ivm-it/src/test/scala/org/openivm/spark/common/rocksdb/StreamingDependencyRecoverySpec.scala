package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  FeatureGate,
  MvCatalog,
  MvMetadata,
  OpenIvmStatePaths,
  RocksDbMvCatalogBackend,
  StreamingDependencyCatalog
}
import org.openivm.spark.compiler.SparkTimeTravelSql
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}
import org.openivm.spark.streaming.{StreamingDependencyWitness, StreamingPathFault, StreamingTableMetadata}

import java.io.{File, IOException}
import java.nio.file.{Files, Paths}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.collection.mutable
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
    spark.conf.set(FeatureGate.StateSyncAsyncRetryMaxAttemptsKey, "1")
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => {
      failed.set(true)
      throw new IOException("injected async failure before marker rename")
    })
    val result =
      try operation
      finally {
        try drain()
        finally {
          OpenIvmStateSync.discardPendingPublicationsForTesting()
          OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
          spark.conf.set(FeatureGate.StateSyncAsyncEnabledKey, "false")
          spark.conf.unset(FeatureGate.StateSyncAsyncRetryMaxAttemptsKey)
        }
      }
    failed.get() shouldBe true
    result
  }
}

class StreamingDependencyRecoverySpec extends StreamingDependencySpecBase("streaming-dependency-recovery") {
  it("opens each cold MV shard once across streaming sources and sees catalog changes on the next CREATE") {
    val inputs = Seq("sdr_open_a", "sdr_open_b", "sdr_open_c")
    inputs.zipWithIndex.foreach { case (name, n) => sql(s"CREATE TABLE $name USING DELTA AS SELECT $n AS id") }
    val changed = "sdr_open_changed"
    val dropped = "sdr_open_dropped"
    val created = "sdr_open_created"
    def create(name: String): Unit = {
      sql(s"CREATE MATERIALIZED VIEW $name AS SELECT id FROM ${inputs.head}").collect()
      ()
    }
    def meta(name: String): MvMetadata = MvCatalog.lookup(spark, TableIdentifier(name)).get
    def store(meta: MvMetadata): String =
      OpenIvmStatePaths.perMvDbPath(spark, RocksDbMvCatalogBackend.serializeName(meta.name))
    create(changed)
    create(dropped)
    val original     = meta(changed)
    val changedStore = store(original)
    val droppedStore = store(meta(dropped))
    restore()
    OpenIvmStateSync.maybeRestore(spark)
    Seq(changedStore, droppedStore).foreach { path =>
      Files.isRegularFile(Paths.get(path, "CURRENT")) shouldBe true
      Files.notExists(Paths.get(path, "IDENTITY")) shouldBe true
    }

    def streamOpens(name: String, source: Seq[String] = inputs): Map[String, Int] = {
      val counts = mutable.Map.empty[String, Int]
      val root   = OpenIvmStatePaths.mvsRoot(spark).toString + File.separator
      OpenIvmRocksDB.beforeSnapshotOpenHookForTesting =
        path => if (path.startsWith(root)) counts.synchronized { counts.update(path, counts.getOrElse(path, 0) + 1) }
      try {
        val body = source.map(input => s"SELECT id FROM STREAM $input").mkString(" UNION ALL ")
        runStream(s"CREATE STREAMING TABLE $name AS $body")
        counts.synchronized(counts.toMap)
      } finally OpenIvmRocksDB.beforeSnapshotOpenHookForTesting = _ => ()
    }

    streamOpens("sdr_open_cold") shouldBe Map(changedStore -> 1, droppedStore -> 1)
    assertMvCorrect("sdr_open_cold", "SELECT * FROM VALUES (0),(1),(2) AS t(id)")
    streamOpens("sdr_open_warm") shouldBe empty

    val revised = original.copy(properties = original.properties + ("test.catalogEpoch" -> "next"))
    MvCatalog.upsert(spark, revised)
    OpenIvmRocksDBRegistry.close(changedStore)
    streamOpens("sdr_open_after_change") shouldBe Map(changedStore -> 1)
    MvCatalog.list(spark).find(_.name.table == changed) shouldBe Some(revised)

    create(created)
    val createdStore = store(meta(created))
    OpenIvmRocksDBRegistry.close(createdStore)
    val withParent = "sdr_open_after_create"
    streamOpens(withParent, inputs :+ created) shouldBe Map(createdStore -> 1)
    val child = StreamingDependencyCatalog.lookup(spark, target(withParent).identity).get
    child.sources.map(_.parentDeltaTableId) shouldBe Seq(meta(created).properties(MvMetadata.TargetDeltaTableIdKey))

    sql(s"DROP MATERIALIZED VIEW $dropped")
    streamOpens("sdr_open_after_drop") shouldBe empty
    MvCatalog.list(spark).map(_.name.table) should not contain dropped
  }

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
    failPublication(drop, onCommit = 2)
    spark.catalog.tableExists("sdr_first_child") shouldBe false
    sql(drop).collect()
    restore()
    StreamingDependencyCatalog.lookup(spark, child.identity) shouldBe empty
    sql("DROP STREAMING TABLE sdr_first_parent").collect()
  }

  it("retires only archived children when the last published snapshot predates a completed DROP") {
    sql("CREATE TABLE sdr_publish_source USING DELTA AS SELECT 1 AS id")
    runStream("CREATE STREAMING TABLE sdr_publish_parent AS SELECT id FROM STREAM sdr_publish_source")
    runStream("CREATE STREAMING TABLE sdr_publish_child AS SELECT id FROM STREAM sdr_publish_parent")
    val parent = target("sdr_publish_parent")
    val child  = target("sdr_publish_child")
    failPublication("DROP STREAMING TABLE sdr_publish_child", onCommit = 2)
    spark.catalog.tableExists("sdr_publish_child") shouldBe false
    restore()
    StreamingDependencyCatalog.directChildren(spark, parent.identity).map(_.deltaTableId) shouldBe Seq(
      child.deltaTableId
    )
    assertMvCorrect("sdr_publish_parent", "SELECT 1 AS id")
    sql("DROP STREAMING TABLE sdr_publish_parent").collect()
    restore()
    StreamingDependencyCatalog.lookup(spark, child.identity) shouldBe empty
    StreamingDependencyCatalog.lookup(spark, parent.identity) shouldBe empty
  }

  Seq("direct", "child", "rebuild", "cascade").foreach { cut =>
    it(s"replays a journaled DROP handback from the preceding dependency snapshot ($cut)") {
      val root  = s"sdr_handback_$cut"
      val child = s"${root}_child"
      sql(s"CREATE TABLE ${root}_src USING DELTA AS SELECT 1 AS id")
      runStream(s"CREATE STREAMING TABLE $root AS SELECT id FROM STREAM ${root}_src")
      val parent = target(root)
      val nested = cut == "child" || cut == "cascade"
      if (nested) runStream(s"CREATE STREAMING TABLE $child AS SELECT id FROM STREAM $root")
      val old    = if (nested) target(child) else parent
      val record = StreamingDependencyCatalog.lookup(spark, old.identity).get
      val name   = if (cut == "child") child else root
      val source = if (cut == "child") root else s"${root}_src"
      val rebuild =
        s"CREATE STREAMING TABLE $name OPTIONS ('onQueryChange'='rebuild') AS SELECT id + 10 AS id FROM STREAM $source"
      if (cut == "direct" || cut == "child") failPublication(rebuild)
      else {
        StreamingPathFault.install(spark)
        StreamingPathFault.failAfterRename(_.contains("/_openivm-checkpoint-"))
        try intercept[Exception](sql(rebuild).collect()).getMessage should include("Injected failure")
        finally StreamingPathFault.disarm()
      }
      val journal = if (cut == "child") old else parent
      StreamingTableMetadata.pendingResetIntent(spark, journal) should not be empty
      failPublication(s"DROP STREAMING TABLE $name", onCommit = 2)
      StreamingTableMetadata.pendingResetIntent(spark, journal) shouldBe None
      val dir      = new File(warehouseDir, s"archive/spark_catalog/default/${old.name.last}")
      def archives = dir.list().filter(_.startsWith("_openivm-checkpoint-")).toSet
      val moved    = archives
      moved should have size 1
      restore()
      StreamingDependencyCatalog.lookup(spark, old.identity) shouldBe Some(record)
      if (nested) StreamingDependencyCatalog.directChildren(spark, parent.identity) shouldBe Seq(record)
      sql(s"DROP STREAMING TABLE IF EXISTS $root").head().getAs[String]("status") shouldBe "dropped"
      archives shouldBe moved
      restore()
      StreamingDependencyCatalog.lookup(spark, old.identity) shouldBe None
      StreamingDependencyCatalog.lookup(spark, parent.identity) shouldBe None
      StreamingDependencyCatalog.directChildren(spark, parent.identity) shouldBe empty
    }
  }

  it("replays a restored mixed cascade without a second checkpoint or materialized archive") {
    sql("CREATE TABLE sdr_mixed_source USING DELTA AS SELECT 1 AS id")
    runStream("CREATE STREAMING TABLE sdr_mixed_parent AS SELECT id FROM STREAM sdr_mixed_source")
    sql("CREATE MATERIALIZED VIEW sdr_mixed_mv AS SELECT id FROM sdr_mixed_parent").collect()
    runStream("CREATE STREAMING TABLE sdr_mixed_child AS SELECT id FROM STREAM sdr_mixed_mv")
    val parent = target("sdr_mixed_parent")
    val child  = target("sdr_mixed_child")
    val names  = Seq("sdr_mixed_parent", "sdr_mixed_mv", "sdr_mixed_child")
    def archives = names.map { name =>
      val dir = new File(warehouseDir, s"archive/spark_catalog/default/$name")
      dir.list().filter(_.startsWith("_openivm-checkpoint-")).toSet
    }
    val drop = "DROP STREAMING TABLE IF EXISTS sdr_mixed_parent"
    failPublication(drop, onCommit = 2)
    names.foreach(name => spark.catalog.tableExists(name) shouldBe false)
    val moved = archives
    moved.foreach(_ should have size 1)
    restore()
    StreamingDependencyCatalog.lookup(spark, child.identity) should not be empty
    sql(drop).head().getAs[String]("status") shouldBe "dropped"
    archives shouldBe moved
    restore()
    StreamingDependencyCatalog.lookup(spark, parent.identity) shouldBe empty
    StreamingDependencyCatalog.lookup(spark, child.identity) shouldBe empty
  }

  it("checks a restored missing MV child's generation even without an archive URI") {
    val archive  = FeatureGate.StreamingCheckpointArchiveUriKey
    val original = spark.conf.get(archive)
    try {
      spark.conf.unset(archive)
      sql("CREATE TABLE sdr_lost_src USING DELTA AS SELECT 1 AS id")
      sql("CREATE MATERIALIZED VIEW sdr_lost_parent AS SELECT id FROM sdr_lost_src")
      sql("CREATE MATERIALIZED VIEW sdr_lost_child AS SELECT id FROM sdr_lost_parent")
      OpenIvmStateSync.backupNow(spark)
      failPublication("DROP MATERIALIZED VIEW sdr_lost_child")
      restore()

      val child = TableIdentifier("sdr_lost_child")
      val stale = MvCatalog.lookupStored(spark, child).get
      spark.catalog.tableExists(child.table) shouldBe false
      // The retirement receipt is the generation proof. Without it the restored row is refused.
      val index =
        StreamingTableMetadata.resetIndexPath(spark, StreamingDependencyCatalog.materializedIdentity(child.table))
      val proof = new Path(index.getParent, s"retire-${index.getName}")
      val saved = new Path(index.getParent, s"saved-${index.getName}")
      val fs    = proof.getFileSystem(spark.sessionState.newHadoopConf())
      fs.rename(proof, saved) shouldBe true
      val refused = intercept[AnalysisException](sql("DROP MATERIALIZED VIEW sdr_lost_parent").collect())
      refused.getMessage should include("'materialized:sdr_lost_parent': 0 durable children, 1 planned")
      refused.getMessage should include("sdr_lost_child")
      MvCatalog.lookupStored(spark, child) shouldBe Some(stale)
      assertMvCorrect("sdr_lost_parent", "SELECT 1 AS id")
      fs.rename(saved, proof) shouldBe true
      sql("DROP MATERIALIZED VIEW sdr_lost_parent CASCADE").collect()
      restore()
      MvCatalog.lookupStored(spark, child) shouldBe empty
      MvCatalog.lookupStored(spark, TableIdentifier("sdr_lost_parent")) shouldBe empty
    } finally spark.conf.set(archive, original)
  }

  it("replays an unpublished MV-only cascade only in the original namespace without a streaming archive") {
    val archive  = FeatureGate.StreamingCheckpointArchiveUriKey
    val original = spark.conf.get(archive)
    try {
      spark.conf.unset(archive)
      sql("CREATE TABLE sdr_tree_src USING DELTA AS SELECT 1 AS id")
      sql("CREATE MATERIALIZED VIEW sdr_tree_p AS SELECT id FROM sdr_tree_src")
      sql("CREATE MATERIALIZED VIEW sdr_tree_c AS SELECT id FROM sdr_tree_p")
      sql("CREATE MATERIALIZED VIEW sdr_tree_d AS SELECT id FROM sdr_tree_c")
      val keys = Seq("sdr_tree_p", "sdr_tree_c", "sdr_tree_d").map(n => TableIdentifier(n))
      OpenIvmStateSync.backupNow(spark)
      val drop = "DROP MATERIALIZED VIEW IF EXISTS default.sdr_tree_p CASCADE"
      failPublication(drop)
      MaterializedDropProofs.targets(warehouseDir) shouldBe keys.map(_.table).toSet
      keys.foreach(k => spark.catalog.tableExists(k.table) shouldBe false)
      restore()
      sql("CREATE DATABASE sdr_tree_other")
      sql("DROP MATERIALIZED VIEW IF EXISTS sdr_tree_other.sdr_tree_p").collect() shouldBe empty
      keys.foreach(k => MvCatalog.lookupStored(spark, k) should not be empty)
      val middle = StreamingDependencyCatalog.materializedIdentity("sdr_tree_c")
      val index  = StreamingTableMetadata.resetIndexPath(spark, middle)
      val proof  = new Path(index.getParent, s"retire-${index.getName}")
      val saved  = new Path(index.getParent, s"saved-${index.getName}")
      val fs     = proof.getFileSystem(spark.sessionState.newHadoopConf())
      fs.rename(proof, saved) shouldBe true
      val refused = intercept[AnalysisException](sql(drop).collect())
      Seq("sdr_tree_c", "sdr_tree_d").foreach(n => refused.getMessage should include(n))
      keys.foreach(k => MvCatalog.lookupStored(spark, k) should not be empty)
      MaterializedDropProofs.targets(warehouseDir) shouldBe keys.map(_.table).toSet
      fs.rename(saved, proof) shouldBe true
      sql(drop).collect().map(_.getAs[String]("dropped_dependent")).toSeq shouldBe
        Seq("spark_catalog.default.sdr_tree_d", "spark_catalog.default.sdr_tree_c")
      MaterializedDropProofs.targets(warehouseDir) shouldBe empty
      restore()
      keys.foreach(k => MvCatalog.lookupStored(spark, k) shouldBe empty)
      def guarded(view: String) =
        sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '0123456789abcdef0123456789abcdef' IF EXISTS").head()
      guarded("sdr_tree_other.sdr_tree_d").getString(0) shouldBe "absent"
      val removed = intercept[org.openivm.spark.commands.OpenIvmCascadeDroppedException](guarded("default.sdr_tree_d"))
      removed.root should include("sdr_tree_p")
    } finally spark.conf.set(archive, original)
  }

  Seq(false, true).foreach { qualified =>
    it(s"replays a bare root only in the namespace of its exact DROP event (qualified=$qualified)") {
      val name = s"sdr_bare_$qualified"
      val key  = TableIdentifier(name)
      sql(s"CREATE TABLE ${name}_src USING DELTA AS SELECT 1 AS id")
      sql(s"CREATE MATERIALIZED VIEW $name AS SELECT id FROM ${name}_src")
      val original = MvCatalog.lookupStored(spark, key).get
      runStream(s"CREATE STREAMING TABLE ${name}_child AS SELECT id FROM STREAM $name")
      val child = target(s"${name}_child")
      failPublication(s"DROP MATERIALIZED VIEW default.$name CASCADE", onCommit = 2)
      restore()
      MvCatalog.lookupStored(spark, key) shouldBe Some(original)
      StreamingDependencyCatalog.lookup(spark, child.identity) should not be empty
      sql(s"CREATE DATABASE ${name}_other")
      sql(s"DROP MATERIALIZED VIEW IF EXISTS ${name}_other.$name")
      MvCatalog.lookupStored(spark, key) shouldBe Some(original)
      if (qualified) {
        sql(s"CREATE TABLE $name USING DELTA AS SELECT 99 AS id")
        sql(s"DROP MATERIALIZED VIEW IF EXISTS default.$name")
        assertMvCorrect(name, "SELECT 99 AS id")
        MvCatalog.lookupStored(spark, key) shouldBe Some(original)
        sql(s"DROP TABLE $name")
      }
      val retry = if (qualified) s"default.$name" else s"IF EXISTS $name"
      sql(s"DROP MATERIALIZED VIEW $retry CASCADE")
      restore()
      MvCatalog.lookupStored(spark, key) shouldBe empty
      StreamingDependencyCatalog.lookup(spark, child.identity) shouldBe empty
    }
  }

  for {
    siblings <- Seq(false, true)
    pinned   <- Seq(false, true)
  } {
    it(s"replays distinct qualified generations with a shared short name (siblings $siblings, pinned $pinned)") {
      val p = s"sdr_shared_${siblings}_$pinned"
      val a = s"${p}_a.${p}_t"
      val b = s"${p}_b.${p}_t"
      sql(s"CREATE DATABASE ${p}_a")
      sql(s"CREATE DATABASE ${p}_b")
      sql(s"CREATE TABLE ${p}_src USING DELTA AS SELECT 1 AS id")
      runStream(s"CREATE STREAMING TABLE $p AS SELECT id FROM STREAM ${p}_src")
      runStream(s"CREATE STREAMING TABLE $a AS SELECT id FROM STREAM $p")
      runStream(s"CREATE STREAMING TABLE $b AS SELECT id FROM STREAM ${if (siblings) p else a}")
      val mv = TableIdentifier(s"${p}_mv")
      if (pinned) {
        val version = sql(s"DESCRIBE HISTORY $b LIMIT 1").head().getAs[Long]("version")
        sql(s"CREATE MATERIALIZED VIEW ${p}_mv AS SELECT id FROM $b VERSION AS OF $version")
        val properties = MvCatalog.lookupStored(spark, mv).get.properties
        properties.keySet should contain(SparkTimeTravelSql.PinnedSourceIdentitiesPropertyKey)
      } else sql(s"CREATE MATERIALIZED VIEW ${p}_mv REFRESH POLICY FULL AS SELECT id FROM $b")
      val streams = Seq(a, b).map(n => StreamingTableMetadata.canonicalIdentity(spark, n.split("\\.").toSeq))
      val drop    = s"DROP STREAMING TABLE ${if (siblings) p else a}"
      failPublication(drop, onCommit = 2)
      restore()
      streams.foreach(id => StreamingDependencyCatalog.lookup(spark, id) should not be empty)
      MvCatalog.lookupStored(spark, mv) should not be empty
      sql(drop).head().getAs[String]("status") shouldBe "dropped"
      restore()
      streams.foreach(id => StreamingDependencyCatalog.lookup(spark, id) shouldBe empty)
      MvCatalog.lookupStored(spark, mv) shouldBe empty
    }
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

  it("does not let a child created after interruption escape the reset plan") {
    sql("CREATE TABLE sdr_retry_source USING DELTA AS SELECT 1 AS id")
    runStream("CREATE STREAMING TABLE sdr_retry_parent AS SELECT id FROM STREAM sdr_retry_source")
    val parent = target("sdr_retry_parent")
    val rebuild = "CREATE STREAMING TABLE sdr_retry_parent OPTIONS ('onQueryChange'='rebuild') " +
      "AS SELECT id + 10 AS id FROM STREAM sdr_retry_source"
    val child = "CREATE STREAMING TABLE sdr_retry_child AS SELECT id FROM STREAM sdr_retry_parent"
    failPublication(rebuild)
    StreamingTableMetadata.pendingResetIntent(spark, parent) should not be empty
    intercept[AnalysisException](
      sql("CREATE MATERIALIZED VIEW sdr_retry_mv AS SELECT id FROM sdr_retry_parent").collect()
    ).getMessage should include("has a pending rebuild")
    spark.catalog.tableExists("sdr_retry_mv") shouldBe false
    intercept[AnalysisException](sql(child).collect()).getMessage should include("has a pending rebuild")
    spark.catalog.tableExists("sdr_retry_child") shouldBe false
    target("sdr_retry_parent") shouldBe parent
    runStream(rebuild)
    runStream(child)
    assertMvCorrect("sdr_retry_child", "SELECT 11 AS id")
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
