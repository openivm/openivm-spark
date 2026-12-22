package org.openivm.spark.commands

import java.io.File
import java.sql.Timestamp
import java.util.TimeZone
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{CountDownLatch, TimeUnit}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  ChangeWatermark,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  OpenIvmGarbageCollector,
  RefreshProfileCatalog,
  StagingCatalog,
  StagingDelta
}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}
import org.openivm.spark.streaming.StreamingDependencyWitness
import org.openivm.spark.testkit.TestPools

import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}

class InterceptLifecycleWitnessReproSpec extends IvmParitySpecBase("intercept-lifecycle-witness") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.catalog.backend"             -> "rocksdb",
    FeatureGate.StateSyncUriKey                 -> new File(warehouseDir, "sync").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey        -> "false",
    FeatureGate.GcOrphanGracePeriodKey          -> "2s",
    FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true",
    FeatureGate.ProfileRefreshKey               -> "true"
  )

  private def exists(location: String): Boolean = {
    val path = new Path(location)
    path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path)
  }

  it("does not replay an intercepted insert racing CREATE's initial read") {
    val query = "SELECT id FROM default.ilw_race"
    sql("CREATE TABLE default.ilw_race (id INT) USING DELTA")
    sql("INSERT INTO default.ilw_race VALUES (1)")
    sql(s"CREATE MATERIALIZED VIEW ilw_first AS $query")
    val writer = spark.newSession()
    TestPools.withPool(1) { implicit ec: ExecutionContext =>
      val worker   = new AtomicReference[Thread]()
      val finished = new CountDownLatch(1)
      var insert   = Option.empty[Future[Unit]]
      CommandConcurrencyInjection.withBeforeCreateDataWrite {
        if (insert.isEmpty) {
          insert = Some(Future {
            worker.set(Thread.currentThread())
            try {
              writer.sql("INSERT INTO default.ilw_race VALUES (5)").collect()
              ()
            } finally finished.countDown()
          })
          // Wait for an actual contender or a completed insert, not a scheduling delay.
          def queued = Option(worker.get()).exists(RefreshMutex.hasQueuedThread("intercept-source:default.ilw_race", _))
          val deadline = 60.seconds.fromNow
          while (!queued && !finished.await(20, TimeUnit.MILLISECONDS) && deadline.hasTimeLeft()) ()
          (queued || finished.getCount == 0L) shouldBe true
        }
      }(sql(s"CREATE MATERIALIZED VIEW ilw_second AS $query").collect())
      Await.result(insert.getOrElse(fail("CREATE never reached its data write")), 120.seconds)
    }
    refreshMv("ilw_second")
    assertMvCorrect("ilw_second", query)
    refreshMv("ilw_first")
    assertMvCorrect("ilw_first", query)
  }

  it("keeps a live stage published after the orphan scan even if the sweep is delayed") {
    val query = "SELECT id FROM default.ilw_gc"
    sql("CREATE TABLE default.ilw_gc (id INT) USING DELTA")
    sql(s"CREATE MATERIALIZED VIEW ilw_gc_mv AS $query")
    val plan = OpenIvmGarbageCollector.prepare(spark).get
    spark.newSession().sql("INSERT INTO default.ilw_gc VALUES (2)").collect()
    val stage = StagingCatalog.collectFor(spark, "ilw_gc_mv", Seq("default.ilw_gc")).head.stagingPath
    OpenIvmGarbageCollector.sweepNow(spark, plan, System.currentTimeMillis() + 60000L)
    exists(stage) shouldBe true
    refreshMv("ilw_gc_mv")
    assertMvCorrect("ilw_gc_mv", query)
  }

  it("prunes a parent stage once the original child consumes it, despite a later child's baseline") {
    val query = "SELECT id FROM ilw_parent"
    sql("CREATE TABLE default.ilw_orders (id INT) USING DELTA")
    sql("INSERT INTO default.ilw_orders VALUES (1)")
    sql("CREATE MATERIALIZED VIEW ilw_parent AS SELECT id FROM default.ilw_orders")
    sql(s"CREATE MATERIALIZED VIEW ilw_fast AS $query")
    sql("INSERT INTO default.ilw_orders VALUES (2)")
    refreshMv("ilw_parent")
    val stage = StagingCatalog.collectFor(spark, "ilw_fast", Seq("default.ilw_parent")).head.stagingPath
    sql(s"CREATE MATERIALIZED VIEW ilw_late AS $query")
    refreshMv("ilw_late")
    StagingCatalog.referencedStagingPaths(spark) should contain(stage)
    exists(stage) shouldBe true
    refreshMv("ilw_fast")
    assertMvCorrect("ilw_fast", query)
    assertMvCorrect("ilw_late", query)
    StagingCatalog.referencedStagingPaths(spark) should not contain stage
    OpenIvmGarbageCollector.collect(spark, OpenIvmGarbageCollector.prepare(spark))
    exists(stage) shouldBe false
  }

  private def seedCommittedLoad(reader: String, pending: TableIdentifier, watermarks: Map[String, String]): Unit = {
    val meta     = MvCatalog.lookup(spark, TableIdentifier(reader)).get
    val saved    = watermarks.updated(MvCommandHelper.InterceptLoadKey, java.util.UUID.randomUUID().toString)
    val location = MvCommandHelper.mvLocation(spark, pending)
    val edge     = MvCommandHelper.interceptLoadEdge(meta.querySql, meta.sourceTables, saved, location)
    MvCatalog.prepareCreateAsync(spark, pending, meta.sourceTables, edge).await()
    // As an interrupted CTAS leaves it: the receipt is written first and the nonce commits with the load.
    val nonce = java.util.UUID.randomUUID().toString
    val shape = meta.copy(name = pending, location = location, properties = Map.empty)
    val binding = Seq(
      MvCommandHelper.metaName(pending),
      meta.querySql,
      MvCatalog.mvIdentity(shape),
      StreamingDependencyWitness.sourceProperties(Nil)(StreamingDependencyWitness.SourcesKey)
    ).map(value => s"${value.length}:$value").mkString
    StreamingDependencyWitness.beginMaterializedCreate(spark, location, binding, nonce)
    val props = MvCommandHelper
      .createRecoveryTableProperties(saved + (StreamingDependencyWitness.CreateKey -> nonce))
      .mkString(", ")
    spark
      .sql(
        s"CREATE TABLE delta.`$location` USING DELTA TBLPROPERTIES ($props) " +
          s"AS SELECT * FROM delta.`${mvDataLocation(reader)}`"
      )
      .collect()
  }

  private def emptyStage(source: String, time: Timestamp): StagingDelta = {
    val path = s"$warehouseDir/$source-empty"
    spark.table(source).limit(0).write.format("delta").save(path)
    StagingDelta(source, StagingDelta.OpTypes.Insert, path, time, Nil)
  }

  private def assertQuietReplay(view: String, query: String): Unit = {
    assertMvCorrect(view, query)
    val version = mvDataVersion(view)
    refreshMv(view)
    mvDataVersion(view) shouldBe version
    assertMvCorrect(view, query)
  }

  it("rejects reserved watermark properties before a fresh CREATE or a redefinition writes data") {
    val source = "default.ilw_reserved"
    val view   = "ilw_reserved_mv"
    val query  = s"SELECT id FROM $source"
    sql(s"CREATE TABLE $source (id INT) USING DELTA")
    def reject(prefix: String, key: String): Unit = {
      val ddl = s"$prefix MATERIALIZED VIEW $view TBLPROPERTIES ('$key'='t:4102444800000') AS $query"
      intercept[IllegalArgumentException](sql(ddl).collect()).getMessage should include("Reserved CREATE watermark")
    }
    reject("CREATE", s"_ivm_watermark:$source")
    exists(MvCommandHelper.mvLocation(spark, TableIdentifier(view))) shouldBe false
    MvCatalog.lookup(spark, TableIdentifier(view)) shouldBe empty
    sql(s"CREATE MATERIALIZED VIEW $view AS $query")
    val before = MvCatalog.lookup(spark, TableIdentifier(view))
    reject("CREATE OR REPLACE", s"_IVM_WATERMARK:$source")
    reject("CREATE OR REPLACE", "_ivm_create_watermarks_v1")
    reject("CREATE OR REPLACE", MvCommandHelper.InterceptLoadKey)
    MvCatalog.lookup(spark, TableIdentifier(view)) shouldBe before
  }

  it("never treats a pre-upgrade user t: property as a receipt or a collection cut") {
    val source = "default.ilw_untrusted"
    val query  = s"SELECT id FROM $source"
    val fast   = "ilw_untrusted_fast"
    val slow   = TableIdentifier("ilw_untrusted_slow")
    sql(s"CREATE TABLE $source (id INT) USING DELTA")
    sql(s"CREATE MATERIALIZED VIEW $fast AS $query")
    sql(s"CREATE MATERIALIZED VIEW ${slow.table} AS $query")
    val meta = MvCatalog.lookup(spark, slow).get
    val key  = MvMetadata.WatermarkKeyPrefix + source
    MvCatalog.updateProperties(spark, slow, meta.properties.updated(key, "t:4102444800000"))
    sql(s"INSERT INTO $source VALUES (2)")
    val stage = StagingCatalog.collectFor(spark, fast, Seq(source)).head
    refreshMv(fast)
    StagingCatalog.referencedStagingPaths(spark) should contain(stage.stagingPath)
    MvCatalog.lookup(spark, slow).get.sourceWatermarks shouldBe empty
    refreshMv(slow.table)
    assertQuietReplay(slow.table, query)
    StagingCatalog.referencedStagingPaths(spark) should not contain stage.stagingPath
  }

  Seq(false, true).foreach { replacing =>
    it(s"retires stages after a rolled-back NOT NULL load, preserving live dependencies (replace=$replacing)") {
      val source = s"default.ilw_abort_${replacing}"
      val old    = s"default.ilw_original_${replacing}"
      val fast   = s"ilw_abort_fast_${replacing}"
      val failed = s"ilw_aborted_${replacing}"
      val query  = s"SELECT id FROM $source"
      sql(s"CREATE TABLE $source (id INT) USING DELTA")
      sql(s"INSERT INTO $source VALUES (NULL)")
      sql(s"CREATE MATERIALIZED VIEW $fast AS $query")
      if (replacing) {
        sql(s"CREATE TABLE $old (id INT) USING DELTA")
        sql(s"CREATE MATERIALIZED VIEW $failed AS SELECT id FROM $old")
      }
      val prefix  = if (replacing) "CREATE OR REPLACE" else "CREATE"
      val props   = """TBLPROPERTIES ('openivm.contract.notNullColumns'='["id"]')"""
      val failure = intercept[Exception](sql(s"$prefix MATERIALIZED VIEW $failed $props AS $query").collect())
      Iterator
        .iterate[Throwable](failure)(_.getCause)
        .takeWhile(_ != null)
        .map(_.getMessage)
        .mkString(" ")
        .toLowerCase(java.util.Locale.ROOT) should include("not null")
      if (replacing) {
        sql(s"INSERT INTO $old VALUES (3)")
        refreshMv(failed)
        assertQuietReplay(failed, s"SELECT id FROM $old")
      } else spark.catalog.tableExists(failed) shouldBe false
      sql(s"INSERT INTO $source VALUES (2)")
      val stage = StagingCatalog.collectFor(spark, fast, Seq(source)).head
      refreshMv(fast)
      assertMvCorrect(fast, query)
      StagingCatalog.referencedStagingPaths(spark) should not contain stage.stagingPath
      if (replacing) {
        sql(s"CREATE OR REPLACE MATERIALIZED VIEW $failed AS $query")
        MvCatalog.viewsForSource(spark, old).map(_.name.table) should not contain failed
        MvCatalog.viewsForSource(spark, source).map(_.name.table) should contain(failed)
        sql(s"INSERT INTO $source VALUES (4)")
        refreshMv(failed)
        assertQuietReplay(failed, query)
      }
    }
  }

  Seq("write", "empty").foreach { path =>
    it(s"retains a stage across a legacy UTC CREATE cut recovered and read in GMT-08 ($path)") {
      val source = s"default.ilw_zone_${path}_src"
      val query  = s"SELECT id FROM $source"
      val fast   = s"ilw_zone_${path}_fast"
      val seed   = s"ilw_zone_${path}_seed"
      val slow   = TableIdentifier(s"ilw_zone_${path}_slow", Some("default"))
      val key    = MvMetadata.WatermarkKeyPrefix + source
      sql(s"CREATE TABLE $source (id INT) USING DELTA")
      sql(s"CREATE MATERIALIZED VIEW $fast AS $query")
      sql(s"INSERT INTO $source VALUES (1)")
      sql(s"CREATE MATERIALIZED VIEW $seed AS $query")
      val loaded = StagingCatalog.collectFor(spark, fast, Seq(source)).head

      val previousZone = TimeZone.getDefault
      try {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"))
        val noon = loaded.txnTs.toString
        seedCommittedLoad(seed, slow, Map(key -> noon))
        TimeZone.setDefault(TimeZone.getTimeZone("GMT-08:00"))
        sql(s"CREATE MATERIALIZED VIEW ${slow.unquotedString} AS $query")
        def metadata = MvCatalog.lookup(spark, slow).get
        metadata.properties(key) shouldBe noon
        metadata.sourceWatermarks shouldBe empty
        refreshMv(fast)
        val stage =
          if (path == "empty")
            StagingCatalog.record(spark, emptyStage(source, new Timestamp(System.currentTimeMillis())))
          else {
            sql(s"INSERT INTO $source VALUES (2)")
            StagingCatalog.collectFor(spark, fast, Seq(source)).head
          }
        val before = mvDataVersion(fast)
        refreshMv(fast)
        refreshMv(seed)
        if (path == "empty") {
          mvDataVersion(fast) shouldBe before
          RefreshProfileCatalog
            .scanAll(spark)
            .exists(r => r.viewName.endsWith(fast) && r.stepName == "runtime_empty_delta_skip") shouldBe true
        } else mvDataVersion(fast) should be > before
        StagingCatalog.collectFor(spark, fast, Seq(source)) shouldBe empty
        StagingCatalog.referencedStagingPaths(spark) should contain(stage.stagingPath)
        StagingCatalog.pendingGarbage(spark) should not contain stage.stagingPath
        StagingCatalog.collectForView(spark, slow.unquotedString, Seq(source), metadata.changeWatermarks) shouldBe Seq(
          stage
        )
        refreshMv(slow.unquotedString)
        StagingCatalog.referencedStagingPaths(spark) should not contain stage.stagingPath
        assertQuietReplay(slow.unquotedString, query)
      } finally TimeZone.setDefault(previousZone)
    }
  }

  it("refuses a legacy CREATE cut the stages cannot place until a FULL policy round trip rebuilds the view") {
    val source = "default.ilw_legacy_refused_src"
    val query  = s"SELECT id FROM $source"
    val view   = TableIdentifier("ilw_legacy_refused", Some("default"))
    sql(s"CREATE TABLE $source (id INT) USING DELTA")
    sql(s"CREATE MATERIALIZED VIEW ${view.unquotedString} AS $query")
    sql(s"INSERT INTO $source VALUES (1)")
    val staged = StagingCatalog.collectFor(spark, view.unquotedString, Seq(source)).head
    val meta   = MvCatalog.lookup(spark, view).get
    val text   = new Timestamp(staged.txnTs.getTime - 7 * 60 * 1000L).toString
    MvCatalog.updateProperties(spark, view, meta.properties.updated(MvMetadata.WatermarkKeyPrefix + source, text))
    val refused = intercept[Exception](refreshMv(view.unquotedString))
    Iterator
      .iterate[Throwable](refused)(_.getCause)
      .takeWhile(_ != null)
      .map(_.getMessage)
      .mkString(" ") should include("SET REFRESH POLICY FULL")
    sql(s"ALTER MATERIALIZED VIEW ${view.unquotedString} SET REFRESH POLICY FULL")
    sql(s"ALTER MATERIALIZED VIEW ${view.unquotedString} SET REFRESH POLICY AUTO")
    val rebuilt = MvCatalog.lookup(spark, view).get
    rebuilt.refreshType shouldBe meta.refreshType
    rebuilt.changeWatermarks(source) shouldBe a[ChangeWatermark.TxnTs]
    sql(s"INSERT INTO $source VALUES (2)")
    refreshMv(view.unquotedString)
    assertQuietReplay(view.unquotedString, query)
  }
  it("recomputes a FULL view past the legacy cut an earlier release wrote at a since pruned stage") {
    val source = "default.ilw_legacy_full_src"
    val query  = s"SELECT id FROM $source"
    val reader = "ilw_legacy_full_reader"
    val view   = TableIdentifier("ilw_legacy_full", Some("default"))
    sql(s"CREATE TABLE $source (id INT) USING DELTA")
    sql(s"CREATE MATERIALIZED VIEW $reader AS $query")
    sql(s"CREATE MATERIALIZED VIEW ${view.unquotedString} REFRESH POLICY FULL AS $query")
    sql(s"INSERT INTO $source VALUES (1)")
    val consumed = StagingCatalog.collectFor(spark, view.unquotedString, Seq(source)).head
    refreshMv(view.unquotedString)
    val previousZone = TimeZone.getDefault
    val text =
      try {
        TimeZone.setDefault(TimeZone.getTimeZone("UTC"))
        consumed.txnTs.toString
      } finally TimeZone.setDefault(previousZone)
    val meta = MvCatalog.lookup(spark, view).get
    MvCatalog.updateProperties(spark, view, meta.properties.updated(MvMetadata.WatermarkKeyPrefix + source, text))
    refreshMv(reader)
    StagingCatalog.collectFor(spark, view.unquotedString, Seq(source)) shouldBe empty
    sql(s"INSERT INTO $source VALUES (2)")
    refreshMv(view.unquotedString)
    MvCatalog.lookup(spark, view).get.changeWatermarks(source) shouldBe a[ChangeWatermark.TxnTs]
    assertMvCorrect(view.unquotedString, query)
    refreshMv(reader)
    assertQuietReplay(reader, query)
  }
  it("protects an unpublished CREATE across both write and runtime-empty pruning until its retry consumes the insert") {
    val source  = "default.ilw_recovery_prune_src"
    val query   = s"SELECT id FROM $source"
    val fast    = "ilw_recovery_prune_fast"
    val pending = TableIdentifier("ilw_recovery_prune_pending", Some("default"))
    val late    = "ilw_recovery_prune_late"
    sql(s"CREATE TABLE $source (id INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1)")
    sql(s"CREATE MATERIALIZED VIEW $fast AS $query")
    seedCommittedLoad(fast, pending, Map.empty)
    MvCatalog.list(spark).map(_.name) should not contain pending

    val path = MvCommandHelper.mvLocation(spark, pending)
    val key  = MvMetadata.WatermarkKeyPrefix + source
    sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('$key'='t:4102444800000')")
    intercept[IllegalStateException](
      sql(s"CREATE MATERIALIZED VIEW ${pending.unquotedString} AS $query").collect()
    ).getMessage should include("unprotected intercept")
    sql(s"ALTER TABLE delta.`$path` UNSET TBLPROPERTIES ('$key')")

    sql(s"INSERT INTO $source VALUES (2)")
    val insert = StagingCatalog.collectFor(spark, fast, Seq(source)).head
    sql(s"CREATE MATERIALIZED VIEW $late AS $query")
    refreshMv(fast)
    StagingCatalog.referencedStagingPaths(spark) should contain(insert.stagingPath)
    StagingCatalog.record(spark, emptyStage(source, new Timestamp(insert.txnTs.getTime + 1)))
    refreshMv(fast)
    RefreshProfileCatalog
      .scanAll(spark)
      .exists(r => r.viewName.endsWith(fast) && r.stepName == "runtime_empty_delta_skip") shouldBe true
    StagingCatalog.referencedStagingPaths(spark) should contain(insert.stagingPath)
    assertQuietReplay(fast, query)
    refreshMv(late)
    assertMvCorrect(late, query)
    sql(s"CREATE MATERIALIZED VIEW ${pending.unquotedString} AS $query")
    refreshMv(pending.unquotedString)
    StagingCatalog.referencedStagingPaths(spark) should not contain insert.stagingPath
    assertQuietReplay(pending.unquotedString, query)
  }
}
