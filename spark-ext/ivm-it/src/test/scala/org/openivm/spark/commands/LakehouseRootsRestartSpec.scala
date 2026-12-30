package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, LakehouseRoots, MvCatalog, MvMetadata}
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBConf, OpenIvmStateSync}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A single-lakehouse deployment names every OpenIVM location inside its lakehouse. Dropping those settings must
  * leave each location, and so each view's relation-local subscription identity, exactly as it was. The SQL
  * settings a view records leave out the warehouse location, so the environment can drop that setting too.
  */
class LakehouseRootsRestartSpec extends IvmParitySpecBase("lakehouse-roots-restart") with CdfMode {

  // As the catalog reports it, like the abfss location of a Fabric schema.
  private def lakehouse  = s"file:$warehouseDir/lhrs_lakehouse"
  private def driverRoot = s"$warehouseDir/driver-state"

  private def common = Map(
    "spark.sql.catalogImplementation"             -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true",
    FeatureGate.StatePathKey                      -> driverRoot,
    FeatureGate.StateSyncAsyncEnabledKey          -> "false"
  )

  private def named = common ++ Map(
    "spark.sql.warehouse.dir"                    -> s"$lakehouse/Files/_ivm-warehouse",
    FeatureGate.StateSyncUriKey                  -> s"$lakehouse/Files/_openivm-state-sync",
    LakehouseRoots.ManagedTablesRootKey          -> s"$lakehouse/Tables",
    FeatureGate.StreamingCheckpointArchiveUriKey -> s"$lakehouse/Files/_openivm-archive",
    FeatureGate.OneLakeTelemetryDirKey           -> s"$lakehouse/Files/_openivm-telemetry"
  )

  // A shared environment, whose own warehouse lies outside every lakehouse.
  private def shared = common + ("spark.sql.warehouse.dir" -> s"$warehouseDir/environment-warehouse")

  override protected def extraSparkConf: Map[String, String] = named

  // A new driver: its local state gone, only the lakehouses and the catalog remain.
  private def restart(conf: Map[String, String]): Unit = {
    stopSpark()
    deleteDir(new File(driverRoot))
    startSpark(conf)
  }

  // Every file under `dir` with its size, as a lakehouse has published it.
  private def stateFiles(dir: String): Map[String, Long] = {
    def walk(file: File): Seq[(String, Long)] =
      if (file.isDirectory) Option(file.listFiles()).fold(Seq.empty[(String, Long)])(_.toSeq.flatMap(walk))
      else Seq(file.getPath -> file.length())
    walk(new File(dir)).toMap
  }

  // Like a Fabric session, open no OpenIVM state before the first view command binds the derived locations.
  override protected def startSpark(extraConf: Map[String, String]): Unit = {
    val builder = SparkSession
      .builder()
      .master(sparkMaster)
      .appName(s"openivm-spark-$specSlug-$modeLabel")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.openivm.enabled", "true")
      .config("spark.openivm.changeFeed.mode", changeFeedMode.value)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
    extraConf.foreach { case (k, v) => builder.config(k, v) }
    spark = builder.getOrCreate()
  }

  private val views = Seq("lhrs_dbo.lhrs_skip", "lhrs_dbo.lhrs_count")

  private def locations: Seq[Any] = {
    val binding = OpenIvmStateSync.publicationBinding(spark)
    Seq(
      binding.localRoot,
      binding.destination,
      LakehouseRoots.workRoot(spark),
      FeatureGate.streamingCheckpointArchiveUri(spark),
      FeatureGate.oneLakeTelemetryDir(spark)
    ) ++ views.map { view =>
      val name = spark.sessionState.sqlParser.parseTableIdentifier(view)
      val meta = MvCatalog.lookup(spark, name).getOrElse(fail(s"$view is not registered"))
      (
        meta.location,
        MvCommandHelper.mvLocation(spark, name),
        meta.properties.get(DeltaSourcePolicy.Property).map(_ => DeltaInputs.definition(meta.properties)),
        meta.properties.get(MvMetadata.DefinitionIdentityKey)
      )
    }
  }

  it("keeps every location and subscription identity when the lakehouse settings are dropped") {
    sql(s"CREATE DATABASE lhrs_dbo LOCATION '$lakehouse/Tables/lhrs_dbo'")
    sql("CREATE TABLE lhrs_dbo.lhrs_src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO lhrs_dbo.lhrs_src VALUES (1, 10), (2, 20)")
    sql(
      "CREATE MATERIALIZED VIEW lhrs_dbo.lhrs_skip REFRESH POLICY INCREMENTAL STRICT AS SELECT k, SUM(v) AS total " +
        "FROM lhrs_dbo.lhrs_src WITH ('changeFeedMode' = 'log', 'skipChangeCommits' = 'true') GROUP BY k"
    )
    sql(
      "CREATE MATERIALIZED VIEW lhrs_dbo.lhrs_count REFRESH POLICY INCREMENTAL STRICT AS " +
        "SELECT k, COUNT(*) AS n FROM lhrs_dbo.lhrs_src GROUP BY k"
    )
    val before = locations

    // A new driver on the shared environment: local state gone, only the lakehouse and its catalog remain.
    restart(shared)
    sql("INSERT INTO lhrs_dbo.lhrs_src VALUES (1, 5), (3, 30)")
    views.foreach(refreshMv)
    locations shouldBe before
    assertMvCorrect("lhrs_dbo.lhrs_skip", "SELECT k, SUM(v) AS total FROM lhrs_dbo.lhrs_src GROUP BY k")
    assertMvCorrect("lhrs_dbo.lhrs_count", "SELECT k, COUNT(*) AS n FROM lhrs_dbo.lhrs_src GROUP BY k")
  }

  it("refuses a state read before a view restores its lakehouse's published state, then shows that state") {
    val profiles   = s"file:$warehouseDir/lhrs_profiles"
    val fresh      = s"file:$warehouseDir/lhrs_fresh"
    val profiled   = shared + (FeatureGate.ProfileRefreshKey -> "true")
    def refreshIds = sql("SHOW OPENIVM REFRESH PROFILE").collect().map(_.getString(0)).toSet
    val totals     = "SELECT k, SUM(v) AS total FROM lhrs_pdbo.lhrs_psrc GROUP BY k"
    restart(profiled)
    sql(s"CREATE DATABASE lhrs_pdbo LOCATION '$profiles/Tables/lhrs_pdbo'")
    sql("CREATE TABLE lhrs_pdbo.lhrs_psrc (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO lhrs_pdbo.lhrs_psrc VALUES (1, 10)")
    sql(s"CREATE MATERIALIZED VIEW lhrs_pdbo.lhrs_ptotals AS $totals")
    sql("INSERT INTO lhrs_pdbo.lhrs_psrc VALUES (2, 20)")
    refreshMv("lhrs_pdbo.lhrs_ptotals")
    val published = refreshIds
    published should not be empty

    // A new driver, whose current database is the lakehouse's as in a notebook, has restored nothing yet.
    restart(profiled)
    sql(s"CREATE DATABASE lhrs_pfresh LOCATION '$fresh/Tables/lhrs_pfresh'")
    sql("USE lhrs_pfresh")
    refreshIds shouldBe empty
    sql("USE lhrs_pdbo")
    Seq("SHOW OPENIVM REFRESH PROFILE", "SHOW OPENIVM QUERY LOG").foreach { command =>
      val refused = intercept[AnalysisException](sql(command).collect()).getMessage
      refused should include("OPENIVM_STATE_NOT_RESTORED")
      refused should include(command)
      refused should include(s"lhrs_profiles/${LakehouseRoots.StateSyncFolder}")
      refused should include(FeatureGate.StateSyncUriKey)
    }
    refreshMv("lhrs_pdbo.lhrs_ptotals")
    refreshIds.intersect(published) should not be empty
    assertMvCorrect("lhrs_pdbo.lhrs_ptotals", totals)
  }

  it("keeps the state on the driver after a first view outside every lakehouse, and refuses lakehouse views") {
    val house  = s"$warehouseDir/lhrs_ahouse"
    val totals = "SELECT k, SUM(v) AS total FROM lhrs_apl.lhrs_asrc GROUP BY k"
    val create =
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS lhrs_apl.lhrs_atotals REFRESH POLICY INCREMENTAL STRICT AS $totals"
    restart(shared)
    sql("CREATE DATABASE lhrs_apl")
    sql(s"CREATE DATABASE lhrs_alk LOCATION 'file:$house/Tables/lhrs_alk'")
    Seq("lhrs_apl", "lhrs_alk").foreach { db =>
      sql(s"CREATE TABLE $db.lhrs_asrc (k INT, v BIGINT) USING DELTA")
      sql(s"INSERT INTO $db.lhrs_asrc VALUES (1, 10), (2, 20)")
    }
    sql(create)
    val refused = intercept[IllegalStateException](
      sql(
        "CREATE MATERIALIZED VIEW lhrs_alk.lhrs_atotals REFRESH POLICY INCREMENTAL STRICT AS " +
          "SELECT k, SUM(v) AS total FROM lhrs_alk.lhrs_asrc GROUP BY k"
      )
    ).getMessage
    Seq("lhrs_alk.lhrs_atotals", "lhrs_apl.lhrs_atotals", "only on its driver", FeatureGate.StateSyncUriKey)
      .foreach(text => refused should include(text))
    refused should include("Nothing was changed")
    spark.catalog.tableExists("lhrs_alk.lhrs_atotals") shouldBe false
    new File(s"$house/Tables/lhrs_alk/lhrs_atotals").exists() shouldBe false
    new File(s"$house/${LakehouseRoots.StateSyncFolder}").exists() shouldBe false
    sql("INSERT INTO lhrs_apl.lhrs_asrc VALUES (1, 5), (3, 30)")
    sql(create)
    refreshMv("lhrs_apl.lhrs_atotals")
    assertMvCorrect("lhrs_apl.lhrs_atotals", totals)
  }

  it("restores a lakehouse's state for an application that starts with its view, and refuses it otherwise") {
    val house     = s"$warehouseDir/lhrs_bhouse"
    val stateSync = s"$house/${LakehouseRoots.StateSyncFolder}"
    val lake      = "SELECT k, SUM(v) AS total FROM lhrs_blk.lhrs_bsrc GROUP BY k"
    val plain     = "SELECT k, SUM(v) AS total FROM lhrs_bpl.lhrs_bsrc GROUP BY k"
    val create =
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS lhrs_bpl.lhrs_btotals REFRESH POLICY INCREMENTAL STRICT AS $plain"
    restart(shared)
    sql("CREATE DATABASE lhrs_bpl")
    sql(s"CREATE DATABASE lhrs_blk LOCATION 'file:$house/Tables/lhrs_blk'")
    Seq("lhrs_bpl", "lhrs_blk").foreach { db =>
      sql(s"CREATE TABLE $db.lhrs_bsrc (k INT, v BIGINT) USING DELTA")
      sql(s"INSERT INTO $db.lhrs_bsrc VALUES (1, 10), (2, 20)")
    }
    sql(s"CREATE MATERIALIZED VIEW lhrs_blk.lhrs_btotals REFRESH POLICY INCREMENTAL STRICT AS $lake")

    // A new driver whose first view is outside every lakehouse keeps its state there, and restores nothing.
    restart(shared)
    val published = stateFiles(stateSync)
    published should not be empty
    sql(create)
    sql("INSERT INTO lhrs_blk.lhrs_bsrc VALUES (1, 5)")
    val refused = intercept[IllegalStateException](refreshMv("lhrs_blk.lhrs_btotals")).getMessage
    Seq("lhrs_blk.lhrs_btotals", "lhrs_bpl.lhrs_btotals", "only on its driver", "Nothing was changed")
      .foreach(text => refused should include(text))
    refused should include("first view or streaming table is in a lakehouse")
    sql("USE lhrs_blk")
    val read = intercept[AnalysisException](sql("SHOW OPENIVM REFRESH PROFILE").collect()).getMessage
    Seq("OPENIVM_STATE_NOT_RESTORED", "lhrs_bpl.lhrs_btotals", "first view or streaming table is in that lakehouse")
      .foreach(text => read should include(text))
    stateFiles(stateSync) shouldBe published
    sql("INSERT INTO lhrs_bpl.lhrs_bsrc VALUES (3, 30)")
    refreshMv("lhrs_bpl.lhrs_btotals")
    assertMvCorrect("lhrs_bpl.lhrs_btotals", plain)

    // As the refusal says, a new driver that starts with the lakehouse view restores its state.
    restart(shared)
    sql("INSERT INTO lhrs_blk.lhrs_bsrc VALUES (3, 30)")
    refreshMv("lhrs_blk.lhrs_btotals")
    assertMvCorrect("lhrs_blk.lhrs_btotals", lake)
    val outside = intercept[IllegalStateException](sql(create)).getMessage
    Seq("lhrs_bpl.lhrs_btotals", "outside every lakehouse", "lhrs_bhouse", "Nothing was changed")
      .foreach(text => outside should include(text))
  }

  it(
    "acknowledges a no-op refresh with the home lakehouse's covering generation, and publishes its evidence at the end"
  ) {
    val house = s"$warehouseDir/lhrs_ehouse"
    val view  = "lhrs_elk.lhrs_etotals"
    // As production runs: the query log on, the refresh profile off, and no state-sync URI or telemetry directory.
    val conf = shared ++ Map(
      FeatureGate.QueryLogEnabledKey            -> "true",
      OpenIvmRocksDBConf.MaintenanceIntervalKey -> "1h"
    )
    def commits =
      Option(new File(s"$house/${LakehouseRoots.StateSyncFolder}/.openivm-state-sync/commits").list()).toSeq.flatten
        .filter(_.endsWith(".commit"))
        .sorted
    def evidence =
      sql("SHOW OPENIVM REFRESH PROFILE").collect().toSeq.collect {
        case row if row.getAs[String]("view_name").endsWith("lhrs_etotals") =>
          row.getAs[String]("refresh_id") -> row.getAs[String]("detail")
      }
    restart(conf)
    sql(s"CREATE DATABASE lhrs_elk LOCATION 'file:$house/Tables/lhrs_elk'")
    sql("CREATE TABLE lhrs_elk.lhrs_esrc (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO lhrs_elk.lhrs_esrc VALUES (1, 10), (2, 20)")
    sql(
      s"CREATE MATERIALIZED VIEW $view AS SELECT k, SUM(v) AS total, COUNT(*) AS n FROM lhrs_elk.lhrs_esrc GROUP BY k"
    )
    sql("INSERT INTO lhrs_elk.lhrs_esrc VALUES (1, 1), (3, 30)")
    refreshMv(view)
    val published = commits
    refreshMv(view)
    // The generation the refresh before it published covers it, though the Hive catalog serves `file:` through a
    // wrapper and the derived telemetry directory is a sink.
    commits shouldBe published
    val recorded = evidence
    stopSpark()
    commits should have size (published.size + 1L)

    // A later application whose first statement reads the view restores its lakehouse's state, as a command does.
    restart(conf)
    val (noOp, detail) = recorded.last
    RefreshEvidence.evidence(spark, view, noOp) shouldBe detail
    evidence shouldBe recorded
    restart(conf)
    sql(s"VERIFY MATERIALIZED VIEW $view AT REFRESH '$noOp'").head().getAs[String]("status") shouldBe "PASS"
  }

  it("creates and incrementally refreshes a strict consumer across two default state homes") {
    val landing = s"file:$warehouseDir/lhrs_landing"
    val serving = s"file:$warehouseDir/lhrs_serving"
    val parent  = "lhrs_landing.filtered"
    val child   = "lhrs_serving.totals"
    val events  = "lhrs_landing.events"
    val query   = s"SELECT bucket, SUM(units) AS total FROM $parent WHERE units >= 2 GROUP BY bucket"
    val oracle  = query.replace(parent, events)
    restart(shared)
    sql(s"CREATE DATABASE lhrs_landing LOCATION '$landing/Tables/lhrs_landing'")
    sql(s"CREATE DATABASE lhrs_serving LOCATION '$serving/Tables/lhrs_serving'")
    sql(
      s"CREATE TABLE $events (bucket INT, units BIGINT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    sql(s"INSERT INTO $events VALUES (1, 2), (1, 3), (2, 4)")
    sql(
      s"CREATE MATERIALIZED VIEW $parent REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT bucket, units FROM $events WITH ('skipChangeCommits'='false') WHERE units >= 2"
    )
    LakehouseRoots.home(spark) shouldBe Some(landing)
    val location  = mvDataLocation(parent)
    val owner     = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(parent)).get
    val duplicate = owner.copy(name = owner.name.copy(table = "duplicate"))
    MvCatalog.upsert(spark, duplicate)
    OpenIvmStateSync.backupNow(spark)
    restart(shared)
    val refused = intercept[AnalysisException] {
      sql(s"CREATE MATERIALIZED VIEW $child REFRESH POLICY INCREMENTAL STRICT AS $query")
    }
    refused.getMessage should include("Cannot uniquely bind managed Delta source")
    spark.catalog.tableExists(child) shouldBe false
    restart(shared)
    LakehouseRoots.bind(spark, owner.name, "materialized view")
    MvCatalog.remove(spark, duplicate.name)
    OpenIvmStateSync.backupNow(spark)
    restart(shared)
    sql(s"CREATE MATERIALIZED VIEW $child REFRESH POLICY INCREMENTAL STRICT AS $query")
    LakehouseRoots.home(spark) shouldBe Some(serving)
    MvCatalog.lookup(spark, owner.name) shouldBe empty
    val consumer = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(child)).get
    org.openivm.spark.streaming.StreamingDependencyWitness
      .storedSources(consumer)
      .get
      .flatMap(_.ownerHome) shouldBe Seq(landing)
    assertMvCorrect(child, oracle)
    restart(shared)
    sql(s"INSERT INTO $events VALUES (1, 7), (3, 8)")
    refreshMv(parent)
    restart(shared + (FeatureGate.StateSyncUriKey -> s"$serving/${LakehouseRoots.StateSyncFolder}"))
    refreshMv(child)
    assertMvCorrect(child, oracle)
    val published = org.apache.spark.sql.delta.DeltaLog.forTable(spark, location).update().version
    spark.conf.set("spark.databricks.delta.vacuum.logging.enabled", "true")
    sql(s"VACUUM delta.`$location` RETAIN 168 HOURS")
    val vacuumed = org.apache.spark.sql.delta.DeltaLog.forTable(spark, location).update().version
    vacuumed should be >= (published + 2L)
    refreshMv(child)
    assertMvCorrect(child, oracle)
    sql(s"OPTIMIZE delta.`$location` ZORDER BY (bucket)")
    org.apache.spark.sql.delta.DeltaLog.forTable(spark, location).update().version should be > vacuumed
    refreshMv(child)
    assertMvCorrect(child, oracle)
    val version = mvDataVersion(child)
    sql(s"INSERT INTO delta.`$location` SELECT * FROM delta.`$location` LIMIT 1")
    sql(s"VACUUM delta.`$location` RETAIN 168 HOURS")
    intercept[AnalysisException](refreshMv(child)).getMessage should include("published generation")
    mvDataVersion(child) shouldBe version
    assertMvCorrect(child, oracle)
  }
}
