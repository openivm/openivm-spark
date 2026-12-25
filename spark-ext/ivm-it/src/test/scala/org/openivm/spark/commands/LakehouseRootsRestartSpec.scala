package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, LakehouseRoots, MvCatalog, MvMetadata}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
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
    stopSpark()
    deleteDir(new File(driverRoot))
    startSpark(shared)
    sql("INSERT INTO lhrs_dbo.lhrs_src VALUES (1, 5), (3, 30)")
    views.foreach(refreshMv)
    locations shouldBe before
    assertMvCorrect("lhrs_dbo.lhrs_skip", "SELECT k, SUM(v) AS total FROM lhrs_dbo.lhrs_src GROUP BY k")
    assertMvCorrect("lhrs_dbo.lhrs_count", "SELECT k, COUNT(*) AS n FROM lhrs_dbo.lhrs_src GROUP BY k")
  }

  it("refuses a state read before a view restores its lakehouse's published state, then shows that state") {
    val profiles = s"file:$warehouseDir/lhrs_profiles"
    val fresh    = s"file:$warehouseDir/lhrs_fresh"
    val profiled = shared + (FeatureGate.ProfileRefreshKey -> "true")
    def restart(): Unit = {
      stopSpark()
      deleteDir(new File(driverRoot))
      startSpark(profiled)
    }
    def refreshIds = sql("SHOW OPENIVM REFRESH PROFILE").collect().map(_.getString(0)).toSet
    val totals     = "SELECT k, SUM(v) AS total FROM lhrs_pdbo.lhrs_psrc GROUP BY k"
    restart()
    sql(s"CREATE DATABASE lhrs_pdbo LOCATION '$profiles/Tables/lhrs_pdbo'")
    sql("CREATE TABLE lhrs_pdbo.lhrs_psrc (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO lhrs_pdbo.lhrs_psrc VALUES (1, 10)")
    sql(s"CREATE MATERIALIZED VIEW lhrs_pdbo.lhrs_ptotals AS $totals")
    sql("INSERT INTO lhrs_pdbo.lhrs_psrc VALUES (2, 20)")
    refreshMv("lhrs_pdbo.lhrs_ptotals")
    val published = refreshIds
    published should not be empty

    // A new driver, whose current database is the lakehouse's as in a notebook, has restored nothing yet.
    restart()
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
}
