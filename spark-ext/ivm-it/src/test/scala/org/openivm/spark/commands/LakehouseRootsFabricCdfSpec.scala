package org.openivm.spark.commands

import java.io.File

import org.apache.hadoop.fs.Path
import org.apache.spark.SparkContext
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  FeatureGate,
  LakehouseDatabaseMovedException,
  LakehouseHomeConflictException,
  LakehouseHomeUnresolvedException,
  LakehouseRoots,
  MvCatalog,
  MvMetadata
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Fabric run 17. A lakehouse session catalog refuses to look a schema up by the schema's own name ("Failed to decode
  * multipart name"), although SQL resolves the name. An application that names none of OpenIVM's locations must still
  * keep a view a dbt project names by that schema, and the application's state, in the schema's lakehouse. On OneLake
  * it must refuse, before any change, a view whose state it could keep nowhere that outlives the session. A lakehouse
  * catalog can also miss a schema that exists for a moment: a view the application located keeps its place, while one
  * the catalog never located, or now places elsewhere, is refused.
  */
class LakehouseRootsFabricCdfSpec extends IvmParitySpecBase("lakehouse-roots-fabric") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private def house = s"$warehouseDir/lhfab_house"

  private def path(location: String): String = new Path(location).toUri.getPath.stripSuffix("/")

  private def meta(view: String): MvMetadata =
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .getOrElse(fail(s"$view is not registered"))

  /** Runs `body` as an application on OneLake runs it. */
  private def onOneLake[A](body: => A): A = {
    val field = LakehouseRoots.getClass.getDeclaredFields.find(_.getName.endsWith("oneLake")).get
    field.setAccessible(true)
    val cache = field.get(LakehouseRoots).asInstanceOf[java.util.WeakHashMap[SparkContext, java.lang.Boolean]]
    cache.synchronized(cache.put(spark.sparkContext, java.lang.Boolean.TRUE))
    try body
    finally cache.synchronized(cache.remove(spark.sparkContext))
  }

  /** Runs `body` while every lookup OpenIVM makes of where `schema` is finds it missing. */
  private def missing[A](schema: String)(body: => A): A = {
    FabricLakehouseCatalog.miss(spark, schema, Long.MaxValue)
    try body
    finally FabricLakehouseCatalog.miss(spark, schema, 0)
  }

  /** Runs `body` while the lookups OpenIVM makes of where `schema` is find it at `location`. */
  private def relocated[A](schema: String, location: String)(body: => A): A = {
    FabricLakehouseCatalog.relocate(spark, schema, Some(location))
    try body
    finally FabricLakehouseCatalog.relocate(spark, schema, None)
  }

  /** Creates lakehouse schema `db` with table `src` and the view `mv` of its sums on OneLake, and returns its query. */
  private def summed(db: String, src: String, mv: String): String = {
    FabricLakehouseCatalog.schema(spark, db, Some(s"$house/Tables"))
    sql(s"CREATE TABLE $db.$src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $db.$src VALUES (1, 10), (2, 20)")
    val query = s"SELECT k, SUM(v) AS total FROM $db.$src GROUP BY k"
    onOneLake(sql(s"CREATE MATERIALIZED VIEW $db.$mv AS $query"))
    query
  }

  private val sumSql = "SELECT k, SUM(v) AS total FROM dbo.lhfab_src GROUP BY k"

  it("keeps a view named by a schema the catalog refuses by name, and the application's state, in its lakehouse") {
    val internal = FabricLakehouseCatalog.schema(spark, "dbo", Some(s"$house/Tables"))
    intercept[RuntimeException](spark.sessionState.catalog.getDatabaseMetadata("dbo")).getMessage should
      startWith("Failed to decode multipart name: 'dbo'.")
    path(spark.sessionState.catalog.getDatabaseMetadata(internal).locationUri.toString) shouldBe s"$house/Tables/dbo"
    LakehouseRoots.ofDatabase(spark, "dbo").map(path) shouldBe Some(house)

    // As a lakehouse notebook runs a dbt model: in the schema's internal database, naming the schema.
    spark.catalog.setCurrentDatabase(internal)
    try {
      sql("CREATE TABLE dbo.lhfab_src (k INT, v BIGINT) USING DELTA")
      sql("INSERT INTO dbo.lhfab_src VALUES (1, 10), (2, 20), (1, 5)")
      sql(s"CREATE MATERIALIZED VIEW dbo.lhfab_sum AS $sumSql")
    } finally spark.catalog.setCurrentDatabase("default")

    LakehouseRoots.home(spark).map(path) shouldBe Some(house)
    Seq(FeatureGate.stateSyncUri(spark), Some(LakehouseRoots.workRoot(spark))).map(_.map(path)) shouldBe
      Seq(Some(s"$house/Files/_openivm-state-sync"), Some(s"$house/Files/_ivm-warehouse"))
    new File(s"$house/Files/_openivm-state-sync").list() should not be empty
    path(meta("dbo.lhfab_sum").location) should startWith(s"$house/Tables/dbo/lhfab_sum")
    sql("INSERT INTO dbo.lhfab_src VALUES (3, 30), (2, 2)")
    refreshMv("dbo.lhfab_sum")
    assertMvCorrect("dbo.lhfab_sum", sumSql)
  }

  it("refuses on OneLake, before any change, a view in a database that is no lakehouse schema") {
    sql(s"CREATE DATABASE lhfab_plain LOCATION '$warehouseDir/lhfab_plain'")
    sql("CREATE TABLE lhfab_plain.lhfab_in (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO lhfab_plain.lhfab_in VALUES (1, 1), (1, 2)")
    val query  = "SELECT k, SUM(v) AS total FROM lhfab_plain.lhfab_in GROUP BY k"
    val create = s"CREATE MATERIALIZED VIEW lhfab_plain.lhfab_out AS $query"
    val error  = onOneLake(intercept[LakehouseHomeUnresolvedException](sql(create)))
    Seq("lhfab_plain.lhfab_out", s"$warehouseDir/lhfab_plain", FeatureGate.StateSyncUriKey, "Nothing was changed")
      .foreach(text => error.getMessage should include(text))
    spark.catalog.tableExists("lhfab_plain.lhfab_out") shouldBe false
    MvCatalog.lookup(spark, TableIdentifier("lhfab_out", Some("lhfab_plain"))) shouldBe None
    // Off OneLake such a database keeps its views' state on the driver, so an application whose first view is in a
    // lakehouse refuses it too, before any change; one whose first view is outside every lakehouse keeps it.
    val conflict = intercept[LakehouseHomeConflictException](sql(create))
    Seq("lhfab_plain.lhfab_out", path(house), "Nothing was changed").foreach(text =>
      conflict.getMessage should include(text)
    )
    spark.catalog.tableExists("lhfab_plain.lhfab_out") shouldBe false
  }

  it("keeps maintaining a view on OneLake while the catalog misses its lakehouse schema, until the schema is dropped") {
    val query = summed("lhfab_blip", "lhfab_bsrc", "lhfab_bsum")
    sql("INSERT INTO lhfab_blip.lhfab_bsrc VALUES (1, 5), (3, 30)")
    missing("lhfab_blip")(onOneLake(refreshMv("lhfab_blip.lhfab_bsum")))
    FabricLakehouseCatalog.missed(spark, "lhfab_blip") should be > 0L
    assertMvCorrect("lhfab_blip.lhfab_bsum", query)
    sql("DROP DATABASE lhfab_blip CASCADE")
    val again = "CREATE MATERIALIZED VIEW lhfab_blip.lhfab_bagain AS SELECT 1 AS k"
    onOneLake(intercept[LakehouseHomeUnresolvedException](sql(again))).getMessage should
      include("which this session's catalog cannot locate")
  }

  it("refuses on OneLake a view in a schema the catalog never located, and looks again before it refuses") {
    FabricLakehouseCatalog.schema(spark, "lhfab_new", Some(s"$house/Tables"))
    sql("CREATE TABLE lhfab_new.lhfab_nsrc (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO lhfab_new.lhfab_nsrc VALUES (1, 10), (2, 20)")
    val query  = "SELECT k, SUM(v) AS total FROM lhfab_new.lhfab_nsrc GROUP BY k"
    val create = s"CREATE MATERIALIZED VIEW lhfab_new.lhfab_nsum AS $query"
    val error  = missing("lhfab_new")(onOneLake(intercept[LakehouseHomeUnresolvedException](sql(create))))
    Seq("lhfab_new.lhfab_nsum", "which this session's catalog cannot locate", "Nothing was changed").foreach(text =>
      error.getMessage should include(text)
    )
    LakehouseRoots.missingDatabase(error.getCause) shouldBe true
    spark.catalog.tableExists("lhfab_new.lhfab_nsum") shouldBe false
    MvCatalog.lookup(spark, TableIdentifier("lhfab_nsum", Some("lhfab_new"))) shouldBe None

    val before = FabricLakehouseCatalog.missed(spark, "lhfab_new")
    FabricLakehouseCatalog.miss(spark, "lhfab_new", 1)
    onOneLake(sql(create))
    FabricLakehouseCatalog.missed(spark, "lhfab_new") shouldBe before + 1
    assertMvCorrect("lhfab_new.lhfab_nsum", query)
  }

  it("refuses, before any change, a view whose lakehouse schema the catalog now places elsewhere") {
    val query = summed("lhfab_moved", "lhfab_msrc", "lhfab_msum")
    sql("INSERT INTO lhfab_moved.lhfab_msrc VALUES (3, 30)")
    val version = mvDataVersion("lhfab_moved.lhfab_msum")
    val error = relocated("lhfab_moved", s"$house/Tables/lhfab_elsewhere")(
      onOneLake(intercept[LakehouseDatabaseMovedException](refreshMv("lhfab_moved.lhfab_msum")))
    )
    Seq("lhfab_moved", s"$house/Tables/lhfab_elsewhere", s"$house/Tables/lhfab_moved").foreach(text =>
      error.getMessage should include(text)
    )
    mvDataVersion("lhfab_moved.lhfab_msum") shouldBe version
    // Once the catalog placed the schema elsewhere, its first location no longer serves a miss.
    missing("lhfab_moved")(onOneLake(intercept[LakehouseHomeUnresolvedException](refreshMv("lhfab_moved.lhfab_msum"))))
    // The same folder, spelled another way, is no move.
    relocated("lhfab_moved", s"file://$house/Tables/lhfab_moved/")(onOneLake(refreshMv("lhfab_moved.lhfab_msum")))
    assertMvCorrect("lhfab_moved.lhfab_msum", query)
  }

  it("keeps a listed database's inputs skipping change commits while the catalog misses the database for a moment") {
    Seq("lhfab_feed", "lhfab_marts").foreach(FabricLakehouseCatalog.schema(spark, _, Some(s"$house/Tables")))
    sql("CREATE TABLE lhfab_feed.lhfab_events (id INT, v INT) USING DELTA")
    sql("INSERT INTO lhfab_feed.lhfab_events VALUES (1, 10), (2, 20)")
    val query = "SELECT id, v FROM lhfab_feed.lhfab_events"
    spark.conf.set(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey, "lhfab_feed")
    try {
      onOneLake(sql(s"CREATE MATERIALIZED VIEW lhfab_marts.lhfab_first AS $query"))
      missing("lhfab_feed")(onOneLake(sql(s"CREATE MATERIALIZED VIEW lhfab_marts.lhfab_second AS $query")))
    } finally spark.conf.unset(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey)
    FabricLakehouseCatalog.missed(spark, "lhfab_feed") should be > 0L
    Seq("lhfab_marts.lhfab_first", "lhfab_marts.lhfab_second").map(view =>
      DeltaInputs.recordedPolicies(meta(view)).values.map(_.skip).toSeq
    ) shouldBe Seq(Seq(true), Seq(true))
  }
}
