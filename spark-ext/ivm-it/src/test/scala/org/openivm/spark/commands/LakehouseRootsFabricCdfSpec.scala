package org.openivm.spark.commands

import java.io.File

import org.apache.hadoop.fs.Path
import org.apache.spark.SparkContext
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  FeatureGate,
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
  * it must refuse, before any change, a view whose state it could keep nowhere that outlives the session.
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
}
