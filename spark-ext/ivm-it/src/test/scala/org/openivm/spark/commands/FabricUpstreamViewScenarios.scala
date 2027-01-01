package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  OpenIvmOrphanedRegistrationException,
  SessionCatalogLookup
}
import org.openivm.spark.parity.base.{IvmParityMode, IvmParitySpecBase}

/** Fabric (#430). A lakehouse resolves a schema's own name, such as `dbo`, only in SQL, and refuses it in a direct
  * catalog lookup ("Missing namespace parts in non-system context"). A view that reads another view records it under
  * that name, so every lookup of the upstream view, its backing table or its registration must name what SQL resolves
  * the name to. A view over another view must be created, refreshed, replaced and dropped by schema, bare and
  * three-part names, and must still refuse, typed and before any change, to read a view whose relations DDL outside
  * OpenIVM dropped, until DROP MATERIALIZED VIEW retires both, although the lakehouse deleted that storage (#433).
  */
abstract class FabricUpstreamViewScenarios extends IvmParitySpecBase("fabric-upstream-view") {
  self: IvmParityMode =>

  private def tables = s"$warehouseDir/Tables"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.openivm.managedTablesRoot"    -> tables
  )

  private val Hash  = "0123456789abcdef0123456789abcdef"
  private val props = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$Hash')"

  private lazy val internal = FabricLakehouseCatalog.schema(spark, "dbo", Some(tables))

  /** Runs `body` the way a lakehouse notebook does: in the internal database of its default schema. */
  private def notebook[A](body: => A): A = {
    spark.catalog.setCurrentDatabase(internal)
    try body
    finally spark.catalog.setCurrentDatabase("default")
  }

  private def sums(src: String)                    = s"SELECT k, SUM(v) AS total FROM $src GROUP BY k"
  private def large(view: String, floor: Int = 15) = s"SELECT k, total FROM $view WHERE total > $floor"

  /** Source `<tag>_src`, view `<tag>_sum` over it and view `<tag>_big` over that, each named by `named`. */
  private def chain(tag: String, named: String => String = table => s"dbo.$table"): Unit = {
    sql(s"CREATE TABLE ${named(s"${tag}_src")} (id INT, k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO ${named(s"${tag}_src")} VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 30), (4, 'c', 5)")
    sql(s"CREATE MATERIALIZED VIEW ${named(s"${tag}_sum")} $props AS ${sums(named(s"${tag}_src"))}")
    sql(s"CREATE MATERIALIZED VIEW ${named(s"${tag}_big")} $props AS ${large(named(s"${tag}_sum"))}")
  }

  private def change(tag: String): Unit = {
    sql(s"INSERT INTO dbo.${tag}_src VALUES (5, 'c', 40), (6, 'd', 3)")
    sql(s"DELETE FROM dbo.${tag}_src WHERE id = 3")
  }

  private def exact(tag: String, floor: Int = 15): Unit = {
    assertMvCorrect(s"dbo.${tag}_sum", sums(s"dbo.${tag}_src"))
    assertMvCorrect(s"dbo.${tag}_big", large(s"(${sums(s"dbo.${tag}_src")})", floor))
  }

  private def rows(tag: String, views: String*): Seq[String] =
    views.flatMap(view => MvCatalog.lookupStored(spark, TableIdentifier(s"${tag}_$view", Some("dbo"))).map(_ => view))

  it("creates and refreshes a view over another view by schema names, then by bare names in a notebook") {
    internal
    chain("fuv_a")
    change("fuv_a")
    refreshMv("dbo.fuv_a_sum")
    refreshMv("dbo.fuv_a_big")
    exact("fuv_a")
    sql("INSERT INTO dbo.fuv_a_src VALUES (7, 'e', 50)")
    notebook(Seq("fuv_a_sum", "fuv_a_big").foreach(refreshMv))
    exact("fuv_a")
  }

  it("refreshes by schema and three-part names a view over another view created by bare names in a notebook") {
    notebook(chain("fuv_b", table => table))
    change("fuv_b")
    refreshMv("dbo.fuv_b_sum")
    refreshMv("dbo.fuv_b_big")
    exact("fuv_b")
    sql("UPDATE dbo.fuv_b_src SET v = v + 10 WHERE k = 'a'")
    refreshMv("spark_catalog.dbo.fuv_b_sum")
    refreshMv("spark_catalog.dbo.fuv_b_big")
    exact("fuv_b")
  }

  it("rebuilds a view over another view by schema names with CREATE OR REPLACE, then DROP and CREATE, and drops both") {
    internal
    chain("fuv_c")
    change("fuv_c")
    refreshMv("dbo.fuv_c_sum")
    // A CREATE OR REPLACE of the same definition keeps the view, and a refresh catches it up.
    sql(s"CREATE OR REPLACE MATERIALIZED VIEW dbo.fuv_c_big $props AS ${large("dbo.fuv_c_sum")}")
    refreshMv("dbo.fuv_c_big")
    exact("fuv_c")
    // A changed definition rebuilds with DROP, then CREATE.
    sql("DROP MATERIALIZED VIEW dbo.fuv_c_big").collect()
    sql(s"CREATE MATERIALIZED VIEW dbo.fuv_c_big $props AS ${large("dbo.fuv_c_sum", 25)}")
    sql("INSERT INTO dbo.fuv_c_src VALUES (7, 'e', 50)")
    refreshMv("dbo.fuv_c_sum")
    refreshMv("dbo.fuv_c_big")
    exact("fuv_c", floor = 25)
    sql("DROP MATERIALIZED VIEW dbo.fuv_c_big").collect()
    sql("DROP MATERIALIZED VIEW dbo.fuv_c_sum").collect()
    Seq("fuv_c_big", "fuv_c_sum", "fuv_c_sum__ivm_data").foreach { relation =>
      withClue(relation)(spark.catalog.tableExists(s"dbo.$relation") shouldBe false)
    }
    rows("fuv_c", "sum", "big") shouldBe empty
  }

  it("refuses to refresh a view over a view whose relations DDL outside OpenIVM dropped, until DROP retires both") {
    internal
    chain("fuv_d")
    change("fuv_d")
    refreshMv("dbo.fuv_d_sum")
    refreshMv("dbo.fuv_d_big")
    val before = mvDataVersion("dbo.fuv_d_big")
    // The lakehouse deletes the backing table's storage with it (#433).
    sql("DROP VIEW dbo.fuv_d_sum")
    sql("DROP TABLE dbo.fuv_d_sum__ivm_data")
    val failure = intercept[Exception](refreshMv("dbo.fuv_d_big"))
    withClue(failure.getMessage) {
      Iterator
        .iterate[Throwable](failure)(_.getCause)
        .takeWhile(_ != null)
        .collectFirst { case orphaned: OpenIvmOrphanedRegistrationException => orphaned.view }
        .exists(_.endsWith("`fuv_d_sum`")) shouldBe true
      failure.getMessage should include("DROP MATERIALIZED VIEW")
    }
    mvDataVersion("dbo.fuv_d_big") shouldBe before
    sql("DROP MATERIALIZED VIEW dbo.fuv_d_sum CASCADE").collect()
    Seq("fuv_d_big", "fuv_d_big__ivm_data", "fuv_d_sum", "fuv_d_sum__ivm_data").foreach { relation =>
      withClue(relation)(spark.catalog.tableExists(s"dbo.$relation") shouldBe false)
    }
    rows("fuv_d", "sum", "big") shouldBe empty
    sql(s"CREATE MATERIALIZED VIEW dbo.fuv_d_sum $props AS ${sums("dbo.fuv_d_src")}")
    sql(s"CREATE MATERIALIZED VIEW dbo.fuv_d_big $props AS ${large("dbo.fuv_d_sum")}")
    sql("INSERT INTO dbo.fuv_d_src VALUES (7, 'e', 50)")
    refreshMv("dbo.fuv_d_sum")
    refreshMv("dbo.fuv_d_big")
    exact("fuv_d")
  }

  it("asks a lakehouse under a schema's own name once per session, not on every view over another view") {
    internal
    chain("fuv_e")
    val published = props.stripSuffix(")") + ",'openivm.publish.table'='fuv_e_public')"
    sql(s"CREATE MATERIALIZED VIEW dbo.fuv_e_top $published AS ${large("dbo.fuv_e_sum", 25)}")
    val session = spark.newSession()
    def refused(): Long = {
      val before = FabricLakehouseCatalog.refusedRelationLookups(spark)
      Seq("fuv_e_sum", "fuv_e_big", "fuv_e_top").foreach(view =>
        session.sql(s"REFRESH MATERIALIZED VIEW dbo.$view").collect()
      )
      FabricLakehouseCatalog.refusedRelationLookups(spark) - before
    }
    change("fuv_e")
    refused() should be > 0L
    sql("INSERT INTO dbo.fuv_e_src VALUES (7, 'e', 50)")
    refused() shouldBe 0L
    exact("fuv_e")
    assertMvCorrect("dbo.fuv_e_top", large(s"(${sums("dbo.fuv_e_src")})", 25))
    assertMvCorrect("dbo.fuv_e_public", large(s"(${sums("dbo.fuv_e_src")})", 25))
    val publishedId = TableIdentifier("fuv_e_public", Some("dbo"))
    val location    = SessionCatalogLookup.getTableMetadata(session, publishedId).location.toString
    val tableId     = DeltaTableVersion.registeredDeltaLogOption(session, "dbo.fuv_e_public").get.update().metadata.id
    val before      = FabricLakehouseCatalog.refusedDatabaseLookups(spark)
    Seq(true, false).foreach { required =>
      MvCommandHelper.validateCatalogRegistration(
        session,
        publishedId,
        location,
        requireExists = required,
        expectedTableId = Some(tableId)
      ) shouldBe true
    }
    FabricLakehouseCatalog.refusedDatabaseLookups(spark) shouldBe before
  }
}
