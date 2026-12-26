package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, DataFrame}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.functions.{col, to_json}
import org.apache.spark.sql.types.LongType
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A served table the engine can't keep is refused before anything changes. One that couldn't take a version the view
  * published fails the statement, typed, and the next statement catches it up. One that someone else wrote is repaired,
  * and a STRICT view's rebuild at CREATE IF NOT EXISTS brings it along.
  */
class ServedTableRecoveryCdfSpec extends IvmParitySpecBase("served-table-recovery") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                              -> "false",
    FeatureGate.ProfileRefreshKey                                     -> "true",
    FeatureGate.StatePathKey                                          -> s"$warehouseDir/state",
    "spark.databricks.delta.properties.defaults.enableChangeDataFeed" -> "true"
  )

  private val hash = "6f8b2d4c0e3a4f5b9c1d2e3f4a5b6c7d"

  private def ident(name: String): TableIdentifier = spark.sessionState.sqlParser.parseTableIdentifier(name)

  private def cine(
      view: String,
      query: String,
      served: Option[String],
      key: Option[String] = None,
      policy: String = "AUTO"
  ): Unit = {
    val properties = Seq(MaterializedViewLifecycle.QueryHashKey -> hash) ++ served.map(ServedTable.Property -> _) ++
      key.map(MvColumnContract.UniqueKeyProperty -> _)
    sql(
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES (" +
        properties.map { case (k, v) => s"'$k' = '$v'" }.mkString(", ") + s") REFRESH POLICY $policy AS $query"
    )
  }

  private def refresh(view: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") -> row.getAs[String]("reason")
  }

  private def tableId(table: String): String = DeltaTableVersion.requireSnapshot(spark, table).metadata.id

  private def marked(served: String): Long =
    DeltaTableVersion
      .requireSnapshot(spark, served)
      .setTransactions
      .filter(_.appId.startsWith("openivm.served."))
      .maxBy(txn => txn.lastUpdated.getOrElse(0L))
      .version >>> 20

  private def published(view: String): Long = MvCatalog.lookup(spark, ident(view)).get.lastVersion

  // The served-table steps the refresh profile recorded for `view`.
  private def servedSteps(view: String): Seq[String] =
    sql("SHOW OPENIVM REFRESH PROFILE")
      .collect()
      .filter(r => r.getAs[String]("view_name").endsWith(view) && r.getAs[String]("step_name") == "served_table")
      .flatMap(r => Option(r.getAs[String]("detail")))
      .toSeq

  private def assertServed(view: String, served: String, query: String): Unit = withClue(s"$served for $view: ") {
    val table    = spark.table(served)
    val expected = spark.sql(query)
    table.columns.toSeq shouldBe expected.columns.toSeq
    table.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(table).count() shouldBe 0L
    marked(served) shouldBe published(view)
  }

  private def refused(statement: => Unit, fragment: String): Unit = {
    val message = intercept[AnalysisException](statement).getMessage
    message should include(ServedTable.RefusedErrorClass)
    message should include(fragment)
  }

  it("refuses, before anything changes, a served table the engine could not keep") {
    sql("CREATE TABLE svr_src (id INT, g STRING, v INT) USING DELTA")
    sql("INSERT INTO svr_src VALUES (1, 'a', 10), (2, 'b', 20)")
    val query = "SELECT g, SUM(v) AS s FROM svr_src GROUP BY g"
    refused(cine("svr_self", query, Some("svr_self")), "itself")
    cine("svr_other", query, None)
    refused(cine("svr_on_view", query, Some("svr_other")), "is a materialized view")
    spark.sql("CREATE VIEW svr_plain AS SELECT 1 AS x").collect()
    refused(cine("svr_on_plain", query, Some("svr_plain")), "is not a Delta table")
    refused(cine("svr_on_source", query, Some("svr_src")), "is a source of")
    refused(cine("svr_map", "SELECT id, map(g, v) AS m FROM svr_src", Some("svr_map_out")), "can't compare")
    refused(cine("svr_catalog", query, Some("other_catalog.default.svr_out")), "another catalog")
    refused(cine("svr_far", query, Some("ws.lh.dbo.svr_out")), "another lakehouse")
    cine("svr_first", query, Some("svr_shared"))
    refused(cine("svr_second", "SELECT g, MAX(v) AS m FROM svr_src GROUP BY g", Some("svr_shared")), "already serves")
    Seq("svr_self", "svr_on_view", "svr_on_plain", "svr_on_source", "svr_map", "svr_catalog", "svr_far", "svr_second")
      .foreach(view => withClue(s"$view: ")(MvCatalog.lookup(spark, ident(view)) shouldBe None))
    // A view whose MAP column a declared unique key identifies can be served, and its maps compare as JSON.
    val mapped = "SELECT id, map(g, v) AS m FROM svr_src"
    cine("svr_map_keyed", mapped, Some("svr_map_keyed_out"), Some("""["id"]"""))
    sql("INSERT INTO svr_src VALUES (3, 'c', 30)")
    refresh("svr_map_keyed")
    def json(rows: DataFrame) = rows.select(col("id"), to_json(col("m")).as("m"))
    val (table, expected)     = (json(spark.table("svr_map_keyed_out")), json(spark.sql(mapped)))
    table.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(table).count() shouldBe 0L
    marked("svr_map_keyed_out") shouldBe published("svr_map_keyed")
  }

  it("fails a refresh typed after its view published when the served table can't take it, then catches it up") {
    sql("CREATE TABLE svr_l_src (id INT, g STRING, v INT) USING DELTA")
    sql("INSERT INTO svr_l_src VALUES (1, 'a', 10), (2, 'b', 20)")
    val query = "SELECT g, SUM(v) AS s FROM svr_l_src GROUP BY g"
    cine("svr_l", query, Some("svr_l_out"), Some("""["g"]"""))
    spark.sql("ALTER TABLE svr_l_out SET TBLPROPERTIES ('delta.appendOnly' = 'true')").collect()
    sql("UPDATE svr_l_src SET v = 11 WHERE id = 1")
    val before  = published("svr_l")
    val failure = intercept[Exception](refresh("svr_l")).getMessage
    failure should include(ServedTable.LaggingErrorClass)
    failure should include("svr_l_out")
    failure should include(s"published version ${published("svr_l")}")
    published("svr_l") should be > before
    assertMvCorrect("svr_l", query)
    marked("svr_l_out") should be < published("svr_l")
    sql("INSERT INTO svr_l_src VALUES (3, 'c', 30)")
    intercept[Exception](refresh("svr_l")).getMessage should include(ServedTable.LaggingErrorClass)
    assertMvCorrect("svr_l", query)
    spark.sql("ALTER TABLE svr_l_out SET TBLPROPERTIES ('delta.appendOnly' = 'false')").collect()
    // Nothing changed in the view since; its served table takes both versions it missed.
    refresh("svr_l")
    assertServed("svr_l", "svr_l_out", query)
  }

  it("repairs a served table someone else wrote, and stays incremental across its OPTIMIZE") {
    sql("CREATE TABLE svr_f_src (id INT, g STRING, v INT) USING DELTA")
    sql("INSERT INTO svr_f_src VALUES (1, 'a', 1), (2, 'a', 1), (3, 'b', 2)")
    val query = "SELECT g, v FROM svr_f_src"
    cine("svr_f", query, Some("svr_f_out"))
    spark.sql("INSERT INTO svr_f_out VALUES ('zz', 99), ('a', 1)").collect()
    refresh("svr_f")
    assertServed("svr_f", "svr_f_out", query)
    servedSteps("svr_f").exists(_.contains("path=repair")) shouldBe true
    spark.sql("OPTIMIZE svr_f_out").collect()
    sql("INSERT INTO svr_f_src VALUES (4, 'q', 7)")
    refresh("svr_f")
    assertServed("svr_f", "svr_f_out", query)
    servedSteps("svr_f").exists(_.contains("path=incremental")) shouldBe true
  }

  it("declares a served table with a same-definition CREATE OR REPLACE, and moves it to a changed definition's rows") {
    sql("CREATE TABLE svr_r_src (id INT, g STRING, v INT) USING DELTA")
    sql("INSERT INTO svr_r_src VALUES (1, 'a', 10), (2, 'b', 20), (3, 'b', 5)")
    def replace(query: String, served: String): Unit =
      sql(
        s"CREATE OR REPLACE MATERIALIZED VIEW svr_r TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = " +
          s"'$hash', '${ServedTable.Property}' = '$served') AS $query"
      )
    val query = "SELECT g, SUM(v) AS s FROM svr_r_src GROUP BY g"
    cine("svr_r", query, None)
    val kept = (MvCatalog.lookup(spark, ident("svr_r")).get.location, published("svr_r"))
    replace(query, "svr_r_out")
    (MvCatalog.lookup(spark, ident("svr_r")).get.location, published("svr_r")) shouldBe kept
    assertServed("svr_r", "svr_r_out", query)
    val id = tableId("svr_r_out")
    // A changed definition is a new generation of the view, whose rows the served table takes by their difference.
    val doubled = "SELECT g, SUM(v) * 2 AS s FROM svr_r_src GROUP BY g"
    replace(doubled, "svr_r_out")
    MvCatalog.lookup(spark, ident("svr_r")).get.location should not be kept._1
    assertServed("svr_r", "svr_r_out", doubled)
    tableId("svr_r_out") shouldBe id
    sql("INSERT INTO svr_r_src VALUES (4, 'c', 1)")
    refresh("svr_r")
    assertServed("svr_r", "svr_r_out", doubled)
  }

  it("brings the served table of a STRICT view along when the next run's CREATE IF NOT EXISTS rebuilds the view") {
    sql("CREATE TABLE svr_x_src (k STRING, v INT) USING DELTA")
    sql("INSERT INTO svr_x_src VALUES ('a', 1), ('a', 2), ('b', 3)")
    val query = "SELECT k, MAX(v) AS v FROM svr_x_src GROUP BY k"
    cine("svr_x", query, Some("svr_x_out"), Some("""["k"]"""), "INCREMENTAL STRICT")
    val id       = tableId("svr_x_out")
    val location = DeltaTableVersion.requireSnapshot(spark, "svr_x_src").deltaLog.dataPath.toString
    spark
      .table("svr_x_src")
      .select(col("k"), (col("v").cast(LongType) * 10000000000L).as("v"))
      .localCheckpoint()
      .write
      .format("delta")
      .mode("overwrite")
      .option("overwriteSchema", "true")
      .save(location)
    intercept[AnalysisException](refresh("svr_x")).getMessage should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
    marked("svr_x_out") shouldBe published("svr_x")
    cine("svr_x", query, Some("svr_x_out"), Some("""["k"]"""), "INCREMENTAL STRICT")
    spark.table("svr_x_out").schema("v").dataType shouldBe LongType
    tableId("svr_x_out") shouldBe id
    assertServed("svr_x", "svr_x_out", query)
    sql("INSERT INTO svr_x_src VALUES ('c', 40000000000)")
    refresh("svr_x")._1 shouldBe "incremental_executed"
    assertServed("svr_x", "svr_x_out", query)
  }
}
