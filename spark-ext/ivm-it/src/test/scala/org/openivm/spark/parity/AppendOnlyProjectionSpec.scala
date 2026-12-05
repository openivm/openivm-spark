package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParitySpecBase}

abstract class AppendOnlyProjectionScenarios extends IvmParitySpecBase("append-only-projection") {
  self: org.openivm.spark.parity.base.IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.refresh.appendOnlyProjection.enabled" -> "true",
    "spark.openivm.queryLog.enabled"                     -> "true"
  )

  it("appends duplicate projected rows, cascades them, and keeps normal retraction handling") {
    sql("CREATE TABLE observations (id INT, label STRING, active BOOLEAN) USING DELTA")
    sql("INSERT INTO observations VALUES (1, 'a', true), (2, 'b', false), (3, NULL, true)")
    val projection = "SELECT UPPER(o.label) AS label FROM observations AS o WHERE o.active"
    val consumer = "SELECT label FROM projected_observations WHERE label IS NOT NULL"
    sql(s"CREATE MATERIALIZED VIEW projected_observations REFRESH POLICY INCREMENTAL STRICT AS $projection")
    sql(s"CREATE MATERIALIZED VIEW projected_consumer REFRESH POLICY INCREMENTAL STRICT AS $consumer")
    sql("INSERT INTO observations VALUES (4, 'a', true), (5, 'a', true), (6, 'c', false), (7, NULL, true)")
    refreshMv("projected_observations")
    refreshMv("projected_consumer")
    assertMvCorrect("projected_observations", projection)
    assertMvCorrect("projected_consumer", "SELECT UPPER(label) AS label FROM observations WHERE active AND label IS NOT NULL")

    def inserts = sql("SHOW OPENIVM QUERY LOG").collect().filter { row =>
      row.getAs[String]("category") == "rewritten_stmt" && row.getAs[String]("stmt_kind") == "insert_into" &&
      (row.getAs[String]("view_name").endsWith("projected_observations") ||
        row.getAs[String]("view_name").endsWith("projected_consumer"))
    }
    val fastInserts = inserts
    fastInserts should have size 2
    fastInserts.find(_.getAs[String]("view_name").endsWith("projected_consumer")).get
      .getAs[String]("sql_text") should include("openivm_append_")

    sql("DELETE FROM observations WHERE id = 4")
    refreshMv("projected_observations")
    refreshMv("projected_consumer")
    assertMvCorrect("projected_observations", projection)
    assertMvCorrect("projected_consumer", "SELECT UPPER(label) AS label FROM observations WHERE active AND label IS NOT NULL")
  }
}

class AppendOnlyProjectionSpec extends AppendOnlyProjectionScenarios with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = super.extraSparkConf ++ Map(
    FeatureGate.ProfileRefreshKey                         -> "true",
    "spark.openivm.refresh.distinctPresence.enabled"      -> "true",
    "spark.openivm.refresh.runtimeEmptyDeltaSkip.enabled" -> "true",
    "spark.databricks.delta.stats.collect"                -> "true"
  )

  it("consumes empty projection and DISTINCT stages without writing the target or propagating empty rows") {
    sql("CREATE TABLE empty_stage_observations (label STRING, active BOOLEAN) USING DELTA")
    sql("INSERT INTO empty_stage_observations VALUES ('a', true)")
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    val projected = "SELECT UPPER(label) AS label FROM empty_stage_observations WHERE active"
    val distinct = "SELECT DISTINCT UPPER(label) AS label FROM empty_stage_observations WHERE active"
    sql(s"CREATE MATERIALIZED VIEW projected $policy AS $projected")
    sql(s"CREATE MATERIALIZED VIEW unique_labels $policy AS $distinct")
    sql(s"CREATE MATERIALIZED VIEW projected_child $policy AS SELECT * FROM projected")
    sql(s"CREATE MATERIALIZED VIEW unique_child $policy AS SELECT * FROM unique_labels")

    def insertStatements = sql("SHOW OPENIVM QUERY LOG").collect().count { row =>
      val view = row.getAs[String]("view_name")
      row.getAs[String]("category") == "rewritten_stmt" && row.getAs[String]("stmt_kind") == "insert_into" &&
      (view.endsWith("projected") || view.endsWith("unique_labels"))
    }

    sql("INSERT INTO empty_stage_observations VALUES ('ignored', false)")
    refreshMv("projected")
    sql("INSERT INTO empty_stage_observations VALUES ('a', true)")
    refreshMv("unique_labels")
    insertStatements shouldBe 0
    val checkedSources = RefreshProfileCatalog.scanAll(spark).filter { row =>
      row.stepName == "staged_delta_row_presence" && row.detail.endsWith("has_rows=true")
    }
    checkedSources.map(_.viewName.split("\\.").last).toSet.intersect(Set("projected", "unique_labels")) shouldBe
      Set("projected", "unique_labels")

    sql("INSERT INTO empty_stage_observations VALUES ('b', true)")
    for (view <- Seq("projected", "unique_labels", "projected_child", "unique_child")) refreshMv(view)
    insertStatements shouldBe 2
    assertMvCorrect("projected_child", projected)
    assertMvCorrect("unique_child", distinct)
  }
}
class AppendOnlyProjectionCdfSpec extends AppendOnlyProjectionScenarios with CdfMode
