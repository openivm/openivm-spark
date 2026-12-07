package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class WindowDeferredAffectedKeysSpec extends IvmParitySpecBase("window-deferred-affected-keys") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(
      FeatureGate.WindowSinglePassReplaceEnabledKey -> "true",
      FeatureGate.WindowCascadeMergeEnabledKey      -> "true",
      FeatureGate.ProfileRefreshKey                 -> "true"
    )

  it("keeps affected keys in the staged window program until they have been created") {
    sql("CREATE TABLE wspri_events(id INT, region STRING, amount INT) USING DELTA")
    sql("CREATE TABLE wspri_labels(id INT, label STRING) USING DELTA")
    sql("INSERT INTO wspri_events VALUES (1, 'east', 10), (2, 'east', 20), (3, 'west', 30)")
    sql("INSERT INTO wspri_labels VALUES (2, 'first'), (3, 'second')")
    val query =
      """SELECT ranked.id, ranked.region, ranked.amount, labels.label
        |FROM (SELECT id, region, amount,
        |             ROW_NUMBER() OVER (PARTITION BY region ORDER BY amount DESC, id) AS rn
        |      FROM wspri_events) ranked
        |LEFT JOIN wspri_labels labels ON ranked.id = labels.id
        |WHERE ranked.rn = 1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW wspri_join REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql("CREATE MATERIALIZED VIEW wspri_join_consumer AS SELECT id, region, amount, label FROM wspri_join")
    sql("INSERT INTO wspri_events VALUES (4, 'east', 40)")
    sql("UPDATE wspri_labels SET label = 'updated' WHERE id = 3")
    refreshMv("wspri_join")
    val statements = RefreshProfileCatalog
      .scanAll(spark)
      .filter(step =>
        step.viewName.split("\\.").last == "wspri_join" &&
          step.stepName == "execute_refresh_sql_stmt"
      )
      .map(_.detail)
    statements.count(_.contains("stmt_kind=replace_where_overwrite")) shouldBe 1
    statements.exists(_.contains("stmt_kind=window_replace_delete_skipped")) shouldBe true
    assertMvCorrect("wspri_join", query)
    refreshMv("wspri_join_consumer")
    assertMvCorrect("wspri_join_consumer", query)
  }
}
