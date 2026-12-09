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
    sql(s"CREATE MATERIALIZED VIEW wspri_terminal REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql("INSERT INTO wspri_events VALUES (4, 'east', 40)")
    sql("UPDATE wspri_labels SET label = 'updated' WHERE id = 3")
    refreshMv("wspri_join")
    refreshMv("wspri_terminal")
    val statements = RefreshProfileCatalog.scanAll(spark).filter(_.stepName == "execute_refresh_sql_stmt")
    def writes(view: String, kind: String): Int =
      statements.count(step => step.viewName.split("\\.").last == view && step.detail.contains(s"stmt_kind=$kind"))
    writes("wspri_join", "replace_where_overwrite") shouldBe 1
    writes("wspri_join", "window_replace_delete_skipped") shouldBe 1
    writes("wspri_join", "view_delta_ctas") shouldBe 1
    writes("wspri_terminal", "replace_where_overwrite") shouldBe 1
    writes("wspri_terminal", "window_unconsumed_cascade_skipped") shouldBe 1
    writes("wspri_terminal", "view_delta_ctas") shouldBe 0
    assertMvCorrect("wspri_join", query)
    assertMvCorrect("wspri_terminal", query)
    refreshMv("wspri_join_consumer")
    assertMvCorrect("wspri_join_consumer", query)
  }

  it("replaces a large set of terminal window partitions with one keyed write") {
    sql("CREATE TABLE wt_keys(k STRING, n BIGINT) USING DELTA")
    sql("INSERT INTO wt_keys SELECT CAST(id AS STRING), id FROM range(1001) UNION ALL SELECT NULL, 0")
    val query = "SELECT k, n, ROW_NUMBER() OVER (PARTITION BY k ORDER BY n) AS rn FROM wt_keys"
    sql(s"CREATE MATERIALIZED VIEW wt_large REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql("UPDATE wt_keys SET n = n + 1")
    sql("DELETE FROM wt_keys WHERE k = '999'")
    sql("INSERT INTO wt_keys VALUES ('new', 1002), (NULL, 2)")
    refreshMv("wt_large")

    val parts = RefreshProfileCatalog
      .scanAll(spark)
      .filter(step => step.viewName.split("\\.").last == "wt_large" && step.stepName == "execute_refresh_sql_stmt")
    parts.count(_.detail.contains("stmt_kind=merge")) shouldBe 1
    parts.exists(_.detail.contains("stmt_kind=window_unconsumed_cascade_skipped")) shouldBe true
    assertMvCorrect("wt_large", query)
  }
}
