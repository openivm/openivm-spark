package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class WindowResultDiffDisjointCdfSpec extends IvmParitySpecBase("window-result-diff-disjoint") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.WindowSnapshotCacheEnabledKey -> "true",
    FeatureGate.ProfileRefreshKey             -> "true"
  )

  it("applies disjoint timestamp snapshots in one write and preserves clustering and downstream CDF") {
    sql("CREATE TABLE candidates(d INT, k INT, score INT, a INT) USING DELTA")
    sql("CREATE TABLE lookup(k INT, label_id INT, published TIMESTAMP) USING DELTA")
    sql("CREATE TABLE labels(label_id INT, label STRING) USING DELTA")
    sql("INSERT INTO candidates VALUES (1, 10, 5, 100), (1, 10, 7, 101), (2, 20, 2, 102)")
    sql("INSERT INTO lookup VALUES (10, 1, TIMESTAMP '2026-01-01'), (20, 2, TIMESTAMP '2026-01-01')")
    sql("INSERT INTO labels VALUES (1, 'one'), (2, 'two')")
    val query =
      """SELECT ranked.d, ranked.k, ranked.a, lookup.published, labels.label
        |FROM (
        |  SELECT d, k, a, ROW_NUMBER() OVER (PARTITION BY d, k ORDER BY score DESC, a DESC) AS rn
        |  FROM candidates
        |) AS ranked INNER JOIN lookup ON ranked.k = lookup.k
        |LEFT JOIN labels ON COALESCE(lookup.label_id, -1) = labels.label_id
        |WHERE ranked.rn = 1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW ranked_mv CLUSTER BY (d, k) REFRESH POLICY INCREMENTAL STRICT AS $query")
    val downstream = "SELECT d, k, a, published, label FROM ranked_mv WHERE k = 10"
    sql(s"CREATE MATERIALIZED VIEW ranked_child REFRESH POLICY INCREMENTAL STRICT AS $downstream")

    sql("UPDATE lookup SET published = TIMESTAMP '2026-01-02'")
    sql("INSERT INTO candidates VALUES (1, 10, 10, 103)")
    refreshMv("ranked_mv")
    assertMvCorrect("ranked_mv", query)
    refreshMv("ranked_child")
    assertMvCorrect("ranked_child", s"SELECT * FROM ($query) WHERE k = 10")

    val detail = sql(s"DESCRIBE DETAIL delta.`${mvDataLocation("ranked_mv")}`").head()
    detail.getAs[scala.collection.Seq[String]]("clusteringColumns").toSet shouldBe Set("d", "k")
    val profile = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.split('.').last == "ranked_mv")
    profile.map(_.stepName) should contain("window_result_diff_disjoint_replace")
  }
}
