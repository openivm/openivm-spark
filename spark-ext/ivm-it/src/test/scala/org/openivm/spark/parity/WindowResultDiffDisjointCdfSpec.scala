package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class WindowResultDiffDisjointCdfSpec extends IvmParitySpecBase("window-result-diff-disjoint") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.WindowSnapshotCacheEnabledKey              -> "true",
    FeatureGate.ProfileRefreshKey                          -> "true",
    "spark.sql.codegen.factoryMode"                        -> "NO_CODEGEN",
    "spark.openivm.refresh.windowUpstreamDisjoint.enabled" -> "true"
  )

  private def checkBoth(view: String, query: String): Unit = {
    val start = mvDataVersion(view)
    refreshMv(view)
    assertMvCorrect(view, query)
    mvDataVersion(view) shouldBe start + 1L
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.split('.').last == view)
    steps.map(_.stepName) should contain("window_partition_keys")
    steps.exists(_.stepName.startsWith("window_result_diff")) shouldBe false
    refreshMv(view + "_auto")
    assertMvCorrect(view + "_auto", query)
  }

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
    sql(s"CREATE MATERIALIZED VIEW ranked_mv_auto CLUSTER BY (d, k) AS $query")
    val downstream = "SELECT d, k, a, published, label FROM ranked_mv WHERE k = 10"
    sql(s"CREATE MATERIALIZED VIEW ranked_child REFRESH POLICY INCREMENTAL STRICT AS $downstream")

    sql("UPDATE lookup SET published = TIMESTAMP '2026-01-02'")
    sql("INSERT INTO candidates VALUES (1, 10, 10, 103)")
    checkBoth("ranked_mv", query)
    refreshMv("ranked_child")
    assertMvCorrect("ranked_child", s"SELECT * FROM ($query) WHERE k = 10")

    val detail = sql(s"DESCRIBE DETAIL delta.`${mvDataLocation("ranked_mv")}`").head()
    detail.getAs[scala.collection.Seq[String]]("clusteringColumns").toSet shouldBe Set("d", "k")
    val profile = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.split('.').last == "ranked_mv_auto")
    profile.map(_.stepName) should contain("window_result_diff_disjoint_replace")
  }

  it("uses a locked upstream timestamp to skip snapshot staging only for disjoint results") {
    sql("CREATE TABLE locked_candidates(d INT, k INT, score INT, a INT) USING DELTA")
    sql("CREATE TABLE lookup_base(k INT, published TIMESTAMP) USING DELTA")
    sql("INSERT INTO locked_candidates VALUES (1, 10, 5, 100), (1, 10, 7, 101), (2, 20, 2, 102)")
    sql("INSERT INTO lookup_base VALUES (10, TIMESTAMP '2026-01-01'), (20, TIMESTAMP '2026-01-01')")
    sql("CREATE MATERIALIZED VIEW lookup_mv REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM lookup_base")
    val query =
      """SELECT ranked.d, ranked.k, ranked.a, lookup.published
        |FROM (
        |  SELECT d, k, a, ROW_NUMBER() OVER (PARTITION BY d, k ORDER BY score DESC, a DESC) AS rn
        |  FROM locked_candidates
        |) AS ranked INNER JOIN lookup_mv AS lookup ON ranked.a - 91 = lookup.k
        |WHERE ranked.rn = 1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW locked_ranked_mv CLUSTER BY (d, k) REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(s"CREATE MATERIALIZED VIEW locked_ranked_mv_auto CLUSTER BY (d, k) AS $query")
    sql(
      "CREATE MATERIALIZED VIEW locked_ranked_child REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM locked_ranked_mv WHERE k = 10"
    )

    def profileSteps =
      RefreshProfileCatalog.scanAll(spark).filter(_.viewName.split('.').last == "locked_ranked_mv_auto")

    sql("UPDATE lookup_base SET published = TIMESTAMP '2026-01-02'")
    refreshMv("lookup_mv")
    checkBoth("locked_ranked_mv", query)
    refreshMv("locked_ranked_child")
    assertMvCorrect("locked_ranked_child", s"SELECT * FROM ($query) WHERE k = 10")
    profileSteps.map(_.stepName) should contain("window_upstream_disjoint_replace")
    profileSteps
      .filter(_.stepName == "execute_refresh_sql_stmt")
      .map(_.detail)
      .exists(_.contains("view_delta_ctas")) shouldBe false

    sql("UPDATE lookup_base SET published = NULL WHERE k = 10")
    refreshMv("lookup_mv")
    checkBoth("locked_ranked_mv", query)
    refreshMv("locked_ranked_child")
    assertMvCorrect("locked_ranked_child", s"SELECT * FROM ($query) WHERE k = 10")
    profileSteps.count(_.stepName == "window_upstream_disjoint_replace") shouldBe 1
    profileSteps
      .filter(_.stepName == "execute_refresh_sql_stmt")
      .map(_.detail)
      .exists(_.contains("view_delta_ctas")) shouldBe true
  }

  it("reuses one result snapshot for a single-key diff and scoped replacement") {
    sql("CREATE TABLE single_key_candidates(id INT, region STRING, score INT) USING DELTA")
    sql("CREATE TABLE single_key_labels(id INT, label STRING) USING DELTA")
    sql("CREATE TABLE single_key_regions(region STRING, label STRING) USING DELTA")
    sql("INSERT INTO single_key_candidates VALUES (1, 'east', 10), (2, 'east', 20), (3, 'west', 30)")
    sql("INSERT INTO single_key_labels VALUES (2, 'old'), (3, 'west')")
    sql("INSERT INTO single_key_regions VALUES ('east', 'east region'), ('west', 'west region')")
    val query =
      """SELECT ranked.region, l.label, r.label AS region_label
        |FROM (
        |  SELECT id, region, ROW_NUMBER() OVER (PARTITION BY region ORDER BY score DESC, id) AS rn
        |  FROM single_key_candidates
        |) AS ranked LEFT JOIN single_key_labels l ON COALESCE(ranked.id, -1) = l.id
        |LEFT JOIN single_key_regions r ON LOWER(ranked.region) = r.region
        |WHERE ranked.rn = 1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW single_key_mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(s"CREATE MATERIALIZED VIEW single_key_mv_auto AS $query")
    val downstream = "SELECT region, label, region_label FROM single_key_mv WHERE region = 'east'"
    sql(s"CREATE MATERIALIZED VIEW single_key_child REFRESH POLICY INCREMENTAL STRICT AS $downstream")

    sql("UPDATE single_key_labels SET label = NULL WHERE id = 2")
    sql("INSERT INTO single_key_labels VALUES (2, 'duplicate'), (2, 'duplicate')")
    checkBoth("single_key_mv", query)
    refreshMv("single_key_child")
    assertMvCorrect("single_key_child", s"SELECT * FROM ($query) WHERE region = 'east'")

    val profile = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.split('.').last == "single_key_mv_auto")
    withClue(profile.map(row => s"${row.stepName}:${row.detail}").mkString("\n")) {
      profile.count(_.stepName == "window_result_diff_shared_current") shouldBe 1
    }
    profile.count(row =>
      row.stepName == "execute_refresh_sql_stmt" &&
        row.detail.contains("stmt_kind=replace_where_overwrite")
    ) shouldBe 1

    // The new label belongs to a losing candidate. Finding the empty key set still needs the shared current snapshot.
    val before = mvDataVersion("single_key_mv_auto")
    sql("INSERT INTO single_key_labels VALUES (1, 'not selected')")
    refreshMv("single_key_mv_auto")
    mvDataVersion("single_key_mv_auto") shouldBe before
    assertMvCorrect("single_key_mv_auto", query)
    val next = RefreshProfileCatalog.scanAll(spark).filter { row =>
      row.viewName.split('.').last == "single_key_mv_auto" && !profile.exists(_.refreshId == row.refreshId)
    }
    val statements = next.filter(_.stepName == "execute_refresh_sql_stmt").map(_.detail)
    withClue(statements.mkString("\n")) {
      next.count(_.stepName == "window_result_diff_shared_current") shouldBe 1
      statements.count(_.contains("stmt_kind=window_replace_empty_skipped")) shouldBe 1
      statements.count(_.contains("stmt_kind=view_delta_ctas")) shouldBe 1
      statements.count(_.contains("stmt_kind=window_target_cdf_cascade_skipped")) shouldBe 1
    }
  }
}
