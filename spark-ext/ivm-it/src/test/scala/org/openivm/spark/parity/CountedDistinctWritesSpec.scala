package org.openivm.spark.parity

import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParitySpecBase}

abstract class CountedDistinctWritesScenarios extends IvmParitySpecBase("counted-distinct-writes") {
  self: org.openivm.spark.parity.base.IvmParityMode =>

  override protected def compiledProgramOnly: Boolean = true
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.refresh.countedDistinctWrites.enabled" -> "true",
    "spark.openivm.refresh.appendOnlyProjection.enabled"  -> "true",
    "spark.openivm.queryLog.enabled"                      -> "true",
    FeatureGate.ProfileRefreshKey                         -> "true"
  )

  it("retains the backing counts and the cascaded output while folding writes") {
    sql("CREATE TABLE profiles (id INT, site STRING, pool INT) USING DELTA")
    sql("INSERT INTO profiles VALUES (1, 'a', 1), (2, 'b', NULL), (3, 'b', NULL), (4, 'c', 1)")
    val query  = "SELECT DISTINCT site, pool FROM profiles"
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE MATERIALIZED VIEW projected_profiles $policy AS SELECT site, pool FROM profiles WHERE id > 0")
    sql(s"CREATE MATERIALIZED VIEW distinct_profiles $policy AS SELECT DISTINCT site, pool FROM projected_profiles")
    sql(
      s"CREATE MATERIALIZED VIEW profile_counts $policy AS " +
        "SELECT site, COUNT(*) AS n FROM distinct_profiles GROUP BY site"
    )
    for (
      mutation <- Seq(
        "INSERT INTO profiles VALUES (5, 'a', 1), (6, 'd', 1), (7, 'd', 1)",
        "DELETE FROM profiles WHERE id IN (2, 4, 6)",
        "DELETE FROM profiles WHERE id IN (3, 5, 7)"
      )
    ) {
      sql(mutation)
      refreshMv("projected_profiles")
      refreshMv("distinct_profiles")
      refreshMv("profile_counts")
      assertMvCorrect("distinct_profiles", query)
      assertMvCorrect("profile_counts", s"SELECT site, COUNT(*) AS n FROM ($query) q GROUP BY site")
    }
    val dispatched = sql("SHOW OPENIVM QUERY LOG").collect().filter(_.getAs[String]("category") == "rewritten_stmt")
    val distinct   = dispatched.filter(_.getAs[String]("view_name").endsWith("distinct_profiles"))
    val appendStep = if (modeLabel == "cdf") "direct_cdf_projection_append" else "append_only_projection"
    sql("SHOW OPENIVM REFRESH PROFILE").collect().count { row =>
      row.getAs[String]("view_name").endsWith("projected_profiles") && row.getAs[String]("step_name") == appendStep
    } shouldBe 1
    // The existing insert-only CDF program is already shorter than the signed program.
    val foldedRefreshes = if (modeLabel == "cdf") 2 else 3
    distinct.count(_.getAs[String]("sql_text").contains("openivm_already_present")) shouldBe foldedRefreshes
    distinct.count(_.getAs[String]("sql_text").contains("WHEN NOT MATCHED BY SOURCE")) shouldBe foldedRefreshes
  }

  it("keeps a stored all-NULL row the batch leaves alone and drops one that comes and goes, with deletion vectors") {
    sql("CREATE TABLE null_profiles (id INT, site STRING, pool INT) USING DELTA")
    sql(
      "INSERT INTO null_profiles VALUES (1, 'a', 1), (2, NULL, NULL), (3, 'b', 2), " +
        "(8, 'untouched', 8), (9, 'old', 9)"
    )
    val query  = "SELECT DISTINCT site, pool FROM null_profiles"
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE MATERIALIZED VIEW null_projected $policy AS SELECT site, pool FROM null_profiles WHERE id > 0")
    val vectors  = "spark.databricks.delta.properties.defaults.enableDeletionVectors"
    val previous = spark.conf.getOption(vectors)
    spark.conf.set(vectors, "true")
    try sql(s"CREATE MATERIALIZED VIEW null_distinct $policy AS SELECT DISTINCT site, pool FROM null_projected")
    finally previous.fold(spark.conf.unset(vectors))(spark.conf.set(vectors, _))
    sql(s"CREATE MATERIALIZED VIEW null_counts $policy AS SELECT site, COUNT(*) AS n FROM null_distinct GROUP BY site")
    Seq(
      Seq("INSERT INTO null_profiles VALUES (4, 'a', 1), (5, 'c', 3)", "DELETE FROM null_profiles WHERE id = 9"),
      Seq("DELETE FROM null_profiles WHERE id IN (2, 3)"),
      Seq("INSERT INTO null_profiles VALUES (6, NULL, NULL), (7, 'a', 1)", "DELETE FROM null_profiles WHERE id = 6")
    ).foreach { batch =>
      batch.foreach(sql)
      refreshMv("null_projected")
      val persistent = "spark.databricks.delta.merge.deletionVectors.persistent"
      val prior      = spark.conf.getOption(persistent)
      spark.conf.set(persistent, "true")
      try refreshMv("null_distinct")
      finally prior.fold(spark.conf.unset(persistent))(spark.conf.set(persistent, _))
      refreshMv("null_counts")
      assertMvCorrect("null_distinct", query)
      assertMvCorrect("null_counts", s"SELECT site, COUNT(*) AS n FROM ($query) q GROUP BY site")
    }
    sql("SHOW OPENIVM QUERY LOG").collect().count { row =>
      row.getAs[String]("view_name").endsWith("null_distinct") && row.getAs[String]("category") == "rewritten_stmt" &&
      row.getAs[String]("sql_text").contains("openivm_source_row")
    } should be > 0
    DeltaLog
      .forTable(spark, mvDataLocation("null_distinct"))
      .update()
      .allFiles
      .where("deletionVector IS NOT NULL")
      .count() should
      be > 0L
  }
}
class CountedDistinctWritesSpec    extends CountedDistinctWritesScenarios with InterceptMode
class CountedDistinctWritesCdfSpec extends CountedDistinctWritesScenarios with CdfMode

abstract class CountedDistinctProjectionScenarios extends IvmParitySpecBase("counted-distinct-projection") {
  self: org.openivm.spark.parity.base.IvmParityMode =>

  override protected def compiledProgramOnly: Boolean = true
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                             -> "true",
    FeatureGate.RuntimeEmptyDeltaSkipEnabledKey               -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                      -> "false",
    "spark.openivm.refresh.countedDistinctWrites.enabled"     -> "true",
    "spark.openivm.refresh.countedDistinctProjection.enabled" -> "true"
  )

  it("updates backing counts when the UNION DISTINCT snapshot counts the same projected rows") {
    sql("CREATE TABLE issue_first (id INT, code STRING) USING DELTA")
    sql("CREATE TABLE issue_second (id INT, code STRING) USING DELTA")
    sql("INSERT INTO issue_first VALUES (1, 'keep'), (2, 'also keep'), (3, 'also keep')")
    sql("INSERT INTO issue_second VALUES (1, 'keep')")
    val query = "SELECT code FROM issue_first UNION SELECT code FROM issue_second"
    val view  = "union_issues"
    val hash  = "0123456789abcdef0123456789abcdef"
    val props = s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash')"
    sql(s"CREATE MATERIALIZED VIEW $view $props REFRESH POLICY INCREMENTAL STRICT AS $query")
    val consumer = "union_issue_consumer"
    sql(s"CREATE MATERIALIZED VIEW $consumer REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM $view")
    val consumerVersion = mvDataVersion(consumer)
    sql("DELETE FROM issue_first WHERE id = 2")
    sql("INSERT INTO issue_second VALUES (2, 'keep'), (3, 'keep')")
    val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    val steps   = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == receipt.getAs[String]("refresh_id"))
    steps.exists(s => s.stepName == "total_refresh" && s.detail.contains("refresh_type=GROUP_RECOMPUTE")) shouldBe true
    steps.exists(_.stepName == "counted_distinct_projection") shouldBe true
    val statements = steps.filter(_.stepName == "execute_refresh_sql_stmt")
    statements.count(_.detail.contains("stmt_kind=merge")) shouldBe 1
    statements.exists(_.detail.contains("stmt_kind=view_delta_ctas")) shouldBe (modeLabel != "cdf")
    val backing = spark.read.format("delta").load(mvDataLocation(view))
    val actual = backing
      .select("code", "openivm_distinct_count")
      .collect()
      .map { row =>
        row.getString(0) -> row.getLong(1)
      }
      .toMap
    actual shouldBe Map("keep" -> 4L, "also keep" -> 1L)
    refreshMv(consumer)
    mvDataVersion(consumer) shouldBe consumerVersion
    assertMvCorrect(consumer, query)
  }
}

class CountedDistinctProjectionSpec extends CountedDistinctProjectionScenarios with InterceptMode {
  it("keeps projected counts across UNION ALL and cascades only membership changes") {
    sql("CREATE TABLE profiles_a (id INT, site STRING, pool INT) USING DELTA")
    sql("CREATE TABLE profiles_b (id INT, site STRING, pool INT) USING DELTA")
    sql("INSERT INTO profiles_a VALUES (1, 'a', NULL), (2, 'removed', 1)")
    sql("INSERT INTO profiles_b VALUES (1, 'a', NULL), (2, 'b', 9)")
    val query = """WITH profiles AS (
                  |  SELECT site, pool FROM profiles_a UNION ALL SELECT site, pool FROM profiles_b
                  |) SELECT DISTINCT upper(site) AS site, pool, 'current' AS category
                  |FROM profiles WHERE site IS NOT NULL""".stripMargin
    val view  = "union_profiles"
    val hash  = "0123456789abcdef0123456789abcdef"
    val props = s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash')"
    sql(s"CREATE MATERIALIZED VIEW $view $props REFRESH POLICY INCREMENTAL STRICT AS $query")
    val child = "union_profile_counts"
    sql(s"CREATE MATERIALIZED VIEW $child REFRESH POLICY INCREMENTAL STRICT AS SELECT COUNT(*) AS n FROM $view")

    def refreshAndCheck(): Unit = {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      receipt.getAs[String]("outcome") shouldBe "incremental_executed"
      val steps = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == receipt.getAs[String]("refresh_id"))
      steps.exists(_.stepName == "counted_distinct_projection") shouldBe true
      refreshMv(child)
      assertMvCorrect(view, query)
      assertMvCorrect(child, s"SELECT COUNT(*) AS n FROM ($query)")
    }

    val unchangedChild = mvDataVersion(child)
    sql("INSERT INTO profiles_b VALUES (3, 'a', NULL), (4, NULL, 0)")
    refreshAndCheck()
    mvDataVersion(child) shouldBe unchangedChild
    sql("DELETE FROM profiles_a WHERE id = 2")
    sql("INSERT INTO profiles_a VALUES (3, 'new', 1), (4, 'new', 1)")
    refreshAndCheck()
    sql("DELETE FROM profiles_a WHERE id IN (1, 3)")
    sql("DELETE FROM profiles_b WHERE id IN (1, 3)")
    refreshAndCheck()
  }

  it("drops a counted all-NULL row that comes and goes in one batch, with deletion vectors") {
    sql("CREATE TABLE null_union_a (id INT, site STRING, pool INT) USING DELTA")
    sql("CREATE TABLE null_union_b (id INT, site STRING, pool INT) USING DELTA")
    sql("INSERT INTO null_union_a VALUES (1, 'a', NULL), (2, 'b', 1)")
    sql("INSERT INTO null_union_b VALUES (1, 'a', NULL)")
    val query = """WITH profiles AS (
                  |  SELECT site, pool FROM null_union_a UNION ALL SELECT site, pool FROM null_union_b
                  |) SELECT DISTINCT upper(site) AS site, pool FROM profiles""".stripMargin
    val view     = "null_union_profiles"
    val hash     = "0123456789abcdef0123456789abcdef"
    val props    = s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash')"
    val vectors  = "spark.databricks.delta.properties.defaults.enableDeletionVectors"
    val previous = spark.conf.getOption(vectors)
    spark.conf.set(vectors, "true")
    try sql(s"CREATE MATERIALIZED VIEW $view $props REFRESH POLICY INCREMENTAL STRICT AS $query")
    finally previous.fold(spark.conf.unset(vectors))(spark.conf.set(vectors, _))
    sql(s"CREATE MATERIALIZED VIEW null_union_child REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM $view")
    sql("INSERT INTO null_union_a VALUES (3, NULL, NULL), (4, 'b', 1)")
    sql("DELETE FROM null_union_a WHERE id = 3")
    val persistent = "spark.databricks.delta.merge.deletionVectors.persistent"
    val prior      = spark.conf.getOption(persistent)
    spark.conf.set(persistent, "true")
    val receipt =
      try sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      finally prior.fold(spark.conf.unset(persistent))(spark.conf.set(persistent, _))
    receipt.getAs[String]("outcome") shouldBe "incremental_executed"
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == receipt.getAs[String]("refresh_id"))
    steps.exists(_.stepName == "counted_distinct_projection") shouldBe true
    refreshMv("null_union_child")
    assertMvCorrect(view, query)
    assertMvCorrect("null_union_child", query)
    DeltaLog.forTable(spark, mvDataLocation(view)).update().allFiles.where("deletionVector IS NOT NULL").count() should
      be > 0L
  }
}

class CountedDistinctProjectionCdfSpec extends CountedDistinctProjectionScenarios with CdfMode {
  it("maintains counts through an explode over a rewritten Delta source") {
    sql("CREATE TABLE cve_input (id INT, lo DATE, hi DATE) USING DELTA")
    sql("""INSERT INTO cve_input VALUES
          |(1, DATE '2024-01-01', DATE '2024-01-03'), (1, DATE '2024-01-01', DATE '2024-01-02'),
          |(2, DATE '2024-01-01', DATE '2024-01-01'), (3, NULL, DATE '2024-01-01')""".stripMargin)
    sql("CREATE MATERIALIZED VIEW cve_staged REFRESH POLICY FULL AS SELECT * FROM cve_input")
    val query = """SELECT DISTINCT expanded.cve FROM cve_staged p
                  |LATERAL VIEW EXPLODE(SEQUENCE(p.lo, TO_DATE(p.hi), INTERVAL 1 DAY)) expanded AS cve""".stripMargin
    val view = "cves"
    val hash = "0123456789abcdef0123456789abcdef"
    sql(s"""CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash')
           |REFRESH POLICY INCREMENTAL STRICT AS $query""".stripMargin)
    sql(
      s"CREATE MATERIALIZED VIEW cve_counts REFRESH POLICY INCREMENTAL STRICT AS SELECT COUNT(*) n FROM $view"
    )

    for (
      mutation <- Seq(
        "UPDATE cve_input SET hi = DATE '2024-01-04' WHERE id = 1 AND hi = DATE '2024-01-03'",
        "DELETE FROM cve_input WHERE id = 2"
      )
    ) {
      sql(mutation)
      refreshMv("cve_staged")
      val version = mvDataVersion(view)
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      val steps   = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == receipt.getAs[String]("refresh_id"))
      steps.exists(_.stepName == "counted_distinct_projection") shouldBe true
      // The CDF projection writes through Delta's merge API. Check the actual
      // backing table commit as well as the direct refresh profile.
      steps.count(_.stepName == "cdf_distinct_count_merge") shouldBe 1
      mvDataVersion(view) shouldBe version + 1
      val history = io.delta.tables.DeltaTable.forPath(spark, mvDataLocation(view)).history(1)
      history.select("operation").head().getString(0) shouldBe "MERGE"
      assertMvCorrect(view, query)
      refreshMv("cve_counts")
      assertMvCorrect("cve_counts", s"SELECT COUNT(*) n FROM ($query) q")
    }
  }
}
