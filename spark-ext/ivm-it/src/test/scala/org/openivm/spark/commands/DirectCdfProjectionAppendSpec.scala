package org.openivm.spark.commands

import org.openivm.spark.common.RefreshProfileCatalog
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class DirectCdfProjectionAppendSpec extends IvmParitySpecBase("direct-cdf-projection-append") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.profile.refresh"         -> "true",
    AppendOnlyProjection.EnabledKey         -> "true",
    AppendOnlyProjection.CdfUnionEnabledKey -> "true",
    LeftJoinAffectedKeys.EnabledKey         -> "true"
  )
  it("appends bounded inserts to a public backing projection without compiling or duplicating consumed rows") {
    val source = "projection_src"
    val parent = "projection_parent"
    val child  = "projection_child"
    val query  = s"SELECT id, lower(payload) AS value FROM $source WHERE included"
    sql(s"CREATE TABLE $source (id BIGINT, payload STRING, included BOOLEAN) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 'INITIAL', true)")
    sql(s"CREATE MATERIALIZED VIEW $parent REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(s"CREATE MATERIALIZED VIEW $child REFRESH POLICY INCREMENTAL STRICT AS SELECT id FROM $parent")
    for (id <- 2 to 3) {
      sql(s"INSERT INTO $source VALUES ($id, 'NEW', true), ($id, 'FILTERED', false)")
      refreshMv(parent)
      refreshMv(child)
      assertMvCorrect(parent, query)
      assertMvCorrect(child, s"SELECT id FROM ($query)")
    }
    val steps = sql("SHOW OPENIVM REFRESH PROFILE").collect().filter { row =>
      row.getAs[String]("view_name").endsWith(parent)
    }
    steps.count(_.getAs[String]("step_name") == "direct_cdf_projection_append") shouldBe 2
    steps.count(_.getAs[String]("step_name") == "generate_refresh_sql.compile") shouldBe 0

    sql(s"DELETE FROM $source WHERE id = 2")
    refreshMv(parent)
    refreshMv(child)
    assertMvCorrect(parent, query)
    assertMvCorrect(child, s"SELECT id FROM ($query)")
  }

  it("appends the preserved side with locked lookup snapshots and repairs lookup changes normally") {
    val facts        = "lookup_append_facts"
    val rawDimension = "lookup_append_raw_dim"
    val dimension    = "lookup_append_dim"
    val target       = "lookup_append_target"
    val query        = s"SELECT f.id, d.value FROM $facts f LEFT JOIN $dimension d ON f.k = d.k"
    sql(s"CREATE TABLE $facts (id BIGINT, k INT) USING DELTA")
    sql(s"CREATE TABLE $rawDimension (k INT, value STRING) USING DELTA")
    sql(s"INSERT INTO $facts VALUES (1, 1)")
    sql(s"INSERT INTO $rawDimension VALUES (1, 'a'), (1, 'b')")
    sql(s"CREATE MATERIALIZED VIEW $dimension REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM $rawDimension")
    sql(s"CREATE MATERIALIZED VIEW $target REFRESH POLICY INCREMENTAL STRICT AS $query")

    sql(s"INSERT INTO $facts VALUES (2, 1), (3, 2), (4, NULL)")
    refreshMv(target)
    assertMvCorrect(target, query)

    sql(s"INSERT INTO $rawDimension VALUES (2, 'new lookup')")
    refreshMv(dimension)
    sql(s"INSERT INTO $facts VALUES (5, 2)")
    refreshMv(target)
    assertMvCorrect(target, query)

    sql("SHOW OPENIVM REFRESH PROFILE").collect().count { row =>
      row.getAs[String]("view_name").endsWith(target) &&
      row.getAs[String]("step_name") == "direct_cdf_projection_append"
    } shouldBe 1
  }

  it("appends at the collected cut despite a synthetic write to the lookup backing table") {
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql("CREATE TABLE lookup_cut_facts (id INT, k INT) USING DELTA")
    sql("CREATE TABLE lookup_cut_source (k INT, label STRING) USING DELTA")
    sql("INSERT INTO lookup_cut_facts VALUES (1, 1)")
    sql("INSERT INTO lookup_cut_source VALUES (1, 'a')")
    sql(s"CREATE MATERIALIZED VIEW lookup_cut_dim $policy AS SELECT * FROM lookup_cut_source")
    val query = "SELECT f.id, d.label FROM lookup_cut_facts f JOIN lookup_cut_dim d ON f.k = d.k"
    val mv    = "lookup_cut_mv"
    sql(s"CREATE MATERIALIZED VIEW $mv $policy AS $query")
    val path          = mvDataLocation("lookup_cut_dim")
    val lookupVersion = mvDataVersion("lookup_cut_dim")
    sql("INSERT INTO lookup_cut_facts VALUES (2, 2)")
    CommandConcurrencyInjection.withAfterRefreshCollect {
      sql(s"INSERT INTO delta.`$path` VALUES (2, 'b')").collect()
    }(refreshMv(mv))
    mvDataVersion("lookup_cut_dim") should be > lookupVersion
    RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(mv)).map(_.stepName) should contain(
      "direct_cdf_projection_append"
    )
    assertMvCorrect(mv, "SELECT 1 AS id, 'a' AS label")
  }

  it("appends changed UNION ALL arms once and retains lookup and retraction repairs") {
    val first        = "union_append_first"
    val second       = "union_append_second"
    val third        = "union_append_third"
    val rawDimension = "union_append_raw_dim"
    val dimension    = "union_append_dim"
    val target       = "union_append_target"
    val consumer     = "union_append_consumer"
    val query =
      s"""WITH bag AS (
         |  SELECT id, k FROM default.$first UNION ALL SELECT id, k FROM $second
         |  UNION ALL SELECT id, k FROM default.$third UNION ALL SELECT id, k FROM default.$first
         |)
         |SELECT f.id, d.value FROM bag f LEFT JOIN $dimension d ON f.k = d.k""".stripMargin
    for (source <- Seq(first, second, third)) {
      sql(s"CREATE TABLE $source (id BIGINT, k INT) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1, 1)")
    }
    sql(s"CREATE TABLE $rawDimension (k INT, value STRING) USING DELTA")
    sql(s"INSERT INTO $rawDimension VALUES (1, 'a'), (1, 'b')")
    sql(s"CREATE MATERIALIZED VIEW $dimension REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM $rawDimension")
    sql(s"CREATE MATERIALIZED VIEW $target REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(s"CREATE MATERIALIZED VIEW $consumer REFRESH POLICY INCREMENTAL STRICT AS SELECT id FROM $target")

    def refreshBoth(): Unit = {
      refreshMv(target)
      refreshMv(consumer)
      assertMvCorrect(target, query)
      assertMvCorrect(consumer, s"SELECT id FROM ($query)")
    }

    sql(s"INSERT INTO $first VALUES (2, 1), (2, 1), (3, NULL)")
    sql(s"INSERT INTO $third VALUES (2, 1), (4, 2)")
    refreshBoth()
    sql(s"INSERT INTO $second VALUES (5, 1)")
    refreshBoth()

    sql(s"INSERT INTO $rawDimension VALUES (2, 'new lookup')")
    refreshMv(dimension)
    sql(s"INSERT INTO $first VALUES (6, 2)")
    refreshBoth()

    sql(s"DELETE FROM $third WHERE id = 4")
    refreshBoth()

    val steps   = sql("SHOW OPENIVM REFRESH PROFILE").collect().filter(_.getAs[String]("view_name").endsWith(target))
    val appends = steps.filter(_.getAs[String]("step_name") == "direct_cdf_union_append")
    val rebound = steps
      .filter(_.getAs[String]("step_name") == "cdf_union_reuse_analysis")
      .map(_.getAs[String]("refresh_id"))
      .toSet
    appends should have size 2
    appends.forall(row => rebound(row.getAs[String]("refresh_id"))) shouldBe true
    val checked = steps.filter(_.getAs[String]("step_name") == "direct_cdf_union_checked_appends")
    checked should have size 1
    checked.head.getAs[String]("detail") should include("source_count=2;reused_logs=2")
    val checkedId    = checked.head.getAs[String]("refresh_id")
    val checkedSteps = steps.filter(_.getAs[String]("refresh_id") == checkedId).map(_.getAs[String]("step_name"))
    checkedSteps should not contain "cdf_commit_classify"
  }

}
