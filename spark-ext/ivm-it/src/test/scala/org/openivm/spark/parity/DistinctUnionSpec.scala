package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, RefreshSqlLogCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

/** Intercept-mode entry point for [[DistinctUnionScenarios]]. */
class DistinctUnionSpec extends DistinctUnionScenarios with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.refresh.runtimeEmptyDeltaSkip.enabled" -> "true",
    "spark.openivm.refresh.unionProjectedNetZero.enabled" -> "true",
    "spark.openivm.stateSync.async.enabled"               -> "false"
  )

  it("consumes signed changes that cancel below DISTINCT and propagates later changes") {
    sql("CREATE TABLE issue_left (code STRING, revision INT) USING DELTA")
    sql("CREATE TABLE issue_right (code STRING, revision INT) USING DELTA")
    sql("INSERT INTO issue_left VALUES ('abc', 1), ('abc', 2), (NULL, 1)")
    sql("INSERT INTO issue_right VALUES ('def', 1)")
    val query = """WITH issues AS (SELECT UPPER(code) AS code FROM issue_left UNION
                  |SELECT UPPER(code) AS code FROM issue_right) SELECT code FROM issues""".stripMargin
    val hash  = "0123456789abcdef0123456789abcdef"
    val props = s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash')"
    sql(s"CREATE MATERIALIZED VIEW codes $props REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql("CREATE MATERIALIZED VIEW code_copies REFRESH POLICY INCREMENTAL STRICT AS SELECT code FROM codes")

    sql("UPDATE issue_left SET revision = 3 WHERE revision = 1")
    sql("DELETE FROM issue_left WHERE revision = 2")
    sql("INSERT INTO issue_right VALUES ('ABC', 2)")
    def outcome = sql(s"REFRESH MATERIALIZED VIEW codes EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String]("outcome")
    outcome shouldBe "runtime_empty_delta_skip"
    outcome shouldBe "no_pending_deltas"
    assertMvCorrect("codes", query)

    sql("UPDATE issue_right SET code = 'ghi' WHERE code = 'def'")
    outcome shouldBe "incremental_executed"
    refreshMv("code_copies")
    assertMvCorrect("codes", query)
    assertMvCorrect("code_copies", query)
  }
}

class TerminalUnionRepairSpec extends IvmParitySpecBase("terminal-union-repair") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.QueryLogEnabledKey                     -> "true",
    "spark.openivm.refresh.terminalUnionApply.enabled" -> "true"
  )

  it("replaces affected UNION key groups in one commit without collapsing their output bag") {
    sql("CREATE TABLE union_left (id STRING, value DOUBLE) USING DELTA")
    sql("CREATE TABLE union_right (id STRING, value DOUBLE) USING DELTA")
    sql("INSERT INTO union_left VALUES (' A ', 2D), ('gone', 1D), (NULL, 4D), ('keep', 5D)")
    sql("INSERT INTO union_right VALUES ('a', 2D), (NULL, 4D), ('keep', 5D)")
    val query = """WITH combined AS (
                  |  SELECT id, value FROM union_left UNION SELECT id, value FROM union_right
                  |)
                  |SELECT lower(trim(id)) AS repair_id, CAST(value AS DECIMAL(18, 2)) AS amount
                  |FROM combined""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW repaired REFRESH POLICY INCREMENTAL STRICT AS $query")
    val before = mvDataVersion("repaired")

    sql("DELETE FROM union_left WHERE id = 'gone' OR id IS NULL")
    sql("UPDATE union_right SET value = 7D WHERE id IS NULL")
    sql("INSERT INTO union_left VALUES ('a ', 2D), (NULL, 9D), ('new', 3D)")
    RefreshSqlLogCatalog.removeAll(spark)
    refreshMv("repaired")
    assertMvCorrect("repaired", query)

    val writes = sql("SHOW OPENIVM QUERY LOG")
      .collect()
      .filter(row =>
        row.getAs[String]("category") == "rewritten_stmt" && row.getAs[String]("view_name").endsWith("repaired")
      )
      .map(_.getAs[String]("sql_text"))
    withClue(writes.mkString("\n")) {
      writes.count(_.startsWith("MERGE INTO")) shouldBe 1
      writes.exists(_.contains("__openivm_replace_delete")) shouldBe true
    }
    mvDataVersion("repaired") shouldBe before + 1L
    sql("SELECT * FROM repaired WHERE repair_id = 'a'").count() shouldBe 3L
  }

  it("replaces only matching composite UNION keys in one commit") {
    sql("CREATE TABLE union_pair_left (tenant BIGINT, code STRING) USING DELTA")
    sql("CREATE TABLE union_pair_right (tenant BIGINT, code STRING) USING DELTA")
    sql("INSERT INTO union_pair_left VALUES (42, 'remove'), (42, 'keep'), (NULL, ' X '), (NULL, 'untouched')")
    sql("INSERT INTO union_pair_right VALUES (42, 'keep'), (43, 'remove'), (NULL, 'x')")
    val query = """WITH combined AS (
                  |  SELECT tenant, code FROM union_pair_left UNION SELECT tenant, code FROM union_pair_right
                  |)
                  |SELECT tenant, lower(trim(code)) AS code FROM combined""".stripMargin
    val view = "repaired_pairs"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    val before = mvDataVersion(view)

    sql("DELETE FROM union_pair_left WHERE code IN ('remove', ' X ')")
    sql("INSERT INTO union_pair_right VALUES (42, 'new'), (NULL, 'Y')")
    RefreshSqlLogCatalog.removeAll(spark)
    refreshMv(view)
    assertMvCorrect(view, query)

    val writes = sql("SHOW OPENIVM QUERY LOG")
      .collect()
      .filter(row => row.getAs[String]("category") == "rewritten_stmt" && row.getAs[String]("view_name").endsWith(view))
      .map(_.getAs[String]("sql_text"))
    withClue(writes.mkString("\n")) {
      writes.count(_.startsWith("MERGE INTO")) shouldBe 1
      writes.exists(_.contains("__openivm_replace_key_1")) shouldBe true
    }
    mvDataVersion(view) shouldBe before + 1L
  }
}
