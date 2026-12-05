package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, RefreshSqlLogCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

/** Intercept-mode entry point for [[DistinctUnionScenarios]]. */
class DistinctUnionSpec extends DistinctUnionScenarios with InterceptMode

class TerminalUnionRepairSpec extends IvmParitySpecBase("terminal-union-repair") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.QueryLogEnabledKey                      -> "true",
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

    val writes = sql("SHOW OPENIVM QUERY LOG").collect().filter(row =>
      row.getAs[String]("category") == "rewritten_stmt" && row.getAs[String]("view_name").endsWith("repaired")
    ).map(_.getAs[String]("sql_text"))
    withClue(writes.mkString("\n")) {
      writes.count(_.startsWith("MERGE INTO")) shouldBe 1
      writes.exists(_.contains("__openivm_replace_delete")) shouldBe true
    }
    mvDataVersion("repaired") shouldBe before + 1L
    sql("SELECT * FROM repaired WHERE repair_id = 'a'").count() shouldBe 3L
  }
}
