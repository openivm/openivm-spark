package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.FullRefreshInputWitness
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class TwoLevelCountSqlFunctionAuditSpec extends IvmParitySpecBase("two-level-count-sql-function-audit") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.refresh.fullInputWitness.enabled" -> "true",
    "spark.openivm.profile.refresh"                  -> "true"
  )

  it("recomputes publication counts when a producer SQL function is redefined") {
    assume(spark.version.startsWith("4."), "SQL function definitions require Spark 4")
    sql("CREATE TEMPORARY FUNCTION transform_key(x INT) RETURNS INT RETURN x")
    sql("CREATE TABLE observations_a (metric STRING, k INT, publication STRING) USING DELTA")
    sql("CREATE TABLE observations_b (metric STRING, k INT, publication STRING) USING DELTA")
    sql("INSERT INTO observations_a VALUES ('m1', 1, 'this'), ('m1', 2, 'this')")
    val producer =
      """SELECT metric, transform_key(k) AS k, publication, CURRENT_TIMESTAMP() AS observed FROM observations_a
                     |UNION ALL SELECT metric, k, publication, CAST(NULL AS TIMESTAMP) FROM observations_b""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW counted_observations REFRESH POLICY AUTO AS $producer")
    val log = DeltaLog.forTable(spark, new Path(mvDataLocation("counted_observations")))
    // The pinned physical CREATE is witnessed, but replay cannot bind a mutable function.
    FullRefreshInputWitness.at(log, mvDataVersion("counted_observations")).nonEmpty shouldBe true
    val consumer = """WITH grains AS (
                     | SELECT metric, k, COUNT(*) AS n, SUM(CASE WHEN publication = 'this' THEN 0 ELSE 1 END) AS foreign_rows
                     | FROM counted_observations GROUP BY metric, k
                     |) SELECT metric, SUM(n) AS rows, COUNT(*) AS grains, SUM(foreign_rows) AS foreign_rows,
                     | SUM(CASE WHEN metric IS NULL OR k IS NULL THEN n ELSE 0 END) AS null_rows FROM grains GROUP BY metric""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW validation_counts REFRESH POLICY FULL AS $consumer")
    assertMvCorrect("validation_counts", consumer)
    sql("CREATE OR REPLACE TEMPORARY FUNCTION transform_key(x INT) RETURNS INT RETURN CAST(0 AS INT)")
    sql("INSERT INTO observations_a VALUES ('m1', 3, 'this')")
    refreshMv("counted_observations")
    refreshMv("validation_counts")
    FullRefreshInputWitness.at(log, mvDataVersion("counted_observations")) shouldBe None
    assertMvCorrect("validation_counts", consumer)
    sql("SELECT grains FROM validation_counts").head().getLong(0) shouldBe 1L
    val paths = sql("SHOW OPENIVM REFRESH PROFILE")
      .where("step_name = 'two_level_count'")
      .select("detail")
      .collect()
      .map(_.getString(0))
      .toSeq
    paths should contain("rejected_producer_plan")
    paths should not contain "bootstrap"
    paths should not contain "signed_changes"
  }
}
