package org.openivm.spark.commands

import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class TwoLevelCountAliasAuditSpec extends IvmParitySpecBase("two-level-count-alias-audit") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.refresh.fullInputWitness.enabled" -> "true",
    "spark.openivm.profile.refresh"                  -> "true"
  )

  it("replays the exact source attribute used by an aliased consumer key") {
    sql("CREATE TABLE observations_a (metric STRING, k INT, other_k INT, publication STRING) USING DELTA")
    sql("CREATE TABLE observations_b (metric STRING, k INT, other_k INT, publication STRING) USING DELTA")
    sql("INSERT INTO observations_a VALUES ('m1', 1, 20, 'this')")
    sql("""CREATE MATERIALIZED VIEW counted_observations REFRESH POLICY AUTO AS
          |SELECT metric, k, other_k, publication, CURRENT_TIMESTAMP() AS observed FROM observations_a
          |UNION ALL SELECT metric, k, other_k, publication, CAST(NULL AS TIMESTAMP) FROM observations_b""".stripMargin)
    val query = """WITH grains AS (
                  |  SELECT metric, k, COUNT(*) AS n,
                  |    SUM(CASE WHEN publication = 'this' THEN 0 ELSE 1 END) AS foreign_rows
                  |  FROM (SELECT metric, other_k AS k, publication FROM counted_observations) projected
                  |  GROUP BY metric, k
                  |)
                  |SELECT metric, SUM(n) AS rows, COUNT(*) AS grains, SUM(foreign_rows) AS foreign_rows,
                  |  SUM(CASE WHEN metric IS NULL OR k IS NULL THEN n ELSE 0 END) AS null_rows
                  |FROM grains GROUP BY metric""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW validation_counts REFRESH POLICY FULL AS $query")
    assertMvCorrect("validation_counts", query)
    sql("INSERT INTO observations_a VALUES ('m1', 1, 20, 'this')")
    refreshMv("counted_observations")
    refreshMv("validation_counts")
    val actual   = sql("SELECT * FROM validation_counts").collect().toSeq
    val expected = sql(query).collect().toSeq
    val paths = sql("SHOW OPENIVM REFRESH PROFILE")
      .where("step_name = 'two_level_count'")
      .select("detail")
      .collect()
      .map(_.getString(0))
      .toSeq
    paths should contain("signed_changes")
    actual shouldBe expected
  }
}
