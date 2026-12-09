package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

abstract class DistinctConstantUnionScenarios extends IvmParitySpecBase("distinct-constant-union") {
  self: IvmParityMode =>

  it("maintains distinct values enriched from VALUES alongside a static unknown row") {
    sql("CREATE TABLE dcu_observations (project STRING) USING DELTA")
    sql("INSERT INTO dcu_observations VALUES ('dbt-known'), ('dbt-known'), ('dbt-old'), ('dbt-remove'), (NULL)")
    val query = """WITH observed AS (
      |    SELECT DISTINCT project FROM dcu_observations WHERE project IS NOT NULL
      |), enrichment (project, domain) AS (
      |    VALUES ('dbt-known', 'known')
      |), joined AS (
      |    SELECT observed.project, COALESCE(enrichment.domain, REGEXP_REPLACE(observed.project, '^dbt-', '')) AS domain
      |    FROM observed LEFT JOIN enrichment ON observed.project = enrichment.project
      |)
      |SELECT SHA2(project, 256) AS project_key, project, domain FROM joined
      |UNION ALL
      |SELECT '-1', 'Unknown', 'unknown'""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW dcu_mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect("dcu_mv", query)

    sql("INSERT INTO dcu_observations VALUES ('dbt-known'), ('dbt-new')")
    sql("UPDATE dcu_observations SET project = 'dbt-known' WHERE project = 'dbt-old'")
    sql("DELETE FROM dcu_observations WHERE project = 'dbt-remove'")
    refreshMv("dcu_mv")
    assertMvCorrect("dcu_mv", query)
  }
}

class DistinctConstantUnionCdfSpec       extends DistinctConstantUnionScenarios with CdfMode
class DistinctConstantUnionInterceptSpec extends DistinctConstantUnionScenarios with InterceptMode
