package org.openivm.spark.parity

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** `compiled` keeps the refresh on its compiled program, whose fused scratch shares
  * one scan of the signed rows; the default refresh must keep the same bag changes.
  */
abstract class SharedProjectionUnionScenarios(slug: String, tag: String, compiled: Boolean)
    extends IvmParitySpecBase(slug)
    with CdfMode {
  override protected def compiledProgramOnly: Boolean = compiled

  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.ProfileRefreshKey -> "true")

  it("scans common signed rows once for overlapping union filters and keeps bag changes exact") {
    val source = s"${tag}_source"
    val mv     = s"${tag}_mv"
    val child  = s"${tag}_child"
    sql(s"CREATE TABLE $source (id INT, score INT, result STRING) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 5, NULL), (2, 15, 'b'), (3, NULL, 'c'), (4, 25, 'd')")
    val query = s"""WITH bounds AS (SELECT score, result FROM $source WHERE id > 0)
                   |SELECT result, 'in_range' AS label FROM bounds WHERE score >= 5
                   |UNION ALL
                   |SELECT result, 'in_range' AS label FROM bounds WHERE score <= 15
                   |UNION ALL
                   |SELECT result, CAST(NULL AS STRING) AS label FROM bounds WHERE score IS NULL OR score < 15""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(s"CREATE MATERIALIZED VIEW $child AS SELECT label, COUNT(*) AS n FROM $mv GROUP BY label")
    assertMvCorrect(mv, query)
    sql(s"UPDATE $source SET score = NULL WHERE id = 1")
    sql(s"INSERT INTO $source VALUES (5, 5, NULL), (6, 5, NULL), (7, NULL, NULL)")
    refreshMv(mv)
    refreshMv(child)
    assertMvCorrect(mv, query)
    assertMvCorrect(child, s"SELECT label, COUNT(*) AS n FROM ($query) q GROUP BY label")
    if (compiled)
      sql("SHOW OPENIVM REFRESH PROFILE").collect().count { row =>
        row.getString(1).contains(mv) && row.getString(4) == "shared_projection_union"
      } shouldBe 1
    sql(s"DELETE FROM $source WHERE id = 5")
    refreshMv(mv)
    refreshMv(child)
    assertMvCorrect(mv, query)
    assertMvCorrect(child, s"SELECT label, COUNT(*) AS n FROM ($query) q GROUP BY label")
  }
}

class SharedProjectionUnionSpec
    extends SharedProjectionUnionScenarios("shared-projection-union", "shared_union", compiled = true)

class SharedProjectionUnionDefaultSpec
    extends SharedProjectionUnionScenarios("shared-projection-union-default", "shared_uniond", compiled = false)
