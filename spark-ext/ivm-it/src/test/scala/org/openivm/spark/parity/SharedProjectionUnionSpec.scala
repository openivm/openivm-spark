package org.openivm.spark.parity

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class SharedProjectionUnionSpec extends IvmParitySpecBase("shared-projection-union") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.ProfileRefreshKey -> "true")

  it("scans common signed rows once for overlapping union filters and keeps bag changes exact") {
    sql("CREATE TABLE shared_union_source (id INT, score INT, result STRING) USING DELTA")
    sql("INSERT INTO shared_union_source VALUES (1, 5, NULL), (2, 15, 'b'), (3, NULL, 'c'), (4, 25, 'd')")
    val query = """WITH bounds AS (SELECT score, result FROM shared_union_source WHERE id > 0)
                  |SELECT result, 'in_range' AS label FROM bounds WHERE score >= 5
                  |UNION ALL
                  |SELECT result, 'in_range' AS label FROM bounds WHERE score <= 15
                  |UNION ALL
                  |SELECT result, CAST(NULL AS STRING) AS label FROM bounds WHERE score IS NULL OR score < 15""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW shared_union_mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(
      "CREATE MATERIALIZED VIEW shared_union_child AS SELECT label, COUNT(*) AS n FROM shared_union_mv GROUP BY label"
    )
    assertMvCorrect("shared_union_mv", query)
    sql("UPDATE shared_union_source SET score = NULL WHERE id = 1")
    sql("INSERT INTO shared_union_source VALUES (5, 5, NULL), (6, 5, NULL), (7, NULL, NULL)")
    refreshMv("shared_union_mv")
    refreshMv("shared_union_child")
    assertMvCorrect("shared_union_mv", query)
    assertMvCorrect("shared_union_child", s"SELECT label, COUNT(*) AS n FROM ($query) q GROUP BY label")
    sql("SHOW OPENIVM REFRESH PROFILE").collect().count { row =>
      row.getString(1).contains("shared_union_mv") && row.getString(4) == "shared_projection_union"
    } shouldBe 1
    sql("DELETE FROM shared_union_source WHERE id = 5")
    refreshMv("shared_union_mv")
    assertMvCorrect("shared_union_mv", query)
  }
}
