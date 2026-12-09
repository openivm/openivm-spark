package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

abstract class DeepCteWindowScenarios extends IvmParitySpecBase("deep-cte-window") {
  self: IvmParityMode =>

  it("maintains shortest ancestor paths through twelve levels of nested CTEs") {
    sql("CREATE TABLE dcw_edges (src BIGINT, dst BIGINT) USING DELTA")
    val chain = (1 to 12).map(src => s"($src, ${src + 1})").mkString(", ")
    sql(s"INSERT INTO dcw_edges VALUES $chain, (1, 13), (20, 21)")
    val levels = (2 to 12)
      .map { depth =>
        s"""depth_$depth AS (
         |  SELECT DISTINCT prior.dataset, edge.src AS ancestor, $depth AS depth
         |  FROM depth_${depth - 1} AS prior INNER JOIN edges AS edge ON prior.ancestor = edge.dst
         |  WHERE edge.src <> prior.dataset
         |)""".stripMargin
      }
      .mkString(",\n")
    val paths = (1 to 12).map(depth => s"SELECT dataset, ancestor, depth FROM depth_$depth").mkString(" UNION ALL ")
    val query = s"""WITH edges AS (SELECT DISTINCT src, dst FROM dcw_edges),
      |depth_1 AS (SELECT dst AS dataset, src AS ancestor, 1 AS depth FROM edges),
      |$levels,
      |paths AS ($paths),
      |ranked AS (
      |  SELECT dataset, ancestor, depth,
      |         ROW_NUMBER() OVER (PARTITION BY dataset, ancestor ORDER BY depth) AS path_rank
      |  FROM paths WHERE dataset <> ancestor
      |)
      |SELECT dataset, ancestor, depth FROM ranked WHERE path_rank = 1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW dcw_mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    def shortestDepth: Int = sql("SELECT depth FROM dcw_mv WHERE dataset = 13 AND ancestor = 1").head().getInt(0)
    assertMvCorrect("dcw_mv", query)
    shortestDepth shouldBe 1

    sql("INSERT INTO dcw_edges VALUES (22, 23), (1, 2)")
    sql("UPDATE dcw_edges SET src = 19 WHERE dst = 21")
    sql("DELETE FROM dcw_edges WHERE src = 1 AND dst = 13")
    refreshMv("dcw_mv")
    assertMvCorrect("dcw_mv", query)
    shortestDepth shouldBe 12
  }
}

class DeepCteWindowCdfSpec       extends DeepCteWindowScenarios with CdfMode
class DeepCteWindowInterceptSpec extends DeepCteWindowScenarios with InterceptMode
