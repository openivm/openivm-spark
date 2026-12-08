package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

abstract class DeepCteWindowScenarios extends IvmParitySpecBase("deep-cte-window") {
  self: IvmParityMode =>

  it("maintains shortest ancestor paths through twelve levels of nested CTEs") {
    sql("CREATE TABLE dcw_edges (src BIGINT, dst BIGINT) USING DELTA")
    sql("INSERT INTO dcw_edges VALUES (1, 2), (2, 3), (3, 4)")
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
    assertMvCorrect("dcw_mv", query)

    sql("INSERT INTO dcw_edges VALUES (4, 5), (10, 11), (1, 2)")
    sql("UPDATE dcw_edges SET src = 5 WHERE dst = 4")
    sql("DELETE FROM dcw_edges WHERE dst = 3")
    refreshMv("dcw_mv")
    assertMvCorrect("dcw_mv", query)
  }
}

class DeepCteWindowCdfSpec       extends DeepCteWindowScenarios with CdfMode
class DeepCteWindowInterceptSpec extends DeepCteWindowScenarios with InterceptMode
