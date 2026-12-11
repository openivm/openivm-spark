package org.openivm.spark.commands

import org.openivm.spark.common.{DeltaTableVersion, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class WindowCompactSnapshotCdfSpec extends IvmParitySpecBase("window-compact-snapshot") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map("spark.openivm.profile.refresh" -> "true", WindowCompactSnapshot.Config -> "true")

  it("reuses shared CTEs over the exact CDF snapshot and preserves downstream output") {
    val source = "compact_edges"
    val view   = "compact_ancestors"
    val child  = "compact_ancestor_counts"
    sql(s"CREATE TABLE $source (src STRING, dst STRING) USING DELTA")
    sql(s"INSERT INTO $source VALUES ('a','b'), ('b','c'), ('b','c'), ('a','c'), ('x','x'), (NULL,'x'), ('x',NULL)")
    val levels = (2 to 4).map { depth =>
      s"""depth_$depth AS (
         |  SELECT DISTINCT p.dataset, e.src AS ancestor, $depth AS depth
         |  FROM depth_${depth - 1} p JOIN edges e ON p.ancestor = e.dst
         |  WHERE e.src <> p.dataset
         |)""".stripMargin
    }
    val paths = (1 to 4).map(d => s"SELECT dataset, ancestor, depth FROM depth_$d").mkString(" UNION ALL ")
    val query = s"""WITH edges AS (SELECT DISTINCT src, dst FROM $source),
       |depth_1 AS (SELECT dst AS dataset, src AS ancestor, 1 AS depth FROM edges),
       |${levels.mkString(",\n")},
       |paths AS ($paths), ranked AS (
       |  SELECT *, ROW_NUMBER() OVER (PARTITION BY dataset, ancestor ORDER BY depth) AS rn
       |  FROM paths WHERE dataset <> ancestor
       |)
       |SELECT dataset, ancestor, depth FROM ranked WHERE rn = 1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY AUTO AS $query")
    val name = spark.sessionState.sqlParser.parseTableIdentifier(view)
    MvCatalog.lookup(spark, name).get.refreshType shouldBe RefreshTypeCode.WindowPartition
    val childQuery = s"SELECT ancestor, COUNT(*) AS n FROM $view GROUP BY ancestor"
    sql(s"CREATE MATERIALIZED VIEW $child REFRESH POLICY AUTO AS $childQuery")

    sql(s"INSERT INTO $source VALUES ('c','d'), ('d','b')")
    sql(s"DELETE FROM $source WHERE src = 'a' AND dst = 'c'")
    refreshMv(view)
    val steps = sql("SHOW OPENIVM REFRESH PROFILE").collect().filter(_.getAs[String]("view_name").endsWith(view))
    steps.map(_.getAs[String]("step_name")).toList should contain("window_compact_snapshot")
    assertMvCorrect(view, query)
    refreshMv(child)
    assertMvCorrect(child, childQuery.replace(s"FROM $view", s"FROM ($query) actual"))

    val qualified    = MvCatalog.lookup(spark, name).get.sourceTables.head
    val sourceSchema = spark.table(qualified).schema
    val endVersion   = DeltaTableVersion.deltaLogOption(spark, qualified).get.update().version
    val expected     = spark.sql(query).schema
    WindowCompactSnapshot.rows(spark, query, qualified, sourceSchema, endVersion - 1, expected) shouldBe None
    val payload = query.replace(
      "SELECT dataset, ancestor, depth FROM ranked",
      "SELECT dataset, ancestor, depth, 1 AS extra FROM ranked"
    )
    WindowCompactSnapshot.rows(
      spark,
      payload,
      qualified,
      sourceSchema,
      endVersion,
      spark.sql(payload).schema
    ) shouldBe None
  }
}
