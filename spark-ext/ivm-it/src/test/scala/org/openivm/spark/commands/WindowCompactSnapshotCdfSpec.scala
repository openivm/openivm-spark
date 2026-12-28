package org.openivm.spark.commands

import org.openivm.spark.common.{DeltaTableVersion, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class WindowCompactSnapshotCdfSpec extends IvmParitySpecBase("window-compact-snapshot") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map("spark.openivm.profile.refresh" -> "true", WindowCompactSnapshot.Config -> "true")

  it("binds only collected window aliases and refuses a shadowing CTE or unrelated temp view") {
    val source = "default.compact_alias_rows"
    val alias  = "openivm_source_snapshot_compact_alias_rows"
    val other  = "openivm_source_snapshot_compact_other"
    sql(s"CREATE TABLE $source USING DELTA AS SELECT 1 AS id")
    val captured = spark.sql(s"SELECT * FROM $source VERSION AS OF 0")
    sql(s"INSERT INTO $source VALUES (2),(2)")
    spark.table(source).createOrReplaceTempView(alias)
    spark.table(source).createOrReplaceTempView(other)
    val inputs              = Map(source -> captured)
    val aliases             = Map(source -> s"`$alias`")
    def bind(query: String) = AppendOnlyProjection.analyzeWithResolvedSources(spark, query, inputs, aliases)
    try {
      val query = s"WITH input AS (SELECT * FROM `$alias`) SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM input"
      val plan  = bind(query).get
      org.apache.spark.sql.openivm.StreamingDatasetAccess
        .ofRows(spark, plan)
        .createOrReplaceTempView("compact_alias_cut")
      assertMvCorrect(
        "compact_alias_cut",
        s"SELECT id, ROW_NUMBER() OVER (ORDER BY id) AS rn FROM $source VERSION AS OF 0"
      )
      bind(s"WITH `$alias` AS (SELECT 9 AS id) SELECT * FROM `$alias`") shouldBe None
      bind(s"SELECT * FROM `$alias` CROSS JOIN `$other`") shouldBe None
      AppendOnlyProjection.analyzeWithResolvedSources(spark, query, inputs) shouldBe None
    } finally {
      spark.catalog.dropTempView("compact_alias_cut")
      spark.catalog.dropTempView(other)
      spark.catalog.dropTempView(alias)
    }
  }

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
