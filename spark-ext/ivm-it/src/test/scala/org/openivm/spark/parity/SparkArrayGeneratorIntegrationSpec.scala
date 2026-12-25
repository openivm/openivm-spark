package org.openivm.spark.parity

import org.openivm.spark.common.{ChangeFeedMode, FeatureGate, MvCatalog, RefreshProfileCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

abstract class SparkArrayGeneratorScenarios extends IvmParitySpecBase("array-generator") {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.ProfileRefreshKey -> "true")

  it("preserves array multiplicity and Spark date transforms under STRICT refresh") {
    val source = s"${getClass.getSimpleName.toLowerCase(java.util.Locale.ROOT)}_source"
    sql(s"CREATE TABLE $source (id INT, items ARRAY<INT>, file_at TIMESTAMP) USING DELTA")
    sql(s"""INSERT INTO $source VALUES
      |(1, array(3, 3, CAST(NULL AS INT)), TIMESTAMP '2025-01-01 23:45:00'),
      |(2, array(), TIMESTAMP '2025-01-01 01:00:00'),
      |(3, NULL, NULL)""".stripMargin)
    val queries = Seq(
      s"SELECT f.id, EXPLODE(f.items) AS item FROM $source f",
      s"SELECT f.id, EXPLODE_OUTER(f.items) AS item FROM $source f",
      s"""SELECT f.id, EXPLODE(TRANSFORM(
        |  SEQUENCE(TO_DATE(f.file_at), TO_DATE(f.file_at + INTERVAL 30 MINUTES)),
        |  day -> CAST(DATE_FORMAT(day, 'yyyyMMdd') AS INT))) AS item FROM $source f""".stripMargin
    )
    val views = queries.zipWithIndex.map { case (query, index) =>
      val mv = s"${source}_mv_$index"
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
      val id = spark.sessionState.sqlParser.parseTableIdentifier(mv)
      MvCatalog.lookup(spark, id).get.refreshType shouldBe RefreshTypeCode.SimpleProjection
      assertMvCorrect(mv, query)
      mv -> query
    }
    def refreshAndCheck(): Unit = views.foreach { case (mv, query) =>
      RefreshProfileCatalog.removeAll(spark)
      refreshMv(mv)
      RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
      assertMvCorrect(mv, query)
    }
    sql(s"INSERT INTO $source VALUES (4, array(3, 3), TIMESTAMP '2025-01-03 23:45:00')")
    refreshAndCheck()
    sql(s"UPDATE $source SET items = array(3, 4, 4), file_at = TIMESTAMP '2025-01-02 01:00:00' WHERE id = 1")
    sql(s"DELETE FROM $source WHERE id = 4")
    refreshAndCheck()
  }

  it("maintains distinct fields from a JSON struct array and preserves outer null rows") {
    val source = s"${getClass.getSimpleName.toLowerCase(java.util.Locale.ROOT)}_json"
    sql(s"CREATE TABLE $source (id INT, payload STRING, items ARRAY<INT>) USING DELTA")
    sql(s"""INSERT INTO $source VALUES (1, '[{"ID":"c1","URL":"u1"},{"ID":"c1","URL":"u1"}]', array(1,1)),
      |(2, '[]', array()), (3, NULL, NULL)""".stripMargin)
    val queries = Seq(
      s"""SELECT DISTINCT p.id, cve.id AS cve_id, cve.url AS cve_url FROM $source AS p
        |LATERAL VIEW EXPLODE(FROM_JSON(p.payload, 'array<struct<ID:string,URL:string>>')) exploded_cves AS cve
        |WHERE p.payload IS NOT NULL AND cve.id IS NOT NULL""".stripMargin,
      s"SELECT p.id, gen.item FROM $source p LATERAL VIEW OUTER EXPLODE(p.items) gen AS item",
      s"SELECT p.id, gen.pos, gen.item FROM $source p LATERAL VIEW OUTER POSEXPLODE(p.items) gen AS pos, item",
      s"""SELECT p.id, cve.id AS cve_id, cve.url AS cve_url FROM $source AS p
        |LATERAL VIEW INLINE(FROM_JSON(p.payload, 'array<struct<ID:string,URL:string>>')) cve AS id, url""".stripMargin
    )
    val views = queries.zipWithIndex.map { case (query, index) =>
      val mv = s"${source}_mv_$index"
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
      assertMvCorrect(mv, query)
      mv -> query
    }
    sql(s"""UPDATE $source SET payload = '[{"ID":"c2","URL":"u2"}]', items = array(2,2) WHERE id = 1""")
    sql(s"DELETE FROM $source WHERE id = 2")
    sql(s"INSERT INTO $source VALUES (4, '[]', array())")
    views.foreach { case (mv, query) =>
      RefreshProfileCatalog.removeAll(spark)
      refreshMv(mv)
      RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
      assertMvCorrect(mv, query)
    }
  }

  it("keeps a lateral source qualifier distinct from a same-named input struct") {
    val source = s"${getClass.getSimpleName.toLowerCase(java.util.Locale.ROOT)}_qualifier"
    val mv     = s"${source}_mv"
    sql(s"CREATE TABLE $source (id INT, p STRUCT<id:INT>, items ARRAY<INT>) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, named_struct('id', 9), array(3, 3))")
    val query = s"""SELECT p.id AS source_id, p.p.id AS nested_id, g.item FROM $source p
      |LATERAL VIEW EXPLODE(p.items) g AS item""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect(mv, query)
    sql(s"UPDATE $source SET id = 2, p = named_struct('id', 8), items = array(4) WHERE id = 1")
    refreshMv(mv)
    assertMvCorrect(mv, query)
  }

  it("maintains a lateral array whose element type is untyped null") {
    val source = s"${getClass.getSimpleName.toLowerCase(java.util.Locale.ROOT)}_null_element"
    val mv     = s"${source}_mv"
    sql(s"CREATE TABLE $source (id INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1)")
    val query = s"SELECT t.id, COALESCE(x, 1) AS v FROM $source t LATERAL VIEW EXPLODE(ARRAY(NULL)) g AS x"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect(mv, query)
    sql(s"INSERT INTO $source VALUES (2)")
    sql(s"DELETE FROM $source WHERE id = 1")
    refreshMv(mv)
    assertMvCorrect(mv, query)
  }

  it("maintains INLINE fields with a backslash in the physical field name") {
    val source = s"${getClass.getSimpleName.toLowerCase(java.util.Locale.ROOT)}_backslash"
    val mv     = s"${source}_mv"
    sql(raw"""CREATE TABLE $source (id INT, items ARRAY<STRUCT<`path\key`:INT>>) USING DELTA""")
    sql(raw"""INSERT INTO $source VALUES (1, array(struct(2 AS `path\key`)))""")
    val query = s"SELECT t.id, g.value FROM $source t LATERAL VIEW INLINE(t.items) g AS value"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect(mv, query)
    sql(raw"""UPDATE $source SET items = array(struct(3 AS `path\key`), struct(3 AS `path\key`)) WHERE id = 1""")
    refreshMv(mv)
    assertMvCorrect(mv, query)
  }

  it("maintains padded STACK rows over a join") {
    val source = s"${getClass.getSimpleName.toLowerCase(java.util.Locale.ROOT)}_stack"
    val lookup = s"${source}_lookup"
    val mv     = s"${source}_mv"
    sql(s"CREATE TABLE $source (id INT, first INT, second INT) USING DELTA")
    sql(s"CREATE TABLE $lookup (key INT, name STRING) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, 2, 2), (2, 3, 4)")
    sql(s"INSERT INTO $lookup VALUES (1, 'match')")
    val query = s"""SELECT s.id, c.name, t.code, t.amount FROM $source s INNER JOIN $lookup c
      |ON s.id = c.key AND LOWER(c.name) <> 'skip'
      |LATERAL VIEW STACK(4, 'a', s.first, 'b', s.second, 'negative', -1, 'c') t AS code, amount""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect(mv, query)
    sql(s"UPDATE $source SET first = 3 WHERE id = 1")
    sql(s"INSERT INTO $lookup VALUES (2, 'new')")
    RefreshProfileCatalog.removeAll(spark)
    refreshMv(mv)
    RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
    assertMvCorrect(mv, query)
  }

  it("maintains a named window above a static report calendar and VALUES aliases") {
    val source = s"${getClass.getSimpleName.toLowerCase(java.util.Locale.ROOT)}_observations"
    val mv     = s"${source}_mv"
    sql(s"CREATE TABLE $source (kind INT, day DATE, observed INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1, DATE '2025-01-01', 1)")
    val query = s"""WITH kinds (kind, label) AS (VALUES (1, 'one'), (2, 'two')),
      |dates AS (
      |  SELECT EXPLODE(SEQUENCE(
      |    LEAST(TRUNC(DATE '2025-01-02', 'YEAR'), DATE_SUB(DATE '2025-01-02', 1)),
      |    DATE '2025-01-03', INTERVAL 1 DAY)) AS day
      |),
      |daily AS (
      |  SELECT dates.day, k.label, COALESCE(o.observed, 0) AS observed
      |  FROM dates CROSS JOIN kinds k LEFT JOIN $source o ON dates.day = o.day AND k.kind = o.kind
      |)
      |SELECT day, label, SUM(observed) OVER w AS observed FROM daily
      |WINDOW w AS (PARTITION BY label ORDER BY day, daily.observed
      |  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW)""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect(mv, query)
    sql(s"INSERT INTO $source VALUES (2, DATE '2025-01-02', 1)")
    RefreshProfileCatalog.removeAll(spark)
    refreshMv(mv)
    val steps = RefreshProfileCatalog.scanAll(spark)
    steps.map(_.detail).mkString("\n") should include("outcome=incremental_executed")
    if (changeFeedMode == ChangeFeedMode.Cdf)
      steps.filter(_.stepName == "window_execution_scope").map(_.detail) shouldBe
        Seq("scope=affected_partitions;changed_keys=1;selected_rows=3")
    assertMvCorrect(mv, query)
  }

}

class SparkArrayGeneratorCdfIntegrationSpec       extends SparkArrayGeneratorScenarios with CdfMode
class SparkArrayGeneratorInterceptIntegrationSpec extends SparkArrayGeneratorScenarios with InterceptMode
