package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog, RefreshTypeCode}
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
      |LATERAL VIEW STACK(3, 'a', s.first, 'b', s.second, 'c') t AS code, amount""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect(mv, query)
    sql(s"UPDATE $source SET first = 3 WHERE id = 1")
    sql(s"INSERT INTO $lookup VALUES (2, 'new')")
    RefreshProfileCatalog.removeAll(spark)
    refreshMv(mv)
    RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
    assertMvCorrect(mv, query)
  }

}

class SparkArrayGeneratorCdfIntegrationSpec       extends SparkArrayGeneratorScenarios with CdfMode
class SparkArrayGeneratorInterceptIntegrationSpec extends SparkArrayGeneratorScenarios with InterceptMode
