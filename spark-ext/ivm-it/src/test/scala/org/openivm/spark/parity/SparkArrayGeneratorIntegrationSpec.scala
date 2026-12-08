package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

abstract class SparkArrayGeneratorScenarios extends IvmParitySpecBase("array-generator") {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.ProfileRefreshKey -> "true")

  it("preserves array multiplicity and Spark date transforms under STRICT refresh") {
    val source = "array_gen_source"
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
      val mv = s"array_gen_mv_$index"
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
}

class SparkArrayGeneratorCdfIntegrationSpec       extends SparkArrayGeneratorScenarios with CdfMode
class SparkArrayGeneratorInterceptIntegrationSpec extends SparkArrayGeneratorScenarios with InterceptMode
