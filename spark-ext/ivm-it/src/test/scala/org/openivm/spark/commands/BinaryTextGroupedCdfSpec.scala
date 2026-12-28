package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class BinaryTextGroupedCdfSpec extends IvmParitySpecBase("binary-text-grouped") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false", "spark.databricks.delta.stats.collect" -> "true")

  it("keeps byte-cast Unicode IN keys exact across both inputs of a grouped join (#626)") {
    val hash = "0123456789abcdef0123456789abcdef"
    sql("CREATE TABLE btg_facts (k STRING, id INT, v INT) USING DELTA")
    sql("CREATE TABLE btg_weights (k STRING, w INT) USING DELTA")
    sql("INSERT INTO btg_facts VALUES ('界',1,1),('😁',2,1),('other',3,1)")
    sql("INSERT INTO btg_weights VALUES ('界',3),('😁',3),('other',3)")
    val query = """SELECT f.k, SUM(f.v*d.w) AS total FROM btg_facts f JOIN btg_weights d ON f.k=d.k
                  |WHERE f.k IN (CAST(X'E7958C' AS STRING), CAST(X'F09F9881' AS STRING)) GROUP BY f.k""".stripMargin
    sql(s"""CREATE MATERIALIZED VIEW btg_totals TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')
           |REFRESH POLICY INCREMENTAL STRICT AS $query""".stripMargin)
    assertMvCorrect("btg_totals", query)
    Seq(
      "INSERT INTO btg_facts VALUES ('界',101,2),('😁',102,2),('other',103,2)",
      "UPDATE btg_facts SET v=5 WHERE id>=100",
      "UPDATE btg_weights SET w=4"
    ).foreach { change =>
      sql(change)
      val row = sql(s"REFRESH MATERIALIZED VIEW btg_totals EXPECT QUERY HASH '$hash' IF EXISTS").head()
      row.getAs[String]("outcome") shouldBe "incremental_executed"
      withClue(change)(assertMvCorrect("btg_totals", query))
    }
  }

  it("distinguishes folded binary text from escape sequences and replacement characters") {
    sql("CREATE TABLE btg_bytes (id INT, k STRING) USING DELTA")
    val rows = """(1,CAST(X'5C270A' AS STRING)),(2,CAST(X'80' AS STRING)),
                 |(3,CAST(X'EFBFBD' AS STRING)),(4,CAST(X'5C783830' AS STRING)),(5,'界')""".stripMargin
    sql(s"INSERT INTO btg_bytes VALUES $rows")
    val query = """SELECT id, COUNT(*) AS n FROM btg_bytes
                  |WHERE k IN (CAST(unhex('5C270A') AS STRING), TRIM(CAST(unbase64('gA==') AS STRING)),
                  |            STRING(X'E7958C')) GROUP BY id""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW btg_folded REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect("btg_folded", query)
    sql(s"INSERT INTO btg_bytes VALUES $rows")
    refreshMv("btg_folded")
    assertMvCorrect("btg_folded", query)
  }
}
