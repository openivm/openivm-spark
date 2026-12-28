package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A window that breaks ties with `STRUCT(*)` reaches the native compiler spelled as the struct's fields. A common table
  * expression the view never reads, over another table, gives such a view a second input, so CREATE compiles it
  * natively: it is still explained as eligible, created under INCREMENTAL STRICT and refreshed exactly (#425).
  */
class UnreadCteStructTiebreakCdfSpec extends IvmParitySpecBase("unread-cte-struct-tiebreak") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private def tables(prefix: String): String = {
    sql(s"CREATE TABLE ${prefix}_facts (k STRING, v INT, d DATE) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_other (k STRING, w INT) USING DELTA")
    sql(
      s"INSERT INTO ${prefix}_facts VALUES ('a', 1, DATE '2026-12-01'), ('a', 2, DATE '2026-12-02'), " +
        "('b', 1, DATE '2026-12-01')"
    )
    sql(s"INSERT INTO ${prefix}_other VALUES ('a', 10)")
    s"WITH unread AS (SELECT * FROM ${prefix}_other) " +
      s"SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v, STRUCT(*)) AS rn FROM ${prefix}_facts"
  }

  it("explains a STRUCT(*) tiebreak beside an unread CTE as an eligible WINDOW_PARTITION view") {
    val query = tables("ucst_e")
    val plan = spark
      .sql(s"EXPLAIN CREATE MATERIALIZED VIEW ucst_e_ranked REFRESH POLICY INCREMENTAL STRICT AS $query")
      .head()
      .get(0)
      .toString
    plan should include("\"eligible\":true")
    plan should include("\"refresh_type_name\":\"WINDOW_PARTITION\"")
  }

  it("creates the view under INCREMENTAL STRICT and refreshes it exactly as both tables change") {
    val query = tables("ucst")
    sql(s"CREATE MATERIALIZED VIEW ucst_ranked REFRESH POLICY INCREMENTAL STRICT AS $query")
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("ucst_ranked"))
      .get
      .refreshTypeName shouldBe "WINDOW_PARTITION"
    assertMvCorrect("ucst_ranked", query)

    // ('a', 1) now ties on the window's ordering, so only STRUCT(*) decides which row ranks first.
    sql("INSERT INTO ucst_facts VALUES ('a', 1, DATE '2026-12-03'), ('c', 5, DATE '2026-12-04')")
    sql("UPDATE ucst_facts SET v = 3 WHERE k = 'b'")
    sql("INSERT INTO ucst_other VALUES ('b', 20)")
    refreshMv("ucst_ranked")
    assertMvCorrect("ucst_ranked", query)
  }
}
