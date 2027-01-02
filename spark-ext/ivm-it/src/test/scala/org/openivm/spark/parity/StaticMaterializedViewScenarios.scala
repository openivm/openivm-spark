package org.openivm.spark.parity

import io.delta.tables.DeltaTable
import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{ChangeFeedMode, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

abstract class StaticMaterializedViewScenarios extends IvmParitySpecBase("static-materialized-view") {
  self: IvmParityMode =>

  it("materializes deterministic literal data and refreshes without writing a Delta commit") {
    val mv = "stm_lookup"
    val query = """WITH members (code, description) AS (VALUES ('one', 'First'), ('two', 'Second'))
      |SELECT SHA2(code, 256) AS member_key, code, description FROM members WHERE code <> 'two'
      |UNION ALL
      |SELECT '-1', 'unknown', 'Unknown'""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect(mv, query)
    val id   = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    val meta = MvCatalog.lookup(spark, id).get
    meta.refreshTypeName shouldBe RefreshTypeCode.StaticName
    meta.sourceTables shouldBe empty
    val target = DeltaTable.forPath(spark, meta.location)
    val before = target.history(1).select("version").head().getLong(0)

    refreshMv(mv)
    target.history(1).select("version").head().getLong(0) shouldBe before
    assertMvCorrect(mv, query)

    sql("CREATE TABLE stm_fact (id INT, code STRING) USING DELTA")
    sql("INSERT INTO stm_fact VALUES (1, 'one'), (2, 'unknown'), (3, 'one')")
    val join = s"SELECT f.id, m.description FROM stm_fact f JOIN $mv m ON m.code = f.code"
    sql(s"CREATE MATERIALIZED VIEW stm_consumer REFRESH POLICY INCREMENTAL STRICT AS $join")
    sql("INSERT INTO stm_fact VALUES (4, 'one')")
    sql("UPDATE stm_fact SET code = 'unknown' WHERE id = 1")
    sql("DELETE FROM stm_fact WHERE id = 3")
    refreshMv(mv)
    refreshMv("stm_consumer")
    assertMvCorrect("stm_consumer", join)
  }

  it("retains strict STATIC no-op behavior after leaving FULL across display-only settings") {
    val mv       = "stm_policy_static"
    val query    = "SELECT 1 AS n"
    val key      = "spark.sql.binaryOutputStyle"
    val original = spark.conf.getOption(key)
    try {
      spark.conf.set(key, "HEX")
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY FULL AS $query").collect()
      sql(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY INCREMENTAL STRICT").collect()
      val id   = spark.sessionState.sqlParser.parseTableIdentifier(mv)
      val meta = MvCatalog.lookup(spark, id).get
      meta.refreshTypeName shouldBe RefreshTypeCode.StaticName
      val target = DeltaTable.forPath(spark, meta.location)
      val before = target.history(1).select("version").head().getLong(0)
      spark.conf.set(key, "UTF-8")
      refreshMv(mv)
      target.history(1).select("version").head().getLong(0) shouldBe before
      assertMvCorrect(mv, query)
    } finally original.fold(spark.conf.unset(key))(spark.conf.set(key, _))
  }

  it("does not treat a source-free wall clock as constant") {
    val create =
      "CREATE MATERIALIZED VIEW stm_clock REFRESH POLICY INCREMENTAL STRICT AS SELECT CURRENT_TIMESTAMP() AS ts"
    if (changeFeedMode == ChangeFeedMode.Cdf) {
      sql(create).collect()
      val id = spark.sessionState.sqlParser.parseTableIdentifier("stm_clock")
      MvCatalog.lookup(spark, id).get.refreshTypeName shouldBe "CLOCK_WINDOW_RECOMPUTE"
    } else {
      intercept[AnalysisException] {
        sql(create).collect()
      }.getMessage should include("MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE")
    }
  }
}

class StaticMaterializedViewCdfSpec       extends StaticMaterializedViewScenarios with CdfMode
class StaticMaterializedViewInterceptSpec extends StaticMaterializedViewScenarios with InterceptMode
