package org.openivm.spark.commands

import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.compiler.SparkExpressionPrepass
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class OuterSetFilterGuardCdfSpec extends IvmParitySpecBase("outer-set-filter-guard") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private def sources(suffix: String): (String, String) = {
    val left  = s"ostfg_${suffix}_left"
    val right = s"ostfg_${suffix}_right"
    Seq(left, right).foreach(t => sql(s"CREATE TABLE $t (code STRING, n STRING, qty INT) USING DELTA"))
    sql(s"INSERT INTO $left VALUES ('A', 'x', 1), ('B', 'y', 2), ('C', NULL, 3)")
    sql(s"INSERT INTO $right VALUES ('A', 'x', 1), ('B', 'y', 2), ('D', 'z', 4)")
    (left, right)
  }

  private def id(view: String) = spark.sessionState.sqlParser.parseTableIdentifier(view)

  private def refuseCreate(view: String, query: String): Unit = {
    val error = intercept[IllegalStateException] {
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    }
    error.getMessage should include("outer filter")
    error.getMessage should include("Move it below DISTINCT or into both UNION inputs")
    error.getMessage should include("'x'")
    MvCatalog.lookup(spark, id(view)) shouldBe None
    spark.catalog.tableExists(view) shouldBe false
    spark.catalog.tableExists(s"${view}__ivm_data") shouldBe false
  }

  it("refuses a filter on a hidden UNION column before CREATE and accepts an equivalent arm-local rewrite") {
    val (left, right) = sources("union")
    val view          = "ostfg_union_v"
    val original      = s"SELECT code,qty FROM (SELECT * FROM $left UNION SELECT * FROM $right) u WHERE n <> 'x'"
    val rewritten =
      s"SELECT code,qty FROM (SELECT * FROM $left WHERE n <> 'x' UNION SELECT * FROM $right WHERE n <> 'x') u"
    refuseCreate(view, original)
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $rewritten")
    assertMvCorrect(view, original)
    sql(s"INSERT INTO $right VALUES ('E', 'x', 5), ('F', 'y', 6), ('G', NULL, 7)")
    refreshMv(view)
    assertMvCorrect(view, original)
  }

  it("refuses the inner condition of stacked WHERE filters above a DISTINCT subquery") {
    val (left, _) = sources("stack")
    val query = s"SELECT code FROM (SELECT code,n FROM (SELECT DISTINCT code,n FROM $left) d WHERE n <> 'x') t " +
      "WHERE code <> 'B'"
    refuseCreate("ostfg_stack_v", query)
  }

  it("refuses a filter above UNION under ORDER BY and LIMIT") {
    val (left, right) = sources("top")
    val query = s"SELECT code,n,qty FROM (SELECT * FROM $left UNION SELECT * FROM $right) u WHERE n <> 'x' " +
      "ORDER BY qty DESC,code,n LIMIT 3"
    refuseCreate("ostfg_top_v", query)
  }

  it("preserves a UNION CTE whose predicate survives the initial load and refresh") {
    val (left, right) = sources("cte")
    val view          = "ostfg_cte_v"
    val query = s"WITH u AS (SELECT * FROM $left UNION SELECT * FROM $right) SELECT code,qty FROM u WHERE n <> 'x'"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect(view, query)
    sql(s"INSERT INTO $left VALUES ('E', 'x', 5), ('F', 'y', 6), ('G', NULL, 7)")
    refreshMv(view)
    assertMvCorrect(view, query)
  }

  it("refuses to refresh a legacy unfiltered backing table without advancing its target or cursors") {
    val (left, right) = sources("legacy")
    val view          = "ostfg_legacy_v"
    val unfiltered    = s"SELECT code,n,qty FROM (SELECT * FROM $left UNION SELECT * FROM $right) u"
    val intended      = s"$unfiltered WHERE n <> 'x'"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $unfiltered")
    val created = MvCatalog.lookup(spark, id(view)).getOrElse(fail(s"Missing $view"))
    created.refreshType shouldBe RefreshTypeCode.GroupRecompute
    created.properties(SparkExpressionPrepass.RestoredInitialLoadProperty) should not include "WHERE"
    MvCatalog.upsert(spark, created.copy(querySql = intended))
    val legacy  = MvCatalog.lookup(spark, id(view)).getOrElse(fail(s"Missing $view"))
    val version = DeltaTableVersion.requireLatest(spark, legacy.location)
    assertMvCorrect(view, unfiltered)
    sql(s"INSERT INTO $right VALUES ('E', 'y', 5)")
    val error = intercept[IllegalStateException](refreshMv(view))
    error.getMessage should include("Recreate the materialized view with the rewritten definition")
    DeltaTableVersion.requireLatest(spark, legacy.location) shouldBe version
    MvCatalog.lookup(spark, id(view)).getOrElse(fail(s"Missing $view")) shouldBe legacy
  }
}
