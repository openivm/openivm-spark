package org.openivm.spark.parity

import java.io.File

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.CdfMode

/** CDF-mode entry point for [[QualifiedSourceScenarios]]. */
class QualifiedSourceCdfSpec extends QualifiedSourceScenarios with CdfMode {
  it("rejects colliding CDF source names across schemas before CREATE or its preview publishes anything") {
    val mv    = "mv_qs7"
    val left  = "qualified_src_db.orders_qs7"
    val right = "default.orders_qs7"
    for (source <- Seq(left, right)) sql(s"CREATE TABLE $source (id INT, amt INT) USING DELTA")
    sql(s"INSERT INTO $left VALUES (1, 10)")
    sql(s"INSERT INTO $right VALUES (1, 100)")
    val from   = s"FROM $left e JOIN $right w ON e.id = w.id"
    val join   = s"SELECT e.id, e.amt AS east_amt, w.amt AS west_amt $from"
    val union  = s"SELECT id, amt FROM orders_qs7 UNION ALL SELECT id, amt FROM $left"
    val group  = s"SELECT e.id, SUM(w.amt) AS total $from GROUP BY e.id"
    val create = s"CREATE MATERIALIZED VIEW $mv"
    Seq(
      s"$create AS $join",
      s"$create REFRESH POLICY INCREMENTAL AS $union",
      s"$create REFRESH POLICY INCREMENTAL STRICT AS $group",
      s"EXPLAIN $create AS $join",
      s"SHOW REFRESH SQL FOR $create AS $union"
    ).foreach { statement =>
      withClue(statement) {
        val message = intercept[AnalysisException](sql(statement).collect()).getMessage
        message should include("distinct source table names")
        message should include(left)
        message should include(right)
        spark.catalog.tableExists(mv) shouldBe false
        spark.catalog.tableExists(s"${mv}__ivm_data") shouldBe false
        MvCatalog.lookupReadOnly(spark, TableIdentifier(mv)) shouldBe None
      }
    }

    val cold    = spark.newSession()
    val catalog = new File(warehouseDir, "qs7-catalog")
    cold.conf.set(FeatureGate.CatalogBackendKey, "delta")
    cold.conf.set(FeatureGate.CatalogPathKey, catalog.toURI.toString)
    Seq(create, s"CREATE OR REPLACE MATERIALIZED VIEW $mv").foreach { ddl =>
      intercept[AnalysisException](cold.sql(s"$ddl AS $join").collect()).getMessage should include(
        "distinct source table names"
      )
      catalog.exists() shouldBe false
    }
    MvCatalog.ensureTables(cold)
    val existing = catalog.list().toSet
    intercept[AnalysisException](cold.sql(s"$create AS $union").collect()).getMessage should include(
      "distinct source table names"
    )
    catalog.list().toSet shouldBe existing
  }

  it("keeps an explicit FULL view intact when its sources cannot use separate CDF feeds") {
    val mv    = "mv_qs8"
    val query = "SELECT id FROM qualified_src_db.orders_qs8 UNION ALL SELECT id FROM default.orders_qs8"
    sql("CREATE TABLE qualified_src_db.orders_qs8 USING DELTA AS SELECT 1 AS id")
    sql("CREATE TABLE default.orders_qs8 USING DELTA AS SELECT 2 AS id")
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY FULL AS $query")
    def meta   = MvCatalog.lookup(spark, TableIdentifier(mv)).get
    val before = meta
    intercept[AnalysisException](
      sql(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY INCREMENTAL STRICT").collect()
    ).getMessage should include("distinct source table names")
    meta shouldBe before
    mvDataVersion(mv) shouldBe before.lastVersion
    sql("INSERT INTO default.orders_qs8 VALUES (1)")
    refreshMv(mv)
    assertMvCorrect(mv, query)
  }
}
