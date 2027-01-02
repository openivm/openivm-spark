package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaTableVersion, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class InterceptLookupCutSpec extends IvmParitySpecBase("intercept-lookup-cut") with InterceptMode {

  it("upgrades a legacy intercept reader of a published table without requiring a Delta cursor") {
    sql("CREATE TABLE ilc_legacy_src(k INT,v INT) USING DELTA")
    sql("INSERT INTO ilc_legacy_src VALUES (1,10)")
    sql("""CREATE MATERIALIZED VIEW ilc_legacy_pub TBLPROPERTIES ('openivm.publish.table'='ilc_legacy_out')
          |AS SELECT k,v FROM ilc_legacy_src""".stripMargin)
    val name = TableIdentifier("ilc_legacy_reader")
    val body = "WITH q AS (SELECT * FROM ilc_legacy_out) SELECT k, MAX(v) AS m FROM q GROUP BY k"
    sql(s"CREATE MATERIALIZED VIEW ${name.table} REFRESH POLICY INCREMENTAL STRICT AS $body")
    def meta = MvCatalog.lookup(spark, name).get
    val key  = SourceReadColumns.Property
    MvCatalog.updateProperties(
      spark,
      name,
      meta.properties.updated(key, meta.properties(key).replace("\"ordered\":true,", ""))
    )
    SourceReadColumns.recorded(meta).get.order shouldBe empty
    sql("INSERT INTO ilc_legacy_out VALUES (1,20),(2,10)")
    refreshMv(name.table)
    assertMvCorrect(name.table, body)
    SourceReadColumns.recorded(meta).get.order(meta.sourceTables.head) shouldBe Seq("k", "v")
  }

  for {
    (kind, k)   <- Seq("JOIN" -> "j", "LEFT JOIN" -> "l")
    (policy, p) <- Seq("AUTO" -> "a", "INCREMENTAL STRICT" -> "s")
  } it(s"reads a joined table at the collected cut when it changes during a refresh ($kind, $policy)") {
    val orders    = s"ilc_${k}${p}_orders"
    val customers = s"ilc_${k}${p}_customers"
    val view      = s"ilc_${k}${p}_joined"
    sql(s"CREATE TABLE $orders (id INT, customer_id INT) USING DELTA")
    sql(s"CREATE TABLE $customers (customer_id INT, region STRING) USING DELTA")
    sql(s"INSERT INTO $orders VALUES (1, 1), (2, 2)")
    sql(s"INSERT INTO $customers VALUES (1, 'east'), (2, 'west')")
    def body(lookup: String) = s"SELECT o.id, c.region FROM $orders o $kind $lookup c ON o.customer_id = c.customer_id"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY $policy AS ${body(customers)}")
    MvCatalog.lookupReadOnly(spark, TableIdentifier(view)).get.refreshType shouldBe RefreshTypeCode.SimpleProjection

    sql(s"INSERT INTO $orders VALUES (3, 1), (4, 9)")
    val cut = DeltaTableVersion.requireLatest(spark, customers)
    CommandConcurrencyInjection.withAfterRefreshCollect {
      sql(s"UPDATE $customers SET region = 'north' WHERE customer_id = 1").collect()
    }(refreshMv(view))
    assertMvCorrect(view, body(s"$customers VERSION AS OF $cut"))
    refreshMv(view)
    assertMvCorrect(view, body(customers))
    sql(s"INSERT INTO $customers VALUES (9, 'south')")
    refreshMv(view)
    assertMvCorrect(view, body(customers))
  }
}
