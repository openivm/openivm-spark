package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode}

/** A view whose name runs past 95 bytes, as long `..._materialized_view` names can, failed CREATE
  * with compile_failed: the native compiler writes the view's program to a file named after a hex encoding of the
  * name, which a file name of 255 bytes can't hold. Such a view now plans under an alias of fixed length, so a view
  * named with 200 characters keeps its incremental refresh and returns Spark's rows at CREATE and after every refresh.
  */
abstract class CompileBridgeLongNameScenarios(name: String) extends CompileBridgeRefreshScenarios(name) {
  self: IvmParityMode =>

  private def source(prefix: String): Seq[Seq[String]] = {
    sql(s"CREATE TABLE ${prefix}_src (k INT, g STRING, v BIGINT) USING DELTA")
    sql(s"INSERT INTO ${prefix}_src VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 30)")
    Seq(
      Seq(s"INSERT INTO ${prefix}_src VALUES (4, 'b', 40), (5, 'c', 50)"),
      Seq(s"DELETE FROM ${prefix}_src WHERE k = 1", s"UPDATE ${prefix}_src SET v = 25 WHERE k = 2")
    )
  }

  it("maintains views named with 200 characters incrementally") {
    val rounds = source("cln_l")
    // With its code and policy suffix, as `_v1_a`, each view's name has 200 characters.
    val prefix = ("cln_" + "fact_sql_instance_billing_consumption_daily_snapshot_materialized_view_" * 3).take(195)
    check(
      prefix,
      Seq(
        ("v1", "SELECT k, g, v FROM cln_l_src WHERE v > 15", "SIMPLE_PROJECTION"),
        ("v2", "SELECT g, SUM(v) AS s, COUNT(*) AS n FROM cln_l_src GROUP BY g", "AGGREGATE_GROUP")
      ),
      rounds
    )
  }

  it("maintains a view named in the long `_materialized_view` style incrementally") {
    val rounds = source("cln_m")
    check(
      "fact_northwind_sales_order_line_items_shipment_inventory_balance_daily_snapshot",
      Seq(("materialized_view", "SELECT g, SUM(v) AS s FROM cln_m_src GROUP BY g", "AGGREGATE_GROUP")),
      rounds
    )
  }
}

class CompileBridgeLongNameSpec extends CompileBridgeLongNameScenarios("compile-bridge-long-name") with InterceptMode

class CompileBridgeLongNameCdfSpec extends CompileBridgeLongNameScenarios("compile-bridge-long-name") with CdfMode
