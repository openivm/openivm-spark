package org.openivm.spark.parity

import org.openivm.spark.common.{MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

abstract class WindowJoinedHistoryScenarios extends IvmParitySpecBase("window-joined-history") {
  self: IvmParityMode =>

  it("preserves unaffected composite-window keys through mixed changes to joined history") {
    val prefix    = s"wjh_${modeLabel}"
    val daily     = s"${prefix}_daily"
    val customers = s"${prefix}_customers"
    val mv        = s"${prefix}_mv"
    sql(
      s"CREATE TABLE $daily (product STRING, resource STRING, subscription INT, tier STRING, day DATE, customer INT) USING DELTA"
    )
    sql(s"CREATE TABLE $customers (subscription INT, customer INT) USING DELTA")
    sql(s"""INSERT INTO $daily VALUES
           |('p', 'a', 1, 'basic', DATE '2024-02-10', 10),
           |('p', 'a', 1, 'standard', DATE '2024-02-13', 10),
           |('p', 'a', 1, 'basic', DATE '2025-02-12', 10),
           |('p', 'b', 2, 'basic', DATE '2024-03-12', 20),
           |('p', 'c', 3, 'basic', DATE '2024-03-13', 30),
           |('q', 'd', 4, 'basic', DATE '2024-04-11', 10)""".stripMargin)
    sql(s"INSERT INTO $customers VALUES (1, 10), (1, 10), (2, 20), (4, 10)")
    val query = s"""WITH daily AS (SELECT * FROM $daily),
                   |slices AS (
                   |  SELECT product, resource, subscription, tier, YEAR(day) AS history_year, MIN(day) AS first_day
                   |  FROM daily GROUP BY product, resource, subscription, tier, YEAR(day)
                   |),
                   |customer_history AS (
                   |  SELECT product, customer, MIN(day) AS first_customer_day FROM daily GROUP BY product, customer
                   |),
                   |subscription_customer AS (SELECT DISTINCT subscription, customer FROM $customers),
                   |enriched AS (
                   |  SELECT *,
                   |    MIN(first_day) OVER (PARTITION BY product, resource, subscription, history_year) AS first_year_day,
                   |    MIN(first_day) OVER (PARTITION BY product, resource, subscription) AS first_resource_day
                   |  FROM slices
                   |)
                   |SELECT e.*, h.first_customer_day FROM enriched e
                   |LEFT JOIN subscription_customer c ON e.subscription = c.subscription
                   |LEFT JOIN customer_history h ON e.product = h.product AND h.customer = c.customer""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    val id = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    MvCatalog.lookup(spark, id).get.refreshType shouldBe RefreshTypeCode.WindowPartition
    assertMvCorrect(mv, query)

    sql(s"INSERT INTO $daily VALUES ('p', 'a', 1, 'standard', DATE '2024-01-10', 10)")
    sql(s"UPDATE $daily SET day = DATE '2025-01-12' WHERE resource = 'a' AND YEAR(day) = 2025")
    sql(s"DELETE FROM $daily WHERE resource = 'a' AND tier = 'basic' AND YEAR(day) = 2024")
    refreshMv(mv)
    assertMvCorrect(mv, query)

    sql(s"INSERT INTO $customers VALUES (3, 30), (1, 20)")
    sql(s"UPDATE $customers SET customer = 10 WHERE subscription = 2")
    sql(s"DELETE FROM $customers WHERE subscription = 1 AND customer = 10")
    refreshMv(mv)
    assertMvCorrect(mv, query)
  }
}

class WindowJoinedHistoryCdfSpec       extends WindowJoinedHistoryScenarios with CdfMode
class WindowJoinedHistoryInterceptSpec extends WindowJoinedHistoryScenarios with InterceptMode
