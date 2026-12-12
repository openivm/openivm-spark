package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class GroupProjectionAffectedKeysCdfSpec extends IvmParitySpecBase("group-projection-affected-keys") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                               -> "true",
    "spark.openivm.refresh.terminalCurrentDiffMerge.enabled"    -> "true",
    "spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "true"
  )

  it("preserves duplicate rows and NULL keys when both fact and lookup rows change") {
    sql("CREATE TABLE repair_inventory(k INT, subscription INT, item STRING) USING DELTA")
    sql("CREATE TABLE repair_billing(k INT, subscription INT, amount INT) USING DELTA")
    sql("CREATE TABLE repair_subscription(subscription INT, name STRING) USING DELTA")
    sql(
      "INSERT INTO repair_inventory VALUES (1, 10, 'a'), (1, 10, 'a'), (2, 20, 'b'), (3, 10, 'c'), (NULL, 30, 'unknown')"
    )
    sql("INSERT INTO repair_billing VALUES (1, 10, 4), (4, 20, 7), (NULL, 30, 8)")
    sql("INSERT INTO repair_subscription VALUES (10, 'first'), (20, 'second'), (30, 'other')")

    val query = """
      WITH resource_keys AS (
        SELECT k, subscription FROM repair_inventory
        UNION
        SELECT k, subscription FROM repair_billing
      )
      SELECT keys.k, keys.subscription, inventory.item, billing.amount, subscriptions.name
      FROM resource_keys AS keys
      LEFT JOIN repair_inventory AS inventory
        ON keys.k = inventory.k AND keys.subscription = inventory.subscription
      LEFT JOIN repair_billing AS billing
        ON keys.k = billing.k AND keys.subscription = billing.subscription
      LEFT JOIN repair_subscription AS subscriptions ON keys.subscription = subscriptions.subscription
    """
    sql(s"CREATE MATERIALIZED VIEW repair_resources REFRESH POLICY INCREMENTAL STRICT AS $query")
    val downstream = "SELECT subscription, COUNT(*) AS n FROM repair_resources GROUP BY subscription"
    sql(s"CREATE MATERIALIZED VIEW repair_counts REFRESH POLICY INCREMENTAL STRICT AS $downstream")

    sql("DELETE FROM repair_inventory WHERE k = 2")
    sql("UPDATE repair_billing SET amount = 9 WHERE k = 1")
    sql("DELETE FROM repair_billing WHERE k IS NULL")
    sql("INSERT INTO repair_billing VALUES (5, 40, 4)")
    sql("UPDATE repair_subscription SET name = 'renamed' WHERE subscription = 10")
    refreshMv("repair_resources")
    RefreshProfileCatalog.scanAll(spark).exists(_.stepName == "group_projection_affected_keys") shouldBe true
    assertMvCorrect("repair_resources", query)
    refreshMv("repair_counts")
    assertMvCorrect("repair_counts", downstream)
  }
}
