package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A fact joined to a registry and to the latest version of a history, of which the view reads one column. */
class LeftJoinReadColumnsCdfSpec extends IvmParitySpecBase("left-join-read-columns") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false", FeatureGate.ProfileRefreshKey -> "true")

  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  private val view = "ljr_usage"
  private val body = """WITH base AS (
                       |  SELECT f.ts, r.path AS owner, r.account FROM ljr_events f
                       |  JOIN (SELECT reg, path, account FROM ljr_registry WHERE live) r ON f.reg = r.reg
                       |)
                       |SELECT b.ts, b.owner, COALESCE(t.tier_key, 1) AS tier_key, COALESCE(a.offer, 'none') AS offer
                       |FROM base b
                       |LEFT JOIN ljr_versions v ON b.owner = v.path
                       |LEFT JOIN ljr_accounts a ON b.account = a.account
                       |LEFT JOIN ljr_tiers t ON COALESCE(UPPER(v.tier), 'UNKNOWN') = t.tier""".stripMargin

  /** The rows the refresh computed again, and the keys among them whose rows changed. */
  private def refresh(emptyOwners: Boolean = false): (Long, Long) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") shouldBe "incremental_executed"
    row.getAs[String]("reason") shouldBe "left_join_affected_keys"
    assertMvCorrect(view, body)
    val steps = RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.refreshId == row.getAs[String]("refresh_id"))
      .map(s => s.stepName -> s.detail)
      .toMap
    val scope = steps("left_join_execution_scope")
    if (emptyOwners) {
      steps.keySet should not contain "left_join_selected_rows_stage"
      steps.keySet should not contain "left_join_changed_keys_stage"
    }
    val count = "scope=affected_keys;changed_keys=(\\d+);selected_rows=(\\d+)".r
    scope match {
      case count(changed, selected) => selected.toLong -> changed.toLong
      case other                    => fail(s"Unexpected scope: $other")
    }
  }

  it("selects no owner for a lookup row of which only columns the view does not read changed") {
    sql("CREATE TABLE ljr_events (ts INT, reg INT) USING DELTA")
    sql("CREATE TABLE ljr_registry (reg INT, path STRING, account INT, live BOOLEAN, kind STRING) USING DELTA")
    sql("CREATE TABLE ljr_versions (path STRING, tier STRING, units INT, since INT) USING DELTA")
    sql("CREATE TABLE ljr_accounts (account INT, offer STRING) USING DELTA")
    sql("CREATE TABLE ljr_tiers (tier STRING, tier_key INT) USING DELTA")
    // Forty facts for each of fifty owners.
    sql("INSERT INTO ljr_events SELECT CAST(id AS INT), CAST(id % 50 AS INT) FROM range(2000)")
    sql(
      "INSERT INTO ljr_registry SELECT CAST(id AS INT), concat('p', id), CAST(id % 10 AS INT), id <> 49, 'k' " +
        "FROM range(50)"
    )
    // Owner p48 has no version, and account 9 has no row.
    sql(
      "INSERT INTO ljr_versions SELECT concat('p', id), CASE WHEN id % 2 = 0 THEN 'gold' ELSE 'iron' END, " +
        "CAST(id AS INT), 1 FROM range(48)"
    )
    sql("INSERT INTO ljr_accounts SELECT CAST(id AS INT), concat('o', id % 3) FROM range(9)")
    sql("INSERT INTO ljr_tiers VALUES ('GOLD', 2), ('IRON', 3), ('UNKNOWN', 4)")
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    assertMvCorrect(view, body)

    // Every history moves on to a version with the same tier, the registry gains a note, and an account is rewritten.
    sql("UPDATE ljr_versions SET units = units + 1, since = 2")
    sql("UPDATE ljr_registry SET kind = 'm' WHERE reg < 25")
    sql("UPDATE ljr_accounts SET offer = offer WHERE account = 4")
    refresh(emptyOwners = true) shouldBe (0L -> 0L)

    // One tier changes among versions that all move on again, with appended facts.
    sql("UPDATE ljr_versions SET units = units + 1, since = 3, tier = CASE WHEN path = 'p7' THEN 'gold' ELSE tier END")
    sql("INSERT INTO ljr_events VALUES (5000, 3), (5001, 49)")
    // The forty facts of p7, and the appended fact of a live owner, which replaces no key.
    refresh() shouldBe (41L -> 40L)

    // A version and an account leave, a version arrives, an account's offer changes, and facts and owners move.
    sql("DELETE FROM ljr_versions WHERE path = 'p8'")
    sql("INSERT INTO ljr_versions VALUES ('p48', 'gold', 0, 1)")
    sql("DELETE FROM ljr_accounts WHERE account = 1")
    sql("UPDATE ljr_accounts SET offer = 'new' WHERE account = 2")
    sql("DELETE FROM ljr_events WHERE ts = 5000")
    sql("UPDATE ljr_registry SET account = 3, kind = 'n' WHERE reg = 10")
    sql("UPDATE ljr_registry SET live = true WHERE reg = 49")
    val (selected, changed) = refresh()
    // Two owners by their version, five by each account, the moved owner and the facts of the revived one.
    changed should be > 0L
    selected should be < 1000L

    // A tier that leaves and returns in two commits is a version that did not change.
    sql("UPDATE ljr_versions SET tier = 'lead' WHERE path = 'p20'")
    sql("UPDATE ljr_versions SET tier = 'gold' WHERE path = 'p20'")
    refresh(emptyOwners = true) shouldBe (0L -> 0L)

    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String]("outcome") shouldBe "no_pending_deltas"
  }
}
