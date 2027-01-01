package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog, RefreshSqlLogCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** IVM-DS `int_account`: the latest profile per account, registry-only accounts and a default
  * row, ranked by source over two upstream MVs. Every arm keeps `account_id` inside its window
  * partitions and grouping keys, so the affected accounts come from the two signed CDF inputs
  * instead of a diff of the whole recomputed result against the whole target.
  */
class WindowUnionDerivedKeysCdfSpec extends IvmParitySpecBase("window-union-derived-keys") with CdfMode {

  override protected def extraSparkConf: Map[String, String] =
    Map(
      FeatureGate.WindowSinglePassReplaceEnabledKey -> "true",
      FeatureGate.QueryLogEnabledKey                -> "true",
      FeatureGate.ProfileRefreshKey                 -> "true"
    )

  private val accountSql =
    """WITH unique_pk AS (
      |  SELECT account_id, offer_type, usage_type,
      |    ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY effective_start DESC, ingestion_time DESC) AS rn
      |  FROM wudk_profile
      |), cust AS (
      |  SELECT account_id, offer_type,
      |    CASE WHEN usage_type IN ('Blank', 'None') THEN 'Unknown' ELSE usage_type END AS usage_type,
      |    1 AS src_priority
      |  FROM unique_pk WHERE rn = 1
      |), arm AS (
      |  SELECT DISTINCT account_id, TRY_CAST(NULL AS STRING) AS offer_type,
      |    TRY_CAST(NULL AS STRING) AS usage_type, 2 AS src_priority
      |  FROM wudk_registry WHERE NOT account_id IS NULL
      |), default_row AS (
      |  SELECT '00000000' AS account_id, TRY_CAST(NULL AS STRING) AS offer_type,
      |    TRY_CAST(NULL AS STRING) AS usage_type, 3 AS src_priority
      |), unioned AS (
      |  SELECT account_id, offer_type, usage_type, src_priority FROM cust
      |  UNION ALL SELECT account_id, offer_type, usage_type, src_priority FROM arm
      |  UNION ALL SELECT account_id, offer_type, usage_type, src_priority FROM default_row
      |), picked AS (
      |  SELECT account_id, offer_type, usage_type,
      |    ROW_NUMBER() OVER (PARTITION BY account_id ORDER BY src_priority NULLS FIRST) AS rn
      |  FROM unioned
      |)
      |SELECT account_id,
      |  COALESCE(NULLIF(offer_type, ''), 'Unknown') AS account_offer,
      |  COALESCE(NULLIF(usage_type, ''), 'Unknown') AS account_usage
      |FROM picked WHERE rn = 1""".stripMargin

  describe("a ranked UNION ALL window over two changed MVs") {
    it("replaces only the accounts the source deltas reach") {
      sql(
        "CREATE TABLE wudk_ext_profile(account_id STRING, effective_start INT, ingestion_time INT, " +
          "offer_type STRING, usage_type STRING, is_current BOOLEAN) USING DELTA"
      )
      sql("CREATE TABLE wudk_ext_registry(registry_key STRING, account_id STRING, effective_start INT) USING DELTA")
      sql(
        "INSERT INTO wudk_ext_profile SELECT concat('acct-', id), CAST(id % 7 AS INT), 0, " +
          "concat('offer', id % 3), CASE WHEN id % 4 = 0 THEN 'None' ELSE 'use' END, true FROM range(40)"
      )
      sql(
        "INSERT INTO wudk_ext_registry SELECT concat('reg-', id), " +
          "CASE WHEN id % 9 = 0 THEN NULL ELSE concat('acct-', (id * 7) % 60) END, 0 FROM range(90)"
      )
      sql(
        "CREATE MATERIALIZED VIEW wudk_profile AS SELECT account_id, effective_start, ingestion_time, " +
          "offer_type, usage_type FROM wudk_ext_profile WHERE is_current = TRUE"
      )
      sql(
        "CREATE MATERIALIZED VIEW wudk_registry AS SELECT registry_key, account_id, " +
          "ROW_NUMBER() OVER (PARTITION BY registry_key ORDER BY effective_start DESC) AS rn FROM wudk_ext_registry"
      )
      sql(s"CREATE MATERIALIZED VIEW wudk_account AS $accountSql")
      val offerSql = "SELECT account_offer, COUNT(*) AS n FROM wudk_account GROUP BY account_offer"
      sql(s"CREATE MATERIALIZED VIEW wudk_offer AS $offerSql")

      Seq(
        Seq(
          "UPDATE wudk_ext_profile SET is_current = false WHERE account_id IN ('acct-1', 'acct-2')",
          "INSERT INTO wudk_ext_profile VALUES ('acct-1', 9, 1, 'offerX', 'Blank', true), " +
            "('acct-2', 9, 1, '', 'use', true), ('acct-77', 1, 1, 'offerY', 'use', true)",
          "INSERT INTO wudk_ext_registry VALUES ('reg-new', 'acct-new', 1), ('reg-null', NULL, 1)"
        ),
        Seq(
          "DELETE FROM wudk_ext_profile WHERE account_id = 'acct-7'",
          "DELETE FROM wudk_ext_registry WHERE account_id IN ('acct-new', 'acct-49')",
          "UPDATE wudk_ext_registry SET account_id = 'acct-moved' WHERE registry_key = 'reg-3'"
        )
      ).foreach { batch =>
        batch.foreach(sql)
        refreshMv("wudk_profile")
        refreshMv("wudk_registry")
        RefreshSqlLogCatalog.removeAll(spark)
        RefreshProfileCatalog.removeAll(spark)
        refreshMv("wudk_account")
        assertMvCorrect("wudk_account", accountSql)

        val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.split("\\.").last == "wudk_account")
        val statements = sql("SHOW OPENIVM QUERY LOG")
          .collect()
          .filter(_.getString(1).split("\\.").last == "wudk_account")
          .map(_.getString(9))
          .filterNot(_.contains("openivm_views"))
        // The compiler can now derive the affected accounts directly. When it does, verify
        // both feeds are present instead of requiring a second derivation in Spark.
        if (!steps.exists(_.stepName == "window_derived_affected_keys")) {
          val affected = statements.find(_.contains("VIEW openivm_affected_wudk_account AS")).get
          affected should include("openivm_delta_wudk_profile")
          affected should include("openivm_delta_wudk_registry")
          affected should include("openivm_changed_partitions")
        }
        // No whole-result diff, and the replacement filters its snapshot by the literal keys.
        statements.mkString("\n") should not include "openivm_window_current"
        val replace   = statements.find(_.contains("REPLACE WHERE")).getOrElse(fail("missing REPLACE WHERE"))
        val predicate = """(?s)REPLACE WHERE (.+?)\nSELECT""".r.findFirstMatchIn(replace).get.group(1)
        replace.trim should endWith(s"WHERE $predicate")

        refreshMv("wudk_offer")
        assertMvCorrect("wudk_offer", offerSql)
      }
    }
  }
}
