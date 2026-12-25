package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** The IVM-DS int_pit_active_28d and int_hist_active_28d views as the local benchmark builds
  * them: every derived model, the global-ROW_NUMBER dimensions included, is INCREMENTAL STRICT
  * and refreshed with a plain REFRESH. One insertion batch changes every input at once, as the
  * second benchmark batch does, and each view must equal its full recompute afterwards.
  */
class StrictActiveBatchCdfSpec extends IvmParitySpecBase("strict-active-batch") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")
  private val strict                = "REFRESH POLICY INCREMENTAL STRICT"
  private val day                   = "TRY_CAST('2024-01-28' AS DATE)"
  private def time(seconds: String) = s"timestamp_seconds(1704300000 + $seconds)"

  private def outputs(hist: Boolean): String = {
    val date      = if (hist) "  lis.report_as_of_date,\n" else ""
    val household = if (hist) "  COALESCE(dc.household_type, 'Unknown') AS household_type,\n" else ""
    val lines     = if (hist) "  COALESCE(dbl.order_line_count, 0) AS order_line_count,\n  ei.household_id,\n" else ""
    s"""$date  lis.engagement_registry_key,
       |  lis.assessment_key,
       |  COALESCE(dc.household_key, 1) AS household_key,
       |$household  COALESCE(ei.allocated_units, 0.0) AS allocated_units,
       |  COALESCE(die.product_tier_key, 1) AS product_tier_key,
       |  COALESCE(dv.product_version_key, 1) AS product_version_key,
       |  COALESCE(dos.preference_key, 1) AS preference_key,
       |  ei.service_role,
       |  mh.customer_path,
       |  COALESCE(mh.parent_capacity, 0) AS parent_capacity,
       |  COALESCE(mh.parent_limit, 0) AS parent_limit,
       |  mh.reported_platform,
       |  llc.policy_type,
       |$lines  ms.store_eligibility,
       |  ms.catalog_eligibility,
       |  ms.web_eligibility,
       |  TRY_CAST(CASE
       |    WHEN ms.store_eligibility IN ('ready', 'notready') THEN 1
       |    WHEN ms.catalog_eligibility IN ('ready', 'notready') THEN 1
       |    WHEN ms.web_eligibility IN ('ready', 'notready') THEN 1
       |    ELSE 0
       |  END AS BOOLEAN) AS is_evaluated""".stripMargin
  }

  private def pitInput(p: String): String = {
    def arm(mode: String, date: String) =
      s"""SELECT isf.engagement_registry_key, isf.observation_time, isf.ingestion_time, isf.assessment_key
         |      FROM ${p}_stg_engagement_status_events AS isf
         |      INNER JOIN ${p}_int_engagement_eligible_active AS ei
         |        ON isf.engagement_registry_key = ei.engagement_registry_key
         |      WHERE ei.activity_mode = '$mode'
         |        AND $date >= $day + INTERVAL '-27' DAY AND $date <= $day""".stripMargin
    s"""(
       |  SELECT x.engagement_registry_key, x.assessment_key
       |  FROM (
       |    SELECT csr.engagement_registry_key, csr.assessment_key,
       |      ROW_NUMBER() OVER (
       |        PARTITION BY csr.engagement_registry_key
       |        ORDER BY COALESCE(csr.observation_time, csr.ingestion_time) DESC, csr.assessment_key DESC
       |      ) AS rn
       |    FROM (
       |      ${arm("observed", "isf.event_date")}
       |      UNION ALL
       |      ${arm("reported", "CAST(isf.observation_time AS DATE)")}
       |    ) AS csr
       |  ) AS x
       |  WHERE x.rn = 1
       |) AS lis""".stripMargin
  }

  private def histInput(p: String): String =
    s"""(
       |  SELECT report_as_of_date, engagement_registry_key, assessment_key
       |  FROM (
       |    SELECT csr.report_as_of_date, csr.engagement_registry_key, csr.assessment_key,
       |      ROW_NUMBER() OVER (
       |        PARTITION BY csr.report_as_of_date, csr.engagement_registry_key
       |        ORDER BY COALESCE(csr.observation_time, csr.ingestion_time) DESC, csr.assessment_key DESC
       |      ) AS rn
       |    FROM ${p}_int_hist_active_candidates_28d AS csr
       |  ) AS ranked
       |  WHERE rn = 1
       |) AS lis""".stripMargin

  private def active(p: String, hist: Boolean): String = {
    val lines =
      if (hist)
        s"LEFT JOIN ${p}_int_engagement_order_line_counts AS dbl\n  ON ei.engagement_path = dbl.engagement_path_norm\n"
      else ""
    s"""SELECT
       |${outputs(hist)}
       |FROM ${if (hist) histInput(p) else pitInput(p)}
       |INNER JOIN ${p}_int_engagement_eligible_active AS ei
       |  ON lis.engagement_registry_key = ei.engagement_registry_key
       |LEFT JOIN ${p}_dim_household AS dc
       |  ON COALESCE(ei.household_id, -2147483648) = dc.household_id
       |LEFT JOIN ${p}_int_engagement_version_latest AS iv
       |  ON ei.engagement_path = iv.engagement_path_norm
       |LEFT JOIN ${p}_dim_product_tier AS die
       |  ON COALESCE(iv.product_tier, 'UNKNOWN') = die.product_tier
       |LEFT JOIN ${p}_dim_product_version AS dv
       |  ON COALESCE(iv.product_version, 'UNKNOWN') = dv.product_version
       |LEFT JOIN ${p}_int_customer_profile AS mh
       |  ON ei.customer_path = mh.customer_path
       |LEFT JOIN ${p}_dim_customer_preference AS dos
       |  ON COALESCE(mh.preference_type, 'unknown') = dos.preference_type
       |  AND COALESCE(mh.preference_sku, 'Unknown') = dos.preference_sku
       |LEFT JOIN ${p}_int_customer_policy_latest AS llc
       |  ON ei.customer_path = llc.customer_path_norm
       |${lines}LEFT JOIN ${p}_int_channel_status_latest AS ms
       |  ON lis.assessment_key = ms.assessment_key""".stripMargin
  }

  private def derived(p: String): Seq[(String, String)] = Seq(
    "int_engagement_version_latest" ->
      s"""SELECT engagement_path_norm, product_version, product_tier FROM (
         |  SELECT ivd.engagement_path AS engagement_path_norm, ivd.product_version, ivd.product_tier,
         |    ROW_NUMBER() OVER (PARTITION BY ivd.engagement_path ORDER BY ivd.effective_start DESC, struct(*)) AS rn
         |  FROM ${p}_stg_engagement_product_history AS ivd
         |) AS ranked
         |WHERE rn = 1""".stripMargin,
    "dim_product_tier" ->
      s"""WITH editions_deduped AS (
         |  SELECT DISTINCT product_tier FROM (
         |    SELECT 'UNKNOWN' AS product_tier
         |    UNION ALL
         |    SELECT product_tier FROM ${p}_stg_engagement_product_history
         |    WHERE NOT product_tier IS NULL AND product_tier <> 'UNKNOWN'
         |      AND product_tier IN ('BASIC', 'STANDARD', 'PREMIUM', 'EXPRESS', 'ONLINE', 'EVALUATION')
         |  ) AS combined
         |), ranked AS (
         |  SELECT TRY_CAST(ROW_NUMBER() OVER (
         |      ORDER BY CASE WHEN product_tier = 'UNKNOWN' THEN 0 ELSE 1 END, product_tier
         |    ) AS INT) AS product_tier_key, product_tier AS product_tier
         |  FROM editions_deduped
         |)
         |SELECT product_tier_key, product_tier FROM ranked""".stripMargin,
    "dim_product_version" ->
      s"""WITH ranked AS (
         |  SELECT TRY_CAST(ROW_NUMBER() OVER (ORDER BY is_default DESC, product_version) AS INT)
         |      AS product_version_key, product_version
         |  FROM (
         |    SELECT TRUE AS is_default, 'UNKNOWN' AS product_version
         |    UNION ALL
         |    SELECT FALSE AS is_default, product_version FROM (
         |      SELECT DISTINCT product_version FROM (
         |        SELECT product_version FROM ${p}_stg_engagement_product_history
         |      ) AS history
         |      WHERE NOT product_version IS NULL AND product_version <> 'UNKNOWN'
         |        AND product_version IN ('V1', 'V2', 'V3', 'V4', 'V5', 'V6', 'V7', 'V8', 'V9', 'V10')
         |    ) AS dedup
         |  ) AS combined
         |)
         |SELECT product_version_key, product_version FROM ranked""".stripMargin,
    "dim_customer_preference" ->
      s"""WITH normalized AS (
         |  SELECT TRUE AS is_default, 'unknown' AS preference_type, 'Unknown' AS preference_sku,
         |    LOWER(REGEXP_REPLACE('unknown' || '_' || 'Unknown', '[^A-Za-z0-9_]+', '_')) AS preference_name
         |  UNION ALL
         |  SELECT FALSE AS is_default, clean_os.preference_type, clean_os.preference_sku,
         |    LOWER(REGEXP_REPLACE(
         |      COALESCE(clean_os.preference_type, '') || '_' || COALESCE(clean_os.preference_sku, ''),
         |      '[^A-Za-z0-9_]+', '_'
         |    )) AS preference_name
         |  FROM (
         |    SELECT COALESCE(NULLIF(TRIM(preference_type), ''), 'unknown') AS preference_type,
         |      COALESCE(NULLIF(TRIM(preference_sku), ''), 'Unknown') AS preference_sku
         |    FROM ${p}_stg_customer_preference_history
         |  ) AS clean_os
         |), deduped AS (
         |  SELECT preference_name, preference_type, preference_sku, is_default,
         |    ROW_NUMBER() OVER (
         |      PARTITION BY preference_name
         |      ORDER BY is_default DESC, preference_type, preference_sku
         |    ) AS rn
         |  FROM normalized
         |), final AS (
         |  SELECT TRY_CAST(ROW_NUMBER() OVER (
         |      ORDER BY is_default DESC, preference_type, preference_sku, preference_name
         |    ) AS INT) AS preference_key, preference_name, preference_type, preference_sku
         |  FROM deduped WHERE rn = 1
         |)
         |SELECT preference_key, preference_name, preference_type, preference_sku FROM final""".stripMargin
  )

  private def histDerived(p: String): Seq[(String, String)] = {
    val lags = (0 until 5).flatMap(n => Seq(s"(0, $n)", s"(1, $n)")).mkString(", ")
    def arm(mode: String, date: String) =
      s"""SELECT isf.engagement_registry_key, $date AS effective_date, isf.observation_time, isf.ingestion_time,
         |  isf.assessment_key
         |FROM ${p}_int_hist_raw_engagement_status AS isf
         |INNER JOIN ${p}_int_engagement_eligible_active AS ei
         |  ON isf.engagement_registry_key = ei.engagement_registry_key
         |WHERE ei.activity_mode = '$mode'""".stripMargin
    Seq(
      "int_hist_report_window_dates" ->
        s"""SELECT ds.report_as_of_date, lag.n AS window_lag_days,
           |  TRY_CAST(ds.report_as_of_date AS DATE) - (lag.n) * INTERVAL '1' DAY AS effective_date
           |FROM ${p}_int_hist_date_spine AS ds
           |INNER JOIN VALUES $lags AS lag(date_parity, n)
           |  ON COALESCE(CAST(EXTRACT(DAY FROM ds.report_as_of_date) AS INT), 0) % 2 = lag.date_parity""".stripMargin,
      "int_hist_eligible_status" ->
        s"""${arm("observed", "isf.event_date")}
           |UNION ALL
           |${arm("reported", "TRY_CAST(isf.observation_time AS DATE)")}""".stripMargin,
      "int_hist_active_candidates_28d" ->
        s"""SELECT ds.report_as_of_date, b.engagement_registry_key, b.observation_time, b.ingestion_time,
           |  b.assessment_key
           |FROM ${p}_int_hist_report_window_dates AS ds
           |INNER JOIN ${p}_int_hist_eligible_status AS b
           |  ON b.effective_date = ds.effective_date
           |WHERE ds.window_lag_days < 4""".stripMargin
    )
  }

  // Raw inputs, each published by a mirror view like the benchmark's staging models.
  private def inputs(hist: Boolean): Seq[(String, String, String)] = Seq(
    (
      "stg_engagement_status_events",
      "engagement_registry_key INT, observation_time TIMESTAMP, ingestion_time TIMESTAMP, assessment_key INT, " +
        "event_date DATE",
      s"""SELECT CAST(id % 60 AS INT), CASE WHEN id % 7 = 0 THEN NULL ELSE ${time("id * 997")} END,
         | ${time("id * 997 + 60")}, CAST(id AS INT), DATE '2024-01-28' - CAST(id % 35 AS INT)
         |FROM range(240)""".stripMargin
    ),
    (
      "int_engagement_eligible_active",
      "engagement_registry_key INT, activity_mode STRING, household_id INT, engagement_path STRING, " +
        "customer_path STRING, allocated_units DOUBLE, service_role STRING",
      """SELECT CAST(id AS INT), CASE WHEN id % 3 = 0 THEN 'reported' ELSE 'observed' END,
        | CASE WHEN id % 11 = 0 THEN NULL ELSE CAST(id % 9 AS INT) END, concat('path-', id % 20),
        | concat('cust-', id % 12), CAST(id AS DOUBLE) / 4, CASE WHEN id % 4 = 0 THEN 'admin' ELSE 'member' END
        |FROM range(60)""".stripMargin
    ),
    (
      "dim_household",
      "household_id INT, household_key INT, household_type STRING",
      """SELECT CAST(id AS INT), CAST(id + 100 AS INT), CASE WHEN id % 2 = 0 THEN 'family' ELSE 'single' END
        |FROM range(9) UNION ALL SELECT -2147483648, 1, 'Unknown'""".stripMargin
    ),
    (
      "stg_engagement_product_history",
      "engagement_path STRING, product_version STRING, product_tier STRING, effective_start TIMESTAMP",
      s"""SELECT concat('path-', id % 15), CASE id % 5 WHEN 0 THEN NULL WHEN 1 THEN 'V1' WHEN 2 THEN 'V2'
         |  WHEN 3 THEN 'UNKNOWN' ELSE 'V3' END, CASE id % 6 WHEN 0 THEN NULL WHEN 1 THEN 'UNKNOWN'
         |  WHEN 2 THEN 'BASIC' WHEN 3 THEN 'STANDARD' WHEN 4 THEN 'PREMIUM' ELSE 'ONLINE' END,
         | ${time("id * 101")} FROM range(30)""".stripMargin
    ),
    (
      "stg_customer_preference_history",
      "preference_type STRING, preference_sku STRING",
      "VALUES ('mobile', 'sku2'), ('desktop', 'Unknown'), (' ', 'sku2'), ('mobile', NULL), ('mobile', 'Unknown')"
    ),
    (
      "int_customer_profile",
      "customer_path STRING, preference_type STRING, preference_sku STRING, parent_capacity INT, " +
        "parent_limit INT, reported_platform STRING",
      """SELECT concat('cust-', id), CASE id % 4 WHEN 0 THEN NULL WHEN 1 THEN 'mobile' WHEN 2 THEN 'desktop'
        |  ELSE 'unknown' END, CASE id % 3 WHEN 0 THEN NULL WHEN 1 THEN 'Unknown' ELSE 'sku2' END,
        | CAST(id * 10 AS INT), CAST(id * 20 AS INT), CASE WHEN id % 2 = 0 THEN 'ios' END
        |FROM range(10)""".stripMargin
    ),
    (
      "int_customer_policy_latest",
      "customer_path_norm STRING, policy_type STRING",
      "SELECT concat('cust-', id), CASE WHEN id % 2 = 0 THEN 'gold' ELSE 'silver' END FROM range(8)"
    ),
    (
      "int_channel_status_latest",
      "assessment_key INT, store_eligibility STRING, catalog_eligibility STRING, web_eligibility STRING",
      """SELECT CAST(id AS INT), CASE id % 3 WHEN 0 THEN 'ready' WHEN 1 THEN 'notready' ELSE 'off' END,
        | CASE WHEN id % 4 = 0 THEN 'ready' END, CASE WHEN id % 5 = 0 THEN 'notready' ELSE 'off' END
        |FROM range(0, 300, 2)""".stripMargin
    )
  ) ++ (if (!hist) Nil
        else
          Seq(
            (
              "int_engagement_order_line_counts",
              "engagement_path_norm STRING, order_line_count BIGINT",
              "SELECT concat('path-', id), id * 3 FROM range(14)"
            ),
            (
              "int_hist_raw_engagement_status",
              "engagement_registry_key INT, event_date DATE, observation_time TIMESTAMP, " +
                "ingestion_time TIMESTAMP, assessment_key INT",
              s"""SELECT CAST(id % 60 AS INT), DATE '2024-01-28' - CAST(id % 9 AS INT),
                 | CASE WHEN id % 5 = 0 THEN NULL ELSE ${time("id * 613")} END, ${time("id * 613 + 30")},
                 | CAST(id AS INT)
                 |FROM range(300)""".stripMargin
            ),
            (
              "int_hist_date_spine",
              "report_as_of_date DATE",
              "VALUES (DATE '2024-01-26'), (DATE '2024-01-27'), (DATE '2024-01-28')"
            )
          ))

  // The second benchmark batch: inserts into every input at once. Dimensions numbered by a global
  // ROW_NUMBER republish every row, the defaults included; the household dimension is rewritten.
  private def batch(p: String, hist: Boolean): Unit = {
    sql(s"""INSERT INTO ${p}_stg_engagement_status_events_raw VALUES
           | (4, ${time("900000")}, ${time("900000")}, 1001, DATE '2024-01-28'),
           | (9, NULL, ${time("900100")}, 1002, DATE '2024-01-27'),
           | (60, ${time("900200")}, ${time("900200")}, 1003, DATE '2024-01-28'),
           | (61, ${time("900300")}, ${time("900300")}, 1004, DATE '2024-01-28'),
           | (12, ${time("-900000")}, ${time("-900000")}, 1005, DATE '2023-11-01')""".stripMargin)
    sql(s"""INSERT INTO ${p}_int_engagement_eligible_active_raw VALUES
           | (60, 'observed', 3, 'path-17', 'cust-10', 2.5, 'member'),
           | (61, 'reported', NULL, 'path-16', 'cust-11', 1.5, 'admin')""".stripMargin)
    sql(
      s"UPDATE ${p}_int_engagement_eligible_active_raw SET activity_mode = 'reported' WHERE engagement_registry_key = 8"
    )
    sql(
      s"""INSERT INTO ${p}_stg_engagement_product_history_raw VALUES
           | ('path-3', 'V4', 'EXPRESS', ${time("90000")}), ('path-16', 'V1', 'BASIC', ${time("90000")}),
           | ('path-5', 'V2', 'STANDARD', ${time("90000")}), ('path-30', 'V1', 'BASIC', ${time("90000")})""".stripMargin
    )
    sql(s"INSERT INTO ${p}_stg_customer_preference_history_raw VALUES ('tablet', 'sku3'), ('mobile', 'sku2')")
    sql(s"""UPDATE ${p}_dim_household_raw
           |SET household_type = CASE WHEN household_id = 3 THEN 'family' ELSE household_type END""".stripMargin)
    sql(s"INSERT INTO ${p}_dim_household_raw VALUES (9, 109, 'single')")
    sql(s"INSERT INTO ${p}_int_customer_profile_raw VALUES ('cust-10', 'desktop', 'sku2', 100, 200, 'android')")
    sql(s"INSERT INTO ${p}_int_customer_policy_latest_raw VALUES ('cust-8', 'gold')")
    sql(s"""INSERT INTO ${p}_int_channel_status_latest_raw VALUES
           | (1001, 'ready', NULL, 'off'), (1003, 'off', 'ready', 'off'), (7, 'notready', NULL, 'off')""".stripMargin)
    if (hist) {
      sql(s"INSERT INTO ${p}_int_engagement_order_line_counts_raw VALUES ('path-14', 42), ('path-17', 7)")
      sql(s"""INSERT INTO ${p}_int_hist_raw_engagement_status_raw VALUES
             | (4, DATE '2024-01-27', ${time("900000")}, ${time("900000")}, 2001),
             | (60, DATE '2024-01-28', NULL, ${time("900200")}, 2002),
             | (61, DATE '2024-01-26', ${time("900300")}, ${time("900300")}, 2003)""".stripMargin)
    }
  }

  private def run(p: String, hist: Boolean): Unit = {
    val mirrors = inputs(hist).map { case (name, columns, rows) =>
      sql(s"CREATE TABLE ${p}_${name}_raw ($columns) USING DELTA")
      sql(s"INSERT INTO ${p}_${name}_raw $rows")
      val names = spark.table(s"${p}_${name}_raw").columns.mkString(", ")
      sql(s"CREATE MATERIALIZED VIEW ${p}_$name AS SELECT $names FROM ${p}_${name}_raw")
      s"${p}_$name"
    }
    val view = s"${p}_int_${if (hist) "hist" else "pit"}_active_28d"
    val models = (derived(p) ++ (if (hist) histDerived(p) else Nil)).map { case (n, q) =>
      s"${p}_$n" -> q
    } :+
      (view -> active(p, hist))
    models.foreach { case (name, q) => sql(s"CREATE MATERIALIZED VIEW $name $strict AS $q") }
    batch(p, hist)
    mirrors.foreach(refreshMv)
    models.foreach { case (name, q) =>
      withClue(s"$name: ") {
        refreshMv(name)
        assertMvCorrect(name, q)
      }
    }
  }

  it("PIT: refreshes a batch that changes every input") {
    run("sab_pit", hist = false)
  }

  it("HIST: refreshes a batch that changes every input") {
    run("sab_hist", hist = true)
  }
}
