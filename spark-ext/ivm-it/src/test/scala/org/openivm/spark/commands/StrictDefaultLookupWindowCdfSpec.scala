package org.openivm.spark.commands

import org.apache.spark.sql.Row
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** The IVM-DS PIT and HIST active views over dimensions with a default row. A missing
  * lookup evaluates its COALESCE key to that default, so a changed default row reaches
  * every owner without the lookup, as well as those that match it.
  */
class StrictDefaultLookupWindowCdfSpec extends IvmParitySpecBase("strict-default-lookup") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")
  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') REFRESH POLICY INCREMENTAL STRICT"
  private val day                   = "TRY_CAST('2024-01-07' AS DATE)"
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
       |    WHEN ms.store_eligibility IN ('ready', 'notready')
       |    THEN 1
       |    WHEN ms.catalog_eligibility IN ('ready', 'notready')
       |    THEN 1
       |    WHEN ms.web_eligibility IN ('ready', 'notready')
       |    THEN 1
       |    ELSE 0
       |  END AS BOOLEAN) AS is_evaluated""".stripMargin
  }

  private def pitInput(p: String): String =
    s"""(
       |  SELECT
       |    x.engagement_registry_key,
       |    x.assessment_key
       |  FROM (
       |    SELECT
       |      csr.engagement_registry_key,
       |      csr.assessment_key,
       |      ROW_NUMBER() OVER (
       |        PARTITION BY csr.engagement_registry_key
       |        ORDER BY COALESCE(csr.observation_time, csr.ingestion_time) DESC, csr.assessment_key DESC
       |      ) AS rn
       |    FROM (
       |      SELECT
       |        isf.engagement_registry_key,
       |        isf.observation_time,
       |        isf.ingestion_time,
       |        isf.assessment_key
       |      FROM ${p}_stg_engagement_status_events AS isf
       |      INNER JOIN ${p}_int_engagement_eligible_active AS ei
       |        ON isf.engagement_registry_key = ei.engagement_registry_key
       |      WHERE
       |        ei.activity_mode = 'observed'
       |        AND isf.event_date >= $day + INTERVAL '-6' DAY
       |        AND isf.event_date <= $day
       |      UNION ALL
       |      SELECT
       |        isf.engagement_registry_key,
       |        isf.observation_time,
       |        isf.ingestion_time,
       |        isf.assessment_key
       |      FROM ${p}_stg_engagement_status_events AS isf
       |      INNER JOIN ${p}_int_engagement_eligible_active AS ei
       |        ON isf.engagement_registry_key = ei.engagement_registry_key
       |      WHERE
       |        ei.activity_mode = 'reported'
       |        AND CAST(isf.observation_time AS DATE) >= $day + INTERVAL '-6' DAY
       |        AND CAST(isf.observation_time AS DATE) <= $day
       |    ) AS csr
       |  ) AS x
       |  WHERE
       |    x.rn = 1
       |) AS lis""".stripMargin

  private def histInput(p: String): String =
    s"""(
       |  SELECT
       |    report_as_of_date,
       |    engagement_registry_key,
       |    assessment_key
       |  FROM (
       |    SELECT
       |      csr.report_as_of_date,
       |      csr.engagement_registry_key,
       |      csr.assessment_key,
       |      ROW_NUMBER() OVER (
       |        PARTITION BY csr.report_as_of_date, csr.engagement_registry_key
       |        ORDER BY COALESCE(csr.observation_time, csr.ingestion_time) DESC, csr.assessment_key DESC
       |      ) AS rn
       |    FROM ${p}_int_hist_active_candidates_7d AS csr
       |  ) AS ranked
       |  WHERE
       |    rn = 1
       |) AS lis""".stripMargin

  // The public int_pit_active_7d and int_hist_active_7d with the report date substituted.
  private def query(p: String, hist: Boolean): String = {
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

  private def versionLatest(p: String): String =
    s"""SELECT engagement_path_norm, product_version, product_tier FROM (
       |  SELECT ivd.engagement_path AS engagement_path_norm, ivd.product_version, ivd.product_tier,
       |    ROW_NUMBER() OVER (PARTITION BY ivd.engagement_path ORDER BY ivd.effective_start DESC) AS rn
       |  FROM ${p}_stg_engagement_product_history AS ivd
       |) AS ranked
       |WHERE rn = 1""".stripMargin

  private def tierDim(p: String): String =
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
       |      ORDER BY CASE WHEN product_tier = 'UNKNOWN' THEN 0 ELSE 1 END NULLS FIRST, product_tier NULLS FIRST
       |    ) AS INT) AS product_tier_key, product_tier AS product_tier
       |  FROM editions_deduped
       |)
       |SELECT product_tier_key, product_tier FROM ranked""".stripMargin

  private def versionDim(p: String): String =
    s"""WITH ranked AS (
       |  SELECT TRY_CAST(ROW_NUMBER() OVER (ORDER BY is_default DESC, product_version NULLS FIRST) AS INT)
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
       |SELECT product_version_key, product_version FROM ranked""".stripMargin

  // The public dimension without the DuckDB-only global regular expression flag.
  private def preferenceDim(p: String): String =
    s"""WITH normalized AS (
       |  SELECT TRUE AS is_default, 'unknown' AS preference_type, 'Unknown' AS preference_sku,
       |    LOWER('unknown' || '_' || 'Unknown') AS preference_name
       |  UNION ALL
       |  SELECT FALSE AS is_default, clean_os.preference_type, clean_os.preference_sku,
       |    LOWER(COALESCE(clean_os.preference_type, '') || '_' || COALESCE(clean_os.preference_sku, ''))
       |      AS preference_name
       |  FROM (
       |    SELECT COALESCE(NULLIF(TRIM(preference_type), ''), 'unknown') AS preference_type,
       |      COALESCE(NULLIF(TRIM(preference_sku), ''), 'Unknown') AS preference_sku
       |    FROM ${p}_stg_customer_preference_history
       |  ) AS clean_os
       |), deduped AS (
       |  SELECT preference_name, preference_type, preference_sku, is_default,
       |    ROW_NUMBER() OVER (
       |      PARTITION BY preference_name
       |      ORDER BY is_default DESC, preference_type NULLS FIRST, preference_sku NULLS FIRST
       |    ) AS rn
       |  FROM normalized
       |), final AS (
       |  SELECT TRY_CAST(ROW_NUMBER() OVER (
       |      ORDER BY is_default DESC, preference_type NULLS FIRST, preference_sku NULLS FIRST
       |    ) AS INT) AS preference_key, preference_name, preference_type, preference_sku
       |  FROM deduped WHERE rn = 1
       |)
       |SELECT preference_key, preference_name, preference_type, preference_sku FROM final""".stripMargin

  private def consumer(source: String): String =
    s"""SELECT product_tier_key, product_version_key, preference_key, COUNT(*) AS n,
       |  MIN(engagement_registry_key) AS first_engagement FROM $source
       |GROUP BY product_tier_key, product_version_key, preference_key""".stripMargin

  private final class Fixture(val p: String, val view: String, val sql: String, val parents: Seq[String])

  private def setup(
      p: String,
      hist: Boolean,
      publicDims: Boolean,
      edit: String => String = identity,
      extra: Seq[(String, String, String)] = Nil
  ): Fixture = {
    val parents = scala.collection.mutable.ArrayBuffer.empty[String]
    def input(name: String, columns: String, rows: String): Unit = {
      sql(s"CREATE TABLE ${p}_${name}_raw ($columns) USING DELTA")
      sql(s"INSERT INTO ${p}_${name}_raw $rows")
      val names = spark.table(s"${p}_${name}_raw").columns.mkString(", ")
      sql(s"CREATE MATERIALIZED VIEW ${p}_$name AS SELECT $names FROM ${p}_${name}_raw")
      parents += s"${p}_$name"
    }
    def derived(name: String, body: String): Unit = {
      sql(s"CREATE MATERIALIZED VIEW ${p}_$name AS $body")
      parents += s"${p}_$name"
    }
    input(
      "stg_engagement_status_events",
      "engagement_registry_key INT, observation_time TIMESTAMP, ingestion_time TIMESTAMP, assessment_key INT, " +
        "event_date DATE",
      s"""SELECT CAST(id % 200 AS INT), CASE WHEN id % 7 = 0 THEN NULL ELSE ${time("id * 997")} END,
         | ${time("id * 997 + 60")}, CAST(id AS INT), DATE '2024-01-07' - CAST(id % 9 AS INT)
         |FROM range(600)""".stripMargin
    )
    input(
      "int_engagement_eligible_active",
      "engagement_registry_key INT, activity_mode STRING, household_id INT, engagement_path STRING, " +
        "customer_path STRING, allocated_units DOUBLE, service_role STRING",
      """SELECT CAST(id AS INT), CASE WHEN id % 3 = 0 THEN 'reported' ELSE 'observed' END,
        | CASE WHEN id % 11 = 0 THEN NULL ELSE CAST(id % 9 AS INT) END, concat('path-', id % 25),
        | concat('cust-', id % 15), CAST(id AS DOUBLE) / 4, CASE WHEN id % 4 = 0 THEN 'admin' ELSE 'member' END
        |FROM range(200)""".stripMargin
    )
    input(
      "dim_household",
      "household_id INT, household_key INT, household_type STRING",
      """SELECT CAST(id AS INT), CAST(id + 100 AS INT), CASE WHEN id % 2 = 0 THEN 'family' ELSE 'single' END
        |FROM range(7) UNION ALL SELECT -2147483648, 1, 'Unknown'""".stripMargin
    )
    input(
      "int_customer_profile",
      "customer_path STRING, preference_type STRING, preference_sku STRING, parent_capacity INT, " +
        "parent_limit INT, reported_platform STRING",
      """SELECT concat('cust-', id), CASE id % 4 WHEN 0 THEN NULL WHEN 1 THEN 'mobile' WHEN 2 THEN 'desktop'
        |  ELSE 'unknown' END, CASE id % 3 WHEN 0 THEN NULL WHEN 1 THEN 'Unknown' ELSE 'sku2' END,
        | CAST(id * 10 AS INT), CAST(id * 20 AS INT), CASE WHEN id % 2 = 0 THEN 'ios' END
        |FROM range(10)""".stripMargin
    )
    input(
      "int_customer_policy_latest",
      "customer_path_norm STRING, policy_type STRING",
      "SELECT concat('cust-', id), CASE WHEN id % 2 = 0 THEN 'gold' ELSE 'silver' END FROM range(8)"
    )
    input(
      "int_channel_status_latest",
      "assessment_key INT, store_eligibility STRING, catalog_eligibility STRING, web_eligibility STRING",
      """SELECT CAST(id AS INT), CASE id % 3 WHEN 0 THEN 'ready' WHEN 1 THEN 'notready' ELSE 'off' END,
        | CASE WHEN id % 4 = 0 THEN 'ready' END, CASE WHEN id % 5 = 0 THEN 'notready' ELSE 'off' END
        |FROM range(0, 600, 2)""".stripMargin
    )
    if (hist) {
      input(
        "int_engagement_order_line_counts",
        "engagement_path_norm STRING, order_line_count BIGINT",
        "SELECT concat('path-', id), id * 3 FROM range(21)"
      )
      input(
        "int_hist_active_candidates_7d",
        "report_as_of_date DATE, engagement_registry_key INT, observation_time TIMESTAMP, " +
          "ingestion_time TIMESTAMP, assessment_key INT",
        s"""SELECT DATE '2024-01-05' + CAST(id % 3 AS INT), CAST(id % 200 AS INT),
           | CASE WHEN id % 5 = 0 THEN NULL ELSE ${time("id * 613")} END, ${time("id * 613 + 30")}, CAST(id AS INT)
           |FROM range(900)""".stripMargin
      )
    }
    if (publicDims) {
      // Each engagement path has a version history; the dimensions derive from the same history.
      input(
        "stg_engagement_product_history",
        "engagement_path STRING, product_version STRING, product_tier STRING, effective_start TIMESTAMP",
        s"""SELECT concat('path-', id % 18), CASE id % 5 WHEN 0 THEN NULL WHEN 1 THEN 'V1' WHEN 2 THEN 'V2'
           |  WHEN 3 THEN 'UNKNOWN' ELSE 'V3' END, CASE id % 6 WHEN 0 THEN NULL WHEN 1 THEN 'UNKNOWN'
           |  WHEN 2 THEN 'BASIC' WHEN 3 THEN 'STANDARD' WHEN 4 THEN 'PREMIUM' ELSE 'ONLINE' END,
           | ${time("id * 101")} FROM range(36)""".stripMargin
      )
      input(
        "stg_customer_preference_history",
        "preference_type STRING, preference_sku STRING",
        "VALUES ('mobile', 'sku2'), ('desktop', 'Unknown'), (' ', 'sku2'), ('mobile', NULL), ('mobile', 'Unknown')"
      )
      derived("int_engagement_version_latest", versionLatest(p))
      derived("dim_product_tier", tierDim(p))
      derived("dim_product_version", versionDim(p))
      derived("dim_customer_preference", preferenceDim(p))
    } else {
      input(
        "int_engagement_version_latest",
        "engagement_path_norm STRING, product_version STRING, product_tier STRING",
        """SELECT concat('path-', id), CASE id % 5 WHEN 0 THEN NULL WHEN 1 THEN 'V1' WHEN 2 THEN 'V2'
          |  WHEN 3 THEN 'UNKNOWN' ELSE 'V3' END, CASE id % 6 WHEN 0 THEN NULL WHEN 1 THEN 'UNKNOWN'
          |  WHEN 2 THEN 'BASIC' WHEN 3 THEN 'STANDARD' WHEN 4 THEN 'PREMIUM' ELSE 'ONLINE' END
          |FROM range(18)""".stripMargin
      )
      input(
        "dim_product_tier",
        "product_tier_key INT, product_tier STRING",
        "VALUES (1, 'UNKNOWN'), (2, 'BASIC'), (3, 'ONLINE'), (4, 'PREMIUM'), (5, 'STANDARD')"
      )
      input(
        "dim_product_version",
        "product_version_key INT, product_version STRING",
        "VALUES (1, 'UNKNOWN'), (2, 'V1'), (3, 'V2'), (4, 'V3')"
      )
      input(
        "dim_customer_preference",
        "preference_key INT, preference_name STRING, preference_type STRING, preference_sku STRING",
        """VALUES (1, 'unknown_unknown', 'unknown', 'Unknown'), (2, 'desktop_sku2', 'desktop', 'sku2'),
          | (3, 'mobile_unknown', 'mobile', 'Unknown'), (4, 'mobile_sku2', 'mobile', 'sku2'),
          | (5, 'unknown_sku2', 'unknown', 'sku2')""".stripMargin
      )
    }
    extra.foreach { case (name, columns, rows) => input(name, columns, rows) }
    val view = if (hist) s"${p}_int_hist_active_7d" else s"${p}_int_pit_active_7d"
    val q    = edit(query(p, hist))
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $q")
    sql(s"CREATE MATERIALIZED VIEW ${p}_consumer AS ${consumer(view)}")
    new Fixture(p, view, q, parents.toSeq)
  }

  private def refreshView(f: Fixture): Row = {
    f.parents.foreach(refreshMv)
    sql(s"REFRESH MATERIALIZED VIEW ${f.view} EXPECT QUERY HASH '$hash' IF EXISTS").head()
  }

  // Rows of the view whose engagement reaches the default row of a dimension.
  private def defaultOwners(f: Fixture, predicate: String): Long =
    spark
      .sql(s"""SELECT * FROM ${f.view} WHERE engagement_registry_key IN (
              |  SELECT ei.engagement_registry_key FROM ${f.p}_int_engagement_eligible_active AS ei
              |  LEFT JOIN ${f.p}_int_engagement_version_latest AS iv ON ei.engagement_path = iv.engagement_path_norm
              |  LEFT JOIN ${f.p}_int_customer_profile AS mh ON ei.customer_path = mh.customer_path
              |  WHERE $predicate)""".stripMargin)
      .count()

  private val tierDefault    = "COALESCE(iv.product_tier, 'UNKNOWN') = 'UNKNOWN'"
  private val versionDefault = "COALESCE(iv.product_version, 'UNKNOWN') = 'UNKNOWN'"
  private val preferenceDefault =
    "COALESCE(mh.preference_type, 'unknown') = 'unknown' AND COALESCE(mh.preference_sku, 'Unknown') = 'Unknown'"

  private def assertReplay(f: Fixture, start: Long): Unit = {
    val path     = mvDataLocation(f.view)
    val previous = spark.read.format("delta").option("versionAsOf", start).load(path)
    val current  = spark.read.format("delta").load(path)
    if (mvDataVersion(f.view) > start) {
      val feed =
        spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", start + 1).load(path)
      def images(kinds: String) = feed.where(s"_change_type IN ($kinds)").selectExpr(current.columns.toSeq: _*)
      val added                 = previous.union(images("'insert','update_postimage'"))
      val removed               = current.union(images("'delete','update_preimage'"))
      added.exceptAll(removed).count() shouldBe 0L
      removed.exceptAll(added).count() shouldBe 0L
    } else {
      previous.exceptAll(current).count() shouldBe 0L
      current.exceptAll(previous).count() shouldBe 0L
    }
    refreshMv(s"${f.p}_consumer")
    assertMvCorrect(s"${f.p}_consumer", consumer(s"(${f.sql}) AS v"))
  }

  private def profileSteps(row: Row): Map[String, String] =
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.refreshId == row.getAs[String]("refresh_id"))
      .map(s => s.stepName -> s.detail)
      .toMap

  /** Refresh incrementally, compare the view, its signed CDF and its consumer, and return its profile steps. */
  private def refresh(f: Fixture, bound: Option[String] = None): Map[String, String] = {
    val start = mvDataVersion(f.view)
    val row   = refreshView(f)
    row.getAs[String]("outcome") shouldBe "incremental_executed"
    row.getAs[String]("reason") shouldBe "window_partition_keys"
    assertMvCorrect(f.view, f.sql)
    assertReplay(f, start)
    val steps = profileSteps(row)
    val scope = steps.getOrElse("window_execution_scope", "")
    bound.foreach { predicate =>
      val owners = defaultOwners(f, predicate)
      val total  = spark.table(f.view).count()
      withClue(s"$scope of $total rows: ") {
        owners should be < total
        scope should endWith(s";selected_rows=$owners")
      }
    }
    steps
  }

  // The ranked inputs and the lookups whose byte-identical images were netted before key discovery.
  private def routes(f: Fixture, steps: Map[String, String]): Map[String, Set[String]] =
    steps
      .get("window_lookup_net")
      .toSeq
      .flatMap(_.split(';'))
      .map { part =>
        val Array(key, names) = part.split("=", 2)
        key -> names.split(',').filter(_.nonEmpty).map(_.split('.').last.stripPrefix(s"${f.p}_")).toSet
      }
      .toMap

  private def refuses(f: Fixture, reason: String): Unit = {
    val start = mvDataVersion(f.view)
    val error = intercept[Exception](refreshView(f))
    Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString(" | ") should
      include(reason)
    mvDataVersion(f.view) shouldBe start
  }

  private def defaultChanges(f: Fixture, dims: Seq[(String, String)]): String = {
    val starts = dims.map { case (dim, _) => dim -> mvDataVersion(s"${f.p}_$dim") }
    f.parents.foreach(refreshMv)
    starts
      .zip(dims)
      .map { case ((dim, start), (_, predicate)) =>
        if (mvDataVersion(s"${f.p}_$dim") == start) s"$dim unchanged"
        else {
          val feed = spark.read
            .format("delta")
            .option("readChangeFeed", "true")
            .option("startingVersion", start + 1)
            .load(mvDataLocation(s"${f.p}_$dim"))
          def kinds(rows: org.apache.spark.sql.DataFrame) =
            rows.groupBy("_change_type").count().collect().map(r => s"${r.getString(0)}=${r.getLong(1)}").sorted
          s"$dim default[${kinds(feed.where(predicate)).mkString(",")}] all[${kinds(feed).mkString(",")}]"
        }
      }
      .mkString("; ")
  }

  private def noting[T](note: String)(body: => T): T =
    try body
    catch { case e: Exception => fail(note, e) }

  private val publicDefaults = Seq(
    "dim_product_tier"        -> "product_tier = 'UNKNOWN'",
    "dim_product_version"     -> "product_version = 'UNKNOWN'",
    "dim_customer_preference" -> "preference_type = 'unknown' AND preference_sku = 'Unknown'"
  )

  // A history change refreshes the public dimensions, which republish every row, the default included.
  private def republished(f: Fixture): Unit = {
    val p    = f.p
    val hist = f.view.endsWith("int_hist_active_7d")
    val ranked =
      if (hist) Set("int_hist_active_candidates_7d")
      else Set("stg_engagement_status_events", "int_engagement_eligible_active")
    // Only the lookups keyed by an absent lookup's default are netted.
    val defaulted = Set("dim_product_tier", "dim_product_version", "dim_customer_preference")
    // Existing values for a path no engagement has change no lookup row, yet the dimensions republish
    // every row, the default included. Their netted images select no owner and the view writes nothing.
    sql(s"INSERT INTO ${p}_stg_engagement_product_history_raw VALUES ('path-30', 'V1', 'BASIC', ${time("-5")})")
    sql(s"INSERT INTO ${p}_stg_customer_preference_history_raw VALUES ('mobile', 'sku2')")
    val written   = mvDataVersion(f.view)
    val republish = defaultChanges(f, publicDefaults)
    publicDefaults.foreach { case (dim, _) => republish should include(s"$dim default[delete=1,insert=1]") }
    val restamp = withClue(s"restamp: $republish: ")(refresh(f))
    restamp.get("window_execution_scope") shouldBe Some("scope=affected_partitions;changed_keys=0;selected_rows=0")
    routes(f, restamp) shouldBe Map("ranked" -> ranked, "netted" -> defaulted)
    mvDataVersion(f.view) shouldBe written

    // A history row older than the winner republishes only its path's latest version, with the same values.
    // That lookup is keyed by the engagement itself, so the default netting leaves it out, but its images
    // cancel (#544): they select no owner and the view writes nothing.
    sql(s"INSERT INTO ${p}_stg_engagement_product_history_raw VALUES ('path-4', 'V1', 'BASIC', ${time("-5")})")
    val latest = "int_engagement_version_latest" -> "engagement_path_norm = 'path-4'"
    val older  = defaultChanges(f, publicDefaults :+ latest)
    older should include("int_engagement_version_latest default[delete=1,insert=1]")
    val restated = withClue(s"older row: $older: ") {
      val start = mvDataVersion(f.view)
      val row   = refreshView(f)
      row.getAs[String]("outcome") shouldBe "runtime_empty_delta_skip"
      row.getAs[String]("reason") shouldBe null
      assertMvCorrect(f.view, f.sql)
      assertReplay(f, start)
      profileSteps(row)
    }
    restated.getOrElse("runtime_empty_delta_skip", "") should endWith(";signal=limit1_empty")
    restated.get("window_execution_scope") shouldBe None
    restated.get("window_lookup_net") shouldBe None
    mvDataVersion(f.view) shouldBe written

    // Existing values only: a later version for some paths, with known tiers and versions.
    sql(s"""INSERT INTO ${p}_stg_engagement_product_history_raw VALUES
           | ('path-4', 'V2', 'BASIC', ${time("90000")}), ('path-7', NULL, NULL, ${time("90000")}),
           | ('path-9', 'UNKNOWN', 'STANDARD', ${time("90000")})""".stripMargin)
    sql(s"INSERT INTO ${p}_stg_customer_preference_history_raw VALUES ('mobile', 'sku2')")
    val same = withClue(s"same values: ${defaultChanges(f, publicDefaults)}: ") {
      refresh(f, Some("ei.engagement_path IN ('path-4', 'path-7', 'path-9')"))
    }
    routes(f, same) shouldBe Map("ranked" -> ranked, "netted" -> defaulted)

    // New tiers, versions and preferences renumber every later key, but not the defaults.
    val later = time("95000")
    sql(s"""INSERT INTO ${p}_stg_engagement_product_history_raw VALUES
           | ('path-2', 'V5', 'EXPRESS', $later), ('path-11', 'V6', 'EVALUATION', $later)""".stripMargin)
    sql(s"INSERT INTO ${p}_stg_customer_preference_history_raw VALUES ('desktop', 'sku9'), ('tablet', NULL)")
    noting(s"new values: ${defaultChanges(f, publicDefaults)}")(refresh(f))

    // Owners change with the history: a new winner, an eligibility mode, a channel and a household.
    // A household is keyed by the eligible engagement itself, so its feed is never netted.
    sql(s"""INSERT INTO ${p}_stg_engagement_status_events_raw VALUES
           | (4, ${time("500000")}, ${time("500000")}, 900, DATE '2024-01-07')""".stripMargin)
    if (hist)
      sql(s"""INSERT INTO ${p}_int_hist_active_candidates_7d_raw VALUES
             | (DATE '2024-01-06', 4, ${time("500000")}, ${time("500000")}, 903)""".stripMargin)
    sql(
      s"UPDATE ${p}_int_engagement_eligible_active_raw SET activity_mode = 'reported' WHERE engagement_registry_key = 8"
    )
    sql(s"UPDATE ${p}_int_channel_status_latest_raw SET store_eligibility = 'ready' WHERE assessment_key = 8")
    sql(s"UPDATE ${p}_dim_household_raw SET household_type = 'family' WHERE household_id = 1")
    sql(s"INSERT INTO ${p}_stg_engagement_product_history_raw VALUES ('path-3', 'V7', 'ONLINE', ${time("99000")})")
    val owners = noting(s"owners and values: ${defaultChanges(f, publicDefaults)}")(refresh(f))
    routes(f, owners) shouldBe Map("ranked" -> ranked, "netted" -> Set("dim_product_tier", "dim_product_version"))
  }

  private def defaults(f: Fixture): Unit = {
    val p = f.p
    // The default changes, is removed and is restored; nothing else changes.
    sql(s"UPDATE ${p}_dim_product_tier_raw SET product_tier_key = 18 WHERE product_tier = 'UNKNOWN'")
    refresh(f, Some(tierDefault))
    sql(s"DELETE FROM ${p}_dim_product_version_raw WHERE product_version = 'UNKNOWN'")
    refresh(f, Some(versionDefault))
    sql(s"INSERT INTO ${p}_dim_product_version_raw VALUES (9, 'UNKNOWN')")
    refresh(f, Some(versionDefault))
    sql(s"""UPDATE ${p}_dim_customer_preference_raw SET preference_key = 19
           |WHERE preference_type = 'unknown' AND preference_sku = 'Unknown'""".stripMargin)
    refresh(f, Some(preferenceDefault))

    // Owners gain and lose the lookup with the default change: a version disappears, an unmatched path
    // gains one, a path gets a second version, a winner moves and a winner gets an identical copy.
    sql(s"DELETE FROM ${p}_int_engagement_version_latest_raw WHERE engagement_path_norm = 'path-3'")
    sql(s"""INSERT INTO ${p}_int_engagement_version_latest_raw VALUES ('path-20', 'V2', 'BASIC'),
           | ('path-5', 'V1', NULL)""".stripMargin)
    sql(s"UPDATE ${p}_dim_product_tier_raw SET product_tier_key = 17 WHERE product_tier = 'UNKNOWN'")
    sql(s"""INSERT INTO ${p}_stg_engagement_status_events_raw VALUES
           | (7, ${time("500000")}, ${time("500000")}, 901, DATE '2024-01-07')""".stripMargin)
    sql(s"""INSERT INTO ${p}_stg_engagement_status_events_raw
           |SELECT * FROM ${p}_stg_engagement_status_events_raw WHERE assessment_key = 409""".stripMargin)
    if (f.view.endsWith("int_hist_active_7d"))
      sql(s"""INSERT INTO ${p}_int_hist_active_candidates_7d_raw VALUES
             | (DATE '2024-01-06', 7, ${time("500000")}, ${time("500000")}, 902)""".stripMargin)
    refresh(f)
  }

  it("PIT: refreshed public dimensions") {
    republished(setup("sdl_pitpub", hist = false, publicDims = true))
  }

  it("HIST: refreshed public dimensions") {
    republished(setup("sdl_histpub", hist = true, publicDims = true))
  }

  it("PIT: a changed, removed or restored default reads only its owners") {
    defaults(setup("sdl_pitdef", hist = false, publicDims = false))
  }

  it("HIST: a changed, removed or restored default reads only its owners") {
    defaults(setup("sdl_histdef", hist = true, publicDims = false))
  }

  it("refuses a default it cannot bound, before writing") {
    // A residual ON predicate can null-extend an owner whose key matches.
    val residual = setup(
      "sdl_residual",
      hist = false,
      publicDims = false,
      _.replace(
        "ON ei.engagement_path = iv.engagement_path_norm",
        "ON ei.engagement_path = iv.engagement_path_norm AND iv.product_version <> ei.service_role"
      )
    )
    sql("UPDATE sdl_residual_dim_product_tier_raw SET product_tier_key = 18 WHERE product_tier = 'UNKNOWN'")
    refuses(residual, "Residual lookup predicate")
  }

  it("bounds a default keyed by the ranked winner through the rank's input") {
    // The rank's input holds every key a winner can, so it bounds the owners that have no lookup row.
    val ranked = setup(
      "sdl_ranked",
      hist = true,
      publicDims = false,
      q =>
        q.replace(
          "  ms.store_eligibility,\n",
          "  ms.store_eligibility,\n  COALESCE(dcs.status_key, 1) AS status_key,\n"
        ) +
          "\nLEFT JOIN sdl_ranked_dim_channel_status AS dcs\n  ON COALESCE(ms.store_eligibility, 'unknown') = dcs.status",
      Seq(
        (
          "dim_channel_status",
          "status_key INT, status STRING",
          "VALUES (1, 'unknown'), (2, 'ready'), (3, 'notready')"
        )
      )
    )
    sql("UPDATE sdl_ranked_dim_channel_status_raw SET status_key = 8 WHERE status = 'unknown'")
    refresh(ranked)
  }
}
