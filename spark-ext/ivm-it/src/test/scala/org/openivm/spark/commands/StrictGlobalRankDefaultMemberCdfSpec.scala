package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StrictGlobalRankDefaultMemberCdfSpec extends IvmParitySpecBase("strict-global-rank") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")
  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  // A constant default member ranks first by is_default DESC; the dedupe and the
  // global key follow the dim_customer_preference model.
  private def define(p: String, global: String): String =
    s"""WITH normalized AS (
      | SELECT TRUE AS is_default, 'unknown' AS preference_type, 'Unknown' AS preference_sku,
      |  LOWER('unknown' || '_' || 'Unknown') AS preference_name
      | UNION ALL
      | SELECT FALSE AS is_default, c.preference_type, c.preference_sku,
      |  LOWER(COALESCE(c.preference_type, '') || '_' || COALESCE(c.preference_sku, '')) AS preference_name
      | FROM (
      |  SELECT COALESCE(NULLIF(TRIM(preference_type), ''), 'unknown') AS preference_type,
      |   COALESCE(NULLIF(TRIM(preference_sku), ''), 'Unknown') AS preference_sku
      |  FROM ${p}_stage
      | ) AS c
      |), deduped AS (
      | SELECT preference_name, preference_type, preference_sku, is_default,
      |  ROW_NUMBER() OVER (PARTITION BY preference_name
      |   ORDER BY is_default DESC, preference_type NULLS FIRST, preference_sku NULLS FIRST) AS rn
      | FROM normalized
      |), final AS (
      | SELECT TRY_CAST(ROW_NUMBER() OVER (
      |   ORDER BY is_default $global, preference_type NULLS FIRST, preference_sku NULLS FIRST, preference_name)
      |   AS INT) AS preference_key,
      |  preference_name, preference_type, preference_sku
      | FROM deduped WHERE rn = 1
      |)
      |SELECT preference_key, preference_name, preference_type, preference_sku FROM final""".stripMargin
  private val query = define("sgr", "DESC")
  private val child = "SELECT preference_key, preference_name FROM sgr_dim WHERE preference_key > 1"

  private def cdfExact(view: String, start: Long): Unit = {
    val path     = mvDataLocation(view)
    val previous = spark.read.format("delta").option("versionAsOf", start).load(path)
    val current  = spark.read.format("delta").load(path)
    if (mvDataVersion(view) == start) {
      current.exceptAll(previous).count() shouldBe 0L
      previous.exceptAll(current).count() shouldBe 0L
      return
    }
    val feed =
      spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", start + 1).load(path)
    def images(kinds: String) = feed.where(s"_change_type IN ($kinds)").selectExpr(current.columns.toSeq: _*)
    val added                 = previous.union(images("'insert','update_postimage'"))
    val removed               = current.union(images("'delete','update_preimage'"))
    added.exceptAll(removed).count() shouldBe 0L
    removed.exceptAll(added).count() shouldBe 0L
  }

  private def refresh(copiesOnly: Boolean = false): Unit = {
    refreshMv("sgr_stage")
    val start = mvDataVersion("sgr_dim")
    val row   = sql(s"REFRESH MATERIALIZED VIEW sgr_dim EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") shouldBe "incremental_executed"
    row.getAs[String]("reason") shouldBe "window_partition_keys"
    if (copiesOnly) {
      mvDataVersion("sgr_dim") shouldBe start
      val steps = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == row.getAs[String]("refresh_id"))
      steps.exists(_.detail.contains("scope=stable_membership")) shouldBe true
      steps.exists(_.stepName == "window_ordinal_suffix") shouldBe false
    }
    assertMvCorrect("sgr_dim", query)
    cdfExact("sgr_dim", start)
    val childStart = mvDataVersion("sgr_child")
    refreshMv("sgr_child")
    assertMvCorrect("sgr_child", child)
    cdfExact("sgr_child", childStart)
  }

  it("keeps an outer presentation sort separate from the rank order") {
    sql("CREATE TABLE sgs_hist (preference_type STRING, preference_sku STRING) USING DELTA")
    sql("INSERT INTO sgs_hist VALUES ('email','A'),('sms','B')")
    sql("CREATE MATERIALIZED VIEW sgs_stage AS SELECT * FROM sgs_hist")
    val ordered = define("sgs", "DESC") + " SORT BY preference_key DESC"
    sql(s"CREATE MATERIALIZED VIEW sgs_dim $strict AS $ordered")
    sql("INSERT INTO sgs_hist VALUES ('chat','X')")
    refreshMv("sgs_stage")
    val row = sql(s"REFRESH MATERIALIZED VIEW sgs_dim EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("reason") shouldBe "window_partition_keys"
    assertMvCorrect("sgs_dim", ordered)
  }

  it("keeps the default member first while keys enter, leave and change winners") {
    sql("CREATE TABLE sgr_hist (preference_type STRING, preference_sku STRING) USING DELTA")
    sql("""INSERT INTO sgr_hist VALUES ('email','A'),('email','B'),('phone','A'),('sms','C'),('sms','C'),
          |(' ','x'),('unknown','Unknown'),('web',NULL)""".stripMargin)
    sql("CREATE MATERIALIZED VIEW sgr_stage AS SELECT preference_type, preference_sku FROM sgr_hist")
    sql(s"CREATE MATERIALIZED VIEW sgr_dim $strict AS $query")
    sql(s"CREATE MATERIALIZED VIEW sgr_child AS $child")

    // A new key early in the order shifts every following rank.
    sql("INSERT INTO sgr_hist VALUES ('chat','Z')")
    refresh()
    // Removing a key closes the gap; the default member keeps rank 1.
    sql("DELETE FROM sgr_hist WHERE preference_type = 'phone'")
    refresh()
    // Copies of both regular and nullable keys cannot move any rank.
    sql("INSERT INTO sgr_hist VALUES ('email','A'),('web',NULL)")
    refresh(copiesOnly = true)
    // Different raw spellings normalize to the same name: the winner changes.
    sql("INSERT INTO sgr_hist VALUES ('EMAIL','a')")
    refresh()
    // A key after every existing one leaves the prefix untouched.
    sql("INSERT INTO sgr_hist VALUES ('zeta','Z')")
    refresh()
  }

  it("still refuses STRICT when the default member does not lead the global rank") {
    sql("CREATE TABLE sgq_hist (preference_type STRING, preference_sku STRING) USING DELTA")
    sql("INSERT INTO sgq_hist VALUES ('email','A'),('phone','B')")
    sql("CREATE MATERIALIZED VIEW sgq_stage AS SELECT preference_type, preference_sku FROM sgq_hist")
    // CREATE refuses the global rank that a refresh couldn't renumber.
    val error =
      intercept[AnalysisException](sql(s"CREATE MATERIALIZED VIEW sgq_dim $strict AS ${define("sgq", "ASC")}"))
    error.getMessage should include("OPERATOR_NOT_INCREMENTALIZABLE: row_number() over all rows sits in a view")
  }

  // A dimension whose global order ends with STRUCT(*): its fields after the unique
  // product_category_name are is_default and rn, which the view doesn't output (#374).
  private def pcDimension(p: String, key: String): String =
    s"""WITH normalized AS (
      | SELECT TRUE AS is_default, 'unknown' AS pc_name, 'Unknown' AS pc_sku,
      |  REGEXP_REPLACE(TRIM('_' FROM LOWER(REGEXP_REPLACE(CONCAT(COALESCE(NULLIF(TRIM(NULL), ''), 'unknown'), '_',
      |   COALESCE(NULLIF(TRIM(NULL), ''), 'Unknown')), '[^a-zA-Z0-9_]', '_'))), '__+', '_') AS product_category_name
      | UNION ALL
      | SELECT FALSE AS is_default, clean_pc.pc_name, clean_pc.pc_sku,
      |  REGEXP_REPLACE(TRIM('_' FROM LOWER(REGEXP_REPLACE(CONCAT(COALESCE(NULLIF(TRIM(clean_pc.pc_name), ''),
      |   'unknown'), '_', COALESCE(NULLIF(TRIM(clean_pc.pc_sku), ''), 'Unknown')), '[^a-zA-Z0-9_]', '_'))), '__+',
      |   '_') AS product_category_name
      | FROM (
      |  SELECT COALESCE(NULLIF(TRIM(pc_name), ''), 'unknown') AS pc_name,
      |   COALESCE(NULLIF(TRIM(pc_sku), ''), 'Unknown') AS pc_sku
      |  FROM ${p}_stage
      | ) clean_pc
      |), deduped AS (
      | SELECT product_category_name, pc_name AS product_category_type, pc_sku AS product_category_sku, is_default,
      |  ROW_NUMBER() OVER (PARTITION BY product_category_name ORDER BY is_default DESC, pc_name, pc_sku) AS rn
      | FROM normalized
      |), final AS (
      | SELECT $key AS product_category_key, product_category_name, product_category_type, product_category_sku
      | FROM deduped WHERE rn = 1
      |)
      |SELECT product_category_key, product_category_name, product_category_type, product_category_sku
      |FROM final SORT BY product_category_key ASC""".stripMargin

  private def maintainsDimension(p: String, query: String, changes: String*): Unit = {
    sql(s"CREATE TABLE ${p}_hist (pc_name STRING, pc_sku STRING) USING DELTA")
    sql(s"""INSERT INTO ${p}_hist VALUES ('Larch','Rowan 9'),('Larch','Upland 22.04'),
           |('Willow','Willow Grove 2019 Edition'),(' ',NULL),('Larch','Rowan 9')""".stripMargin)
    sql(s"CREATE MATERIALIZED VIEW ${p}_stage AS SELECT pc_name, pc_sku FROM ${p}_hist")
    sql(s"EXPLAIN CREATE MATERIALIZED VIEW ${p}_probe REFRESH POLICY INCREMENTAL STRICT AS $query")
      .head()
      .getAs[String]("plan") should include("The Materialized View can be incrementally refreshed.")
    sql(s"CREATE MATERIALIZED VIEW ${p}_dim $strict AS $query")
    assertMvCorrect(s"${p}_dim", query)
    changes.foreach { change =>
      withClue(s"after $change: ") {
        sql(change)
        refreshMv(s"${p}_stage")
        val start = mvDataVersion(s"${p}_dim")
        val row   = sql(s"REFRESH MATERIALIZED VIEW ${p}_dim EXPECT QUERY HASH '$hash' IF EXISTS").head()
        row.getAs[String]("outcome") shouldBe "incremental_executed"
        row.getAs[String]("reason") shouldBe "window_partition_keys"
        assertMvCorrect(s"${p}_dim", query)
        cdfExact(s"${p}_dim", start)
      }
    }
  }

  it("maintains a CAST key led by is_default DESC and ended by STRUCT(*)") {
    val key =
      "CAST(ROW_NUMBER() OVER (ORDER BY is_default DESC, product_category_type, product_category_sku, STRUCT(*)) AS INT)"
    maintainsDimension(
      "sgo",
      pcDimension("sgo", key),
      // A new first key shifts every rank after the default member.
      "INSERT INTO sgo_hist VALUES ('Alder','Alder 7.3')",
      // One key leaves and another enters.
      "UPDATE sgo_hist SET pc_sku = 'Upland 24.04' WHERE pc_sku = 'Upland 22.04'",
      // A new key, and a data row with the default member's name, which keeps rank 1.
      "INSERT INTO sgo_hist VALUES ('Willow','Willow Grove 2025 Edition'),('unknown','Unknown')",
      // Both copies of a key leave and close its gap.
      "DELETE FROM sgo_hist WHERE pc_sku = 'Rowan 9'"
    )
  }

  it("orders by STRUCT(*)'s unique field when its later fields aren't output") {
    maintainsDimension(
      "sgv",
      pcDimension("sgv", "ROW_NUMBER() OVER (ORDER BY product_category_type, product_category_sku, STRUCT(*))"),
      "INSERT INTO sgv_hist VALUES ('Alder','Alder 7.3')",
      "UPDATE sgv_hist SET pc_sku = 'Upland 24.04' WHERE pc_sku = 'Upland 22.04'",
      "DELETE FROM sgv_hist WHERE pc_sku = 'Rowan 9'"
    )
  }

  it("ranks a constant member first through a key that the data branch's filter folds to one value") {
    sql("CREATE TABLE sgk_hist (vendor_id BIGINT, vendor_name STRING, snap DATE) USING DELTA")
    sql("""INSERT INTO sgk_hist VALUES (7,'Gamma',DATE'2026-12-01'),(7,'Gamma2',DATE'2026-12-02'),
          |(3,'Alpha',DATE'2026-12-01'),(-5,'Neg',DATE'2026-12-01')""".stripMargin)
    def dim(filter: String): String =
      s"""WITH latest AS (
         | SELECT vendor_id, vendor_name,
         |  ROW_NUMBER() OVER (PARTITION BY vendor_id ORDER BY snap DESC, vendor_name, STRUCT(*)) AS rn
         | FROM sgk_hist $filter
         |), vendors AS (
         | SELECT vendor_id, vendor_name FROM latest WHERE rn = 1
         | UNION ALL
         | SELECT CAST(-1 AS BIGINT) AS vendor_id, 'Unknown' AS vendor_name
         |)
         |SELECT CAST(ROW_NUMBER() OVER (ORDER BY CASE WHEN vendor_id = -1 THEN 0 ELSE 1 END, vendor_id, STRUCT(*))
         | AS INT) AS vendor_key, vendor_id, vendor_name
         |FROM vendors SORT BY vendor_key""".stripMargin
    // WHERE vendor_id > 0 rejects vendor_id = -1, so the CASE is 1 on every data row and 0 only on the member.
    val folded = dim("WHERE vendor_id > 0")
    sql(s"CREATE MATERIALIZED VIEW sgk_dim $strict AS $folded")
    Seq(
      "INSERT INTO sgk_hist VALUES (1,'First',DATE'2026-12-03')",
      "INSERT INTO sgk_hist VALUES (3,'Alpha2',DATE'2026-12-04')",
      "DELETE FROM sgk_hist WHERE vendor_id = 7",
      "INSERT INTO sgk_hist VALUES (-1,'Shadow',DATE'2026-12-05')"
    ).foreach { change =>
      withClue(s"$change: ") {
        sql(change)
        val start = mvDataVersion("sgk_dim")
        val row   = sql(s"REFRESH MATERIALIZED VIEW sgk_dim EXPECT QUERY HASH '$hash' IF EXISTS").head()
        row.getAs[String]("outcome") shouldBe "incremental_executed"
        row.getAs[String]("reason") shouldBe "window_partition_keys"
        assertMvCorrect("sgk_dim", folded)
        cdfExact("sgk_dim", start)
      }
    }
    // Without the filter, a data row can hold the member's id and tie its key, so CREATE still refuses.
    val error = intercept[AnalysisException](sql(s"CREATE MATERIALIZED VIEW sgk_open $strict AS ${dim("")}"))
    error.getMessage should include("OPERATOR_NOT_INCREMENTALIZABLE: row_number() over all rows sits in a view")
  }
}
