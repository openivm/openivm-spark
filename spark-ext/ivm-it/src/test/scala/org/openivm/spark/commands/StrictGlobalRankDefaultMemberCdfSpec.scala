package org.openivm.spark.commands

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
    sql(s"CREATE MATERIALIZED VIEW sgq_dim $strict AS ${define("sgq", "ASC")}")
    sql("INSERT INTO sgq_hist VALUES ('chat','Z')")
    refreshMv("sgq_stage")
    val error = intercept[Exception](sql(s"REFRESH MATERIALIZED VIEW sgq_dim EXPECT QUERY HASH '$hash' IF EXISTS"))
    Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString should include(
      "INCREMENTAL STRICT"
    )
  }
}
