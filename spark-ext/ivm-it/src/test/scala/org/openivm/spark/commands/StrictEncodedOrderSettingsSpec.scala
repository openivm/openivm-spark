package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StrictEncodedOrderSettingsSpec extends IvmParitySpecBase("strict-encoded-order") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")
  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"
  private val style = "spark.sql.binaryOutputStyle"

  // Byte ordering on both the preserved ranking and the ranked lookup, with a second
  // window stacked on the same input and a hashed public key.
  private val query =
    """WITH ev AS (
      |  SELECT k, v, t,
      |    ROW_NUMBER() OVER (PARTITION BY k ORDER BY ENCODE(v, 'UTF-8') DESC, t DESC, v) AS rn,
      |    RANK() OVER (PARTITION BY k ORDER BY ENCODE(v, 'UTF-8'), t) AS rk
      |  FROM seo_events),
      |lk AS (
      |  SELECT k, label FROM (
      |    SELECT k, label,
      |      ROW_NUMBER() OVER (PARTITION BY k ORDER BY ENCODE(label, 'UTF-8') DESC, rev DESC, label) AS rn
      |    FROM seo_names) AS r WHERE rn = 1)
      |SELECT COALESCE(CAST(SHA2(NULLIF(LOWER(TRIM(CAST(ev.k AS STRING))), ''), 256) AS STRING), '-1') AS pk,
      |  ev.v, ev.rk, lk.label
      |FROM ev LEFT JOIN lk ON lk.k = ev.k WHERE ev.rn = 1""".stripMargin

  private def refresh(view: String) =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def refreshUnderFetchedStyle(): Unit = {
    val path     = mvDataLocation("seo_dim")
    val start    = mvDataVersion("seo_dim")
    val previous = spark.read.format("delta").option("versionAsOf", start).load(path)
    MvCommandHelper.withSessionConf(spark, Map(style -> "UTF-8")) {
      val row = refresh("seo_dim")
      row.getAs[String]("outcome") shouldBe "incremental_executed"
      row.getAs[String]("reason") shouldBe "window_partition_keys"
    }
    assertMvCorrect("seo_dim", query)
    val current = spark.read.format("delta").load(path)
    if (mvDataVersion("seo_dim") > start) {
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
  }

  override def beforeAll(): Unit = {
    super.beforeAll()
    sql("CREATE TABLE seo_events (k STRING, v STRING, t INT) USING DELTA")
    sql("INSERT INTO seo_events SELECT concat('k', id % 5), concat('v', id % 7), CAST(id AS INT) FROM range(20)")
    sql("CREATE TABLE seo_names (k STRING, label STRING, rev INT) USING DELTA")
    sql("INSERT INTO seo_names SELECT concat('k', id % 5), concat('n', id), CAST(id AS INT) FROM range(10)")
    spark.conf.unset(style)
    sql(s"CREATE MATERIALIZED VIEW seo_dim $strict AS $query")
  }

  it("keeps a byte-ordered ranked view incremental after a fetch sets the binary style") {
    sql("UPDATE seo_events SET v = 'vz' WHERE k = 'k1' AND t = 6")
    sql("UPDATE seo_names SET label = 'nz' WHERE k = 'k2' AND rev = 2")
    refreshUnderFetchedStyle()
    sql("DELETE FROM seo_events WHERE k = 'k3' AND v = 'v6'")
    sql("INSERT INTO seo_events VALUES ('k4', 'v6', 40), ('k4', 'v6', 41)")
    sql("DELETE FROM seo_names WHERE k = 'k0'")
    refreshUnderFetchedStyle()
    sql("UPDATE seo_events SET v = NULL WHERE k = 'k2'")
    sql("INSERT INTO seo_names VALUES ('k0', 'nz', 1)")
    refreshUnderFetchedStyle()
  }

  private def plan(query: String) = spark.sql(query).queryExecution.analyzed

  private def accepts(initial: String): Boolean = {
    val stored = WindowPartitionKeys
      .baselineSettings(
        spark,
        RefreshTypeCode.WindowPartition,
        clocked = false,
        plan(initial),
        false,
        Some(plan(initial))
      )
      .get
      ._2
    MvCommandHelper.withSessionConf(spark, Map(style -> "UTF-8")) {
      WindowPartitionKeys.matchesSettings(spark, stored, plan(initial))
    }
  }

  it("ignores the binary style for byte ordering in every ranking and sort") {
    val e = "ENCODE(v, 'UTF-8')"
    Seq(
      s"SELECT k, ROW_NUMBER() OVER (PARTITION BY k ORDER BY $e DESC, t) AS r FROM seo_events",
      s"SELECT k, RANK() OVER (PARTITION BY k ORDER BY $e) AS r FROM seo_events",
      s"SELECT k, DENSE_RANK() OVER (PARTITION BY k ORDER BY $e DESC) AS r FROM seo_events",
      s"SELECT k, PERCENT_RANK() OVER (PARTITION BY k ORDER BY $e) AS r FROM seo_events",
      s"SELECT k, LAG(t) OVER (PARTITION BY k ORDER BY $e, t) AS r FROM seo_events",
      s"SELECT k, t FROM seo_events ORDER BY $e DESC NULLS LAST"
    ).foreach(q => withClue(q)(accepts(q) shouldBe true))
  }

  it("still refuses a changed binary style when an ordered value is rendered as text") {
    // Spark 3.5 declares no binaryOutputStyle, so the key cannot change any result there.
    val e = "ENCODE(v, 'UTF-8')"
    Seq(
      s"SELECT k, CAST($e AS STRING) AS s, ROW_NUMBER() OVER (PARTITION BY k ORDER BY $e) AS r FROM seo_events",
      s"SELECT k, ROW_NUMBER() OVER (PARTITION BY k ORDER BY CAST($e AS STRING)) AS r FROM seo_events",
      s"SELECT k, RANK() OVER (PARTITION BY k ORDER BY to_csv(named_struct('b', $e))) AS r FROM seo_events",
      s"SELECT k, t FROM seo_events ORDER BY CAST(named_struct('b', $e) AS STRING)"
    ).filterNot(_ => spark.version.startsWith("3.")).foreach(q => withClue(q)(accepts(q) shouldBe false))
  }
}
