package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StrictSettingsSessionSpec extends IvmParitySpecBase("strict-settings-session") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")
  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"
  private val body =
    """SELECT COALESCE(CAST(SHA2(NULLIF(LOWER(TRIM(CAST(ranked.k AS STRING))), ''), 256) AS STRING), '-1') AS pk,
      |  ranked.v, n.label FROM (
      |  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC, v) AS rn FROM sss_raw
      |) AS ranked LEFT JOIN sss_names AS n ON n.k = ranked.k WHERE ranked.rn = 1""".stripMargin

  private def refresh(view: String) =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  override def beforeAll(): Unit = {
    super.beforeAll()
    sql("CREATE TABLE sss_raw (k STRING, v STRING, t INT) USING DELTA")
    sql("INSERT INTO sss_raw SELECT concat('k', id % 4), concat('v', id), CAST(id AS INT) FROM range(12)")
    sql("CREATE TABLE sss_names (k STRING, label STRING) USING DELTA")
    sql("INSERT INTO sss_names SELECT concat('k', id), concat('n', id) FROM range(4)")
    sql(s"CREATE MATERIALIZED VIEW sss_dim $strict AS $body")
  }

  it("refuses changed settings before writing and names a public one") {
    sql("UPDATE sss_raw SET t = 100 WHERE v = 'v1'")
    sql("UPDATE sss_names SET label = 'changed' WHERE k = 'k2'")
    val start   = mvDataVersion("sss_dim")
    val restore = "Restore the baseline spark.sql.* settings and defaults"
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.session.timeZone" -> "Asia/Kolkata")) {
      val message = intercept[WindowPartitionKeys.Unproven](refresh("sss_dim")).getMessage
      message should include(restore)
      message should not include "baseline matches with"
    }
    val ansi   = spark.conf.get("spark.sql.ansi.enabled").toBoolean
    val tuning = Map(FeatureGate.ProjectionCandidateLimitSparkKey -> "7", "spark.sql.files.maxRecordsPerFile" -> "1")
    MvCommandHelper.withSessionConf(spark, tuning) {
      MvCommandHelper.withSessionConf(spark, Map("spark.sql.ansi.enabled" -> (!ansi).toString)) {
        intercept[WindowPartitionKeys.Unproven](refresh("sss_dim")).getMessage should
          include("the baseline matches with a different spark.sql.ansi.enabled")
      }
      mvDataVersion("sss_dim") shouldBe start
      val row = refresh("sss_dim")
      row.getAs[String]("outcome") shouldBe "incremental_executed"
      row.getAs[String]("reason") shouldBe "window_partition_keys"
    }
  }

  private val style = "spark.sql.binaryOutputStyle"

  it("keeps refreshing a hashed ranked view incrementally after a fetch sets the binary style") {
    val hashed =
      """SELECT COALESCE(CAST(SHA2(NULLIF(LOWER(TRIM(CAST(ranked.k AS STRING))), ''), 256) AS STRING), '-1') AS pk,
        |  ranked.v, n.label FROM (
        |  SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC, v) AS rn FROM ssb_raw
        |) AS ranked LEFT JOIN ssb_names AS n ON n.k = ranked.k WHERE ranked.rn = 1""".stripMargin
    sql("CREATE TABLE ssb_raw (k STRING, v STRING, t INT) USING DELTA")
    sql("INSERT INTO ssb_raw SELECT concat('K', id % 4), concat('v', id), CAST(id AS INT) FROM range(12)")
    sql("CREATE TABLE ssb_names (k STRING, label STRING) USING DELTA")
    sql("INSERT INTO ssb_names SELECT concat('K', id), concat('n', id) FROM range(4)")
    spark.conf.unset(style)
    sql(s"CREATE MATERIALIZED VIEW ssb_dim $strict AS $hashed")
    sql("UPDATE ssb_raw SET t = 100 WHERE v = 'v1'")
    sql("UPDATE ssb_names SET label = 'changed' WHERE k = 'K2'")
    val path     = mvDataLocation("ssb_dim")
    val start    = mvDataVersion("ssb_dim")
    val previous = spark.read.format("delta").option("versionAsOf", start).load(path)
    MvCommandHelper.withSessionConf(spark, Map(style -> "UTF-8")) {
      val row = refresh("ssb_dim")
      row.getAs[String]("outcome") shouldBe "incremental_executed"
      row.getAs[String]("reason") shouldBe "window_partition_keys"
    }
    assertMvCorrect("ssb_dim", hashed)
    mvDataVersion("ssb_dim") should be > start
    val current = spark.read.format("delta").load(path)
    val feed =
      spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", start + 1).load(path)
    def images(kinds: String) = feed.where(s"_change_type IN ($kinds)").selectExpr(current.columns.toSeq: _*)
    val added                 = previous.union(images("'insert','update_postimage'"))
    val removed               = current.union(images("'delete','update_preimage'"))
    added.exceptAll(removed).count() shouldBe 0L
    removed.exceptAll(added).count() shouldBe 0L
  }

  private def plan(query: String) = spark.sql(query).queryExecution.analyzed

  it("compares effective parser, time and internal SQL defaults and retains unregistered SQL options") {
    val query    = "SELECT k, size(split(v, ',')) AS n FROM sss_raw"
    val stored   = baseline(query, query)
    val conf     = spark.sessionState.conf
    val internal = "spark.sql.parser.escapedStringLiterals"
    val size     = "spark.sql.legacy.sizeOfNull"
    val time     = "spark.sql.legacy.timeParserPolicy"
    def matches  = WindowPartitionKeys.matchesSettings(spark, stored, plan(query))
    val defaults = Seq(internal, size, time).map(k => k -> conf.getConfString(k)).toMap
    MvCommandHelper.withSessionConf(
      spark,
      defaults.updated(internal, defaults(internal).toUpperCase(java.util.Locale.ROOT))
    ) {
      matches shouldBe true
    }
    Seq(
      internal                               -> (!defaults(internal).toBoolean).toString,
      size                                   -> (!defaults(size).toBoolean).toString,
      time                                   -> (if (defaults(time) == "LEGACY") "CORRECTED" else "LEGACY"),
      "spark.sql.openivm.test.unknownOption" -> "changed"
    ).foreach { case (key, value) =>
      withClue(key) {
        MvCommandHelper.withSessionConf(spark, Map(key -> value)) { matches shouldBe false }
        matches shouldBe true
      }
    }
  }

  private def baseline(initial: String, repair: String) =
    WindowPartitionKeys
      .baselineSettings(
        spark,
        RefreshTypeCode.WindowPartition,
        clocked = false,
        plan(initial),
        false,
        Some(plan(repair))
      )
      .get
      ._2

  it("requires the original values when a new upstream filter invalidates a setting exclusion") {
    val columns = "SELECT k, v FROM sss_raw"
    val wrapped = "SELECT k, v FROM sss_raw WHERE size(split(v, ',')) > 0"
    val stored  = baseline(columns, columns)
    val size    = "spark.sql.legacy.sizeOfNull"
    WindowPartitionKeys.matchesSettings(spark, stored, plan(wrapped)) shouldBe true
    MvCommandHelper.withSessionConf(spark, Map(size -> (!spark.conf.get(size).toBoolean).toString)) {
      WindowPartitionKeys.matchesSettings(spark, stored, plan(columns)) shouldBe true
      WindowPartitionKeys.matchesSettings(spark, stored, plan(wrapped)) shouldBe false
    }
  }

  it("accepts a fetched binary style when no plan renders bytes as text") {
    // A Thrift fetch can set the style. Hashes, hex and stored bytes never format them.
    val initial =
      "SELECT k, CAST(k AS BINARY) AS b, sha2(CAST(k AS BINARY), 256) AS h, hex(CAST(k AS BINARY)) AS x FROM sss_raw"
    val repair = "SELECT k FROM sss_raw"
    val stored = baseline(initial, repair)
    MvCommandHelper.withSessionConf(spark, Map(style -> "UTF-8")) {
      WindowPartitionKeys.matchesSettings(spark, stored, plan(repair)) shouldBe true
    }
  }

  it("refuses a changed binary style when either plan renders bytes as text") {
    val plain = "SELECT k FROM sss_raw"
    val text = Seq(
      plain -> "SELECT k, CAST(CAST(k AS BINARY) AS STRING) AS s FROM sss_raw",
      "SELECT k, CAST(named_struct('b', CAST(k AS BINARY)) AS STRING) AS s FROM sss_raw" -> plain,
      "SELECT k, to_csv(named_struct('b', CAST(k AS BINARY))) AS c FROM sss_raw"         -> plain,
      "SELECT k, hash(from_xml('<r><b>[41]</b></r>', 'b BINARY')) AS h FROM sss_raw"     -> plain
    )
    // Spark 3.5 declares no binaryOutputStyle, so the key cannot change any result there.
    if (!spark.version.startsWith("3.")) text.foreach { case (initial, repair) =>
      val stored = baseline(initial, repair)
      WindowPartitionKeys.matchesSettings(spark, stored, plan(repair)) shouldBe true
      MvCommandHelper.withSessionConf(spark, Map(style -> "UTF-8")) {
        WindowPartitionKeys.matchesSettings(spark, stored, plan(repair)) shouldBe false
      }
    }
  }
}
