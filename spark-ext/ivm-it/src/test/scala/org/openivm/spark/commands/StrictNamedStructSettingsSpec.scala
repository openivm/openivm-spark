package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StrictNamedStructSettingsSpec extends IvmParitySpecBase("strict-named-struct") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")
  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"
  private val style = "spark.sql.binaryOutputStyle"

  // Native struct aggregates come back from the compiled program as named_struct(CAST(X'..' AS STRING), ..).
  private val query =
    """WITH ev AS (
      |  SELECT k, v, t, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC, v DESC) AS rn FROM sns_events),
      |lk AS (
      |  SELECT k, max_by(struct(label AS name, rev AS at), struct(rev, label)) AS best,
      |    COUNT(DISTINCT label, rev) AS seen
      |  FROM sns_names GROUP BY k)
      |SELECT COALESCE(CAST(SHA2(NULLIF(LOWER(TRIM(CAST(ev.k AS STRING))), ''), 256) AS STRING), '-1') AS pk,
      |  ev.v, lk.best.name AS label, lk.seen
      |FROM ev LEFT JOIN lk ON lk.k = ev.k WHERE ev.rn = 1""".stripMargin
  private def refresh(view: String) =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def refreshUnderFetchedStyle(): Unit = {
    val path     = mvDataLocation("sns_dim")
    val start    = mvDataVersion("sns_dim")
    val previous = spark.read.format("delta").option("versionAsOf", start).load(path)
    MvCommandHelper.withSessionConf(spark, Map(style -> "UTF-8")) {
      val row = refresh("sns_dim")
      row.getAs[String]("outcome") shouldBe "incremental_executed"
      row.getAs[String]("reason") shouldBe "window_partition_keys"
    }
    assertMvCorrect("sns_dim", query)
    val current = spark.read.format("delta").load(path)
    if (mvDataVersion("sns_dim") > start) {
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
    sql("CREATE TABLE sns_events (k STRING, v STRING, t INT) USING DELTA")
    sql("INSERT INTO sns_events SELECT concat('k', id % 5), concat('v', id % 7), CAST(id AS INT) FROM range(20)")
    sql("CREATE TABLE sns_names (k STRING, label STRING, rev INT) USING DELTA")
    sql("INSERT INTO sns_names SELECT concat('k', id % 4), concat('n', id), CAST(id AS INT) FROM range(8)")
    spark.conf.unset(style)
    sql(s"CREATE MATERIALIZED VIEW sns_dim $strict AS $query")
  }

  it("keeps a view with compiled struct field names incremental after a fetch sets the binary style") {
    sql("UPDATE sns_events SET t = 100 WHERE k = 'k1' AND v = 'v6'")
    sql("UPDATE sns_names SET label = 'changed' WHERE k = 'k2' AND rev = 6")
    refreshUnderFetchedStyle()
    sql("DELETE FROM sns_events WHERE k = 'k3' AND t > 10")
    sql("INSERT INTO sns_events VALUES ('k4', 'v9', 40), ('k4', 'v9', 41), ('k9', NULL, 1)")
    sql("DELETE FROM sns_names WHERE k = 'k0'")
    refreshUnderFetchedStyle()
    sql("UPDATE sns_events SET v = NULL WHERE k = 'k2'")
    sql("INSERT INTO sns_names VALUES ('k0', 'back', 20), ('k9', 'new', 1)")
    refreshUnderFetchedStyle()
  }

  it("keeps a grouped LEFT JOIN over an inlined struct generator incremental after a fetch sets the style") {
    val grouped =
      """WITH x AS (SELECT a.k, t.n, t.w FROM sng_src a LATERAL VIEW inline(array(named_struct('n', a.s, 'w', a.v))) t AS n, w)
        |SELECT x.k, count(*) AS c, max(b.label) AS label, max(x.n) AS n
        |FROM x LEFT JOIN sng_lk b ON x.k = b.k GROUP BY x.k""".stripMargin
    sql("CREATE TABLE sng_src (k STRING, v INT, s STRING) USING DELTA")
    sql("INSERT INTO sng_src SELECT concat('k', id % 4), CAST(id AS INT), concat('s', id) FROM range(12)")
    sql("CREATE TABLE sng_lk (k STRING, label STRING) USING DELTA")
    sql("INSERT INTO sng_lk SELECT concat('k', id), concat('l', id) FROM range(3)")
    spark.conf.unset(style)
    sql(s"CREATE MATERIALIZED VIEW sng_dim $strict AS $grouped")
    Seq(
      Seq("UPDATE sng_src SET s = 'zz' WHERE v = 5", "UPDATE sng_lk SET label = 'changed' WHERE k = 'k1'"),
      Seq("DELETE FROM sng_src WHERE k = 'k2'", "INSERT INTO sng_lk VALUES ('k3', 'l3')"),
      Seq("INSERT INTO sng_src VALUES ('k2', 40, NULL), ('k9', 1, 's')", "DELETE FROM sng_lk WHERE k = 'k0'")
    ).foreach { batch =>
      batch.foreach(sql)
      val path     = mvDataLocation("sng_dim")
      val start    = mvDataVersion("sng_dim")
      val previous = spark.read.format("delta").option("versionAsOf", start).load(path)
      MvCommandHelper.withSessionConf(spark, Map(style -> "UTF-8")) {
        refresh("sng_dim").getAs[String]("outcome") shouldBe "incremental_executed"
      }
      assertMvCorrect("sng_dim", grouped)
      val current = spark.read.format("delta").load(path)
      val feed =
        spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", start + 1).load(path)
      def images(kinds: String) = feed.where(s"_change_type IN ($kinds)").selectExpr(current.columns.toSeq: _*)
      previous
        .union(images("'insert','update_postimage'"))
        .exceptAll(
          current.union(images("'delete','update_preimage'"))
        )
        .count() shouldBe 0L
      current
        .union(images("'delete','update_preimage'"))
        .exceptAll(
          previous.union(images("'insert','update_postimage'"))
        )
        .count() shouldBe 0L
    }
  }
  private def plan(query: String) = spark.sql(query).queryExecution.analyzed

  private def accepts(physical: String, public: String): Boolean = {
    val stored = WindowPartitionKeys
      .baselineSettings(
        spark,
        RefreshTypeCode.WindowPartition,
        clocked = false,
        plan(physical),
        false,
        Some(plan(public))
      )
      .get
      ._2
    MvCommandHelper.withSessionConf(spark, Map(style -> "UTF-8")) {
      WindowPartitionKeys.matchesSettings(spark, stored, plan(physical)) &&
      WindowPartitionKeys.matchesSettings(spark, stored, plan(public))
    }
  }

  it("casts a binary literal to text without the output style, unlike a CSV render") {
    def under(value: Option[String], expr: String) = {
      spark.conf.unset(style)
      value.foreach(spark.conf.set(style, _))
      try spark.sql(s"SELECT $expr").head().getString(0)
      finally spark.conf.unset(style)
    }
    val styles = None +: (if (spark.version.startsWith("3.")) Nil else Seq("UTF-8", "HEX", "BASE64").map(Some(_)))
    styles.map(under(_, "CAST(X'76616cC3A975' AS STRING)")).distinct shouldBe Seq("valéu")
    if (!spark.version.startsWith("3."))
      styles.map(under(_, "to_csv(named_struct('b', X'41'))")).distinct.size should be > 1
  }

  it("ignores the binary style for compiled struct field names but keeps payloads conservative") {
    val compiled =
      "SELECT k, to_json(named_struct(CAST(X'76' AS STRING), v, CAST(X'74' AS STRING), t)) AS doc FROM sns_events"
    val public = "SELECT k, to_json(named_struct('v', v, 't', t)) AS doc FROM sns_events"
    accepts(compiled, public) shouldBe true
    accepts(
      "SELECT k, to_json(named_struct(CAST(X'76' AS STRING), v)) AS doc FROM (SELECT k, v FROM sns_events) AS s",
      public
    ) shouldBe true
    if (!spark.version.startsWith("3.")) {
      val payloads = Seq(
        "SELECT k, to_json(named_struct(CAST(X'76' AS STRING), ENCODE(v, 'UTF-8'))) AS doc FROM sns_events",
        "SELECT k, CAST(named_struct(CAST(X'76' AS STRING), X'41') AS STRING) AS doc FROM sns_events",
        "SELECT k, CAST(CAST(k AS BINARY) AS STRING) AS doc FROM sns_events",
        "SELECT k, to_csv(named_struct(CAST(X'76' AS STRING), X'41')) AS doc FROM sns_events",
        "SELECT k, (SELECT CAST(named_struct('b', X'41') AS STRING)) AS doc FROM sns_events"
      )
      payloads.foreach(q => withClue(q)(accepts(q, public) shouldBe false))
      payloads.foreach(q => withClue(q)(accepts(compiled, q) shouldBe false))
    }
  }
}
