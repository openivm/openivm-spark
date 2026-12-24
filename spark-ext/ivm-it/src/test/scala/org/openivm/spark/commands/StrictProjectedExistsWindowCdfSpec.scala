package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Window outputs labelled by correlated EXISTS probes on an outer string. Each probe
  * table is a tracked lookup: its signed changes reach the owners that share the key.
  */
class StrictProjectedExistsWindowCdfSpec extends IvmParitySpecBase("strict-projected-exists") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")
  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  private def probes(p: String, eq: String): String =
    s"""  CASE WHEN EXISTS (SELECT 1 FROM ${p}_flags_c f WHERE f.code $eq x.code) THEN 'flagged' ELSE 'clear' END AS flag,
       |  CASE WHEN EXISTS (SELECT 1 FROM ${p}_blocks_c b WHERE b.code $eq x.code AND b.kind = 'hard') THEN 1
       |    ELSE 0 END AS blocked""".stripMargin

  // A partitioned SUM over a LEFT JOIN, labelled above its alias.
  private def summed(p: String, eq: String = "="): String =
    s"""SELECT x.id, x.region, x.total,
       |${probes(p, eq)}
       |FROM (
       |  SELECT e.id, e.code, a.region, SUM(e.v) OVER (PARTITION BY e.k) AS total
       |  FROM ${p}_events e LEFT JOIN ${p}_acct_c a ON e.k = a.k
       |) AS x""".stripMargin

  // The latest event per key from a CTE, deduplicated before the LEFT JOIN.
  private def latest(p: String): String =
    s"""WITH ranked AS (
       |  SELECT id, k, code, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC, id DESC, code, v) AS rn
       |  FROM ${p}_events
       |)
       |SELECT x.k, x.id, x.region, x.v,
       |${probes(p, "=")}
       |FROM (
       |  SELECT r.k, r.id, r.code, r.v, a.region FROM ranked r LEFT JOIN ${p}_acct_c a ON r.k = a.k WHERE r.rn = 1
       |) AS x""".stripMargin

  private def setup(p: String, query: String): Unit = {
    sql(s"CREATE TABLE ${p}_raw (id INT, k INT, code STRING, v INT, ts INT) USING DELTA")
    sql(s"CREATE TABLE ${p}_acct (k INT, region STRING) USING DELTA")
    sql(s"CREATE TABLE ${p}_flags (code STRING, note STRING) USING DELTA")
    sql(s"CREATE TABLE ${p}_blocks (code STRING, kind STRING) USING DELTA")
    sql(s"""INSERT INTO ${p}_raw SELECT id, id % 7, IF(id % 11 = 0, NULL, concat('c', id % 6)), id, id
           |FROM range(48)""".stripMargin)
    sql(s"INSERT INTO ${p}_acct SELECT id, concat('r', id % 3) FROM range(6)")
    // Duplicate matches must not multiply an owner; one NULL probe key matches nothing.
    sql(s"INSERT INTO ${p}_flags VALUES ('c1','a'), ('c1','b'), ('c2','a'), ('c4','a'), (NULL,'n')")
    sql(s"INSERT INTO ${p}_blocks VALUES ('c2','hard'), ('c3','soft'), ('c5','hard'), ('c5','hard'), (NULL,'hard')")
    sql(s"CREATE MATERIALIZED VIEW ${p}_events AS SELECT id, k, code, v, ts FROM ${p}_raw")
    sql(s"CREATE MATERIALIZED VIEW ${p}_acct_c AS SELECT k, region FROM ${p}_acct")
    sql(s"CREATE MATERIALIZED VIEW ${p}_flags_c AS SELECT code, note FROM ${p}_flags")
    sql(s"CREATE MATERIALIZED VIEW ${p}_blocks_c AS SELECT code, kind FROM ${p}_blocks")
    sql(s"CREATE MATERIALIZED VIEW ${p}_dim $strict AS $query")
    assertMvCorrect(s"${p}_dim", query)
  }

  private def refresh(p: String, query: String): Unit = {
    Seq("events", "acct_c", "flags_c", "blocks_c").foreach(n => refreshMv(s"${p}_$n"))
    val view  = s"${p}_dim"
    val start = mvDataVersion(view)
    val row   = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    (
      row.getAs[String]("outcome"),
      row.getAs[String]("reason")
    ) shouldBe ("incremental_executed", "window_partition_keys")
    assertMvCorrect(view, query)
    val path     = mvDataLocation(view)
    val previous = spark.read.format("delta").option("versionAsOf", start).load(path)
    val current  = spark.read.format("delta").load(path)
    val feed =
      spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", start + 1).load(path)
    def images(kinds: String) = feed.where(s"_change_type IN ($kinds)").selectExpr(current.columns.toSeq: _*)
    val added                 = previous.union(images("'insert','update_postimage'"))
    val removed               = current.union(images("'delete','update_preimage'"))
    added.exceptAll(removed).count() shouldBe 0L
    removed.exceptAll(added).count() shouldBe 0L
  }

  private def run(p: String, query: String): Unit = {
    setup(p, query)
    // Only the probes change: a new match, one duplicate of two removed, the last
    // copy removed, a moved key (old and new owners) and a qualifying update.
    sql(s"INSERT INTO ${p}_flags VALUES ('c3','a')")
    sql(s"DELETE FROM ${p}_flags WHERE code = 'c1' AND note = 'a'")
    sql(s"DELETE FROM ${p}_flags WHERE code = 'c2'")
    sql(s"UPDATE ${p}_flags SET code = 'c0' WHERE code = 'c4'")
    sql(s"UPDATE ${p}_blocks SET kind = 'hard' WHERE code = 'c3'")
    sql(s"DELETE FROM ${p}_blocks WHERE code = 'c5' AND kind = 'hard'")
    refresh(p, query)

    // Every input changes, including NULL and changed probe keys on the window input.
    sql(s"INSERT INTO ${p}_raw VALUES (100, 2, 'c1', 5, 100), (101, 3, NULL, 6, 101), (102, 6, 'c9', 7, 102)")
    sql(s"UPDATE ${p}_raw SET code = 'c2', ts = ts + 200 WHERE id = 7")
    sql(s"UPDATE ${p}_raw SET code = NULL WHERE id = 8")
    sql(s"DELETE FROM ${p}_raw WHERE id = 13")
    sql(s"UPDATE ${p}_acct SET region = 'r9' WHERE k = 1")
    sql(s"INSERT INTO ${p}_flags VALUES ('c9','a'), ('c2','b'), ('c2','c')")
    sql(s"UPDATE ${p}_blocks SET kind = 'soft' WHERE code = 'c2'")
    sql(s"INSERT INTO ${p}_blocks VALUES ('c1','hard')")
    refresh(p, query)

    // Removing the last remaining match of each probe at once.
    sql(s"DELETE FROM ${p}_flags WHERE code IN ('c1','c2')")
    sql(s"DELETE FROM ${p}_blocks WHERE code IN ('c1','c3')")
    refresh(p, query)
  }

  private def refuses(p: String): Unit = {
    val start = mvDataVersion(s"${p}_dim")
    intercept[IllegalArgumentException](refreshMv(s"${p}_dim")).getMessage should include("INCREMENTAL STRICT")
    mvDataVersion(s"${p}_dim") shouldBe start
  }

  it("labels a partitioned window over a LEFT JOIN with two projected EXISTS probes") {
    run("spx", summed("spx"))
  }

  it("matches NULL probe keys only through a null-safe correlation") {
    run("spxn", summed("spxn", "<=>"))
  }

  it("labels the deduplicated latest row per key from a CTE with projected EXISTS probes") {
    run("spxl", latest("spxl"))
  }

  it("still refuses a projected scalar subquery without changing the view") {
    val p = "spxs"
    val q =
      s"""SELECT x.id, x.total,
         |  (SELECT max(f.note) FROM ${p}_flags_c f WHERE f.code = x.code) AS note
         |FROM (SELECT e.id, e.code, SUM(e.v) OVER (PARTITION BY e.k) AS total FROM ${p}_events e) AS x""".stripMargin
    setup(p, q)
    sql(s"INSERT INTO ${p}_flags VALUES ('c3','z')")
    Seq("events", "acct_c", "flags_c", "blocks_c").foreach(n => refreshMv(s"${p}_$n"))
    refuses(p)
  }

  it("still refuses a projected EXISTS correlated only by inequality") {
    val p = "spxi"
    val q =
      s"""SELECT x.id, x.total,
         |  CASE WHEN EXISTS (SELECT 1 FROM ${p}_flags_c f WHERE f.code > x.code) THEN 1 ELSE 0 END AS later
         |FROM (SELECT e.id, e.code, SUM(e.v) OVER (PARTITION BY e.k) AS total FROM ${p}_events e) AS x""".stripMargin
    setup(p, q)
    sql(s"INSERT INTO ${p}_flags VALUES ('c9','z')")
    Seq("events", "acct_c", "flags_c", "blocks_c").foreach(n => refreshMv(s"${p}_$n"))
    refuses(p)
  }
}
