package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StrictChainedLookupWindowCdfSpec extends IvmParitySpecBase("strict-chained-lookup") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")
  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  private def canonical(e: String) =
    s"NULLIF(REGEXP_REPLACE(REGEXP_REPLACE(LOWER(TRIM(CAST($e AS STRING))), '/+', '/'), '/$$', ''), '')"

  // Latest non-deleted event per canonical id, then a lookup chain whose second key comes from the first lookup.
  private def query(p: String, rankedBase: Boolean, rankedLookups: Boolean): String = {
    val base =
      if (rankedBase)
        s"""SELECT rid, sub, attr FROM (
           |  SELECT src.rid, src.sub, src.attr, COALESCE(src.is_del, FALSE) AS del,
           |    ROW_NUMBER() OVER (PARTITION BY ${canonical("src.rid")}
           |      ORDER BY src.ev_time DESC, COALESCE(src.is_del, FALSE) DESC,
           |        COALESCE(CAST(src.ver AS STRING), '') DESC, COALESCE(CAST(src.id AS STRING), '') DESC,
           |        STRUCT(*)) AS rnk
           |  FROM ${p}_events AS src WHERE src.rid IS NOT NULL AND src.ev_time IS NOT NULL
           |) AS ranked WHERE rnk = 1 AND NOT del""".stripMargin
      else s"SELECT rid, sub, attr FROM ${p}_events WHERE rid IS NOT NULL AND NOT COALESCE(is_del, FALSE)"
    def lookup(table: String, key: String, value: String) =
      if (rankedLookups)
        s"""SELECT $key, $value FROM (
           |  SELECT src.$key, src.$value, ROW_NUMBER() OVER (
           |    PARTITION BY src.$key ORDER BY src.sel_time DESC, src.pk DESC, src.$value) AS rnk
           |  FROM ${p}_$table AS src WHERE src.$key IS NOT NULL AND COALESCE(src.is_current, TRUE)
           |) AS ranked WHERE rnk = 1""".stripMargin
      else s"SELECT $key, $value FROM ${p}_$table WHERE $key IS NOT NULL AND COALESCE(is_current, TRUE)"
    s"""WITH b_rows AS ($base),
       |s_rows AS (${lookup("subs_current", "sub", "tkey")}),
       |t_rows AS (${lookup("tenants_current", "tkey", "tname")})
       |SELECT DISTINCT
       |  COALESCE(CAST(SHA2(${canonical("b.rid")}, 256) AS STRING), '-1') AS primary_key,
       |  COALESCE(CAST(b.rid AS STRING), 'UNKNOWN') AS rid,
       |  COALESCE(CAST(b.sub AS STRING), 'UNKNOWN') AS sub,
       |  CAST(t.tname AS STRING) AS tname,
       |  CAST(b.attr AS STRING) AS attr
       |FROM b_rows AS b
       |LEFT JOIN s_rows AS s ON b.sub = s.sub
       |LEFT JOIN t_rows AS t ON s.tkey = t.tkey""".stripMargin
  }

  private def refresh(p: String, query: String): Unit = {
    Seq("events", "subs_current", "tenants_current").foreach(n => refreshMv(s"${p}_$n"))
    val view  = s"${p}_dim"
    val start = mvDataVersion(view)
    val row   = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") shouldBe "incremental_executed"
    row.getAs[String]("reason") shouldBe "window_partition_keys"
    assertMvCorrect(view, query)
    val path     = mvDataLocation(view)
    val previous = spark.read.format("delta").option("versionAsOf", start).load(path)
    val current  = spark.read.format("delta").load(path)
    if (mvDataVersion(view) > start) {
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

  private def time(seconds: Int) = s"timestamp_seconds(${1700000000 + seconds})"

  private def run(p: String, rankedBase: Boolean, rankedLookups: Boolean): Unit = {
    sql(
      s"CREATE TABLE ${p}_raw (id INT, ver INT, ev_time TIMESTAMP, is_del BOOLEAN, rid STRING, sub STRING, " +
        "attr STRING) USING DELTA"
    )
    sql(
      s"CREATE TABLE ${p}_subs (sub STRING, tkey INT, sel_time TIMESTAMP, is_current BOOLEAN, pk STRING) USING DELTA"
    )
    sql(
      s"CREATE TABLE ${p}_tenants (tkey INT, tname STRING, sel_time TIMESTAMP, is_current BOOLEAN, pk STRING) " +
        "USING DELTA"
    )
    // Two spellings per id collapse to one canonical partition; only the latest survives.
    sql(
      s"""INSERT INTO ${p}_raw SELECT id, id % 3, ${time(0)} + make_interval(0, 0, 0, 0, 0, 0, id), NULL,
         | CASE WHEN id % 2 = 0 THEN concat('/Subs/S/Res/R', id % 12) ELSE concat('/subs/s//res/r', id % 12, '/') END,
         | concat('s', id % 5), concat('a', id) FROM range(40)""".stripMargin
    )
    sql(
      s"""INSERT INTO ${p}_subs SELECT concat('s', id % 5), CAST(id % 3 AS INT),
         | ${time(0)} + make_interval(0, 0, 0, 0, 0, 0, id), NULL, concat('k', id) FROM range(10)""".stripMargin
    )
    sql(
      s"""INSERT INTO ${p}_tenants SELECT CAST(id % 3 AS INT), concat('t', id),
         | ${time(0)} + make_interval(0, 0, 0, 0, 0, 0, id), TRUE, concat('k', id) FROM range(6)""".stripMargin
    )
    sql(s"CREATE MATERIALIZED VIEW ${p}_events AS SELECT id, ver, ev_time, is_del, rid, sub, attr FROM ${p}_raw")
    sql(s"CREATE MATERIALIZED VIEW ${p}_subs_current AS SELECT sub, tkey, sel_time, is_current, pk FROM ${p}_subs")
    sql(
      s"CREATE MATERIALIZED VIEW ${p}_tenants_current AS SELECT tkey, tname, sel_time, is_current, pk FROM ${p}_tenants"
    )
    val q = query(p, rankedBase, rankedLookups)
    sql(s"CREATE MATERIALIZED VIEW ${p}_dim $strict AS $q")

    // Only the second lookup changes.
    sql(s"INSERT INTO ${p}_tenants VALUES (1, 't-new', ${time(500)}, TRUE, 'k90')")
    refresh(p, q)

    // Only the first lookup changes, including a retracted current row.
    sql(s"UPDATE ${p}_subs SET is_current = FALSE WHERE pk = 'k8'")
    sql(s"INSERT INTO ${p}_subs VALUES ('s4', 0, ${time(510)}, TRUE, 'k91')")
    refresh(p, q)

    // Only the change events move.
    sql(s"INSERT INTO ${p}_raw VALUES (100, 9, ${time(600)}, FALSE, '/SUBS/s/res/R3//', 's2', 'a-new')")
    sql(s"INSERT INTO ${p}_raw VALUES (101, 9, ${time(601)}, NULL, '/subs/s/res/r20', 's9', 'a-orphan')")
    refresh(p, q)

    // A newer delete event retires a canonical id.
    sql(s"INSERT INTO ${p}_raw VALUES (102, 9, ${time(700)}, TRUE, '/subs/s/res/r4', 's4', 'gone')")
    refresh(p, q)

    // A subscription moves tenants while its tenant also changes.
    sql(s"INSERT INTO ${p}_subs VALUES ('s1', 2, ${time(800)}, TRUE, 'k92')")
    sql(s"INSERT INTO ${p}_tenants VALUES (2, 't-moved', ${time(800)}, TRUE, 'k93')")
    refresh(p, q)
  }

  it("refreshes a ranked dimension through ranked chained LEFT JOIN lookups") {
    run("scl", rankedBase = true, rankedLookups = true)
  }

  it("refreshes plain change events through ranked chained LEFT JOIN lookups") {
    run("sclk", rankedBase = false, rankedLookups = true)
  }

  it("refreshes a ranked dimension through plain chained LEFT JOIN lookups") {
    run("sclb", rankedBase = true, rankedLookups = false)
  }
}
