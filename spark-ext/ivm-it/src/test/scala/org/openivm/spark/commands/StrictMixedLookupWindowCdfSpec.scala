package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StrictMixedLookupWindowCdfSpec extends IvmParitySpecBase("strict-mixed-lookup") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")
  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  private def canonical(e: String) =
    s"NULLIF(REGEXP_REPLACE(REGEXP_REPLACE(LOWER(TRIM(CAST($e AS STRING))), '/+', '/'), '/$$', ''), '')"

  private def ranked(p: String, table: String, key: String, value: String) =
    s"""SELECT $key, $value FROM (
       |  SELECT src.*, ROW_NUMBER() OVER (PARTITION BY src.$key
       |    ORDER BY src.sel_time DESC, src.pk DESC, src.$value) AS rnk
       |  FROM ${p}_$table AS src WHERE src.$key IS NOT NULL
       |) AS ranked WHERE rnk = 1""".stripMargin

  // The third lookup is keyed by a value that the preserved side or the first lookup supplies.
  private val mixedKey = "COALESCE(r0.b, r1.b)"

  private def query(p: String, key: String = mixedKey): String =
    s"""WITH r0 AS (
       |  SELECT a, b, ver, attr FROM (
       |    SELECT src.a, src.b, src.ver, src.attr, COALESCE(src.is_del, FALSE) AS del,
       |      ROW_NUMBER() OVER (PARTITION BY ${canonical("src.a")}
       |        ORDER BY src.ev_time DESC, COALESCE(src.is_del, FALSE) DESC,
       |          COALESCE(CAST(src.ver AS STRING), '') DESC, COALESCE(CAST(src.id AS STRING), '') DESC,
       |          struct(*)) AS rnk
       |    FROM ${p}_events AS src WHERE src.a IS NOT NULL AND src.ev_time IS NOT NULL
       |  ) AS ranked WHERE rnk = 1 AND NOT del),
       |r1 AS (SELECT a, b, x FROM ${p}_one_current),
       |r2 AS (SELECT a, y FROM ${p}_two_current),
       |r3 AS (${ranked(p, "three_current", "b", "c")}),
       |r4 AS (${ranked(p, "four_current", "c", "name")})
       |SELECT DISTINCT
       |  COALESCE(CAST(SHA2(${canonical("r0.a")}, 256) AS STRING), '-1') AS primary_key,
       |  CAST($key AS STRING) AS b,
       |  CAST(r1.x AS STRING) AS x,
       |  CAST(r2.y AS STRING) AS y,
       |  CAST(r3.c AS STRING) AS c,
       |  CAST(r4.name AS STRING) AS name,
       |  CAST(r0.attr AS STRING) AS attr
       |FROM r0
       |LEFT JOIN r1 ON ${canonical("r0.a")} = ${canonical("r1.a")}
       |LEFT JOIN r2 ON ${canonical("r0.a")} = ${canonical("r2.a")}
       |LEFT JOIN r3 ON $key = r3.b
       |LEFT JOIN r4 ON r3.c = r4.c""".stripMargin

  private val parents = Seq("events", "one_current", "two_current", "three_current", "four_current")

  private def refresh(p: String, query: String): Unit = {
    parents.foreach(n => refreshMv(s"${p}_$n"))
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

  private def setup(p: String, key: String = mixedKey): String = {
    sql(
      s"CREATE TABLE ${p}_raw (id INT, ver INT, ev_time TIMESTAMP, is_del BOOLEAN, a STRING, b STRING, " +
        "attr STRING) USING DELTA"
    )
    sql(s"CREATE TABLE ${p}_one (a STRING, b STRING, x STRING) USING DELTA")
    sql(s"CREATE TABLE ${p}_two (a STRING, y STRING) USING DELTA")
    sql(s"CREATE TABLE ${p}_three (b STRING, c INT, sel_time TIMESTAMP, pk STRING) USING DELTA")
    sql(s"CREATE TABLE ${p}_four (c INT, name STRING, sel_time TIMESTAMP, pk STRING) USING DELTA")
    // Every third event leaves b unset, so the first lookup supplies the third lookup's key.
    sql(
      s"""INSERT INTO ${p}_raw SELECT id, id % 3, ${time(0)} + make_interval(0, 0, 0, 0, 0, 0, id), NULL,
         | CASE WHEN id % 2 = 0 THEN concat('/Res/R', id % 12) ELSE concat('/res//r', id % 12, '/') END,
         | CASE WHEN id % 3 = 0 THEN NULL ELSE concat('b', id % 4) END, concat('a', id) FROM range(36)""".stripMargin
    )
    sql(s"INSERT INTO ${p}_one SELECT concat('/res/r', id), concat('b', id % 5), concat('x', id) FROM range(10)")
    sql(s"INSERT INTO ${p}_two SELECT concat('/RES/r', id), concat('y', id) FROM range(0, 12, 2)")
    sql(
      s"""INSERT INTO ${p}_three SELECT concat('b', id % 5), CAST(id % 3 AS INT),
         | ${time(0)} + make_interval(0, 0, 0, 0, 0, 0, id), concat('k', id) FROM range(8)""".stripMargin
    )
    sql(
      s"""INSERT INTO ${p}_four SELECT CAST(id % 3 AS INT), concat('n', id),
         | ${time(0)} + make_interval(0, 0, 0, 0, 0, 0, id), concat('k', id) FROM range(5)""".stripMargin
    )
    sql(s"CREATE MATERIALIZED VIEW ${p}_events AS SELECT id, ver, ev_time, is_del, a, b, attr FROM ${p}_raw")
    sql(s"CREATE MATERIALIZED VIEW ${p}_one_current AS SELECT a, b, x FROM ${p}_one")
    sql(s"CREATE MATERIALIZED VIEW ${p}_two_current AS SELECT a, y FROM ${p}_two")
    sql(s"CREATE MATERIALIZED VIEW ${p}_three_current AS SELECT b, c, sel_time, pk FROM ${p}_three")
    sql(s"CREATE MATERIALIZED VIEW ${p}_four_current AS SELECT c, name, sel_time, pk FROM ${p}_four")
    val q = query(p, key)
    sql(s"CREATE MATERIALIZED VIEW ${p}_dim $strict AS $q")
    q
  }

  it("refreshes a mixed COALESCE lookup key when each lookup changes alone") {
    val p = "smxl"
    val q = setup(p)
    sql(s"INSERT INTO ${p}_four VALUES (1, 'n-new', ${time(500)}, 'k90')")
    refresh(p, q)
    sql(s"INSERT INTO ${p}_three VALUES ('b2', 0, ${time(510)}, 'k91'), ('b9', 2, ${time(510)}, 'k92')")
    refresh(p, q)
    // The first lookup moves a key that only matters where the preserved side has no b.
    sql(s"UPDATE ${p}_one SET b = 'b9' WHERE a = '/res/r3'")
    sql(s"DELETE FROM ${p}_one WHERE a = '/res/r6'")
    refresh(p, q)
    sql(s"INSERT INTO ${p}_two VALUES ('/res/r1/', 'y-new')")
    sql(s"DELETE FROM ${p}_two WHERE a = '/RES/r4'")
    refresh(p, q)
  }

  it("refreshes a mixed COALESCE lookup key across event NULL transitions, deletes and ties") {
    val p = "smxe"
    val q = setup(p)
    // A NULL b hands the key to the first lookup, and a non-NULL b takes it back.
    sql(s"INSERT INTO ${p}_raw VALUES (100, 9, ${time(600)}, FALSE, '/RES/r3//', 'b1', 'a-own')")
    sql(s"INSERT INTO ${p}_raw VALUES (101, 9, ${time(600)}, NULL, '/res/r4', NULL, 'a-lookup')")
    sql(s"INSERT INTO ${p}_raw VALUES (102, 9, ${time(601)}, NULL, '/res/r40', NULL, 'a-orphan')")
    refresh(p, q)
    // A newer delete event retires a canonical id.
    sql(s"INSERT INTO ${p}_raw VALUES (103, 9, ${time(700)}, TRUE, '/res/r5', 'b1', 'gone')")
    refresh(p, q)
    // Equal times fall through to the later order terms.
    sql(s"INSERT INTO ${p}_raw VALUES (104, 9, ${time(700)}, FALSE, '/res/r5', NULL, 'tie-low')")
    sql(s"INSERT INTO ${p}_raw VALUES (105, 9, ${time(800)}, FALSE, '/res/r7', 'b0', 'tie-a')")
    sql(s"INSERT INTO ${p}_raw VALUES (106, 9, ${time(800)}, FALSE, '/res//r7', NULL, 'tie-b')")
    refresh(p, q)
  }

  it("refreshes a mixed COALESCE lookup key when every input changes together") {
    val p = "smxa"
    val q = setup(p)
    sql(s"INSERT INTO ${p}_raw VALUES (100, 9, ${time(600)}, FALSE, '/res/r9', NULL, 'a-all')")
    sql(s"INSERT INTO ${p}_raw VALUES (101, 9, ${time(600)}, TRUE, '/res/r2', NULL, 'gone')")
    sql(s"UPDATE ${p}_one SET b = 'b7' WHERE a = '/res/r9'")
    sql(s"INSERT INTO ${p}_two VALUES ('/res/r9', 'y-all')")
    sql(s"INSERT INTO ${p}_three VALUES ('b7', 1, ${time(600)}, 'k93'), ('b0', 2, ${time(600)}, 'k94')")
    sql(s"INSERT INTO ${p}_four VALUES (2, 'n-all', ${time(600)}, 'k95')")
    refresh(p, q)
    sql(s"UPDATE ${p}_raw SET b = NULL WHERE attr = 'a-all'")
    sql(s"DELETE FROM ${p}_three WHERE pk = 'k93'")
    refresh(p, q)
  }

  it("refreshes a mixed key whose preserved operand is NULL only for some rows") {
    // A preserved operand can be non-NULL without any preserved column: probing it with
    // the lookup's values substituted would miss lookup-keyed changes.
    val p = "smxs"
    val q = setup(p, "COALESCE(CASE WHEN r0.ver = 1 THEN CAST(NULL AS STRING) ELSE 'b0' END, r1.b)")
    // The winners for r1 and r4 carry ver = 1, so the first lookup supplies their key.
    sql(s"UPDATE ${p}_one SET b = 'b8' WHERE a IN ('/res/r1', '/res/r4')")
    refresh(p, q)
    // Only the third lookup changes, on a key that only the first lookup supplies.
    sql(s"INSERT INTO ${p}_three VALUES ('b8', 2, ${time(600)}, 'k96')")
    refresh(p, q)
    sql(s"INSERT INTO ${p}_three VALUES ('b8', 0, ${time(601)}, 'k97')")
    refresh(p, q)
    sql(s"INSERT INTO ${p}_three VALUES ('b0', 1, ${time(610)}, 'k98')")
    refresh(p, q)
    sql(s"INSERT INTO ${p}_raw VALUES (100, 1, ${time(620)}, FALSE, '/res/r5', NULL, 'flag-on')")
    refresh(p, q)
  }

  it("refuses a mixed key whose lookup operand survives a missing lookup row") {
    val p = "smxr"
    setup(p, "COALESCE(r0.b, CASE WHEN r1.b IS NULL THEN 'b0' ELSE r1.b END)")
    sql(s"INSERT INTO ${p}_three VALUES ('b0', 2, ${time(600)}, 'k98')")
    parents.foreach(n => refreshMv(s"${p}_$n"))
    val start = mvDataVersion(s"${p}_dim")
    val error = intercept[Exception] {
      sql(s"REFRESH MATERIALIZED VIEW ${p}_dim EXPECT QUERY HASH '$hash' IF EXISTS").collect()
    }
    Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString(" ") should
      include("Cannot restrict the preserved window input")
    mvDataVersion(s"${p}_dim") shouldBe start
  }
}
