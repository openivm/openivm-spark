package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A global ROW_NUMBER ordered through a STRUCT(*) tiebreak the engine can't prove redundant, over columns the view
  * doesn't output, keeps those columns hidden in the view's backing table, so a refresh renumbers from the view's own
  * rows (#374).
  */
class HiddenOrdinalKeyCdfSpec extends IvmParitySpecBase("hidden-ordinal-key") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  private def cdfExact(view: String, start: Long): Unit = {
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

  private def maintains(view: String, query: String, changes: Seq[String], upstream: Seq[String] = Nil): Unit = {
    sql(s"EXPLAIN CREATE MATERIALIZED VIEW ${view}_probe REFRESH POLICY INCREMENTAL STRICT AS $query")
      .head()
      .getAs[String]("plan") should include("The Materialized View can be incrementally refreshed.")
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $query")
    spark.table(view).columns.filter(_.startsWith("openivm_ordinal_key_")) shouldBe empty
    spark.read.format("delta").load(mvDataLocation(view)).columns should contain("openivm_ordinal_key_0")
    assertMvCorrect(view, query)
    changes.foreach { change =>
      withClue(s"after $change: ") {
        sql(change)
        upstream.foreach(refreshMv)
        val start = mvDataVersion(view)
        sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS")
          .head()
          .getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(view, query)
        if (mvDataVersion(view) > start) cdfExact(view, start)
      }
    }
  }

  it("keeps a member key's tiebreak hidden over a LEFT JOIN fan-out that repeats the key") {
    sql("CREATE TABLE hok_m_src (id BIGINT) USING DELTA")
    sql("CREATE TABLE hok_m_cand (id BIGINT, name STRING, kind STRING, n1 INT) USING DELTA")
    sql("CREATE TABLE hok_m_class (id STRING, class STRING) USING DELTA")
    sql("CREATE TABLE hok_m_unit (id BIGINT, unit STRING) USING DELTA")
    sql("INSERT INTO hok_m_src VALUES (10), (20), (30), (20)")
    sql(
      "INSERT INTO hok_m_cand VALUES (10, 'Alpha', 'K1', 3), (10, 'Alfa', 'K1', 1), (20, '', 'K2', 2), " +
        "(30, 'Gamma', '', 1)"
    )
    sql("INSERT INTO hok_m_class VALUES ('10', 'A'), ('10', 'B'), ('30', 'C'), ('20', 'Z')")
    sql("INSERT INTO hok_m_unit VALUES (10, 'U1'), (30, 'U3'), (30, NULL)")
    sql("CREATE MATERIALIZED VIEW hok_m_ids REFRESH POLICY AUTO AS SELECT DISTINCT id FROM hok_m_src")
    // The class and unit lookups can hold several rows per id, so id repeats and the struct breaks real ties.
    val query =
      """WITH attrs AS (
        | SELECT id, name, kind FROM (
        |  SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY n1 DESC, COALESCE(NULLIF(name, ''), 'Unknown'),
        |   STRUCT(*)) AS rn
        |  FROM hok_m_cand) s
        | WHERE rn = 1),
        |top AS (SELECT DISTINCT CAST(id AS BIGINT) AS id, class FROM hok_m_class WHERE class IN ('A', 'B', 'C')),
        |enriched AS (
        | SELECT u.id, a.name, a.kind, o.unit, top.id IS NOT NULL AS is_top, top.class
        | FROM hok_m_ids u LEFT JOIN attrs a ON u.id = a.id LEFT JOIN top ON u.id = top.id
        | LEFT JOIN hok_m_unit o ON u.id = o.id)
        |SELECT CAST(ROW_NUMBER() OVER (ORDER BY id, STRUCT(*)) AS INT) AS member_key, id,
        | COALESCE(NULLIF(name, ''), 'Unknown') || ' (' || id || ')' AS name,
        | COALESCE(NULLIF(kind, ''), 'Unknown') AS kind, COALESCE(unit, 'Unknown') AS unit, is_top, class
        |FROM enriched SORT BY member_key, id""".stripMargin
    maintains(
      "hok_m_dim",
      query,
      Seq(
        // A new first id shifts every key after it.
        "INSERT INTO hok_m_src VALUES (5)",
        // A new winning attribute row reorders the rows of id 10 among themselves.
        "INSERT INTO hok_m_cand VALUES (10, 'Aardvark', 'K0', 9)",
        // A third class adds a row for id 10, and a removed unit takes one from id 30.
        "INSERT INTO hok_m_class VALUES ('10', 'C')",
        "DELETE FROM hok_m_unit WHERE id = 30 AND unit IS NULL",
        // A unit that maps to the outputs' 'Unknown' still sorts as itself.
        "INSERT INTO hok_m_unit VALUES (20, NULL), (20, 'Unknown')",
        "DELETE FROM hok_m_src WHERE id = 10"
      ),
      upstream = Seq("hok_m_ids")
    )
  }

  private def rolling(prefix: String, unpivot: Boolean): String = {
    def first(c: String): String =
      s"FIRST_VALUE($c, TRUE) OVER (PARTITION BY entity_id, report_date ORDER BY ingest_ts DESC NULLS LAST, " +
        s"eff_start DESC NULLS LAST, STRUCT(*) ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS $c"
    def status(c: String): String =
      s"CASE WHEN LOWER(COALESCE(m.st_$c, '')) IN ('ready', 'notready') THEN m.st_$c END AS $c"
    def ready(c: String): String = s"LOWER(COALESCE(l.$c, '')) IN ('ready', 'notready')"
    def bucket(c: String, b: String): String =
      s"""SELECT d.*, '$b' AS target_bucket,
         | CASE WHEN LOWER(COALESCE(l.$c, '')) = 'ready' THEN 'ready'
         |  WHEN LOWER(COALESCE(l.$c, '')) = 'notready' THEN 'not ready' ELSE 'not assessed' END AS ready_status
         | FROM ${prefix}_d d LEFT JOIN lms l ON d.entity_id = l.entity_id AND d.report_date = l.report_date""".stripMargin
    val picked =
      if (unpivot) Seq(bucket("a", "B1"), bucket("b", "B2"), bucket("c", "B3")).mkString("\n UNION ALL\n")
      else
        s"""SELECT d.* FROM ${prefix}_d d LEFT JOIN lms l ON d.entity_id = l.entity_id AND d.report_date = l.report_date
           | WHERE ${ready("a")} OR ${ready("b")} OR ${ready("c")}""".stripMargin
    val extra  = if (unpivot) Seq("target_bucket", "ready_status") else Nil
    val keys   = Seq("report_date", "g1", "g2", "s1", "s2", "s3") ++ extra
    val listed = keys.mkString(", ")
    val on = (Seq("report_date", "g1", "g2") ++ extra).map(k => s"a.$k = m.$k") ++
      Seq("s1", "s2", "s3").map(k => s"COALESCE(a.$k, '') = COALESCE(m.$k, '')")
    s"""WITH k AS (SELECT DISTINCT entity_id, report_date, EXPLODE(keys) AS key FROM ${prefix}_d),
       |mc AS (SELECT k.entity_id, k.report_date, m.ingest_ts, m.eff_start, ${status("a")}, ${status("b")},
       | ${status("c")} FROM ${prefix}_m m INNER JOIN k ON m.key = k.key),
       |lms AS (SELECT DISTINCT entity_id, report_date, ${first("a")}, ${first("b")}, ${first("c")} FROM mc),
       |picked AS ($picked),
       |agg AS (SELECT $listed, COUNT(DISTINCT entity_id) AS n, SUM(vcore) AS v FROM picked GROUP BY $listed),
       |aggm AS (SELECT $listed, SUM(pcores) AS p
       | FROM (SELECT DISTINCT $listed, machine_id, pcores FROM picked WHERE machine_id IS NOT NULL) x
       | GROUP BY $listed)
       |SELECT /*+ REPARTITION(1) */
       | CAST(ROW_NUMBER() OVER (ORDER BY ${keys.map("a." + _).mkString(", ")}, STRUCT(*)) AS INT) AS primary_key,
       | ${keys.map("a." + _).mkString(", ")}, CAST(a.n AS INT) AS n, CAST(a.v AS DOUBLE) AS v,
       | CAST(COALESCE(m.p, 0) AS INT) AS p
       |FROM agg a LEFT JOIN aggm m ON ${on.mkString(" AND ")}
       |WHERE a.n > 0
       |SORT BY ${keys.map("a." + _).mkString(", ")}""".stripMargin
  }

  private def rollingTables(prefix: String): Unit = {
    sql(
      s"CREATE TABLE ${prefix}_d (entity_id STRING, report_date DATE, keys ARRAY<STRING>, g1 INT, g2 INT, " +
        "s1 STRING, s2 STRING, s3 STRING, vcore DOUBLE, machine_id STRING, pcores INT) USING DELTA"
    )
    sql(
      s"CREATE TABLE ${prefix}_m (key STRING, ingest_ts TIMESTAMP, eff_start TIMESTAMP, st_a STRING, st_b STRING, " +
        "st_c STRING) USING DELTA"
    )
    // e1 and e2 differ only by NULL against '' in s1 and s2, so the COALESCE-keyed join matches each to both groups.
    sql(
      s"INSERT INTO ${prefix}_d VALUES " +
        "('e1', DATE'2026-12-01', array('k1', 'k2'), 1, 2, NULL, '', 'L1', 4.0, 'm1', 8), " +
        "('e2', DATE'2026-12-01', array('k3'), 1, 2, '', NULL, 'L1', 2.0, 'm2', 4), " +
        "('e3', DATE'2026-12-01', array('k4'), 1, 3, 'P', 'C', NULL, 1.0, NULL, 2)"
    )
    sql(
      s"INSERT INTO ${prefix}_m VALUES " +
        "('k1', TIMESTAMP'2026-11-30 00:00:00', TIMESTAMP'2026-11-30 00:00:00', 'Ready', NULL, 'NotReady'), " +
        "('k2', TIMESTAMP'2026-11-29 00:00:00', TIMESTAMP'2026-11-29 00:00:00', 'NotReady', 'Ready', 'x'), " +
        "('k3', TIMESTAMP'2026-11-28 00:00:00', TIMESTAMP'2026-11-28 00:00:00', NULL, 'Ready', NULL), " +
        "('k4', TIMESTAMP'2026-11-28 00:00:00', TIMESTAMP'2026-11-28 00:00:00', 'Ready', NULL, NULL)"
    )
  }

  private def rollingChanges(prefix: String): Seq[String] = Seq(
    // A new entity in a group of its own, before every other group.
    s"INSERT INTO ${prefix}_d VALUES ('e4', DATE'2026-11-30', array('k1'), 0, 0, NULL, NULL, NULL, 3.0, 'm4', 2)",
    // A third group matching the same COALESCE'd values widens the fan-out.
    s"INSERT INTO ${prefix}_d VALUES ('e5', DATE'2026-12-01', array('k3'), 1, 2, '', '', 'L1', 5.0, 'm5', 1)",
    // A newer status moves entities between groups.
    s"INSERT INTO ${prefix}_m VALUES ('k3', TIMESTAMP'2026-12-01 00:00:00', TIMESTAMP'2026-12-01 00:00:00', " +
      "'NotReady', NULL, 'Ready')",
    s"UPDATE ${prefix}_d SET pcores = 12 WHERE entity_id = 'e1'",
    s"DELETE FROM ${prefix}_d WHERE entity_id = 'e2'"
  )

  it("keeps a grain's tiebreak hidden over a COALESCE-keyed LEFT JOIN whose NULL and empty groups match") {
    rollingTables("hok_r")
    maintains("hok_r_fact", rolling("hok_r", unpivot = false), rollingChanges("hok_r"))
  }

  it("keeps an unpivoted grain's tiebreak hidden over the same COALESCE-keyed LEFT JOIN") {
    rollingTables("hok_u")
    maintains("hok_u_fact", rolling("hok_u", unpivot = true), rollingChanges("hok_u"))
  }

  // Failure streaks numbered over all rows: streaks have disjoint sequences, but the engine proves only the GROUP BY
  // key, which STRUCT(*) reaches through the streak group, a column the view doesn't output.
  it("keeps the streak group hidden and renumbers episodes as streaks grow, merge and leave") {
    sql("CREATE TABLE hok_e_runs (definition_id INT, suite_id STRING, seq BIGINT, failed BOOLEAN) USING DELTA")
    sql("""INSERT INTO hok_e_runs VALUES (1,'a',1,true),(1,'a',2,true),(1,'a',3,false),(1,'a',4,true),
          |(2,'b',1,true),(2,'b',2,false),(2,'b',3,true)""".stripMargin)
    val query =
      """WITH streaks AS (
        | SELECT definition_id, suite_id, seq,
        |  seq - ROW_NUMBER() OVER (PARTITION BY definition_id, suite_id ORDER BY seq, STRUCT(*)) AS streak_group
        | FROM hok_e_runs WHERE failed
        |), e AS (
        | SELECT definition_id, suite_id, streak_group, MIN(seq) AS first_seq, MAX(seq) AS last_seq,
        |  COUNT(*) AS fail_count
        | FROM streaks GROUP BY definition_id, suite_id, streak_group
        |)
        |SELECT CAST(ROW_NUMBER() OVER (ORDER BY e.definition_id, e.suite_id, e.first_seq, STRUCT(*)) AS INT)
        |  AS episode_key, e.definition_id, e.suite_id, e.first_seq, e.last_seq, e.fail_count
        |FROM e""".stripMargin
    maintains(
      "hok_e_episode",
      query,
      Seq(
        // A failure extends the last streak of suite a.
        "INSERT INTO hok_e_runs VALUES (1,'a',5,true)",
        // A definition before every other one shifts every key.
        "INSERT INTO hok_e_runs VALUES (0,'z',7,true)",
        // A run that now fails joins two streaks into one episode.
        "UPDATE hok_e_runs SET failed = true WHERE definition_id = 1 AND seq = 3",
        // Removing a definition closes the gap it leaves.
        "DELETE FROM hok_e_runs WHERE definition_id = 0"
      )
    )
    // A policy round trip keeps the hidden column, and STRICT accepts the view again.
    sql("ALTER MATERIALIZED VIEW hok_e_episode SET REFRESH POLICY AUTO")
    sql("ALTER MATERIALIZED VIEW hok_e_episode SET REFRESH POLICY INCREMENTAL STRICT")
    sql("INSERT INTO hok_e_runs VALUES (2,'b',4,true),(2,'b',5,true)")
    sql(s"REFRESH MATERIALIZED VIEW hok_e_episode EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String]("outcome") shouldBe "incremental_executed"
    spark.read.format("delta").load(mvDataLocation("hok_e_episode")).columns should contain("openivm_ordinal_key_0")
    assertMvCorrect("hok_e_episode", query)
  }
}
