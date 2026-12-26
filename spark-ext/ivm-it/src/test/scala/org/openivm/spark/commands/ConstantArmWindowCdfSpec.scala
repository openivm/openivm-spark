package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A ranked view beside a constant member: the latest row per key looked up through a LEFT JOIN, with a constant
  * unknown member appended, or a UNION ALL arm that labels its rows with a literal, looked up by that label after the
  * ranking. The constant member holds no window, and a literal label selects all of its arm's rows or none, so the
  * refresh stays exact as the lookups change. An arm labelled with a literal above a window that STRUCT(*) orders over
  * a join, whose sides repeat column names, is repaired whole, so a ranking over a summary of such arms stays exact as
  * its lookups renumber (#482).
  */
class ConstantArmWindowCdfSpec extends IvmParitySpecBase("constant-arm-window") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def refreshesExactly(view: String, query: String, changes: Seq[Seq[String]]): Unit = {
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    assertMvCorrect(view, query)
    changes.foreach { batch =>
      batch.foreach(sql)
      withClue(s"after ${batch.mkString("; ")}: ") {
        sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS")
          .head()
          .getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  it("appends an unknown member to the latest row per key looked up through a LEFT JOIN") {
    sql("CREATE TABLE caw_a_snap (id STRING, seen_at TIMESTAMP, ver BIGINT, kind STRING) USING DELTA")
    sql("CREATE TABLE caw_a_place (id STRING, path STRING, is_main BOOLEAN) USING DELTA")
    sql("INSERT INTO caw_a_snap VALUES ('a', TIMESTAMP'2026-12-01 00:00:00', 1, 'x')")
    sql("INSERT INTO caw_a_place VALUES ('a', '/p/a', true)")
    val query =
      """WITH ranked AS (
        |  SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY seen_at DESC NULLS LAST, ver DESC NULLS LAST, STRUCT(*))
        |    AS rn
        |  FROM caw_a_snap WHERE id IS NOT NULL
        |), latest AS (SELECT * FROM ranked WHERE rn = 1)
        |SELECT latest.id, place.path, latest.kind, latest.seen_at
        |FROM latest LEFT JOIN caw_a_place place ON latest.id = place.id AND place.is_main
        |UNION ALL
        |SELECT 'UNKNOWN', 'UNKNOWN', CAST(NULL AS STRING), CAST(NULL AS TIMESTAMP)""".stripMargin
    refreshesExactly(
      "caw_a_members",
      query,
      Seq(
        Seq(
          "INSERT INTO caw_a_snap VALUES ('a', TIMESTAMP'2026-12-02 00:00:00', 2, 'y'), " +
            "('b', TIMESTAMP'2026-12-02 00:00:00', 1, 'x')",
          "INSERT INTO caw_a_place VALUES ('b', '/p/b', true)"
        ),
        Seq("UPDATE caw_a_place SET path = '/p/a2' WHERE id = 'a'"),
        Seq("UPDATE caw_a_place SET is_main = false WHERE id = 'b'"),
        Seq("DELETE FROM caw_a_snap WHERE id = 'a' AND ver = 2"),
        Seq("INSERT INTO caw_a_snap VALUES ('UNKNOWN', TIMESTAMP'2026-12-03 00:00:00', 1, 'z')"),
        Seq("DELETE FROM caw_a_snap WHERE id = 'UNKNOWN'", "INSERT INTO caw_a_place VALUES ('UNKNOWN', '/p/u', true)")
      )
    )
  }

  it("looks up a literal arm label after ranking a UNION ALL, as the label's lookup changes") {
    sql("CREATE TABLE caw_b_facts (k INT, v INT) USING DELTA")
    sql("CREATE TABLE caw_b_items (k INT, label STRING, v BIGINT) USING DELTA")
    sql("CREATE TABLE caw_b_names (label STRING, name STRING) USING DELTA")
    sql("INSERT INTO caw_b_facts VALUES (1, 2), (1, 3), (2, 4)")
    sql("INSERT INTO caw_b_items VALUES (1, 'X', 9), (2, 'TOTAL', 1)")
    sql("INSERT INTO caw_b_names VALUES ('TOTAL', 'sum'), ('X', 'x')")
    val query =
      """WITH combined AS (
        |  SELECT k, 'TOTAL' AS label, SUM(v) AS v FROM caw_b_facts GROUP BY k
        |  UNION ALL
        |  SELECT k, label, v FROM caw_b_items
        |), ranked AS (
        |  SELECT k, label, v, ROW_NUMBER() OVER (PARTITION BY k, label ORDER BY v DESC, STRUCT(*)) AS rn FROM combined
        |)
        |SELECT r.k, r.label, r.v, n.name FROM ranked r INNER JOIN caw_b_names n ON r.label = n.label
        |WHERE r.rn = 1""".stripMargin
    refreshesExactly(
      "caw_b_labeled",
      query,
      Seq(
        Seq("UPDATE caw_b_names SET name = 'all' WHERE label = 'TOTAL'"),
        Seq("INSERT INTO caw_b_facts VALUES (1, 5), (3, 1)"),
        Seq("INSERT INTO caw_b_items VALUES (1, 'X', 10), (1, 'TOTAL', 99)"),
        Seq("DELETE FROM caw_b_names WHERE label = 'TOTAL'"),
        Seq("INSERT INTO caw_b_names VALUES ('TOTAL', 'sum')", "DELETE FROM caw_b_facts WHERE k = 2")
      )
    )
  }

  it("ranks a summary of labelled arms, one keyed by a literal above a STRUCT(*)-tied window over a join") {
    def create(view: String, policy: String, query: String): Unit =
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
          s"REFRESH POLICY $policy AS $query"
      )
    def refresh(view: String): (String, String) = {
      val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      row.getAs[String]("outcome") -> row.getAs[String]("reason")
    }
    sql(
      "CREATE TABLE caw_c_stages (rid STRING, svc STRING, region STRING, status STRING, start_time TIMESTAMP, " +
        "dur DOUBLE) USING DELTA"
    )
    sql(
      "CREATE TABLE caw_c_rollouts (rid STRING, svc STRING, env STRING, ok BOOLEAN, start_time TIMESTAMP, " +
        "dur DOUBLE) USING DELTA"
    )
    sql("CREATE TABLE caw_c_releases (svc STRING, rid STRING, start_time TIMESTAMP, gap DOUBLE) USING DELTA")
    sql("CREATE TABLE caw_c_svc_src (svc STRING, label STRING) USING DELTA")
    sql("CREATE TABLE caw_c_region_src (region STRING) USING DELTA")
    sql("CREATE TABLE caw_c_env_src (env STRING, cloud STRING) USING DELTA")
    sql(
      """INSERT INTO caw_c_rollouts VALUES
        |('r1','g1','prod',true,TIMESTAMP'2026-12-01 01:00:00',10.0),
        |('r2','g1','prod',true,TIMESTAMP'2026-12-01 05:00:00',12.0),
        |('r3','g2','test',true,TIMESTAMP'2026-12-01 03:00:00',8.5),
        |('r4','g2','prod',false,TIMESTAMP'2026-12-01 04:00:00',9.0)""".stripMargin
    )
    sql(
      """INSERT INTO caw_c_stages VALUES
        |('r1','g1','east','Succeeded',TIMESTAMP'2026-12-01 01:10:00',60.0),
        |('r1','g1','west','Succeeded',TIMESTAMP'2026-12-01 01:20:00',61.5),
        |('r2','g1','east','Succeeded',TIMESTAMP'2026-12-01 05:10:00',58.0),
        |('r3','g2','east','Succeeded',TIMESTAMP'2026-12-01 03:10:00',30.0),
        |('r3','g2','east','Failed',TIMESTAMP'2026-12-01 03:20:00',31.0)""".stripMargin
    )
    sql(
      """INSERT INTO caw_c_releases VALUES
        |('g1','r1',TIMESTAMP'2026-12-01 01:00:00',NULL),('g1','r2',TIMESTAMP'2026-12-01 05:00:00',4.0),
        |('g2','r3',TIMESTAMP'2026-12-01 03:00:00',NULL)""".stripMargin
    )
    sql("INSERT INTO caw_c_svc_src VALUES ('g1','one'),('g2','two')")
    sql("INSERT INTO caw_c_region_src VALUES ('east'),('west')")
    sql("INSERT INTO caw_c_env_src VALUES ('prod','public'),('test','public'),('unknown','none')")
    // Each lookup's key is a ranking that renumbers as rows are added.
    val lookups = Seq(
      "caw_c_svc" -> ("SELECT CAST(ROW_NUMBER() OVER (ORDER BY svc) AS INT) AS svc_key, svc, MAX(label) AS label " +
        "FROM caw_c_svc_src GROUP BY svc"),
      "caw_c_region" -> "SELECT CAST(ROW_NUMBER() OVER (ORDER BY region) AS INT) AS region_key, region FROM caw_c_region_src",
      "caw_c_env" -> "SELECT CAST(ROW_NUMBER() OVER (ORDER BY cloud, env) AS INT) AS env_key, env, cloud FROM caw_c_env_src"
    )
    lookups.foreach { case (view, query) => create(view, "INCREMENTAL STRICT", query) }
    // STRUCT(*) repeats rid, svc, start_time and dur, which both sides of the join have, and the second scoped arm
    // keys every row by the literal 'unknown'.
    val query =
      """WITH svc_events AS (
        |  SELECT e.svc, CAST(NULL AS STRING) AS region, 'AllRegions' AS scope, COALESCE(r.env, 'unknown') AS env,
        |    e.start_time, e.gap
        |  FROM caw_c_releases e LEFT JOIN caw_c_rollouts r ON e.rid = r.rid),
        |region_raw AS (
        |  SELECT s.svc, s.region, COALESCE(e.env, 'unknown') AS env, s.start_time,
        |    LAG(s.start_time) OVER (PARTITION BY s.svc, s.region ORDER BY s.start_time, s.rid, STRUCT(*)) AS prev_time
        |  FROM caw_c_stages s INNER JOIN caw_c_rollouts e ON s.rid = e.rid
        |  WHERE s.region IS NOT NULL AND s.status = 'Succeeded' AND e.ok),
        |region_events AS (
        |  SELECT svc, region, 'PerRegion' AS scope, env, start_time,
        |    CASE WHEN prev_time IS NULL THEN NULL
        |      ELSE (CAST(start_time AS DOUBLE) - CAST(prev_time AS DOUBLE)) / 3600.0 END AS gap
        |  FROM region_raw),
        |events AS (SELECT * FROM svc_events UNION ALL SELECT * FROM region_events),
        |scoped AS (
        |  SELECT svc, region, scope, 'PerEnvironment' AS env_scope, env, start_time, gap FROM events
        |  UNION ALL
        |  SELECT svc, region, scope, 'AllEnvironments' AS env_scope, 'unknown' AS env, start_time, gap FROM events),
        |summary AS (
        |  SELECT svc, region, scope, env_scope, env, COUNT(*) AS n, MIN(start_time) AS first_time,
        |    MAX(start_time) AS last_time, AVG(gap) AS avg_gap
        |  FROM scoped GROUP BY svc, region, scope, env_scope, env)
        |SELECT CAST(ROW_NUMBER() OVER (ORDER BY sm.scope, sm.env_scope, sm.svc, sm.region, sm.env, STRUCT(*)) AS INT)
        |    AS fact_key,
        |  ds.svc_key, dr.region_key, de.env_key, sm.svc, sm.region, sm.scope, sm.env, sm.env_scope,
        |  CAST(sm.n AS INT) AS n, sm.first_time, sm.last_time, CAST(ROUND(sm.avg_gap, 2) AS DOUBLE) AS gap_hours
        |FROM summary sm
        |LEFT JOIN caw_c_svc ds ON sm.svc = ds.svc
        |LEFT JOIN caw_c_region dr ON sm.region = dr.region
        |LEFT JOIN caw_c_env de ON sm.env = de.env""".stripMargin
    val facts = Seq("caw_c_strict" -> "INCREMENTAL STRICT", "caw_c_auto" -> "AUTO")
    facts.foreach { case (view, policy) => create(view, policy, query) }
    facts.foreach { case (view, _) => assertMvCorrect(view, query) }
    Seq(
      "lookups renumber" -> Seq(
        "INSERT INTO caw_c_svc_src VALUES ('g0','zero')",
        "INSERT INTO caw_c_region_src VALUES ('central')",
        "INSERT INTO caw_c_env_src VALUES ('ame','public')"
      ),
      "lookup attribute" -> Seq("UPDATE caw_c_svc_src SET label = 'uno' WHERE svc = 'g1'"),
      "sources" -> Seq(
        "INSERT INTO caw_c_rollouts VALUES ('r5','g1','prod',true,TIMESTAMP'2026-12-01 07:00:00',11.0)",
        "INSERT INTO caw_c_releases VALUES ('g1','r5',TIMESTAMP'2026-12-01 07:00:00',2.0)",
        "INSERT INTO caw_c_stages VALUES ('r5','g1','west','Succeeded',TIMESTAMP'2026-12-01 07:10:00',59.0)",
        "DELETE FROM caw_c_stages WHERE rid = 'r2'"
      )
    ).foreach { case (step, changes) =>
      changes.foreach(sql)
      lookups.foreach { case (view, _) => refresh(view) }
      facts.foreach { case (view, policy) =>
        withClue(s"$view after $step: ") {
          val (outcome, reason) = refresh(view)
          outcome shouldBe "incremental_executed"
          if (policy == "INCREMENTAL STRICT") reason shouldBe "window_partition_keys"
          assertMvCorrect(view, query)
        }
      }
    }
  }
}
