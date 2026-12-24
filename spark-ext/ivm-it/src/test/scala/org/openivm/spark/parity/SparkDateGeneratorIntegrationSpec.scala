package org.openivm.spark.parity

import org.apache.logging.log4j.{Level, LogManager}
import org.apache.logging.log4j.core.config.Configurator
import org.openivm.spark.common.{ChangeFeedMode, FeatureGate, MvCatalog, RefreshProfileCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

abstract class SparkDateGeneratorScenarios extends IvmParitySpecBase("date-generator") {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.WindowRunningIncrementalEnabledKey   -> "true",
    FeatureGate.GroupedWindowStateEnabledKey         -> "true",
    FeatureGate.CompileClassificationCacheEnabledKey -> "true",
    FeatureGate.ProfileRefreshKey                    -> "true"
  )

  it("incrementally expands daily date sequences and preserves invalid bounds") {
    Seq("UTC", "America/Los_Angeles", "Pacific/Apia").zipWithIndex.foreach { case (zone, index) =>
      spark.conf.set("spark.sql.session.timeZone", zone)
      val source = s"date_gen_source_$index"
      val mv     = s"date_gen_mv_$index"
      sql(s"CREATE TABLE $source (id INT, start_date DATE, end_date DATE) USING DELTA")
      sql(s"""INSERT INTO $source VALUES
        |(1, DATE '2024-03-09', DATE '2024-03-12'),
        |(2, NULL, DATE '2024-03-11'),
        |(3, DATE '2024-11-02', DATE '2024-11-04'),
        |(6, DATE '2011-12-29', DATE '2011-12-31')""".stripMargin)
      val interval = if (index == 1) "INTERVAL 1 DAY" else "INTERVAL '1' DAY"
      val query = s"""SELECT t.id, explode(sequence(t.start_date, t.end_date, $interval)) AS d
        |FROM $source t""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW $mv AS $query")
      val id = spark.sessionState.sqlParser.parseTableIdentifier(mv)
      MvCatalog.lookup(spark, id).get.refreshType shouldBe RefreshTypeCode.SimpleProjection
      assertMvCorrect(mv, query)
      sql(s"UPDATE $source SET end_date = DATE '2024-03-14' WHERE id = 1")
      sql(s"DELETE FROM $source WHERE id = 3")
      sql(s"INSERT INTO $source VALUES (4, DATE '2024-03-15', DATE '2024-03-15')")
      refreshMv(mv)
      assertMvCorrect(mv, query)
      sql(s"INSERT INTO $source VALUES (5, DATE '2024-03-20', DATE '2024-03-19')")
      val level = LogManager.getRootLogger.getLevel
      Configurator.setRootLevel(Level.FATAL)
      try {
        intercept[Exception] { sql(query).collect() }
        intercept[Exception] { refreshMv(mv) }
      } finally Configurator.setRootLevel(level)
    }
  }

  it("maintains a window above an expanded date CTE") {
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    sql("CREATE TABLE date_gen_window_source (id INT, start_date DATE, end_date DATE) USING DELTA")
    sql("INSERT INTO date_gen_window_source VALUES (1, DATE '2024-01-01', DATE '2024-01-03')")
    val query = """WITH expanded AS (
      | SELECT t.id, explode(sequence(t.start_date, t.end_date, INTERVAL 1 DAY)) AS d
      | FROM date_gen_window_source t
      |) SELECT id, d, row_number() OVER (PARTITION BY id ORDER BY d) AS rn FROM expanded""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW date_gen_window_mv AS $query")
    val id = spark.sessionState.sqlParser.parseTableIdentifier("date_gen_window_mv")
    MvCatalog.lookup(spark, id).get.refreshType should not be RefreshTypeCode.FullRefresh
    assertMvCorrect("date_gen_window_mv", query)
    sql("UPDATE date_gen_window_source SET end_date = DATE '2024-01-04' WHERE id = 1")
    sql("INSERT INTO date_gen_window_source VALUES (2, DATE '2024-02-01', DATE '2024-02-02')")
    refreshMv("date_gen_window_mv")
    assertMvCorrect("date_gen_window_mv", query)
    sql("DELETE FROM date_gen_window_source WHERE id = 1")
    refreshMv("date_gen_window_mv")
    assertMvCorrect("date_gen_window_mv", query)
  }

  it("maintains daily dates following complex LEAD windows") {
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    sql("CREATE TABLE date_gen_lead (id INT, ts TIMESTAMP, deleted BOOLEAN, version INT, event_id INT) USING DELTA")
    sql("""INSERT INTO date_gen_lead VALUES
      |(1, TIMESTAMP '2024-01-01 10:00:00', false, 1, 1),
      |(1, TIMESTAMP '2024-01-03 10:00:00', NULL, 2, 2),
      |(1, TIMESTAMP '2024-01-04 10:00:00', true, 3, 3)""".stripMargin)
    val query = """WITH events AS (
      | SELECT id, ts, deleted,
      | LEAD(CAST(ts AS TIMESTAMP)) OVER (PARTITION BY id ORDER BY CAST(ts AS TIMESTAMP),
      |   COALESCE(deleted, FALSE), COALESCE(CAST(version AS STRING), ''),
      |   COALESCE(CAST(event_id AS STRING), '')) AS next_ts,
      | LEAD(COALESCE(deleted, FALSE), 2) OVER (PARTITION BY id ORDER BY CAST(ts AS TIMESTAMP),
      |   COALESCE(deleted, FALSE), COALESCE(CAST(version AS STRING), ''),
      |   COALESCE(CAST(event_id AS STRING), '')) AS next_deleted
      | FROM date_gen_lead
      |), bounds AS (
      | SELECT id, ts, next_deleted, CAST(ts AS DATE) AS start_date,
      |   CAST(COALESCE(next_ts, ts) AS DATE) AS end_date FROM events
      |) SELECT id, ts, next_deleted, explode(sequence(start_date, end_date, INTERVAL 1 DAY)) AS d FROM bounds""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW date_gen_lead_mv AS $query")
    val id = spark.sessionState.sqlParser.parseTableIdentifier("date_gen_lead_mv")
    MvCatalog.lookup(spark, id).get.refreshType should not be RefreshTypeCode.FullRefresh
    assertMvCorrect("date_gen_lead_mv", query)
    sql("INSERT INTO date_gen_lead VALUES (1, TIMESTAMP '2024-01-05 10:00:00', false, 4, 4)")
    sql("UPDATE date_gen_lead SET deleted = true WHERE event_id = 2")
    RefreshProfileCatalog.removeAll(spark)
    refreshMv("date_gen_lead_mv")
    RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
    assertMvCorrect("date_gen_lead_mv", query)
    sql("DELETE FROM date_gen_lead WHERE event_id = 3")
    RefreshProfileCatalog.removeAll(spark)
    refreshMv("date_gen_lead_mv")
    RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
    assertMvCorrect("date_gen_lead_mv", query)
  }

  it("maintains two daily generators in separate CTEs") {
    sql("CREATE TABLE date_gen_left (id INT, start_date DATE, end_date DATE) USING DELTA")
    sql("CREATE TABLE date_gen_right (id INT, start_date DATE, end_date DATE) USING DELTA")
    sql("INSERT INTO date_gen_left VALUES (1, DATE '2024-01-01', DATE '2024-01-02')")
    sql("INSERT INTO date_gen_right VALUES (1, DATE '2024-02-01', DATE '2024-02-02')")
    val query = """WITH l AS (
      | SELECT id, explode(sequence(start_date, end_date, INTERVAL 1 DAY)) AS ld FROM date_gen_left
      |), r AS (
      | SELECT id, explode(sequence(start_date, end_date, INTERVAL 1 DAY)) AS rd FROM date_gen_right
      |) SELECT l.id, l.ld, r.rd FROM l JOIN r ON l.id = r.id""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW date_gen_join_mv AS $query")
    val id = spark.sessionState.sqlParser.parseTableIdentifier("date_gen_join_mv")
    MvCatalog.lookup(spark, id).get.refreshType should not be RefreshTypeCode.FullRefresh
    assertMvCorrect("date_gen_join_mv", query)
    sql("UPDATE date_gen_left SET end_date = DATE '2024-01-03' WHERE id = 1")
    sql("INSERT INTO date_gen_right VALUES (1, DATE '2024-02-03', DATE '2024-02-03')")
    RefreshProfileCatalog.removeAll(spark)
    refreshMv("date_gen_join_mv")
    RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
    assertMvCorrect("date_gen_join_mv", query)
    sql("DELETE FROM date_gen_right WHERE start_date = DATE '2024-02-01'")
    RefreshProfileCatalog.removeAll(spark)
    refreshMv("date_gen_join_mv")
    RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
    assertMvCorrect("date_gen_join_mv", query)
  }

  it("uses the same fixed cutoff and interval expiry at creation and incremental refresh") {
    val source = "date_gen_clock"
    val mv     = "date_gen_clock_mv"
    spark.conf.set("spark.sql.session.timeZone", "America/Los_Angeles")
    sql(s"CREATE TABLE $source (id INT, ts TIMESTAMP) USING DELTA")
    sql(s"""INSERT INTO $source VALUES (1, TIMESTAMP '2024-03-08 23:59:59.999999'),
      |(2, TIMESTAMP '2024-03-12 00:00:00.123456'), (3, NULL)""".stripMargin)
    val query = s"""WITH cutoff AS (SELECT CAST('2024-03-12 00:00:00.123456' AS TIMESTAMP) AS t)
      |SELECT id, ts + INTERVAL 1 HOUR AS short_expiry, ts + INTERVAL 60 HOURS AS expiry,
      |TO_DATE(ts + INTERVAL 73 HOURS) AS last_day FROM $source CROSS JOIN cutoff WHERE ts <= t""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect(mv, query)
    sql(s"""INSERT INTO $source VALUES (4, TIMESTAMP '2024-03-12 00:00:00.123457'),
      |(5, TIMESTAMP '2024-03-11 23:59:59.999999')""".stripMargin)
    sql(s"UPDATE $source SET ts = NULL WHERE id = 1")
    RefreshProfileCatalog.removeAll(spark)
    refreshMv(mv)
    RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
    assertMvCorrect(mv, query)
  }

  it("maintains a lateral daily calendar across changing global extrema") {
    val source = "date_gen_global"
    val mv     = "date_gen_global_mv"
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    sql(s"CREATE TABLE $source (id INT, ts TIMESTAMP) USING DELTA")
    val query = s"""WITH bounds AS (SELECT MIN(TO_DATE(ts)) AS lo, MAX(ts) AS hi FROM $source)
      |SELECT cal.d AS sample_day FROM bounds
      |LATERAL VIEW EXPLODE(SEQUENCE(bounds.lo, TO_DATE(bounds.hi), INTERVAL 1 DAY)) cal AS d""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect(mv, query)
    def check(dml: String*): Unit = {
      dml.foreach(sql(_))
      RefreshProfileCatalog.removeAll(spark)
      refreshMv(mv)
      RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
      assertMvCorrect(mv, query)
    }
    check(s"""INSERT INTO $source VALUES (1, TIMESTAMP '2024-01-02 12:00:00'),
      |(2, TIMESTAMP '2024-01-02 12:00:00'), (3, TIMESTAMP '2024-01-04 23:59:59'),
      |(7, TIMESTAMP '2024-01-04 23:59:59'), (4, NULL)""".stripMargin)
    check(
      s"DELETE FROM $source WHERE id = 1",
      s"UPDATE $source SET ts = TIMESTAMP '2024-01-07 00:00:00' WHERE id = 3",
      s"INSERT INTO $source VALUES (5, TIMESTAMP '2023-12-31 23:59:59')"
    )
    check(s"DELETE FROM $source WHERE id IN (3, 5, 7)")
    check(s"DELETE FROM $source WHERE ts IS NOT NULL")
    check(s"DELETE FROM $source", s"INSERT INTO $source VALUES (6, TIMESTAMP '2024-02-01 01:00:00')")
  }

  private def datedEvents(source: String): String =
    s"""WITH clock AS (SELECT CAST('2024-01-06 00:00:00.123456' AS TIMESTAMP) AS t),
      |eligible AS (SELECT e.* FROM $source e CROSS JOIN clock WHERE CAST(e.ts AS TIMESTAMP) <= clock.t),
      |bounds AS (SELECT MIN(TO_DATE(CAST(e.ts AS TIMESTAMP))) AS lo, MAX(clock.t) AS hi
      |  FROM eligible e CROSS JOIN clock),
      |dates AS (SELECT date_format(g.d, 'yyyyMMdd') AS day_key, CAST(g.d AS TIMESTAMP) AS midnight, g.d
      |  FROM bounds b LATERAL VIEW EXPLODE(SEQUENCE(b.lo, TO_DATE(b.hi), INTERVAL 1 DAY)) g AS d),
      |windows AS (SELECT k, TO_DATE(ts) AS lo, TO_DATE(LEAST(ts + INTERVAL 60 HOURS, hi)) AS hi
      |  FROM eligible CROSS JOIN bounds),
      |candidates AS (SELECT k, EXPLODE(SEQUENCE(lo, hi, INTERVAL 1 DAY)) AS d FROM windows),
      |observations AS (SELECT c.k, d.d, d.day_key, d.midnight FROM candidates c JOIN dates d ON d.d = c.d)
      |""".stripMargin

  it("joins a fixed-cutoff global calendar to per-event expiry dates") {
    val source = "date_gen_observations"
    val mv     = "date_gen_observations_mv"
    spark.conf.set("spark.sql.session.timeZone", "UTC")
    sql(s"CREATE TABLE $source (k INT, ts TIMESTAMP) USING DELTA")
    sql(s"""INSERT INTO $source VALUES (1, TIMESTAMP '2024-01-02 23:59:59.999999'),
      |(2, TIMESTAMP '2024-01-04 00:00:00'), (3, NULL)""".stripMargin)
    val query = datedEvents(source) + "SELECT k, day_key, midnight FROM observations"
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect(mv, query)
    sql(s"DELETE FROM $source WHERE k = 1")
    sql(s"""INSERT INTO $source VALUES (1, TIMESTAMP '2024-01-05 13:15:00'),
      |(4, TIMESTAMP '2024-01-06 00:00:00.123456'), (5, TIMESTAMP '2024-01-06 00:00:00.123457')""".stripMargin)
    RefreshProfileCatalog.removeAll(spark)
    refreshMv(mv)
    RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
    assertMvCorrect(mv, query)
  }

  Seq("grouped", "ranked").foreach { kind =>
    it(s"maintains a $kind companion joined to the daily calendar") {
      val source = s"date_gen_${kind}_events"
      val peer   = s"date_gen_${kind}_peer"
      val mv     = s"date_gen_${kind}_mv"
      spark.conf.set("spark.sql.session.timeZone", "UTC")
      sql(s"CREATE TABLE $source (k INT, ts TIMESTAMP) USING DELTA")
      sql(s"CREATE TABLE $peer (k INT, ts TIMESTAMP, v INT, removed BOOLEAN) USING DELTA")
      sql(s"""INSERT INTO $source VALUES (1, TIMESTAMP '2024-01-01 09:00:00'),
        |(1, TIMESTAMP '2024-01-04 10:00:00'), (2, TIMESTAMP '2024-01-04 10:00:00'),
        |(9, TIMESTAMP '2024-01-04 10:00:00')""".stripMargin)
      sql(s"""INSERT INTO $peer VALUES (1, TIMESTAMP '2024-01-01 09:00:00', 10, false),
        |(1, TIMESTAMP '2024-01-02 12:00:00', 20, true),
        |(1, TIMESTAMP '2024-01-04 15:00:00', 30, false),
        |(9, TIMESTAMP '2024-01-04 12:00:00', 90, false)""".stripMargin)
      val pick =
        if (kind == "grouped") "SELECT k, d, MAX(v) AS v FROM peer_rows GROUP BY k, d"
        else """SELECT k, d, v FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY k, d ORDER BY ts DESC, v DESC) AS rn
             |FROM peer_rows) ranked WHERE rn = 1""".stripMargin
      val query = datedEvents(source) + s""", changes AS (
        |  SELECT p.*, LEAD(ts) OVER (PARTITION BY k ORDER BY ts, v, removed) AS next_ts
        |  FROM $peer p CROSS JOIN clock WHERE p.ts <= clock.t),
        |peer_intervals AS (SELECT k, ts, v, TO_DATE(ts) AS lo,
        |  TO_DATE(LEAST(COALESCE(next_ts, hi), hi, ts + INTERVAL 73 HOURS)) AS hi
        |  FROM changes CROSS JOIN bounds WHERE NOT removed),
        |expanded AS (SELECT k, ts, v, EXPLODE(SEQUENCE(lo, hi, INTERVAL 1 DAY)) AS d FROM peer_intervals),
        |peer_rows AS (SELECT p.k, p.ts, p.v, d.d FROM expanded p JOIN dates d ON p.d = d.d),
        |picked AS ($pick)
        |SELECT o.k, o.day_key, p.v FROM observations o LEFT JOIN picked p ON o.k = p.k AND o.d = p.d""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query")
      assertMvCorrect(mv, query)
      sql(s"DELETE FROM $source WHERE k = 1 AND ts < TIMESTAMP '2024-01-02'")
      sql(s"DELETE FROM $peer WHERE v = 20")
      sql(s"""INSERT INTO $peer VALUES (2, TIMESTAMP '2024-01-04 08:00:00', 40, false),
        |(1, TIMESTAMP '2024-01-05 13:15:00', 50, true)""".stripMargin)
      RefreshProfileCatalog.removeAll(spark)
      refreshMv(mv)
      val steps = RefreshProfileCatalog.scanAll(spark)
      steps.map(_.detail).mkString("\n") should include("outcome=incremental_executed")
      if (changeFeedMode == ChangeFeedMode.Cdf)
        steps.filter(_.stepName == "window_execution_scope").map(_.detail) shouldBe
          Seq("scope=affected_partitions;changed_keys=2;selected_rows=6")
      assertMvCorrect(mv, query)
    }
  }
}

class SparkDateGeneratorCdfIntegrationSpec       extends SparkDateGeneratorScenarios with CdfMode
class SparkDateGeneratorInterceptIntegrationSpec extends SparkDateGeneratorScenarios with InterceptMode
