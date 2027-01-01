package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

abstract class DateFormatGroupRecomputeScenarios extends IvmParitySpecBase("date-format-group-recompute") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                            -> "true",
    "spark.openivm.compile.classificationCache.enabled"      -> "true",
    "spark.openivm.refresh.windowRunningIncremental.enabled" -> "true",
    "spark.openivm.refresh.groupedWindowState.enabled"       -> "true",
    "spark.sql.session.timeZone"                             -> "UTC"
  )

  it("restores date expressions around projected struct ordering keys") {
    sql(
      "CREATE TABLE dfgr_events (id STRING, event_time TIMESTAMP, version INT, payload STRING, year_month STRING) USING DELTA"
    )
    sql("""INSERT INTO dfgr_events VALUES
      |('a', TIMESTAMP '2023-12-29 12:00:00', 1, 'older', '202312'),
      |('a', TIMESTAMP '2024-01-01 12:00:00', 2, 'newer', '202401'),
      |('b', TIMESTAMP '2023-12-28 12:00:00', 1, 'other', '202312'),
      |('c', NULL, 1, 'null', '202401')""".stripMargin)
    val queries = Seq(
      "dfgr_month_mv" -> ("""WITH source_rows AS (
        |SELECT id, event_time, version, payload, year_month FROM dfgr_events AS s
        |WHERE s.year_month >= DATE_FORMAT(DATE_SUB(DATE '2024-01-03', 6), 'yyyyMM')
        |AND s.event_time >= CAST(DATE_SUB(DATE '2024-01-03', 6) AS TIMESTAMP)
        |AND s.event_time < CAST(DATE_ADD(DATE '2024-01-03', 1) AS TIMESTAMP)),
        |source_candidates AS (SELECT *, NAMED_STRUCT('event_time', event_time, 'version', version)
        |AS selection_rank FROM source_rows),
        |base_candidates AS (SELECT id, event_time, payload, selection_rank FROM source_candidates),
        |base_rows AS (SELECT id, MAX_BY(NAMED_STRUCT('event_time', event_time, 'payload', payload),
        |selection_rank) AS winner FROM base_candidates GROUP BY id)
        |SELECT id, DATE_FORMAT(winner.event_time, 'yyyyMM') AS date_key, winner.payload AS payload FROM base_rows""".stripMargin),
      "dfgr_day_mv" -> ("""WITH source_rows AS (
        |SELECT id, event_time, version, payload, year_month FROM dfgr_events AS s
        |WHERE s.year_month >= DATE_FORMAT(DATE_SUB(DATE '2024-01-03', 6), 'yyyyMM')),
        |source_candidates AS (SELECT *, NAMED_STRUCT('event_time', event_time, 'version', version)
        |AS selection_rank FROM source_rows),
        |base_rows AS (SELECT id, MAX_BY(NAMED_STRUCT('event_time', event_time, 'payload', payload),
        |selection_rank) AS winner FROM source_candidates GROUP BY id)
        |SELECT id, DATE_FORMAT(winner.event_time, 'yyyyMMdd') AS date_key, winner.payload AS payload FROM base_rows""".stripMargin)
    )
    queries.foreach { case (name, query) =>
      sql(s"CREATE MATERIALIZED VIEW $name AS $query")
      val id = spark.sessionState.sqlParser.parseTableIdentifier(name)
      MvCatalog.lookup(spark, id).get.refreshType should not be RefreshTypeCode.FullRefresh
      assertMvCorrect(name, query)
    }
    sql("UPDATE dfgr_events SET event_time = TIMESTAMP '2024-01-02 12:00:00' WHERE payload = 'older'")
    sql("DELETE FROM dfgr_events WHERE payload = 'newer'")
    sql("INSERT INTO dfgr_events VALUES ('b', TIMESTAMP '2024-01-03 12:00:00', 2, 'inserted', '202401')")
    queries.foreach { case (name, query) =>
      RefreshProfileCatalog.removeAll(spark)
      refreshMv(name)
      RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
      assertMvCorrect(name, query)
    }
  }

  it("maintains formatted dates in grouped recompute across mixed changes") {
    sql("CREATE TABLE dfgr_source (id INT, ts TIMESTAMP, amount INT) USING DELTA")
    sql("""INSERT INTO dfgr_source VALUES
      |(1, TIMESTAMP '2024-01-01 01:00:00', 10),
      |(2, TIMESTAMP '2024-01-01 02:00:00', 20),
      |(3, NULL, 5)""".stripMargin)
    val query = """SELECT date_format(ts, 'yyyy-MM-dd') AS day, sum(DISTINCT amount) AS total
      |FROM dfgr_source GROUP BY date_format(ts, 'yyyy-MM-dd')""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW dfgr_mv AS $query")
    val id = spark.sessionState.sqlParser.parseTableIdentifier("dfgr_mv")
    MvCatalog.lookup(spark, id).get.refreshType shouldBe RefreshTypeCode.GroupRecompute
    assertMvCorrect("dfgr_mv", query)
    sql("UPDATE dfgr_source SET ts = TIMESTAMP '2024-02-01 00:00:00' WHERE id = 1")
    sql("DELETE FROM dfgr_source WHERE id = 2")
    sql("INSERT INTO dfgr_source VALUES (4, TIMESTAMP '2024-01-01 03:00:00', 15)")
    RefreshProfileCatalog.removeAll(spark)
    refreshMv("dfgr_mv")
    RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
    assertMvCorrect("dfgr_mv", query)
  }

  it("preserves both formatted MAKE_DATE bounds during guarded projection refresh") {
    val asyncKey      = "spark.openivm.stateSync.async.enabled"
    val originalAsync = spark.conf.getOption(asyncKey)
    spark.conf.set(asyncKey, "false")
    try {
      val hash = "0123456789abcdef0123456789abcdef"
      sql("CREATE TABLE dfgr_bounds_src (k STRING, spare STRING, day STRING) USING DELTA")
      sql("INSERT INTO dfgr_bounds_src(k,day) VALUES ('a','20240221')")
      val body = """SELECT k, spare, day FROM dfgr_bounds_src
      |WHERE day >= date_format(greatest(date_sub(make_date(2024,2,29),364),make_date(2023,1,1)),'yyyyMMdd')
      |AND day <= date_format(last_day(make_date(2024,2,1)),'yyyyMMdd')""".stripMargin
      sql(s"""CREATE MATERIALIZED VIEW dfgr_bounds_mv
      |TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash')
      |PARTITIONED BY(day) AS $body""".stripMargin)
      assertMvCorrect("dfgr_bounds_mv", body)
      sql("INSERT INTO dfgr_bounds_src(k,day) VALUES ('lo','20230302'),('hi','20240229'),('out','20240301')")
      val receipt = sql(s"REFRESH MATERIALIZED VIEW dfgr_bounds_mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
      receipt.getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect("dfgr_bounds_mv", body)
    } finally
      originalAsync match {
        case Some(value) => spark.conf.set(asyncKey, value)
        case None        => spark.conf.unset(asyncKey)
      }
  }

  it("preserves Spark date formats for constant expressions") {
    sql("CREATE TABLE dfgr_const_source (id INT) USING DELTA")
    sql("INSERT INTO dfgr_const_source VALUES (1)")
    val query = "SELECT id, date_format(TIMESTAMP '2024-01-02 03:04:05', 'yyyy-MM-dd') AS day FROM dfgr_const_source"
    sql(s"CREATE MATERIALIZED VIEW dfgr_const_mv AS $query")
    val id = spark.sessionState.sqlParser.parseTableIdentifier("dfgr_const_mv")
    MvCatalog.lookup(spark, id).get.refreshType should not be RefreshTypeCode.FullRefresh
    assertMvCorrect("dfgr_const_mv", query)
    sql("INSERT INTO dfgr_const_source VALUES (2)")
    RefreshProfileCatalog.removeAll(spark)
    refreshMv("dfgr_const_mv")
    RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
    assertMvCorrect("dfgr_const_mv", query)
  }
}

abstract class DateFormatGroupRecomputeMergeScenarios extends DateFormatGroupRecomputeScenarios {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = super.extraSparkConf ++ Map(
    "spark.openivm.refresh.terminalCurrentDiffMerge.enabled" -> "true",
    "spark.openivm.stateSync.async.enabled"                  -> "false"
  )

  it("merges a grouped snapshot once when its downstream changes stay available") {
    sql("CREATE TABLE group_deliveries (id INT, region STRING, meter STRING, amount DOUBLE) USING DELTA")
    sql("CREATE TABLE group_meters (meter STRING) USING DELTA")
    sql("INSERT INTO group_meters VALUES (' Meter-A '), ('meter-a')")
    sql(
      "INSERT INTO group_deliveries VALUES (1, 'west', 'meter-a', 1D), (2, NULL, 'none', 2D), (3, 'east', 'none', 3D)"
    )
    val query = """WITH governed AS (SELECT DISTINCT LOWER(TRIM(meter)) AS meter FROM group_meters),
      |summary AS (
      |  SELECT f.region, g.meter IS NOT NULL AS governed, SUM(f.amount) AS quantity,
      |  MIN(TO_JSON(NAMED_STRUCT('id', f.id))) AS example
      |  FROM group_deliveries f LEFT JOIN governed g ON f.meter = g.meter
      |  GROUP BY f.region, g.meter IS NOT NULL
      |)
      |SELECT region, governed, quantity + CAST(1 AS DOUBLE) AS adjusted_quantity, example FROM summary WHERE quantity IS NOT NULL""".stripMargin
    val hash  = "0123456789abcdef0123456789abcdef"
    val props = s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash')"
    for (name <- Seq("terminal_groups", "consumed_groups")) {
      sql(s"CREATE MATERIALIZED VIEW $name $props REFRESH POLICY INCREMENTAL STRICT AS $query")
    }
    sql("CREATE MATERIALIZED VIEW copied_groups REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM consumed_groups")
    sql("UPDATE group_deliveries SET amount = 5D WHERE id = 2")
    sql("DELETE FROM group_deliveries WHERE id = 3")
    sql("INSERT INTO group_deliveries VALUES (4, 'north', 'meter-a', 4D)")
    for (name <- Seq("terminal_groups", "consumed_groups")) {
      val version = mvDataVersion(name)
      val outcome = sql(s"REFRESH MATERIALIZED VIEW $name EXPECT QUERY HASH '$hash' IF EXISTS").head()
      outcome.getAs[String]("outcome") shouldBe "incremental_executed"
      if (modeLabel == "cdf") {
        outcome.getAs[String]("reason") shouldBe "group_recompute_keys"
        mvDataVersion(name) shouldBe version + 1
        val steps = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == outcome.getAs[String]("refresh_id"))
        steps.count(s => s.stepName == "group_slice_merge" || s.stepName == "group_located_replace") shouldBe 1
        steps.filter(_.stepName == "group_execution_scope").map(_.detail) shouldBe
          Seq("scope=affected_groups;changed_keys=3;selected_rows=2")
      }
      assertMvCorrect(name, query)
    }
    refreshMv("copied_groups")
    assertMvCorrect("copied_groups", query)
    val merged   = RefreshProfileCatalog.scanAll(spark).filter(_.stepName == "terminal_current_diff_merge")
    val expected = if (modeLabel == "cdf") Set.empty[String] else Set("terminal_groups")
    merged.map(_.viewName.split("\\.").last).toSet shouldBe expected
  }
}

class DateFormatGroupRecomputeCdfIntegrationSpec       extends DateFormatGroupRecomputeMergeScenarios with CdfMode
class DateFormatGroupRecomputeInterceptIntegrationSpec extends DateFormatGroupRecomputeMergeScenarios with InterceptMode
