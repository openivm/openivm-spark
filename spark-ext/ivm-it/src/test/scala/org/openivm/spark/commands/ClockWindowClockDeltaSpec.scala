package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.concurrent.atomic.AtomicLong

/** A clock-window refresh rewrites only the rows its clock's move and its inputs' changes can reach (#506): those a
  * rising floor drops, read from the view, those a rising ceiling admits, read through the windows, and those of changed
  * input rows, bounded by a column they give the view. It recomputes the whole view where it cannot bound them. Every
  * refresh must equal the query at its instant.
  */
class ClockWindowClockDeltaSpec extends IvmParitySpecBase("clock-window-clock-delta") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val hash  = "0c1d2e3f4a5b6c7d8e9f0a1b2c3d4e5f"
  private val clock = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val day   = DateTimeFormatter.ofPattern("yyyy-MM-dd").withZone(ZoneOffset.UTC)
  private val T0    = Instant.parse("2026-03-10T10:30:00Z")

  private def hours(n: Double, from: Instant = T0): Instant = from.plusSeconds(math.round(n * 3600.0))
  private def ts(at: Instant): String                       = s"TIMESTAMP '${clock.format(at)}'"

  private def frozen(query: String, at: Instant): String =
    query
      .replaceAll("(?i)current_timestamp\\(\\)", ts(at))
      .replaceAll("(?i)current_date\\(\\)", s"DATE '${day.format(at)}'")

  private def created(view: String, query: String, at: Instant = T0): Unit = {
    EvaluationClock.withFixedClock(at) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .get
      .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(query, at))
  }

  /** Refreshes `view` at `at`, checks that it equals its query there, and returns the refresh's profile steps. */
  private def refreshed(view: String, query: String, at: Instant): Map[String, String] = {
    val refreshId = EvaluationClock.withFixedClock(at) {
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getString(4)
    }
    assertMvCorrect(view, frozen(query, at))
    RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == refreshId).map(r => r.stepName -> r.detail).toMap
  }

  /** The refresh rewrote only a region of the view. */
  private def regional(steps: Map[String, String]): Unit =
    withClue(steps.getOrElse("clock_window_region_skipped", "")) {
      steps.keySet should contain("clock_window_region")
    }

  /** Why the refresh recomputed the whole view. */
  private def whole(steps: Map[String, String]): String = {
    steps.keySet should not contain "clock_window_region"
    steps("clock_window_region_skipped")
  }

  it("bounds a daily validity spine by its moving ceiling even when the LEAD key is hidden") {
    sql("CREATE TABLE cwcd_valid (owner STRING, start_day DATE, expiry DATE) USING DELTA")
    sql("""INSERT INTO cwcd_valid VALUES ('a', DATE '2026-03-01', DATE '2026-03-20'),
          |('a', DATE '2026-03-08', DATE '2026-03-20'), ('b', DATE '2026-03-05', DATE '2026-03-10'),
          |('c', DATE '2026-03-08', DATE '2026-03-20')""".stripMargin)
    val query =
      """WITH spans AS (SELECT start_day, expiry,
        |  LEAD(start_day) OVER (PARTITION BY owner ORDER BY start_day, expiry) AS next_day FROM cwcd_valid)
        |SELECT EXPLODE(SEQUENCE(start_day,
        |  LEAST(COALESCE(DATE_SUB(next_day, 1), current_date()), expiry), INTERVAL 1 DAY)) AS snapshot_day
        |FROM spans""".stripMargin
    created("cwcd_valid_mv", query)
    val step = refreshed("cwcd_valid_mv", query, hours(24))
    regional(step)
    step("clock_window_merged") shouldBe "removed_rows=0;appended_rows=2"
    refreshed("cwcd_valid_mv", query, hours(25))
    regional(refreshed("cwcd_valid_mv", query, hours(48)))
    sql("INSERT INTO cwcd_valid VALUES ('a', DATE '2026-03-11', DATE '2026-03-20')")
    whole(refreshed("cwcd_valid_mv", query, hours(72)))
    sql("OPTIMIZE cwcd_valid")
    MvCommandHelper.withSessionConf(spark, Map("spark.databricks.delta.retentionDurationCheck.enabled" -> "false")) {
      sql("VACUUM cwcd_valid RETAIN 0 HOURS")
    }
    regional(refreshed("cwcd_valid_mv", query, hours(96)))
    regional(refreshed("cwcd_valid_mv", query, hours(24 * 25)))
  }

  private val window =
    "event_time >= current_timestamp() - INTERVAL 48 HOURS AND event_time <= current_timestamp()"

  it("slides scalar counts and integral sums by subtracting expired rows and adding newly admitted rows") {
    sql("CREATE TABLE cwcd_counts (event_time TIMESTAMP, value INT) USING DELTA PARTITIONED BY (event_time)")
    sql(s"""INSERT INTO cwcd_counts VALUES
           |(${ts(hours(-47))}, 1), (${ts(hours(-47))}, 1), (${ts(hours(-47))}, NULL),
           |(${ts(hours(-10))}, 2), (${ts(hours(2))}, NULL), (NULL, 9)""".stripMargin)
    val interior = 32768
    sql(
      s"INSERT INTO cwcd_counts SELECT ${ts(hours(-12))}, IF(id % 2 = 0, CAST(id AS INT), NULL) FROM range($interior)"
    )
    val query = s"SELECT COUNT(*) AS n, COUNT(value) AS present, SUM(value) AS total FROM cwcd_counts WHERE $window"
    created("cwcd_counts_v", query)
    val sc   = spark.sparkContext
    val read = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
        Option(event.taskMetrics).foreach(m => read.addAndGet(m.inputMetrics.recordsRead))
    }
    def measured(at: Instant): (Long, Set[String]) = {
      OpenIvmCostCountBus.drain(sc)
      read.set(0L)
      sc.addSparkListener(listener)
      val id =
        try {
          val refreshId = EvaluationClock.withFixedClock(at) {
            sql(s"REFRESH MATERIALIZED VIEW cwcd_counts_v EXPECT QUERY HASH '$hash' IF EXISTS").head().getString(4)
          }
          OpenIvmCostCountBus.drain(sc)
          refreshId
        } finally sc.removeSparkListener(listener)
      assertMvCorrect("cwcd_counts_v", frozen(query, at))
      read.get() -> RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == id).map(_.stepName).toSet
    }
    val (sparseReads, sparse) = measured(hours(3))
    sparseReads should be < interior.toLong
    sparse should contain("clock_window_signed_aggregate")
    refreshed("cwcd_counts_v", query, hours(20))
    val (denseReads, dense) = measured(hours(40))
    org.apache.logging.log4j.LogManager
      .getLogger(getClass)
      .info(s"Sliding scalar aggregate: sparse=$sparseReads dense=$denseReads")
    denseReads should be < interior.toLong
    dense should contain("clock_window_dense_departure")
    refreshed("cwcd_counts_v", query, hours(72)).keySet should contain("clock_window_signed_aggregate")
    spark.conf.set(FeatureGate.ClockWindowRegionProofEnabledKey, "false")
    try refreshed("cwcd_counts_v", query, hours(72.5)).keySet should not contain "clock_window_signed_aggregate"
    finally spark.conf.unset(FeatureGate.ClockWindowRegionProofEnabledKey)
    sql(s"INSERT INTO cwcd_counts VALUES (${ts(hours(72))}, -3)")
    refreshed("cwcd_counts_v", query, hours(73)).keySet should not contain "clock_window_signed_aggregate"
  }

  it("applies changed source images at the previous clock before sliding the new source") {
    sql("CREATE TABLE cwcd_images (id INT, event_time TIMESTAMP, value INT) USING DELTA")
    sql(s"""INSERT INTO cwcd_images VALUES (1, ${ts(hours(-46))}, 10), (2, ${ts(hours(-5))}, 3),
           |(3, ${ts(hours(5))}, NULL), (4, ${ts(hours(-44))}, -8), (5, NULL, 100)""".stripMargin)
    val query = s"SELECT COUNT(*) AS n, COUNT(value) AS nn, SUM(value) AS total FROM cwcd_images WHERE $window"
    created("cwcd_images_mv", query)
    sql(s"""INSERT INTO cwcd_images VALUES (6, ${ts(hours(-47))}, 6), (7, ${ts(hours(1))}, 7),
           |(7, ${ts(hours(1))}, 7), (8, ${ts(hours(-4))}, NULL)""".stripMargin)
    def signed(at: Instant): Unit =
      refreshed("cwcd_images_mv", query, at)("clock_window_signed_aggregate") shouldBe "changed_source"
    signed(hours(3))
    sql(s"""UPDATE cwcd_images SET event_time = CASE WHEN id = 2 THEN ${ts(hours(6))}
           |ELSE ${ts(hours(-45))} END, value = -5 WHERE id IN (2, 7)""".stripMargin)
    signed(hours(7))
    sql("DELETE FROM cwcd_images WHERE id IN (2, 3, 8)")
    signed(hours(10))
  }

  it("slides clock bands through a stable join without losing duplicate matches") {
    sql("CREATE TABLE cwcd_jf (id INT, event_time TIMESTAMP, amount INT) USING DELTA")
    sql("CREATE TABLE cwcd_jm (id INT, weight INT) USING DELTA")
    sql(s"""INSERT INTO cwcd_jf VALUES (1, ${ts(hours(-47))}, 5), (1, ${ts(hours(-1))}, NULL),
           |(2, ${ts(hours(1))}, 7), (2, ${ts(hours(1))}, 7), (3, ${ts(hours(1))}, 10)""".stripMargin)
    sql("INSERT INTO cwcd_jm VALUES (1, 1), (1, 1), (2, 4), (2, 4)")
    val query =
      s"""SELECT COUNT(*) AS n, COUNT(amount) AS measured, SUM(amount) AS total, SUM(weight) AS w,
         | COUNT(weight) AS weighted FROM cwcd_jf AS f JOIN cwcd_jm AS m ON f.id = m.id WHERE $window""".stripMargin
    created("cwcd_jv", query)
    refreshed("cwcd_jv", query, hours(2)).keySet should contain("clock_window_signed_aggregate")
    sql("INSERT INTO cwcd_jm VALUES (3, 11), (2, 9)")
    refreshed("cwcd_jv", query, hours(3))("clock_window_signed_aggregate") shouldBe "changed_source"
    sql(s"UPDATE cwcd_jf SET event_time = ${ts(hours(5))}, amount = NULL WHERE id = 2")
    refreshed("cwcd_jv", query, hours(6))("clock_window_signed_aggregate") shouldBe "changed_source"
    sql("DELETE FROM cwcd_jm WHERE id = 3")
    sql("DELETE FROM cwcd_jf WHERE id = 1")
    refreshed("cwcd_jv", query, hours(7)).keySet should not contain "clock_window_signed_aggregate"
  }

  it("drops the rows a rising floor passes and adds those a rising ceiling reaches, from those regions alone") {
    sql("CREATE TABLE cwcd_ev (id STRING, event_time TIMESTAMP, kind STRING, seq INT) USING DELTA")
    sql(s"""INSERT INTO cwcd_ev VALUES
           |  ('a', ${ts(hours(-50))}, 'vm', 1), ('b', ${ts(hours(-47))}, 'vm', 1), ('c', ${ts(hours(-30))}, 'disk', 1),
           |  ('c', ${ts(hours(-30))}, 'disk', 2), ('d', ${ts(hours(-1))}, 'vm', 1), ('e', ${ts(hours(0.5))}, 'nic', 1),
           |  ('f', ${ts(hours(3))}, 'vm', 1), ('g', NULL, 'vm', 1)""".stripMargin)
    val query = s"SELECT id, event_time, kind FROM cwcd_ev WHERE $window"
    created("cwcd_slide", query)
    val target    = mvDataLocation("cwcd_slide")
    def dataFiles = spark.read.format("delta").load(target).inputFiles.toSet
    val before    = dataFiles
    val entered   = refreshed("cwcd_slide", query, hours(1))
    val added     = dataFiles -- before
    added should not be empty
    val written = spark.read.parquet(added.toSeq: _*).count()
    written shouldBe 1L
    written should be < spark.table("cwcd_slide").count()
    regional(entered)
    entered("clock_window_range_expiry") shouldBe "column=`event_time`;inputs=0"
    val both = refreshed("cwcd_slide", query, hours(4))
    regional(both)
    both("clock_window_range_expiry") shouldBe "column=`event_time`;inputs=0"
    // Both copies of a duplicated row leave together.
    val left = refreshed("cwcd_slide", query, hours(20))
    regional(left)
    left("clock_window_range_expiry") shouldBe "column=`event_time`;inputs=0"
    spark.conf.set(FeatureGate.ClockWindowClockDeltaEnabledKey, "false")
    try whole(refreshed("cwcd_slide", query, hours(30))) shouldBe "reason=disabled"
    finally spark.conf.unset(FeatureGate.ClockWindowClockDeltaEnabledKey)
  }

  it("changes nothing inside the hour of an hour-truncated floor, and probes only the span a ceiling adds") {
    sql("CREATE TABLE cwcd_hr (id STRING, event_time TIMESTAMP) USING DELTA")
    sql(s"INSERT INTO cwcd_hr VALUES ('a', ${ts(hours(-3.5))}), ('b', ${ts(hours(-2.75))}), ('c', ${ts(hours(-0.5))})")
    val floor =
      "SELECT id, event_time FROM cwcd_hr WHERE event_time >= DATE_TRUNC('HOUR', current_timestamp()) - INTERVAL 3 HOURS"
    created("cwcd_hr_floor", floor)
    val unchanged = mvDataVersion("cwcd_hr_floor")
    refreshed("cwcd_hr_floor", floor, hours(0.25)).keySet should not contain "clock_window_region"
    mvDataVersion("cwcd_hr_floor") shouldBe unchanged

    val ceiling = s"$floor AND event_time <= current_timestamp()"
    created("cwcd_hr_ceiling", ceiling)
    val kept   = mvDataVersion("cwcd_hr_ceiling")
    val probed = refreshed("cwcd_hr_ceiling", ceiling, hours(0.25))
    regional(probed)
    probed("clock_window_region") should startWith("moved_values=1;")
    mvDataVersion("cwcd_hr_ceiling") shouldBe kept
    val next = refreshed("cwcd_hr_ceiling", ceiling, hours(0.75))
    regional(next)
    next("clock_window_range_expiry") shouldBe "column=`event_time`;inputs=0"
  }

  it("applies the inserts, deletes and updates its input took while the clock moved") {
    sql("CREATE TABLE cwcd_dml (id STRING, event_time TIMESTAMP, kind STRING, seq INT) USING DELTA")
    sql(s"""INSERT INTO cwcd_dml VALUES
           |  ('a', ${ts(hours(-40))}, 'vm', 1), ('b', ${ts(hours(-20))}, 'vm', 1), ('b', ${ts(hours(-20))}, 'vm', 2),
           |  ('c', ${ts(hours(-10))}, 'disk', 1), ('d', ${ts(hours(-60))}, 'nic', 1), ('e', ${ts(hours(2))}, 'vm', 1)
           |""".stripMargin)
    val query = s"SELECT id, event_time, kind FROM cwcd_dml WHERE $window"
    created("cwcd_dml_v", query)
    regional(refreshed("cwcd_dml_v", query, hours(1)))
    sql(
      s"INSERT INTO cwcd_dml VALUES ('f', ${ts(hours(0.5))}, 'vm', 1), ('g', ${ts(hours(-100))}, 'vm', 1), " +
        s"('h', ${ts(hours(30))}, 'vm', 1), ('b', ${ts(hours(-20))}, 'vm', 3)"
    )
    // One of the duplicated rows goes, one row leaves the window and another enters it.
    sql("DELETE FROM cwcd_dml WHERE id = 'b' AND seq = 2")
    sql(s"UPDATE cwcd_dml SET event_time = ${ts(hours(-70))} WHERE id = 'c'")
    sql(s"UPDATE cwcd_dml SET event_time = ${ts(hours(-5))}, kind = 'gpu' WHERE id = 'd'")
    regional(refreshed("cwcd_dml_v", query, hours(3)))
    sql("DELETE FROM cwcd_dml WHERE id = 'b'")
    regional(refreshed("cwcd_dml_v", query, hours(9)))
  }

  it("keeps UNION ALL branches and a lookup join exact, and rewrites only the rows of the lookup keys that change") {
    (0 until 3).foreach { i =>
      sql(s"CREATE TABLE cwcd_u$i (id STRING, logged_at TIMESTAMP, region STRING, seq INT) USING DELTA")
      sql(s"""INSERT INTO cwcd_u$i VALUES
             |  ('x$i', ${ts(hours(-30))}, 'eastus', 1), ('x$i', ${ts(hours(-30))}, 'eastus', 2),
             |  ('y$i', ${ts(hours(-2))}, 'westus', 1), ('z$i', ${ts(hours(-3))}, 'brazilsouth', 1),
             |  ('w$i', ${ts(hours(1))}, 'eastus', 1)""".stripMargin)
    }
    sql("CREATE TABLE cwcd_feed (feed STRING) USING DELTA")
    sql("INSERT INTO cwcd_feed VALUES ('cwcd_u0'), ('cwcd_u2')")
    val branches = (0 until 3).map { i =>
      s"SELECT 'cwcd_u$i' AS feed, id, logged_at AS event_time, region FROM cwcd_u$i " +
        "WHERE region IN ('eastus', 'westus')"
    }
    val query =
      s"""WITH source_rows AS (${branches.mkString(" UNION ALL ")}),
         |staged AS (
         |  SELECT * FROM source_rows
         |  WHERE event_time >= DATE_TRUNC('HOUR', current_timestamp()) - INTERVAL 36 HOURS
         |    AND event_time <= current_timestamp()
         |)
         |SELECT r.feed, r.id, r.event_time, r.region,
         |  CASE WHEN d.feed IS NULL THEN 'unmatched' ELSE 'staged' END AS outcome
         |FROM staged AS r LEFT JOIN cwcd_feed AS d ON r.feed = d.feed""".stripMargin
    created("cwcd_union", query)
    regional(refreshed("cwcd_union", query, hours(2)))
    sql(s"INSERT INTO cwcd_u1 VALUES ('v1', ${ts(hours(1.5))}, 'westus', 1), ('x1', ${ts(hours(-30))}, 'eastus', 3)")
    regional(refreshed("cwcd_union", query, hours(7)))
    sql("INSERT INTO cwcd_feed VALUES ('cwcd_u1')")
    regional(refreshed("cwcd_union", query, hours(8)))
    // A lookup the view matches by no column of its own recomputes the whole view when its rows change.
    val unkeyed = query.replace("ON r.feed = d.feed", "ON CONCAT(r.feed, '') = d.feed")
    created("cwcd_union_unkeyed", unkeyed)
    sql("DELETE FROM cwcd_feed WHERE feed = 'cwcd_u0'")
    whole(refreshed("cwcd_union_unkeyed", unkeyed, hours(2))) should include("lookup")
  }

  it("rewrites only the rows whose CASE on the clock decides otherwise") {
    sql("CREATE TABLE cwcd_case (id STRING, arrival_time TIMESTAMP) USING DELTA")
    sql(s"""INSERT INTO cwcd_case VALUES
           |  ('a', ${ts(hours(-13))}), ('b', ${ts(hours(-11.5))}), ('c', ${ts(hours(-10.5))}), ('d', ${ts(hours(-2))}),
           |  ('e', ${ts(hours(-200))})""".stripMargin)
    val query =
      """SELECT id, arrival_time,
        |  CASE WHEN arrival_time < current_timestamp() - INTERVAL 12 HOURS THEN 'delayed' ELSE 'pending' END AS status
        |FROM cwcd_case WHERE arrival_time >= current_timestamp() - INTERVAL 7 DAYS""".stripMargin
    created("cwcd_case_v", query)
    val flipped = refreshed("cwcd_case_v", query, hours(1))
    regional(flipped)
    flipped("clock_window_merged") shouldBe "removed_rows=1;appended_rows=1"
    regional(refreshed("cwcd_case_v", query, hours(3)))
  }

  it("bounds visible month keys and uses signed boundaries when the projection drops its month key") {
    val TM = Instant.parse("2026-03-31T22:30:00Z")
    sql(
      "CREATE TABLE cwcd_mon (id STRING, event_time TIMESTAMP, event_month STRING) USING DELTA " +
        "PARTITIONED BY (event_month)"
    )
    sql(s"""INSERT INTO cwcd_mon VALUES
           |  ('a', ${ts(hours(-20, TM))}, '202603'), ('b', ${ts(hours(-2, TM))}, '202603'),
           |  ('c', ${ts(hours(1, TM))}, '202604'), ('d', ${ts(hours(-720, TM))}, '202602')""".stripMargin)
    val months =
      "event_month BETWEEN DATE_FORMAT(DATE_SUB(TO_DATE(current_timestamp()), 9), 'yyyyMM') " +
        "AND DATE_FORMAT(current_timestamp(), 'yyyyMM') AND event_time <= current_timestamp()"
    val kept    = s"SELECT id, event_time, event_month FROM cwcd_mon WHERE $months"
    val dropped = s"SELECT id, event_time FROM cwcd_mon WHERE $months"
    created("cwcd_mon_kept", kept, TM)
    created("cwcd_mon_dropped", dropped, TM)
    regional(refreshed("cwcd_mon_kept", kept, hours(2, TM)))
    refreshed("cwcd_mon_dropped", dropped, hours(2, TM)).keySet should contain("clock_window_signed_projection")
    // Inside the new month only the ceiling moves.
    refreshed("cwcd_mon_dropped", dropped, hours(3, TM)).keySet should contain("clock_window_signed_projection")
  }

  it("rewrites a region while a projected age keeps its value, and recomputes the view once the day moves it") {
    sql("CREATE TABLE cwcd_age (id STRING, event_time TIMESTAMP) USING DELTA")
    sql(s"INSERT INTO cwcd_age VALUES ('a', ${ts(hours(-70))}), ('b', ${ts(hours(-30))}), ('c', ${ts(hours(-1))})")
    val query =
      "SELECT id, event_time, DATEDIFF(current_date(), CAST(event_time AS DATE)) AS age_days FROM cwcd_age " +
        "WHERE event_time >= current_timestamp() - INTERVAL 72 HOURS"
    created("cwcd_age_v", query)
    regional(refreshed("cwcd_age_v", query, hours(5)))
    whole(refreshed("cwcd_age_v", query, hours(20))) should include("decides no column")
  }

  it("stays exact with ANSI on and off over text instants that TRY_CAST reads") {
    Seq("true", "false").foreach { ansi =>
      val p = s"cwcd_ansi_$ansi"
      spark.conf.set("spark.sql.ansi.enabled", ansi)
      try {
        sql(s"CREATE TABLE $p (id STRING, logged_at STRING) USING DELTA")
        sql(
          s"INSERT INTO $p VALUES ('a', '${clock.format(hours(-20))}'), ('b', 'not a time'), " +
            s"('c', '${clock.format(hours(-2))}'), ('d', '${clock.format(hours(1))}')"
        )
        val query =
          s"SELECT id, TRY_CAST(logged_at AS TIMESTAMP) AS event_time FROM $p " +
            "WHERE TRY_CAST(logged_at AS TIMESTAMP) >= current_timestamp() - INTERVAL 24 HOURS " +
            "AND TRY_CAST(logged_at AS TIMESTAMP) <= current_timestamp()"
        created(s"${p}_v", query)
        regional(refreshed(s"${p}_v", query, hours(2)))
        sql(s"INSERT INTO $p VALUES ('e', '${clock.format(hours(2.5))}'), ('f', 'later')")
        sql(s"DELETE FROM $p WHERE id = 'c'")
        regional(refreshed(s"${p}_v", query, hours(8)))
      } finally spark.conf.unset("spark.sql.ansi.enabled")
    }
  }

  it("bounds a cast the optimizer drops, over instants Delta can skip by, the same way") {
    sql("CREATE TABLE cwcd_typed (id STRING, logged_at TIMESTAMP, region STRING) USING DELTA")
    sql(
      s"INSERT INTO cwcd_typed VALUES ('a', ${ts(hours(-20))}, 'eastus'), ('b', ${ts(hours(-2))}, 'westus'), " +
        s"('c', ${ts(hours(1))}, 'eastus')"
    )
    val query =
      """WITH typed AS (
        |  SELECT id, TRY_CAST(logged_at AS TIMESTAMP) AS event_time, region FROM cwcd_typed
        |)
        |SELECT id, event_time, region FROM typed
        |WHERE event_time >= current_timestamp() - INTERVAL 24 HOURS AND event_time <= current_timestamp()""".stripMargin
    created("cwcd_typed_v", query)
    regional(refreshed("cwcd_typed_v", query, hours(2)))
    sql(s"INSERT INTO cwcd_typed VALUES ('d', ${ts(hours(3))}, 'westus'), ('a', ${ts(hours(-20))}, 'eastus')")
    sql("UPDATE cwcd_typed SET region = 'centralus' WHERE id = 'b'")
    regional(refreshed("cwcd_typed_v", query, hours(6)))
  }
}
