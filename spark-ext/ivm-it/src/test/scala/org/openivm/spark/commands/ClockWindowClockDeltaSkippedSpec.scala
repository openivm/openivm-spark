package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter

/** The region refresh of a clock-window view over skip-listed inputs in the staging shape (#506): a UNION ALL with one
  * branch per input and its own month window, under an hour window and a lookup join. The view's inputs are their
  * accepted rows, so a skipped UPDATE or DELETE changes nothing the view reads, and only an accepted append adds rows.
  * Each refresh must equal the query over the accepted rows (the ledgers) at its instant.
  */
class ClockWindowClockDeltaSkippedSpec extends IvmParitySpecBase("clock-window-clock-delta-skipped") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaAutoCompactKey                      -> "false",
    FeatureGate.ProfileRefreshKey                        -> "true",
    FeatureGate.LookupCacheEnabledKey                    -> "true",
    FeatureGate.RepairLimitMinMsKey                      -> Long.MaxValue.toString,
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> "cwcdk_landing",
    "spark.sql.session.timeZone"                         -> "UTC"
  )

  private val hash    = "1e2f3a4b5c6d7e8f9a0b1c2d3e4f5a6b"
  private val instant = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val text    = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneOffset.UTC)
  private val month   = DateTimeFormatter.ofPattern("yyyyMM").withZone(ZoneOffset.UTC)
  private val T0      = Instant.parse("2026-03-05T10:30:00Z")

  private def hours(n: Double, from: Instant = T0): Instant = from.plusSeconds(math.round(n * 3600.0))

  // Row k of each input: from a month before the window to hours ahead of the clock, one outside the region filter.
  private val Seeds =
    Seq(-1000.0 -> "eastus", -400.0 -> "westus", -150.0 -> "eastus", -100.0 -> "brazilsouth", -20.0 -> "westus") ++
      Seq(-1.0 -> "eastus", 5.0 -> "westus")

  private def frozen(query: String, at: Instant): String =
    query.replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${instant.format(at)}Z'")

  /** The rows of `view`, with its user-visible columns. */
  private def rows(view: String) = spark.table(view).select("feed_name", "message_id", "event_time", "outcome")

  /** `count` skip-listed per-type inputs, each with a table of its accepted rows. */
  private final class Feeds(p: String, count: Int, start: Instant = T0) {
    val inputs: Seq[String]  = (0 until count).map(i => s"cwcdk_landing.${p}_t$i")
    val ledgers: Seq[String] = (0 until count).map(i => s"${p}_l$i")
    val dim                  = s"${p}_dim"

    def id(i: Int, k: Int): String = s"${p}_${i}_$k"

    def row(i: Int, id: String, at: Instant, region: String = "eastus", resource: String = "RES/X"): String =
      s"('$id', '${text.format(at)}', '$region', '$resource/$i', '${month.format(at)}')"

    def seed(): Unit = {
      spark.sql("CREATE DATABASE IF NOT EXISTS cwcdk_landing")
      sql(s"CREATE TABLE $dim (feed_name STRING) USING DELTA")
      sql(s"INSERT INTO $dim VALUES ${(0 until count by 2).map(i => s"('${p}_t$i')").mkString(", ")}")
      (inputs ++ ledgers).foreach { table =>
        sql(
          s"CREATE TABLE $table (id STRING, logged_at STRING, region STRING, resource STRING, event_month STRING) " +
            "USING DELTA PARTITIONED BY (event_month)"
        )
      }
      (0 until count).foreach { i =>
        append(
          i,
          Seeds.zipWithIndex.map { case ((offset, region), k) => row(i, id(i, k), hours(offset, start), region) }
        )
      }
    }

    def append(i: Int, rows: Seq[String]): Unit =
      Seq(inputs(i), ledgers(i)).foreach(t => sql(s"INSERT INTO $t VALUES ${rows.mkString(", ")}"))

    /** A change commit the view skips. Only the input changes: its accepted rows keep what it removed. */
    def skip(statement: String): Unit = sql(statement).collect()

    def body(tables: Seq[String]): String = {
      val months = "s.event_month BETWEEN date_format(CAST(date_sub(to_date(current_timestamp()), 9) AS TIMESTAMP), " +
        "'yyyyMM') AND date_format(current_timestamp(), 'yyyyMM')"
      val branches = tables.zipWithIndex.map { case (table, i) =>
        s"""SELECT '${p}_t$i' AS feed_name, CAST(s.id AS STRING) AS message_id,
           |  TRY_CAST(s.logged_at AS TIMESTAMP) AS event_time, CAST(s.region AS STRING) AS source_region,
           |  CAST(s.resource AS STRING) AS resource_name
           |FROM $table AS s
           |WHERE $months AND s.region IN ('eastus', 'westus')""".stripMargin
      }
      s"""WITH source_rows AS (
         |${branches.mkString("\nUNION ALL\n")}
         |), staged AS (
         |  SELECT r.feed_name, r.message_id, r.event_time, r.source_region,
         |    LOWER(TRIM(r.resource_name)) AS resource_key
         |  FROM source_rows AS r
         |  WHERE r.event_time >= DATE_TRUNC('HOUR', CURRENT_TIMESTAMP()) - INTERVAL 197 HOURS
         |    AND r.event_time <= CURRENT_TIMESTAMP()
         |)
         |SELECT r.feed_name, r.message_id, r.event_time, r.source_region, r.resource_key,
         |  CASE WHEN d.feed_name IS NULL THEN 'unmatched_feed' ELSE 'staged' END AS outcome
         |FROM staged AS r
         |LEFT JOIN $dim AS d ON r.feed_name = d.feed_name""".stripMargin
    }

    def create(view: String, at: Instant): Unit = EvaluationClock.withFixedClock(at) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS ${body(inputs)}"
      ).collect()
    }

    /** Refreshes `view` at `at`, checks that it equals the query over the accepted rows there, and returns the
      * refresh's profile steps.
      */
    def refresh(view: String, at: Instant): Map[String, String] = {
      val refreshId = EvaluationClock.withFixedClock(at) {
        sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getString(4)
      }
      assertMvCorrect(view, frozen(body(ledgers), at))
      RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == refreshId).map(r => r.stepName -> r.detail).toMap
    }
  }

  private def regional(steps: Map[String, String]): Unit =
    withClue(steps.getOrElse("clock_window_region_skipped", "")) {
      steps.keySet should contain("clock_window_region")
    }

  private def whole(steps: Map[String, String]): String = {
    steps.keySet should not contain "clock_window_region"
    steps("clock_window_region_skipped")
  }

  it("expires the pinned ordinary feed across appends and row-preserving maintenance") {
    val feeds = new Feeds("ordinary", 2)
    feeds.seed()
    val view   = "ordinary_window"
    val query  = feeds.body(feeds.ledgers)
    val source = feeds.ledgers.head
    val floor  = hours(5.5 - 197)
    val edges = Seq(floor.minusNanos(1000), floor).flatMap(at =>
      Seq.fill(2)(s"('edge', '${instant.format(at)}', 'eastus', 'r', '${month.format(at)}')")
    )
    sql(s"INSERT INTO $source VALUES ${edges.mkString(",")}")
    EvaluationClock.withFixedClock(T0) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }
    def check(hour: Int, expiry: Boolean): Unit = {
      val at = hours(hour)
      val id = EvaluationClock.withFixedClock(at) {
        sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getString(4)
      }
      assertMvCorrect(view, frozen(query, at))
      RefreshProfileCatalog
        .scanAll(spark)
        .exists(r => r.refreshId == id && r.stepName == "clock_window_range_expiry") shouldBe expiry
    }
    val late = feeds.row(0, "late", hours(-1))
    sql(s"VACUUM $source RETAIN 168 HOURS").collect()
    sql(s"INSERT INTO $source VALUES $late, $late, ${feeds.row(0, "stale", hours(-300))}")
    val files = spark.table(source).inputFiles.length
    sql(s"OPTIMIZE $source").collect()
    spark.table(source).inputFiles.length should be < files
    sql(s"INSERT INTO $source VALUES ${feeds.row(0, "after", hours(1))}")
    sql(s"VACUUM $source RETAIN 168 HOURS").collect()
    check(6, expiry = true)
    sql(s"UPDATE $source SET id = 'changed' WHERE id = 'late'")
    check(7, expiry = false)
    sql(s"ALTER TABLE $source SET TBLPROPERTIES ('note'='new')")
    sql(s"INSERT INTO $source VALUES $late")
    check(8, expiry = false)
    sql(s"INSERT INTO ${feeds.dim} VALUES ('ordinary_t1')")
    check(9, expiry = false)
  }

  it("appends exact ordinary changes across a moving ceiling with a fixed hour floor") {
    val feeds = new Feeds("ceiling", 2)
    feeds.seed()
    val view            = "ceiling_window"
    val query           = feeds.body(feeds.ledgers)
    val table           = feeds.ledgers.head
    def pair(t: String) = Seq.fill(2)(s"('pair', '$t', 'eastus', 'r', '202603')").mkString(",")
    val on              = pair("2026-03-05 10:30:00")
    val above           = pair("2026-03-05 10:30:00.000001")
    sql(s"INSERT INTO $table VALUES $on, $above")
    EvaluationClock.withFixedClock(T0) {
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    }
    val start = mvDataVersion(view)
    sql(s"INSERT INTO $table VALUES $on, $above")
    val at = hours(0.25)
    EvaluationClock.withFixedClock(at)(refreshMv(view))
    assertMvCorrect(view, frozen(query, at))
    RefreshProfileCatalog
      .scanAll(spark)
      .exists(r => r.viewName.endsWith(view) && r.stepName == "clock_window_ceiling_append") shouldBe true
    val feed = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start + 1)
      .load(mvDataLocation(view))
    feed.groupBy("_change_type").count().collect().map(r => r.getString(0) -> r.getLong(1)).toSeq shouldBe Seq(
      "insert" -> 6L
    )
  }

  it("stays equal to a whole recompute across skipped UPDATEs and DELETEs, accepted appends and a VACUUM") {
    val feeds        = new Feeds("cwcdk_vac", 3)
    val (view, twin) = ("cwcdk_vac_v", "cwcdk_vac_whole")
    feeds.seed()
    feeds.create(view, T0)
    feeds.create(twin, T0)
    def refreshBoth(at: Instant): Map[String, String] = {
      val steps = feeds.refresh(view, at)
      spark.conf.set(FeatureGate.ClockWindowClockDeltaEnabledKey, "false")
      try whole(feeds.refresh(twin, at)) shouldBe "reason=disabled"
      finally spark.conf.unset(FeatureGate.ClockWindowClockDeltaEnabledKey)
      rows(view).exceptAll(rows(twin)).count() shouldBe 0L
      rows(twin).exceptAll(rows(view)).count() shouldBe 0L
      steps
    }
    regional(refreshBoth(hours(1)))
    feeds.skip(
      s"UPDATE ${feeds.inputs(0)} SET resource = 'RES/CHANGED' WHERE id IN ('${feeds.id(0, 4)}', '${feeds.id(0, 5)}')"
    )
    feeds.skip(s"DELETE FROM ${feeds.inputs(1)} WHERE id IN ('${feeds.id(1, 4)}', '${feeds.id(1, 5)}')")
    feeds.append(2, Seq(feeds.row(2, "fresh", hours(1.5)), feeds.row(2, "ahead", hours(4), "westus")))
    regional(refreshBoth(hours(2)))
    val vacuum = spark.newSession()
    vacuum.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    feeds.inputs.foreach(table => vacuum.sql(s"VACUUM $table RETAIN 0 HOURS").collect())
    feeds.append(0, Seq(feeds.row(0, "after_vacuum", hours(4.5))))
    regional(refreshBoth(hours(5)))
  }

  it("stays exact when the clock steps back less than a day, rewriting the rows the window admits again") {
    val feeds = new Feeds("cwcdk_back", 2)
    val view  = "cwcdk_back_v"
    feeds.seed()
    feeds.create(view, T0)
    feeds.skip(s"DELETE FROM ${feeds.inputs(1)} WHERE id = '${feeds.id(1, 4)}'")
    regional(feeds.refresh(view, hours(30)))
    regional(feeds.refresh(view, hours(12)))
    regional(feeds.refresh(view, hours(40)))
  }

  it("expires across a moving month ceiling when only future rows enter through it") {
    val TM    = Instant.parse("2026-03-31T22:30:00Z")
    val feeds = new Feeds("cwcdk_mon", 2, TM)
    val view  = "cwcdk_mon_v"
    feeds.seed()
    feeds.create(view, TM)
    regional(feeds.refresh(view, hours(1, TM)))
    feeds.refresh(view, hours(2, TM)).keySet should contain("clock_window_range_expiry")
    feeds.append(0, Seq(feeds.row(0, "april", hours(2.5, TM))))
    feeds.refresh(view, hours(3, TM)).keySet should contain("clock_window_range_expiry")
  }

  it("checks every branch for one retained row crossing either intake month boundary") {
    for {
      first   <- Seq(true, false)
      witness <- Seq(false, true)
    } {
      val prefix   = s"cwcdk_bound_${first}_$witness"
      val start    = Instant.parse(if (first) "2026-12-31T23:30:00.123456Z" else "2027-01-09T23:30:00.123456Z")
      val next     = hours(1, start)
      val floor    = hours(-197, start.truncatedTo(java.time.temporal.ChronoUnit.HOURS))
      val newFloor = hours(1, floor)
      val feeds    = new Feeds(prefix, 2, start)
      val view     = prefix + "_v"
      feeds.seed()
      def entry(id: String, time: Instant, intake: String): String =
        s"('$id', '${instant.format(time)}', 'eastus', 'r', '$intake')"
      val edges = Seq(floor, newFloor, start, next).flatMap(at =>
        Seq(-1000L, 0L, 1000L).map(n => entry("edge", at.plusNanos(n), month.format(at.plusNanos(n))))
      )
      val moving = if (first) "202701" else "202612"
      val extra  = if (witness) Seq(entry("flip", if (first) start else newFloor, moving)) else Nil
      feeds.append(
        1,
        edges ++ extra ++ Seq(
          s"('no-time', NULL, 'eastus', 'r', '$moving')",
          s"('no-month', '${instant.format(start)}', 'eastus', 'r', NULL)",
          "('neither', NULL, 'eastus', 'r', NULL)"
        )
      )
      feeds.create(view, start)
      feeds.append(0, Seq(entry("old-month", next, "202612"), entry("late", start, "202701")))
      val steps = feeds.refresh(view, next)
      withClue(s"$prefix ${steps.get("clock_window_month_probe")}") {
        steps("clock_window_month_probe") should include(if (witness) "result=changed" else "result=stable")
        steps.contains("clock_window_range_expiry") shouldBe !witness
        if (witness) whole(steps) should include("decides no column")
      }

      it("does not infer an append from an ordinary update of only the intake month") {
        val start = Instant.parse("2027-01-31T23:30:00Z")
        val feeds = new Feeds("cwcdk_update", 2, start)
        feeds.seed()
        val view  = "cwcdk_update_v"
        val query = feeds.body(feeds.ledgers)
        EvaluationClock.withFixedClock(start) {
          sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
        }
        sql(s"UPDATE ${feeds.ledgers.last} SET event_month = '202703' WHERE id = '${feeds.id(1, 5)}'")
        val next = hours(1, start)
        EvaluationClock.withFixedClock(next)(refreshMv(view))
        assertMvCorrect(view, frozen(query, next))
        RefreshProfileCatalog
          .scanAll(spark)
          .exists(r => r.viewName.endsWith(view) && r.stepName == "clock_window_range_expiry") shouldBe false
      }
    }
  }

  it("checks the accepted cut after a skipped intake-only change and a multi-month jump outside UTC") {
    val oldZone = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", "Asia/Tokyo")
    try {
      val start = Instant.parse("2027-01-31T14:30:00Z")
      val feeds = new Feeds("cwcdk_jump", 2, start)
      val view  = "cwcdk_jump_v"
      feeds.seed()
      feeds.append(1, Seq("('hidden', '2027-01-31 22:00:00', 'eastus', 'r', '202702')"))
      feeds.create(view, start)
      feeds.skip(s"UPDATE ${feeds.inputs(1)} SET event_month = '202701' WHERE id = 'hidden'")
      whole(feeds.refresh(view, hours(1, start))) should include("decides no column")
      val end = Instant.parse("2027-03-31T15:30:00Z")
      feeds.append(0, Seq("('new', '2027-04-01 00:00:00', 'eastus', 'r', '202704')"))
      feeds.refresh(view, end).keySet should contain("clock_window_range_expiry")
    } finally spark.conf.set("spark.sql.session.timeZone", oldZone)
  }

  it("reads the rows accepted appends add from their commits, and writes nothing in a quiet part of an hour") {
    val feeds = new Feeds("cwcdk_app", 3)
    val view  = "cwcdk_app_v"
    feeds.seed()
    feeds.create(view, T0)
    val stored = mvDataVersion(view)
    regional(feeds.refresh(view, hours(0.25)))
    mvDataVersion(view) shouldBe stored
    feeds.append(
      1,
      Seq(feeds.row(1, "late", hours(-30)), feeds.row(1, "next", hours(0.4)), feeds.row(1, "ahead", hours(3), "westus"))
    )
    regional(feeds.refresh(view, hours(0.5)))
    regional(feeds.refresh(view, hours(4)))
  }
}
