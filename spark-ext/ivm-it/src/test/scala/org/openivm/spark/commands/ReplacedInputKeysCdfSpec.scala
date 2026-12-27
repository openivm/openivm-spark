package org.openivm.spark.commands

import org.apache.spark.sql.functions.{desc, input_file_name, max}
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter

/** A projection over UNION ALL arms of one input, maintained by replacing the keys its input's changes reach. When
  * the input's commits replaced every row, as a clock-window view does when the hour every row holds moves, the keys
  * reach every row and the refresh writes the view in one overwrite. A key replacement that stays a MERGE spreads
  * the rows it inserts by key over the shuffle instead of one task.
  */
class ReplacedInputKeysCdfSpec extends IvmParitySpecBase("replaced-input-keys") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                   -> "true",
    FeatureGate.StateSyncAsyncEnabledKey            -> "false",
    "spark.sql.session.timeZone"                    -> "UTC",
    "spark.sql.shuffle.partitions"                  -> "8",
    "spark.sql.adaptive.coalescePartitions.enabled" -> "false"
  )

  private val hash      = "5f0c1a6e6b2b4f3d9a8e7c6b5a493827"
  private val timestamp = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0        = Instant.parse("2026-03-10T10:30:00Z")

  private def minutes(n: Long): Instant = T0.plusSeconds(n * 60L)

  private def frozen(query: String, at: Instant): String =
    query.replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${timestamp.format(at)}'")

  private def create(view: String, query: String, at: Instant = T0): Unit =
    EvaluationClock.withFixedClock(at) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }

  /** Refreshes `view` at `at` and returns the steps its refresh recorded. With `verify`, VERIFY must replay the refresh
    * from its evidence.
    */
  private def refresh(view: String, at: Instant = T0, verify: Boolean = false): Set[String] = {
    val refreshId = EvaluationClock.withFixedClock(at) {
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getString(4)
    }
    if (verify) withClue(s"VERIFY $view at $at: ") {
      val actual   = RefreshEvidence.actual(spark, view, refreshId)
      val columns  = actual.columns.toSeq
      val replayed = RefreshEvidence.expected(spark, view, refreshId).select(columns.head, columns.tail: _*)
      replayed.exceptAll(actual).count() shouldBe 0L
      actual.exceptAll(replayed).count() shouldBe 0L
    }
    RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == refreshId).map(_.stepName).toSet
  }

  private def latest(view: String) =
    spark.sql(s"DESCRIBE HISTORY delta.`${mvDataLocation(view)}`").orderBy(desc("version")).head()

  private def tables(prefix: String): Unit = {
    sql(s"CREATE TABLE ${prefix}events (resource_type STRING, resource_key STRING, event_time TIMESTAMP) USING DELTA")
    sql(s"CREATE TABLE ${prefix}cutoffs (resource_type STRING, cutoff_at TIMESTAMP) USING DELTA")
    sql(s"""INSERT INTO ${prefix}events VALUES
           |  ('vm', 'a', TIMESTAMP '2026-03-09 08:00:00'), ('vm', 'a', TIMESTAMP '2026-03-09 15:00:00'),
           |  ('vm', 'a', TIMESTAMP '2026-03-10 02:00:00'), ('vm', 'b', TIMESTAMP '2026-03-09 13:00:00'),
           |  ('db', 'c', TIMESTAMP '2026-03-09 20:15:00'), ('db', 'c', TIMESTAMP '2026-03-10 09:00:00'),
           |  ('db', 'd', TIMESTAMP '2026-03-10 10:40:00')""".stripMargin)
    sql(s"INSERT INTO ${prefix}cutoffs VALUES ('vm', TIMESTAMP '2026-03-10 08:00:00')")
  }

  // Each resource's intervals in a window of whole hours, measured from the window's first hour: every row holds that
  // hour, so the view rewrites every row when it moves.
  private def intervals(prefix: String): String =
    s"""WITH parameters AS (
       |  SELECT DATE_TRUNC('HOUR', current_timestamp()) - INTERVAL 23 HOURS AS window_first,
       |         DATE_TRUNC('HOUR', current_timestamp()) AS window_last,
       |         current_timestamp() AS cutoff_at
       |), deduplicated AS (
       |  SELECT resource_type, resource_key, event_time, COUNT(*) AS occurrences
       |  FROM ${prefix}events GROUP BY resource_type, resource_key, event_time
       |), ordered AS (
       |  SELECT *, LEAD(event_time) OVER (PARTITION BY resource_type, resource_key ORDER BY event_time) AS next_event_time
       |  FROM deduplicated
       |)
       |SELECT o.resource_type, o.resource_key, o.event_time, o.next_event_time, o.occurrences, p.window_first,
       |       COALESCE(LEAST(h.cutoff_at, p.cutoff_at), p.cutoff_at) AS cutoff_at,
       |       CAST(CEIL((UNIX_MICROS(o.event_time) - UNIX_MICROS(p.window_first)) / 3600000000.0) AS INT) AS start_index
       |FROM ordered o CROSS JOIN parameters p
       |LEFT JOIN ${prefix}cutoffs h ON o.resource_type = h.resource_type
       |WHERE o.event_time >= p.window_first - INTERVAL 6 HOURS AND o.event_time <= p.window_last""".stripMargin

  // The ranges a resource's intervals open, as a range view's UNION ALL arms under one outer projection whose plain
  // columns are the keys a change replaces.
  private def ranges(upstream: String): String =
    s"""WITH ranges AS (
       |  SELECT resource_type, resource_key, 'tracked' AS range_type, start_index FROM $upstream
       |  WHERE next_event_time IS NOT NULL
       |  UNION ALL
       |  SELECT resource_type, resource_key, 'open' AS range_type, start_index FROM $upstream
       |  WHERE next_event_time IS NULL
       |)
       |SELECT resource_type, resource_key, range_type, start_index FROM ranges WHERE start_index <= 24""".stripMargin

  private def arms(upstream: String): String =
    s"""WITH arms AS (
       |  SELECT k, 'even' AS arm, v FROM $upstream WHERE v % 2 = 0
       |  UNION ALL
       |  SELECT k, 'odd' AS arm, v FROM $upstream WHERE v % 2 = 1
       |)
       |SELECT k, arm, v FROM arms WHERE v >= 0""".stripMargin

  it("overwrites a union projection whose one input replaced every row, and keeps the views it feeds exact") {
    tables("rik_a_")
    val upstream = intervals("rik_a_")
    val view     = "rik_a_ranges"
    val counts   = s"SELECT range_type, COUNT(*) AS n, MIN(start_index) AS first_index FROM $view GROUP BY range_type"
    create("rik_a_intervals", upstream)
    create(view, ranges("rik_a_intervals"))
    create("rik_a_counts", counts)
    def round(at: Instant, replaced: Boolean): Unit = {
      refresh("rik_a_intervals", at)
      assertMvCorrect("rik_a_intervals", frozen(upstream, at))
      val steps = refresh(view, at, verify = true)
      withClue(s"$view at $at: ") {
        if (replaced) steps should contain("union_projection_keys_overwrite")
        else steps should not contain "union_projection_keys_overwrite"
        assertMvCorrect(view, ranges("rik_a_intervals"))
        if (replaced) latest(view).getAs[String]("operation") shouldBe "WRITE"
      }
      refresh("rik_a_counts", at, verify = true)
      assertMvCorrect("rik_a_counts", counts)
    }
    // Within the hour the upstream rewrites only the rows that read the clock directly.
    round(minutes(20), replaced = false)
    round(minutes(60), replaced = true)
    sql(
      "INSERT INTO rik_a_events VALUES ('vm', 'b', TIMESTAMP '2026-03-10 11:15:00'), ('db', 'e', TIMESTAMP '2026-03-10 12:05:00')"
    )
    sql("UPDATE rik_a_cutoffs SET cutoff_at = TIMESTAMP '2026-03-10 12:00:00' WHERE resource_type = 'vm'")
    round(minutes(120), replaced = true)
    round(minutes(130), replaced = false)
    round(minutes(26 * 60), replaced = true)
  }

  it("keeps replacing keys when an upstream rewrote every file to change some of its rows") {
    sql("CREATE TABLE rik_b_src (k BIGINT, v BIGINT) USING DELTA")
    sql("INSERT INTO rik_b_src VALUES (1, 1), (2, 2), (3, 3), (4, 4)")
    val view  = "rik_b_arms"
    val query = arms("rik_b_base")
    create("rik_b_base", "SELECT k, v FROM rik_b_src")
    create(view, query)
    // The upstream's one file is rewritten, but its change data lists only the row that changed.
    sql("UPDATE rik_b_src SET v = 6 WHERE k = 1")
    refresh("rik_b_base")
    val steps = refresh(view, verify = true)
    steps should contain("union_projection_keys")
    steps should not contain "union_projection_keys_overwrite"
    assertMvCorrect(view, query)
  }

  it("spreads the rows a wide key replacement inserts over the shuffle") {
    // At the default target this replacement is one file's worth, which byte sizing writes as one file. A 512 KiB
    // target keeps it several files' worth, so its MERGE keeps the shuffle, and a skewed shuffle still shows as one
    // oversized file.
    spark.conf.set("spark.databricks.delta.autoCompact.maxFileSize", "524288")
    try {
      sql("CREATE TABLE rik_c_src (k BIGINT, v BIGINT) USING DELTA")
      sql("INSERT INTO rik_c_src SELECT id, id FROM RANGE(0, 1000)")
      val view  = "rik_c_arms"
      val query = arms("rik_c_base")
      create("rik_c_base", "SELECT k, v FROM rik_c_src")
      create(view, query)
      sql("INSERT INTO rik_c_src SELECT id, id FROM RANGE(1000, 1010)")
      refresh("rik_c_base")
      refresh(view)
      // More changed keys than a key predicate holds, so one MERGE deletes the stored row of the deleted key and inserts
      // the new rows. The delete keeps the batch from being an append, which the view would take without replacing keys.
      sql("INSERT INTO rik_c_src SELECT id, id FROM RANGE(1010, 151010)")
      sql("DELETE FROM rik_c_src WHERE k = 5")
      refresh("rik_c_base")
      refresh(view, verify = true) should contain("union_projection_keys_merge")
      latest(view).getAs[String]("operation") shouldBe "MERGE"
      val largest = spark.read
        .format("delta")
        .load(mvDataLocation(view))
        .groupBy(input_file_name())
        .count()
        .agg(max("count"))
        .head()
        .getLong(0)
      largest should be < 75000L
      assertMvCorrect(view, query)
    } finally spark.conf.unset("spark.databricks.delta.autoCompact.maxFileSize")
  }
}
