package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, LocalDate, ZoneOffset}

/** A daily inventory rewrites only the days a change can reach, and older days only for the partitions whose lookup or
  * late event changed.
  */
class InventoryDaysCdfSpec extends IvmParitySpecBase("inventory-days") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map("spark.sql.session.timeZone" -> "UTC", FeatureGate.ProfileRefreshKey -> "true")

  private def query(name: String): String = s"""
    |WITH cutoff AS (SELECT CAST(current_timestamp() AS TIMESTAMP) AS ts),
    |events AS (
    |  SELECT e.id, NULLIF(lower(trim(e.id)), '') AS resource, e.n, e.at, e.gone, e.region, e.owner
    |  FROM ${name}_events e CROSS JOIN cutoff WHERE CAST(e.at AS TIMESTAMP) <= cutoff.ts
    |),
    |bounds AS (
    |  SELECT min(to_date(CAST(at AS TIMESTAMP))) AS lo, max(cutoff.ts) AS hi FROM events CROSS JOIN cutoff
    |),
    |days AS (
    |  SELECT date_format(d.day, 'yyyyMMdd') AS label, CAST(d.day AS TIMESTAMP) AS midnight, d.day
    |  FROM bounds LATERAL VIEW explode(sequence(lo, to_date(hi), INTERVAL 1 DAY)) d AS day
    |),
    |states AS (
    |  SELECT *, lead(CAST(at AS TIMESTAMP)) OVER (
    |    PARTITION BY resource ORDER BY CAST(at AS TIMESTAMP), coalesce(gone, false), struct(*)) AS following
    |  FROM events
    |),
    |periods AS (
    |  SELECT s.*, to_date(CAST(at AS TIMESTAMP)) AS first_day,
    |    least(coalesce(date_sub(to_date(CAST(following AS TIMESTAMP)), 1), to_date(hi)),
    |      to_date(CAST(at AS TIMESTAMP) + INTERVAL 60 HOURS)) AS last_day
    |  FROM states s CROSS JOIN bounds WHERE s.at IS NOT NULL
    |),
    |expanded AS (
    |  SELECT *, explode(sequence(first_day, last_day, INTERVAL 1 DAY)) AS candidate
    |  FROM periods WHERE last_day >= first_day
    |),
    |base AS (
    |  SELECT /*+ BROADCAST(days) */ x.*, days.label, days.midnight
    |  FROM expanded x JOIN days ON x.candidate = days.day WHERE NOT coalesce(x.gone, false)
    |),
    |owners AS (
    |  SELECT id, tag FROM (
    |    SELECT *, row_number() OVER (PARTITION BY id ORDER BY v DESC, tag) AS rn FROM ${name}_owners
    |  ) WHERE rn = 1
    |)
    |SELECT coalesce(sha2(b.resource, 256), '-1') AS k, b.n, coalesce(o.tag, '-1') AS tag, b.midnight,
    |  b.label AS day, b.region
    |FROM base b LEFT JOIN owners o ON b.owner = o.id""".stripMargin

  private val today                      = LocalDate.now(ZoneOffset.UTC)
  private def at(ago: Int, time: String) = s"TIMESTAMP '${today.minusDays(ago.toLong)} $time'"
  private def label(ago: Int)            = today.minusDays(ago.toLong).toString.replace("-", "")

  private def create(name: String): String = {
    sql(
      s"CREATE TABLE ${name}_events(id STRING, n INT, at TIMESTAMP, gone BOOLEAN, region STRING, owner STRING) USING DELTA"
    )
    sql(s"CREATE TABLE ${name}_owners(id STRING, v INT, tag STRING) USING DELTA")
    sql(s"INSERT INTO ${name}_owners VALUES ('o1', 1, 'one'), ('o2', 1, 'two')")
    // One event a day for most resources, a gap longer than an event lasts, and a resource without a name.
    sql(s"""INSERT INTO ${name}_events
           |SELECT concat('r', r.id), CAST(d.id AS INT), timestampadd(HOUR, CAST(r.id AS INT), timestampadd(DAY,
           |  -CAST(d.id AS INT), TIMESTAMP '$today 00:00:00')), false, if(r.id = 3, 'north', 'east'), concat('o', r.id % 3)
           |FROM range(6) r CROSS JOIN range(1, 30) d WHERE NOT (r.id = 2 AND d.id BETWEEN 5 AND 12)""".stripMargin)
    sql(s"INSERT INTO ${name}_events VALUES (NULL, 90, ${at(3, "05:00:00")}, NULL, NULL, NULL), ('x', 91, NULL, false, 'w', 'o1')")
    sql(
      s"CREATE MATERIALIZED VIEW ${name}_days PARTITIONED BY (day, region) REFRESH POLICY INCREMENTAL STRICT AS " +
        query(name)
    )
    s"${name}_days"
  }

  /** Refreshes `view`: the days it rewrote from, whether it repaired partitions, and the days in its change feed. */
  private def refresh(view: String, body: String): (String, Seq[String]) = {
    val before = RefreshProfileCatalog.scanAll(spark).map(_.refreshId).toSet
    val stored = spark.table(view).toDF()
    val rows   = spark.createDataFrame(stored.collectAsList(), stored.schema)
    val start  = mvDataVersion(view)
    refreshMv(view)
    assertMvCorrect(view, body)
    val range = RefreshProfileCatalog
      .scanAll(spark)
      .filter(s => !before(s.refreshId) && s.stepName == "clocked_window_day_range")
      .map(_.detail)
    range should have size 1
    if (mvDataVersion(view) == start) range.head -> Nil
    else {
      val feed = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", start + 1)
        .load(mvDataLocation(view))
      val names   = stored.columns.toSeq
      val added   = feed.where("_change_type = 'insert'").selectExpr(names: _*)
      val removed = feed.where("_change_type = 'delete'").selectExpr(names: _*)
      // The feed is the net difference: applied to the old rows it gives the new ones, and no row is in both halves.
      added.intersectAll(removed).count() shouldBe 0L
      val applied = rows.unionByName(added).exceptAll(removed)
      applied.exceptAll(spark.table(view)).count() shouldBe 0L
      spark.table(view).exceptAll(applied).count() shouldBe 0L
      range.head -> feed.select("day").distinct().collect().map(_.getString(0)).sorted.toSeq
    }
  }

  it("rewrites the days from a changed event on, for events of any order") {
    val view          = create("ivd_a")
    val body          = query("ivd_a")
    def day(ago: Int) = s"from=${today.minusDays(ago.toLong)};partitions="

    sql(s"INSERT INTO ivd_a_events SELECT concat('r', id), 0, ${at(0, "00:00:00")}, false, 'east', 'o1' FROM range(6)")
    refresh(view, body) shouldBe (day(0) + "false" -> Seq(label(0)))
    // Several events on one day, one of them a deletion, and one into a gap: it lasts 60 hours, into a fourth day.
    sql(s"""INSERT INTO ivd_a_events VALUES ('r1', 50, ${at(2, "20:00:00")}, false, 'west', 'o1'),
           | (' R1 ', 51, ${at(2, "21:00:00")}, true, 'west', 'o1'), ('new', 52, ${at(4, "13:00:00")}, false, 'e', 'o2')
           |""".stripMargin)
    refresh(view, body) shouldBe (day(4) + "false" -> Seq(4, 3, 2, 1).map(label).sorted)
    sql(s"DELETE FROM ivd_a_events WHERE n = 51")
    sql(s"UPDATE ivd_a_events SET at = ${at(3, "01:00:00")} WHERE n = 52")
    refresh(view, body)._1 shouldBe day(4) + "false"
    // Only the partition of an old event is repaired on earlier days, also where it moves the calendar's start.
    sql(s"INSERT INTO ivd_a_events VALUES ('r2', 60, ${at(9, "06:00:00")}, false, 'east', 'o2')")
    refresh(view, body) shouldBe ("from=none;partitions=true" -> Seq(9, 8, 7).map(label).sorted)
    sql(s"INSERT INTO ivd_a_events VALUES ('r2', 61, ${at(40, "06:00:00")}, false, 'east', 'o2'), " +
      s"('r4', 62, ${at(1, "23:00:00")}, false, 'east', 'o1')")
    refresh(view, body)._1 shouldBe day(1) + "true"
    sql("DELETE FROM ivd_a_events WHERE n = 61")
    refresh(view, body)._1 shouldBe "from=none;partitions=true"
    // An event without a time, or a new copy of one, changes no day.
    sql("INSERT INTO ivd_a_events VALUES ('r5', 70, NULL, false, 'east', 'o1')")
    refresh(view, body) shouldBe ("from=none;partitions=false" -> Nil)
  }

  it("repairs the whole history of a partition whose lookup changed, with the changed days, in one commit") {
    val view = create("ivd_b")
    val body = query("ivd_b")
    sql("INSERT INTO ivd_b_owners VALUES ('o2', 2, 'moved')")
    sql(s"INSERT INTO ivd_b_events VALUES ('r0', 80, ${at(0, "00:00:00")}, false, 'east', 'o9')")
    val start = mvDataVersion(view)
    val (range, days) = refresh(view, body)
    range shouldBe s"from=$today;partitions=true"
    days.size should be > 15
    mvDataVersion(view) shouldBe start + 1
    // A new version of the lookup row with the same value reaches no row.
    sql("INSERT INTO ivd_b_owners VALUES ('o2', 3, 'moved')")
    refresh(view, body) shouldBe ("from=none;partitions=false" -> Nil)
  }

  it("moves the clock over days in both directions, with and without events of the same refresh") {
    def at(days: Int, hour: Int): Instant = today.plusDays(days.toLong).atTime(hour, 0).toInstant(ZoneOffset.UTC)
    val view                              = create("ivd_c")
    // An event of the future counts from its own time on.
    sql(s"INSERT INTO ivd_c_events VALUES ('r1', 95, TIMESTAMP '${today.plusDays(3)} 12:00:00', false, 'east', 'o1')")
    Seq(
      (1, 6, s"('r0', 100, TIMESTAMP '$today 22:00:00', false, 'east', 'o1')"),
      (1, 7, ""),
      (3, 11, s"('r1', 101, TIMESTAMP '${today.plusDays(2)} 01:00:00', true, 'east', 'o1')"),
      (3, 12, ""),
      (4, 0, ""),
      (12, 5, s"('r4', 102, TIMESTAMP '${today.plusDays(12)} 04:00:00', false, 'east', 'o2')"),
      (3, 11, ""),
      (0, 23, s"('r5', 103, TIMESTAMP '${today.minusDays(1)} 23:30:00', false, 'east', 'o2')")
    ).foreach { case (days, hour, event) =>
      withClue(s"day $days, hour $hour: ") {
        if (event.nonEmpty) sql(s"INSERT INTO ivd_c_events VALUES $event")
        val now = s"timestamp_seconds(${at(days, hour).getEpochSecond})"
        EvaluationClock.withFixedClock(at(days, hour)) {
          refresh(view, query("ivd_c").replace("current_timestamp()", now))
        }
      }
    }
  }

  it("keeps the partition repair where the next event reaches more than the days an event covers") {
    create("ivd_d")
    val body    = query("ivd_d")
    val expired = "to_date(CAST(at AS TIMESTAMP) + INTERVAL 60 HOURS)"
    Seq(
      "shown"   -> body.replace("b.midnight,", "b.midnight, b.following,"),
      "endless" -> body.replace(s"least(coalesce(", "greatest(coalesce("),
      "second"  -> body.replace("lead(CAST(at AS TIMESTAMP))", "lead(CAST(at AS TIMESTAMP), 2)"),
      "fixed"   -> body.replace(expired, "to_date(CAST(at AS TIMESTAMP) + make_dt_interval(n))")
    ).foreach { case (name, other) =>
      withClue(s"$name: ") {
        other should not be body
        val view = s"ivd_d_$name"
        sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $other")
        sql(s"INSERT INTO ivd_d_events VALUES ('r1', 1, ${at(1, "13:30:00")}, false, 'east', 'o1')")
        val before = RefreshProfileCatalog.scanAll(spark).size
        refreshMv(view)
        assertMvCorrect(view, other)
        RefreshProfileCatalog.scanAll(spark).drop(before).map(_.stepName) should not contain "clocked_window_day_range"
      }
    }
  }
}