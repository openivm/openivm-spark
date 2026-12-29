package org.openivm.spark.commands

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaSourcePolicy, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.util.Try

/** Pruning safety of skip-listed inputs across many refreshes. A view that copies such an input may drop a copied
  * row, and a clock-window recompute may drop a row of its skipped-change compensation, only once no later evaluation
  * can select it: below a floor at most 48 hours before the earlier of the refresh clock and the actual time, and at
  * most 24 hours before the view's previous evaluation. Every refresh must equal the query at its clock over the
  * input's accepted rows: every row appended since CREATE, including rows a skipped DELETE or UPDATE removed, and none
  * a skipped commit wrote. A clock too far behind may be refused, but a refusal must leave the view where it was. A
  * re-cut of the inputs by RESUME INPUTS FROM CURRENT SNAPSHOT is held to the same.
  */
class RetainedFloorPruningSafetySpec extends IvmParitySpecBase("retained-floor-pruning") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaAutoCompactKey                      -> "false",
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> "rfps_landing",
    // A view that does not recompute its clock window keeps a copy of its skipping input.
    FeatureGate.RetainedCopyEnabledKey -> "true",
    "spark.sql.session.timeZone"       -> "UTC"
  )

  private val json   = new ObjectMapper()
  private val text   = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneOffset.UTC)
  private val iso    = DateTimeFormatter.ofPattern("yyyy-MM-dd").withZone(ZoneOffset.UTC)
  private val ymd    = DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC)
  private val T0     = Instant.parse("2026-03-10T12:00:00Z")
  private var hashes = 0

  private def hours(at: Instant, n: Long): Instant     = at.plusSeconds(n * 3600L)
  private def days(n: Long): Instant                   = hours(T0, 24L * n)
  private def earlier(a: Instant, b: Instant): Instant = if (a.isBefore(b)) a else b
  private def later(a: Instant, b: Instant): Instant   = if (a.isAfter(b)) a else b

  private def messages(failure: Throwable): String =
    Iterator.iterate(failure)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString("\n")

  /** How a body reads the clock: the live functions in a view, or literals at one instant in its oracle. */
  private case class Clock(ts: String, date: String)
  private val Live                       = Clock("current_timestamp()", "current_date()")
  private def frozen(at: Instant): Clock = Clock(s"TIMESTAMP '${text.format(at)}'", s"DATE '${iso.format(at)}'")

  /** Input 0's rows of teams a and b dated at most `lo` days back and, with `hi`, more than `hi` days back. */
  private def copying(lo: Int, hi: Option[Int] = None)(tables: Seq[String], c: Clock): String =
    s"SELECT id, team, v, ymd FROM ${tables.head} WHERE ymd >= date_format(date_sub(${c.date}, $lo), 'yyyyMMdd')" +
      hi.fold("")(h => s" AND ymd < date_format(date_sub(${c.date}, $h), 'yyyyMMdd')") + " AND team IN ('a', 'b')"

  /** Input 0 read twice, under a near window of 2 days and a far one of 9. */
  private def copyingTwice(tables: Seq[String], c: Clock): String =
    Seq("near" -> 2, "far" -> 9)
      .map { case (w, lo) =>
        s"SELECT '$w' AS w, id, team, v, ymd FROM ${tables.head} " +
          s"WHERE ymd >= date_format(date_sub(${c.date}, $lo), 'yyyyMMdd') AND team IN ('a', 'b')"
      }
      .mkString(" UNION ALL ")

  /** A staging view over feeds: each input under a day floor of 12 days, then under an hour window `lo` hours long,
    * never ahead of the clock and, with `hi`, at least `hi` hours behind it, then a lookup. `twice` reads input 0 under
    * day floors of 2 and 9 days instead, below a 240 hour window.
    */
  private def recomputing(dim: String, lo: Int, hi: Option[Int] = None, twice: Boolean = false)(
      tables: Seq[String],
      c: Clock
  ): String = {
    val reads = if (twice) Seq(tables.head -> 2, tables.head -> 9) else tables.map(_ -> 12)
    val branches = reads.zipWithIndex.map { case ((table, floor), i) =>
      s"""SELECT 'f$i' AS feed, s.id, s.team, s.v, s.ts FROM $table AS s
         |WHERE s.ymd >= date_format(CAST(date_sub(to_date(${c.ts}), $floor) AS TIMESTAMP), 'yyyyMMdd')
         |  AND s.team IN ('a', 'b', 'z')""".stripMargin
    }
    val window = if (twice) 240 else lo
    val band   = hi.fold("")(h => s" AND r.ts < ${c.ts} - INTERVAL $h HOURS")
    s"""WITH source_rows AS (
       |${branches.mkString("\nUNION ALL\n")}
       |), staged AS (
       |  SELECT r.feed, r.id, r.team, r.v, r.ts
       |  FROM source_rows AS r
       |  WHERE r.ts >= ${c.ts} - INTERVAL $window HOURS AND r.ts <= ${c.ts}$band
       |)
       |SELECT r.feed, r.id, r.team, r.v, r.ts,
       |  CASE WHEN d.team IS NULL THEN 'unmatched' ELSE 'known' END AS outcome
       |FROM staged AS r
       |LEFT JOIN $dim AS d ON r.team = d.team""".stripMargin
  }

  /** A view's query hash and body, the lookback in days of the input it copies, and the clock and actual time of each
    * evaluation it recorded, oldest first.
    */
  private case class Tracked(
      hash: String,
      body: (Seq[String], Clock) => String,
      lookback: Option[Int],
      clocks: mutable.ArrayBuffer[(Instant, Instant)]
  )

  /** Two skip-listed inputs, a ledger of each one's accepted rows, a lookup, and the views over them. */
  private final class Lane(p: String) {
    val inputs: Seq[String]  = Seq(s"rfps_landing.${p}_t0", s"rfps_landing.${p}_t1")
    val ledgers: Seq[String] = Seq(s"${p}_l0", s"${p}_l1")
    val dim: String          = s"${p}_dim"
    private var next         = 0L
    private val views        = mutable.LinkedHashMap.empty[String, Tracked]

    def seed(at: Instant, back: Int): Unit = {
      spark.sql("CREATE DATABASE IF NOT EXISTS rfps_landing")
      sql(s"CREATE TABLE $dim (team STRING) USING DELTA")
      sql(s"INSERT INTO $dim VALUES ('a')")
      (inputs ++ ledgers).foreach { table =>
        sql(
          s"CREATE TABLE $table (id BIGINT, team STRING, v STRING, ts TIMESTAMP, ymd STRING) " +
            "USING DELTA PARTITIONED BY (ymd)"
        )
      }
      inputs.indices.foreach(i => append(i, (0 until back * 2).map(k => hours(at, -12L * k - 3L))))
    }

    /** Appends one row per team at each instant, `copies` times in one commit, to input `i` and its ledger. */
    def append(i: Int, at: Seq[Instant], copies: Int = 1): Seq[Long] = {
      val rows = for (instant <- at; team <- Seq("a", "b", "z")) yield {
        next += 1
        next -> s"($next, '$team', 'v$next', TIMESTAMP '${text.format(instant)}', '${ymd.format(instant)}')"
      }
      val values = rows.flatMap { case (_, row) => Seq.fill(copies)(row) }
      Seq(inputs(i), ledgers(i)).foreach(t => sql(s"INSERT INTO $t VALUES ${values.mkString(", ")}").collect())
      rows.map(_._1)
    }

    /** Appends again, in one new commit, exact copies of every accepted row `ids` of input `i`. */
    def again(i: Int, ids: Seq[Long]): Unit = {
      val copies = s"SELECT * FROM ${ledgers(i)} WHERE id IN (${ids.mkString(", ")})"
      sql(s"INSERT INTO ${inputs(i)} $copies").collect()
      sql(s"INSERT INTO ${ledgers(i)} $copies").collect()
    }

    /** A change commit the views skip. Only the input changes: its accepted rows keep what it removed. */
    def skip(statement: String): Unit = sql(statement).collect()

    def cut(mv: String): String =
      MvCatalog.lookup(spark, TableIdentifier(mv)).get.properties(DeltaSourcePolicy.Property)

    def entries(mv: String): Seq[JsonNode] =
      json
        .readTree(cut(mv))
        .get("sources")
        .elements()
        .asScala
        .filter(_.get("skip_change_commits").asBoolean())
        .toVector

    /** Input 0's entry in `mv`'s cut. */
    def first(mv: String): JsonNode = entries(mv).find(_.get("name").asText().endsWith("_t0")).get

    /** The floor below which input 0's compensation in `mv` dropped rows, once it dropped any. */
    def compensationFloor(mv: String): Option[Instant] =
      Option(first(mv).get("compensation_floor_micros")).map(m => Instant.EPOCH.plus(m.asLong(), ChronoUnit.MICROS))

    /** Creates `mv` at `at`. With a `lookback`, the view copies input 0; without one, it recomputes its clock window
      * and reads its inputs from their snapshots.
      */
    def create(mv: String, at: Instant, lookback: Option[Int], policy: String = "INCREMENTAL STRICT")(
        body: (Seq[String], Clock) => String
    ): Unit = {
      hashes += 1
      val hash = f"$hashes%032x"
      val statement =
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY $policy AS ${body(inputs, Live)}"
      // A clock-window recompute would read the input from its snapshot, so a copying view takes the exact strategy.
      val conf = lookback.fold(Map.empty[String, String])(_ => Map(FeatureGate.ClockWindowEnabledKey -> "false"))
      EvaluationClock.withFixedClock(at)(MvCommandHelper.withSessionConf(spark, conf)(sql(statement).collect()))
      views(mv) = Tracked(hash, body, lookback, mutable.ArrayBuffer(at -> Instant.now()))
      entries(mv).foreach { entry =>
        withClue(s"$mv input ${entry.get("name").asText()}: ") {
          if (lookback.nonEmpty) entry.has("history_id") shouldBe true
          else entry.get("accepted_source").asText() shouldBe "snapshot"
        }
      }
      check(mv, at)
    }

    /** Refreshes `mv` at `at`. It must succeed, or, if `mayRefuse`, refuse as too far behind a floor and move
      * nothing.
      */
    def refresh(mv: String, at: Instant, mayRefuse: Boolean = false): Boolean =
      evaluate(mv, at, mayRefuse)(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '${views(mv).hash}' IF EXISTS")

    /** Re-cuts `mv`'s inputs at their current snapshots at `at`, as [[refresh]] refreshes it. */
    def resume(mv: String, at: Instant, mayRefuse: Boolean = false): Boolean =
      evaluate(mv, at, mayRefuse)(s"ALTER MATERIALIZED VIEW $mv RESUME INPUTS FROM CURRENT SNAPSHOT")

    /** Duplicates `mv`'s rows in a commit no refresh wrote: its refresh refuses with `state_lag` until a re-cut. */
    def foreignWrite(mv: String): Unit = {
      val target = s"delta.`${mvDataLocation(mv)}`"
      spark.sql(s"INSERT INTO $target SELECT * FROM $target").collect()
    }

    private def evaluate(mv: String, at: Instant, mayRefuse: Boolean)(statement: String): Boolean = {
      val view   = views(mv)
      val before = (entries(mv).map(_.toString), mvDataVersion(mv))
      val result = Try(EvaluationClock.withFixedClock(at)(sql(statement).collect()))
      result.failed.foreach { failure =>
        if (!mayRefuse || !messages(failure).contains("too far behind the floor")) throw failure
        withClue(s"$mv refused a clock at $at but moved: ") {
          (entries(mv).map(_.toString), mvDataVersion(mv)) shouldBe before
        }
      }
      if (result.isSuccess) {
        // Taken after the evaluation, so it is never earlier than the actual time the evaluation read.
        view.clocks += at -> Instant.now()
        check(mv, at)
      }
      result.isSuccess
    }

    /** The view equals its query at `at` over the accepted rows, and a copied input still holds what later windows
      * can select.
      */
    def check(mv: String, at: Instant): Unit = {
      assertMvCorrect(mv, views(mv).body(ledgers, frozen(at)))
      views(mv).lookback.filter(_ => entries(mv).head.has("history_id")).foreach(covers(mv, _))
    }

    /** The highest floor the evaluations recorded so far let a view drop its input's rows below: 48 hours before its
      * CREATE, then, for each refresh whose clock did not go back, 48 hours before the earlier of its clock and the
      * actual time, and 24 hours before the evaluation before it.
      */
    private def ceiling(view: Tracked): Instant =
      view.clocks.toList
        .sliding(2)
        .collect {
          case List((previous, _), (clock, wall)) if !clock.isBefore(previous) =>
            earlier(hours(earlier(clock, wall), -48L), hours(previous, -24L))
        }
        .foldLeft(hours(view.clocks.head._1, -48L))(later)

    /** The copied rows of input 0 hold every accepted row a window `lookback` days long can select at any clock a
      * later refresh may evaluate without refusing or recapturing it: a day or more after that highest floor.
      */
    private def covers(mv: String, lookback: Int): Unit = {
      val from   = hours(ceiling(views(mv)), 24L).minus(lookback.toLong, ChronoUnit.DAYS)
      val stored = RetainedCaptureSpec.retained(spark, mv, inputs.head).select("id", "team", "v", "ymd")
      val needed = spark
        .table(ledgers.head)
        .where(s"team IN ('a', 'b') AND ymd >= '${ymd.format(from)}'")
        .select("id", "team", "v", "ymd")
      withClue(s"$mv dropped copied rows a later evaluation can select: ") {
        needed.exceptAll(stored).count() shouldBe 0L
      }
    }
  }

  /** A lane with a copying view `<p>_copy` and a recomputing view `<p>_snap`, created at `at` over 14 days of rows. */
  private def pair(p: String, at: Instant, copier: (Seq[String], Clock) => String, lookback: Int)(
      recomputer: String => (Seq[String], Clock) => String
  ): (Lane, Seq[String]) = {
    val created = new Lane(p)
    created.seed(at, 14)
    created.create(s"${p}_copy", at, Some(lookback))(copier)
    created.create(s"${p}_snap", at, None)(recomputer(created.dim))
    created -> Seq(s"${p}_copy", s"${p}_snap")
  }

  it("stays exact through daily refreshes, a five-day gap and skipped changes") {
    val (lane, views) = pair("rfps_gap", T0, copying(7), 7)(dim => recomputing(dim, 168))
    def step(at: Instant): Unit = {
      val fresh = lane.append(0, Seq(hours(at, -1L), hours(at, -150L), hours(at, -200L), hours(at, 30L)))
      lane.append(1, Seq(hours(at, -2L)))
      // Skipped: a fresh row deleted, and a week-old one rewritten.
      lane.skip(s"DELETE FROM ${lane.inputs(0)} WHERE id = ${fresh.head}")
      lane.skip(s"UPDATE ${lane.inputs(0)} SET v = 'rewritten' WHERE id = ${fresh(3)}")
      views.foreach(lane.refresh(_, at))
    }
    (1L to 3L).foreach(n => step(days(n)))
    step(days(8))
    (9L to 12L).foreach(n => step(days(n)))
  }

  it("serves a clock up to a day behind its last refresh, and moves nothing on a refused clock further back") {
    val (lane, views) = pair("rfps_back", T0, copying(7), 7)(dim => recomputing(dim, 168))
    (1L to 6L).foreach { n =>
      val fresh = lane.append(0, Seq(hours(days(n), -1L), hours(days(n), -100L)))
      lane.skip(s"DELETE FROM ${lane.inputs(0)} WHERE id = ${fresh(3)}")
      views.foreach(lane.refresh(_, days(n)))
    }
    lane.append(0, Seq(hours(days(6), -22L)))
    views.foreach(lane.refresh(_, hours(days(6), -20L)))
    // Within a day of its last clock, a copied input keeps its floor and the rows above it.
    lane.entries(views.head).head.has("retained_floor_released") shouldBe false
    views.foreach(lane.refresh(_, hours(days(6), -30L), mayRefuse = true))
    lane.append(0, Seq(hours(days(7), -1L)))
    views.foreach(lane.refresh(_, days(7)))
  }

  it("keeps late, boundary and future rows that a later window selects") {
    val (lane, views) = pair("rfps_late", T0, copying(7), 7)(dim => recomputing(dim, 168))
    (1L to 4L).foreach { n =>
      lane.append(0, Seq(hours(days(n), -1L)))
      views.foreach(lane.refresh(_, days(n)))
    }
    (5L to 9L).foreach { n =>
      val at = days(n)
      // At the window's edge, a day inside it, just under and well under the floor, and two days ahead of the clock.
      val edge =
        lane.append(0, Seq(hours(at, -168L), hours(at, -144L), hours(at, -190L), hours(at, -230L), hours(at, 47L)))
      lane.skip(s"DELETE FROM ${lane.inputs(0)} WHERE id IN (${edge.head}, ${edge(12)})")
      views.foreach(lane.refresh(_, at))
      views.foreach(lane.refresh(_, hours(at, -20L)))
    }
  }

  it("keeps the rows a band window has not reached yet") {
    val (lane, views) =
      pair("rfps_band", T0, copying(7, Some(1)), 7)(dim => recomputing(dim, 168, Some(24)))
    (1L to 10L).foreach { n =>
      val at   = days(n)
      val rows = lane.append(0, Seq(hours(at, 60L), hours(at, -12L), hours(at, -100L)))
      // Skipped: the band has not reached the first two yet, and holds the third.
      lane.skip(s"DELETE FROM ${lane.inputs(0)} WHERE id IN (${rows.head}, ${rows(3)})")
      lane.skip(s"UPDATE ${lane.inputs(0)} SET v = 'rewritten' WHERE id = ${rows(6)}")
      views.foreach(lane.refresh(_, at))
    }
  }

  it("keeps the rows of the wider of two windows over one input") {
    val (lane, views) = pair("rfps_two", T0, copyingTwice, 9)(dim => recomputing(dim, 0, twice = true))
    (1L to 10L).foreach { n =>
      val at   = days(n)
      val rows = lane.append(0, Seq(hours(at, -1L), hours(at, -120L), hours(at, -200L)))
      // Skipped: rows only the far window still selects.
      lane.skip(s"DELETE FROM ${lane.inputs(0)} WHERE id IN (${rows(3)}, ${rows(6)})")
      views.foreach(lane.refresh(_, at))
    }
  }

  it("keeps every copy of a duplicated row") {
    val (lane, views) = pair("rfps_dup", T0, copying(7), 7)(dim => recomputing(dim, 168))
    (1L to 8L).foreach { n =>
      val at    = days(n)
      val twins = lane.append(0, Seq(hours(at, -1L), hours(at, -130L)), copies = 2)
      lane.again(0, twins.take(3))
      // A skipped DELETE removes every copy of a row from the input; the accepted copies stay.
      lane.skip(s"DELETE FROM ${lane.inputs(0)} WHERE id IN (${twins.head}, ${twins(3)})")
      views.foreach(lane.refresh(_, at))
    }
  }

  it("stays exact when a clock set ahead of the actual time is corrected") {
    val now           = Instant.now().truncatedTo(ChronoUnit.HOURS)
    val start         = hours(now, -240L)
    val (lane, views) = pair("rfps_ahead", start, copying(7), 7)(dim => recomputing(dim, 168))
    (1L to 9L).foreach { n =>
      val at    = hours(start, 24L * n)
      val fresh = lane.append(0, Seq(hours(at, -1L), hours(at, -50L)))
      lane.skip(s"DELETE FROM ${lane.inputs(0)} WHERE id = ${fresh(3)}")
      views.foreach(lane.refresh(_, at))
    }
    // Two refreshes on a clock 40 days ahead, then the clock is corrected.
    Seq(hours(now, 960L), hours(now, 962L)).foreach(at => views.foreach(lane.refresh(_, at)))
    lane.append(0, Seq(hours(now, -1L)))
    Seq(hours(now, 24L), hours(now, 48L)).foreach(at => views.foreach(lane.refresh(_, at, mayRefuse = true)))
    views.foreach(lane.refresh(_, hours(now, 990L)))
  }

  it("refuses a re-cut behind a copy's raised floor or a migrated snapshot's frozen floor, and moves nothing") {
    val lane = new Lane("rfps_recut")
    lane.seed(T0, 14)
    val (raised, frozen) = ("rfps_recut_raised", "rfps_recut_frozen")
    Seq(raised, frozen).foreach(mv => lane.create(mv, T0, Some(7))(copying(7)))
    (1L to 10L).foreach { n =>
      val fresh = lane.append(0, Seq(hours(days(n), -1L), hours(days(n), -100L)))
      lane.skip(s"DELETE FROM ${lane.inputs(0)} WHERE id = ${fresh(3)}")
      lane.refresh(raised, days(n))
    }
    // A re-cut at the current clock makes the copy a snapshot input that keeps the floor its capture froze.
    lane.foreignWrite(frozen)
    lane.resume(frozen, days(10)) shouldBe true
    def floor(mv: String): JsonNode = lane.entries(mv).head.get("retained_floor")
    lane.entries(frozen).head.has("history_id") shouldBe false
    floor(frozen).has("raised") shouldBe false
    floor(raised).get("raised").asBoolean() shouldBe true
    Seq(raised, frozen).foreach { mv =>
      // Two days behind its floor, a re-cut could select rows below it, which the input does not keep.
      val behind = Instant.parse(floor(mv).get("instant").asText()).minus(2L, ChronoUnit.DAYS)
      lane.foreignWrite(mv)
      lane.resume(mv, behind, mayRefuse = true) shouldBe false
      lane.resume(mv, days(10)) shouldBe true
      lane.refresh(mv, behind, mayRefuse = true) shouldBe false
      lane.refresh(mv, days(11)) shouldBe true
    }
  }

  it("refuses a re-cut behind the floor a compensation dropped rows under, and keeps that floor after it") {
    val lane = new Lane("rfps_recomp")
    lane.seed(T0, 14)
    val mv = "rfps_recomp_snap"
    lane.create(mv, T0, None)(recomputing(lane.dim, 168))
    (1L to 10L).foreach { n =>
      val fresh = lane.append(0, Seq(hours(days(n), -1L), hours(days(n), -100L)))
      lane.skip(s"DELETE FROM ${lane.inputs(0)} WHERE id = ${fresh(3)}")
      lane.refresh(mv, days(n))
    }
    // Two days behind that floor, an evaluation could select compensation rows below it, which are gone.
    val behind = lane.compensationFloor(mv).get.minus(2L, ChronoUnit.DAYS)
    lane.foreignWrite(mv)
    lane.resume(mv, behind, mayRefuse = true) shouldBe false
    lane.resume(mv, days(10)) shouldBe true
    lane.refresh(mv, behind, mayRefuse = true) shouldBe false
    lane.compensationFloor(mv).nonEmpty shouldBe true
    lane.refresh(mv, days(11)) shouldBe true
  }

  it("keeps a compensation's floor through a re-cut after the compensation dropped its last row") {
    val lane = new Lane("rfps_drained")
    lane.seed(T0, 14)
    val mv = "rfps_drained_snap"
    lane.create(mv, T0, None)(recomputing(lane.dim, 168))
    // An accepted row that a skipped DELETE removed: the compensation keeps it until the window passes it.
    val gone = lane.append(0, Seq(hours(days(1), -30L)))
    lane.skip(s"DELETE FROM ${lane.inputs(0)} WHERE id = ${gone.head}")
    (1L to 14L).foreach(n => lane.refresh(mv, days(n)))
    lane.first(mv).has("compensation") shouldBe false
    val floor = lane.compensationFloor(mv).get
    // The re-cut finds a new skipped DELETE, and the compensation it starts keeps the floor the old one dropped rows
    // under, so a clock whose window selects the row that went with them refuses.
    val fresh = lane.append(0, Seq(hours(days(14), -1L)))
    lane.skip(s"DELETE FROM ${lane.inputs(0)} WHERE id = ${fresh.head}")
    lane.foreignWrite(mv)
    lane.resume(mv, days(14)) shouldBe true
    lane.compensationFloor(mv) shouldBe Some(floor)
    lane.refresh(mv, hours(days(1), 70L), mayRefuse = true) shouldBe false
    lane.refresh(mv, days(15)) shouldBe true
  }

  for (
    (policy, title) <- Seq(
      "INCREMENTAL STRICT" -> "keeps a pruned snapshot floor when RESUME merges accepted rows after an unread skipped commit",
      "AUTO" -> "refuses an AUTO rebuild behind a pruned snapshot floor after an unread skipped commit"
    )
  ) it(title) {
    val prefix = if (policy == "AUTO") "rfps_auto" else "rfps_merged"
    val lane   = new Lane(prefix)
    val mv     = s"${prefix}_snap"
    lane.seed(T0, 2)
    lane.create(mv, T0, None, policy)(recomputing(lane.dim, 168))
    val old = lane.append(0, Seq(T0))
    lane.skip(s"DELETE FROM ${lane.inputs.head} WHERE id = ${old.head}")
    lane.refresh(mv, days(1))
    val recent = lane.append(0, Seq(days(10)))
    lane.skip(s"DELETE FROM ${lane.inputs.head} WHERE id = ${recent.head}")
    lane.refresh(mv, days(10))
    val floor = lane.compensationFloor(mv).get
    lane.first(mv).has("compensation") shouldBe true

    // Retire only a file added after the last cut: its snapshot and signed compensation remain readable.
    lane.append(0, Seq(days(50)))
    lane.skip(s"DELETE FROM ${lane.inputs.head} WHERE ymd = '${ymd.format(days(50))}'")
    MvCommandHelper.withSessionConf(spark, Map("spark.databricks.delta.retentionDurationCheck.enabled" -> "false")) {
      sql(s"VACUUM ${lane.inputs.head} RETAIN 0 HOURS").collect()
    }
    lane.foreignWrite(mv)
    if (policy == "AUTO") {
      def state = {
        val meta = MvCatalog.lookup(spark, TableIdentifier(mv)).get
        (
          lane.cut(mv),
          mvDataVersion(mv),
          CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(meta.name), meta.sourceTables)
        )
      }
      val before  = state
      val refused = intercept[RetainedFloor.Regression](lane.refresh(mv, days(1)))
      Instant.EPOCH.plus(refused.floor, ChronoUnit.MICROS) shouldBe floor
      state shouldBe before
      val unread = intercept[DeltaInputRefresh.UnprovenTarget](lane.refresh(mv, days(10)))
      unread.reason shouldBe DeltaInputRefresh.StateLag
      unread.getMessage should include("skipped change commits whose files are gone")
      state shouldBe before
    }
    lane.resume(mv, days(10)) shouldBe true
    lane.first(mv).path("resumed").path("accepted_rows").asText() shouldBe "merged_copy"
    lane.refresh(mv, days(1), mayRefuse = true) shouldBe false
    lane.compensationFloor(mv) shouldBe Some(floor)
    lane.refresh(mv, days(11)) shouldBe true
  }
}
