package org.openivm.spark.commands

import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, MvCatalog, RefreshProfileCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter

/** A clock-window view whose refresh rewrites only the region of its rows that its clock's move and its inputs' changes
  * can reach (#506) also answers for the rows outside that region (#597). It rewrites only a region while its table
  * holds rows CREATE loaded or a refresh of this build wrote. Otherwise, as after a commit that changed its rows
  * outside such a refresh, or on another build, it compares every stored row with its definition at the refresh's
  * instant, rewrites those that differ and reports them, so a wrong stored row outside the region is no longer kept.
  */
class ClockWindowRegionProofCdfSpec extends ClockWindowRegionProofCases("cwrp", "")

class ClockWindowRegionProofSubscriptionSpec
    extends ClockWindowRegionProofCases("cwrps", "WITH ('changeFeedMode' = 'log', 'skipChangeCommits' = 'true')")

abstract class ClockWindowRegionProofCases(prefix: String, sourceOptions: String)
    extends IvmParitySpecBase(s"clock-window-region-proof-$prefix")
    with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val hash  = "5c6d7e8f9a0b1c2d3e4f5a6b7c8d9e0f"
  private val clock = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0    = Instant.parse("2026-03-10T10:30:00Z")

  // Why a refresh whose stored rows no refresh of this build answers for recomputes the whole view.
  private val unproven = "reason=the stored rows are not proven"

  private def hours(n: Double): Instant = T0.plusSeconds(math.round(n * 3600.0))
  private def ts(at: Instant): String   = s"TIMESTAMP '${clock.format(at)}'"

  private def frozen(query: String, at: Instant): String =
    query.replace(s" $sourceOptions WHERE", " WHERE").replaceAll("(?i)current_timestamp\\(\\)", ts(at))

  private def meta(view: String) =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  private def created(view: String, query: String): Unit = {
    EvaluationClock.withFixedClock(T0) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }
    meta(view).properties.contains(DeltaSourcePolicy.Property) shouldBe sourceOptions.nonEmpty
    meta(view).refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(query, T0))
  }

  /** The outcome, reason and profile steps of a refresh of `view` at `at`. */
  private def refresh(view: String, at: Instant): (String, String, Map[String, String]) = {
    val row = EvaluationClock.withFixedClock(at) {
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    }
    val id    = row.getAs[String]("refresh_id")
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == id).map(r => r.stepName -> r.detail).toMap
    (row.getAs[String]("outcome"), row.getAs[String]("reason"), steps)
  }

  /** Refreshes `view` at `at`, checks that it equals its query there, and returns the refresh's profile steps. */
  private def refreshed(view: String, query: String, at: Instant): Map[String, String] = {
    val (_, _, steps) = refresh(view, at)
    assertMvCorrect(view, frozen(query, at))
    steps
  }

  /** The refresh rewrote only a region of the view, as the record of rows it holds let it. */
  private def regional(steps: Map[String, String]): Unit =
    withClue(steps.getOrElse("clock_window_region_skipped", "")) {
      steps.keySet should contain("clock_window_region")
    }

  /** The refresh rewrote only a region, proven by the record CREATE or an earlier refresh of this build left. */
  private def reused(steps: Map[String, String]): Unit = {
    regional(steps)
    steps("stored_rows_proof") should startWith("proof=clock_window;outcome=reused;version=")
  }

  /** Why the refresh recomputed the whole view. */
  private def whole(steps: Map[String, String]): String = {
    steps.keySet should not contain "clock_window_region"
    steps("clock_window_region_skipped")
  }

  /** Stores `values` in the rows of `view` that `where` selects, in a commit the view records as its own, as a refresh
    * with a defect, such as one of an earlier build, could.
    */
  private def store(view: String, where: String, values: (String, String)*): Unit = {
    val set = values.map { case (column, value) => s"$column = $value" }.mkString(", ")
    CommandLocalState.withDmlBypass {
      sql(s"UPDATE delta.`${meta(view).location}` SET $set WHERE $where").collect()
    }
    acknowledgeTarget(view)
  }

  private val window = "event_time >= current_timestamp() - INTERVAL 48 HOURS AND event_time <= current_timestamp()"

  // Rows the rising bounds move: f enters the window by hours(1), and by hours(4) a leaves it and e enters it. b, c and
  // d stay inside it, far from both of its bounds.
  private def seed(src: String): String = {
    sql(s"CREATE TABLE $src (id STRING, event_time TIMESTAMP, kind STRING) USING DELTA")
    sql(s"""INSERT INTO $src VALUES
           |  ('a', ${ts(hours(-46))}, 'vm'), ('b', ${ts(hours(-20))}, 'vm'), ('c', ${ts(hours(-10))}, 'disk'),
           |  ('d', ${ts(hours(-1))}, 'nic'), ('f', ${ts(hours(0.5))}, 'vm'), ('e', ${ts(hours(2))}, 'vm')
           |""".stripMargin)
    s"SELECT id, event_time, kind FROM $src $sourceOptions WHERE $window"
  }

  it("rewrites a wrong stored row the next refresh's region does not reach, and reports it") {
    val (src, view) = (s"${prefix}_fix_ev", s"${prefix}_fix")
    val query       = seed(src)
    created(view, query)
    store(view, "id = 'b'", "kind" -> "'gpu'")
    val (outcome, reason, steps) = refresh(view, hours(4))
    withClue("a wrong stored row outside the region: ")(assertMvCorrect(view, frozen(query, hours(4))))
    (outcome, reason) shouldBe (("correctness_repair_executed", "stored_rows_repaired"))
    whole(steps) shouldBe unproven
    steps("stored_rows_proof") shouldBe "proof=clock_window;outcome=repaired;removed_rows=1;appended_rows=1"
    // The rows that refresh wrote are this build's own, so the next one rewrites a region again.
    reused(refreshed(view, query, hours(5)))
  }

  it("rewrites only regions while it holds the rows CREATE loaded and its own refreshes wrote, on a new driver too") {
    val (src, view) = (s"${prefix}_own_ev", s"${prefix}_own")
    val query       = seed(src)
    created(view, query)
    reused(refreshed(view, query, hours(1)))
    sql(s"INSERT INTO $src VALUES ('g', ${ts(hours(3))}, 'disk'), ('h', ${ts(hours(-30))}, 'nic')")
    reused(refreshed(view, query, hours(4)))
    ExactTextCdf.forgetProofsForTesting()
    reused(refreshed(view, query, hours(6)))
  }

  if (sourceOptions.isEmpty)
    it("does not reuse a CREATE receipt after RESTORE to the original load") {
      val (src, view) = (s"${prefix}_restore_ev", s"${prefix}_restore")
      val query       = seed(src)
      created(view, query)
      withClue("CREATE receipt: ") {
        meta(view).properties(ExactTextCdf.ClockWindowRowsProperty) should startWith("create:")
      }
      mvDataVersion(view) shouldBe 0L
      val target = s"delta.`${mvDataLocation(view)}`"
      CommandLocalState.withDmlBypass {
        sql(s"UPDATE $target SET kind = 'gpu' WHERE id = 'b'").collect()
        sql(s"RESTORE TABLE $target TO VERSION AS OF 0").collect()
      }
      mvDataVersion(view) shouldBe 2L
      acknowledgeTarget(view)
      val steps = refreshed(view, query, hours(4))
      whole(steps) shouldBe unproven
      steps.keySet should not contain "stored_rows_create_proof"
    }

  if (sourceOptions.isEmpty)
    it("keeps microsecond clock-window rows and their proof under a caller's millisecond writer") {
      val (src, view) = (s"${prefix}_millis_ev", s"${prefix}_millis")
      val query = seed(src).replace(
        "id, event_time, kind",
        "id, event_time, named_struct('captured', event_time + INTERVAL 123 MICROSECONDS) AS payload"
      )
      val writer = "spark.sql.parquet.outputTimestampType"
      def storedMicros(id: String): Long =
        sql(s"SELECT unix_micros(payload.captured) % 1000L FROM $view WHERE id = '$id'").head().getLong(0)
      MvCommandHelper.withSessionConf(spark, Map(writer -> "TIMESTAMP_MILLIS")) {
        created(view, query)
        storedMicros("b") shouldBe 123L
        spark.conf.get(writer) shouldBe "TIMESTAMP_MILLIS"
        ExactTextCdf.forgetProofsForTesting()
        val steps = refreshed(view, query, hours(1))
        steps("stored_rows_proof") should startWith("proof=clock_window;outcome=reused;version=")
        steps("stored_rows_create_proof") should startWith("proof=clock_window;version=")
        storedMicros("f") shouldBe 123L
        spark.conf.get(writer) shouldBe "TIMESTAMP_MILLIS"
      }
    }

  // A subscription's own scope refuses a redefined catalog view.
  if (sourceOptions.isEmpty)
    Seq("an input", "nothing", "the clock").foreach { change =>
      it(s"compares every row once after a catalog view it reads is redefined and $change changes") {
        val name        = s"${prefix}_cat_${change.takeRight(5).replace(" ", "")}"
        val (src, view) = (s"${name}_ev", s"${name}_mv")
        val query       = seed(src).replace(s"FROM $src", s"FROM ${name}_v")
        spark.sql(s"CREATE VIEW ${name}_v AS SELECT * FROM $src")
        created(view, query)
        reused(refreshed(view, query, hours(1)))
        // The same definition again keeps the proof.
        spark.sql(s"CREATE OR REPLACE VIEW ${name}_v AS SELECT * FROM $src")
        reused(refreshed(view, query, hours(2)))
        // No region reaches b, which the new definition leaves out.
        spark.sql(s"ALTER VIEW ${name}_v AS SELECT * FROM $src WHERE id <> 'b'")
        if (change == "an input") sql(s"INSERT INTO $src VALUES ('g', ${ts(hours(1.5))}, 'disk')")
        val at = if (change == "the clock") hours(4) else hours(2)
        whole(refreshed(view, query, at)) shouldBe unproven
        reused(refreshed(view, query, hours(5)))
      }
    }
  it("compares every row once on a new build, then rewrites only regions again, unless switched off") {
    val (src, view) = (s"${prefix}_build_ev", s"${prefix}_build")
    val query       = seed(src)
    created(view, query)
    reused(refreshed(view, query, hours(1)))
    spark.conf.set(MaintenanceBuild.TestBuildKey, "cwrp-next")
    try {
      val (outcome, _, steps) = refresh(view, hours(4))
      assertMvCorrect(view, frozen(query, hours(4)))
      outcome shouldBe "incremental_executed"
      whole(steps) shouldBe unproven
      steps("stored_rows_proof") shouldBe "proof=clock_window;outcome=proved"
      reused(refreshed(view, query, hours(5)))
      // Without proof, never leave the complement untouched.
      spark.conf.set(MaintenanceBuild.TestBuildKey, "cwrp-third")
      spark.conf.set(FeatureGate.ClockWindowRegionProofEnabledKey, "false")
      store(view, "id = 'b'", "kind" -> "'gpu'")
      whole(refreshed(view, query, hours(6))) shouldBe unproven
    } finally {
      spark.conf.unset(FeatureGate.ClockWindowRegionProofEnabledKey)
      spark.conf.unset(MaintenanceBuild.TestBuildKey)
    }
  }
}
