package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}

/** A clock-window view of each tracked node's latest status ranks the statuses by a lowered node key, so the join to
  * the tracked nodes makes the node key the slice of the ranked read: its state holds the first status of each lowered
  * key and node key (#506). A refresh merges appended statuses into that state, and recomputes from the input the
  * slices of removed ones while it keeps the other slices' state. Over text a slice must hold its rows' bytes (#562): a
  * node key that isn't valid UTF-8 names its own slice rather than that of the U+FFFD it decodes to, and a valid node
  * key's slice holds every row of it, also in a file whose statistics record a key that isn't valid UTF-8 as U+FFFD.
  * Every refresh must equal the query at its instant.
  */
class RankedReadTextSliceCdfSpec extends IvmParitySpecBase("ranked-read-text-slice") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    // The view is created only if it keeps the history it ranks as state.
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    "spark.sql.session.timeZone"             -> "UTC",
    // The test JVMs write no file statistics (project/Settings.scala:165-166), and Delta skips files by them.
    "spark.databricks.delta.stats.collect"               -> "true",
    "spark.databricks.delta.dataSkipping.numIndexedCols" -> "32",
    // No Delta log fits in a byte, so LockedDeltaScan pins no scan to a file list that statistics don't prune.
    "spark.sql.files.openCostInBytes" -> "1"
  )

  private val json = new ObjectMapper()
  private val hash = "2c4e6a8c0e2b4d6f8a0c2e4b6d8f0a2c"
  private val T0   = Instant.parse("2026-03-10T10:30:00Z")

  private def at(days: Long, hours: Long): Instant = T0.plusSeconds(days * 86400L + hours * 3600L)

  private def frozen(query: String, at: Instant): String =
    query.replaceAll("(?i)current_date\\(\\)", s"DATE '${at.atOffset(ZoneOffset.UTC).toLocalDate}'")

  private def text(hex: String): String = s"CAST(X'$hex' AS STRING)"

  // X'80' isn't valid UTF-8 and decodes to U+FFFD (X'EFBFBD'), which sorts above it. Nor is X'FF', which a file's
  // statistics record as U+FFFD, below U+1F600 (X'F09F9880'). Both lower to U+FFFD, so no test holds both.
  private val Malformed = text("80")
  private val Highest   = text("FF")
  private val Grin      = text("F09F9880")

  // Each tracked node's latest status, and every node's statuses from the month before this one.
  private def query(prefix: String): String =
    s"""WITH params AS (
       |  SELECT TRUNC(ADD_MONTHS(current_date(), -1), 'MM') AS source_start_date
       |), tracked AS (
       |  SELECT DISTINCT node_key FROM ${prefix}_beats
       |  WHERE beat_ts >= CAST(DATE_SUB(current_date(), 60) AS TIMESTAMP)
       |), in_window AS (
       |  SELECT e.node_key, e.status, e.ingest_ts FROM ${prefix}_events e CROSS JOIN params p
       |  WHERE e.event_month >= DATE_FORMAT(p.source_start_date, 'yyyyMM')
       |), latest AS (
       |  SELECT node_key, status, ingest_ts FROM (
       |    SELECT e.node_key, e.status, e.ingest_ts,
       |           ROW_NUMBER() OVER (PARTITION BY LOWER(e.node_key) ORDER BY e.ingest_ts DESC, STRUCT(*)) AS rn
       |    FROM ${prefix}_events e INNER JOIN tracked t ON e.node_key = t.node_key
       |  ) s WHERE rn = 1
       |)
       |SELECT node_key, status, ingest_ts, 'latest' AS part FROM latest
       |UNION ALL
       |SELECT node_key, status, ingest_ts, 'window' AS part FROM in_window""".stripMargin

  private def tables(prefix: String): Unit = {
    sql(
      s"CREATE TABLE ${prefix}_events (node_key STRING, status STRING, ingest_ts TIMESTAMP, event_month STRING) " +
        "USING DELTA PARTITIONED BY (event_month)"
    )
    sql(s"CREATE TABLE ${prefix}_beats (node_key STRING, beat_ts TIMESTAMP) USING DELTA")
  }

  /** Appends `rows` to `prefix`'s statuses in one commit, which writes them to one file of their month. */
  private def append(prefix: String, rows: String*): Unit =
    sql(s"INSERT INTO ${prefix}_events VALUES ${rows.mkString(", ")}")

  /** A status of `node`, an SQL expression, on a day of December 2025, before the window. */
  private def status(node: String, value: String, day: Int): String =
    f"($node, '$value', TIMESTAMP '2025-12-$day%02d 06:00:00', '202512')"

  /** Heartbeats this month, so that the view tracks each of `nodes`. */
  private def tracks(prefix: String, nodes: String*): Unit = {
    val beats = nodes.map(node => s"($node, TIMESTAMP '2026-03-01 00:00:00')")
    sql(s"INSERT INTO ${prefix}_beats VALUES ${beats.mkString(", ")}")
  }

  private def refresh(view: String, when: Instant): JsonNode =
    EvaluationClock.withFixedClock(when) {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
    }

  /** The ranked state's outcome, with the slices a removed row touched. */
  private def ranked(evidence: JsonNode): String = {
    val reads = evidence.path("maintained_reads")
    (0 until reads.size())
      .map(reads.get)
      .map { read =>
        val reason = read.path("reason")
        read.get("outcome").asText() + (if (reason.isTextual) s":${reason.asText()}" else "") +
          (if (read.has("changed_slices")) s" ${read.get("changed_slices").asLong()}" else "")
      }
      .mkString(", ")
  }

  /** Refreshes `view` at `when`, checks that it equals its query there, and returns how it brought its ranked state,
    * which also explains a mismatch.
    */
  private def refreshed(view: String, query: String, when: Instant): String = {
    val outcome = ranked(refresh(view, when))
    withClue(s"maintained_reads: $outcome; ")(assertMvCorrect(view, frozen(query, when)))
    outcome
  }

  /** Creates `prefix`'s view and refreshes it the next day, when its clock has moved, which builds its ranked state. */
  private def seeded(prefix: String): (String, String) = {
    val view = s"${prefix}_v"
    val q    = query(prefix)
    EvaluationClock.withFixedClock(T0) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $q"
      ).collect()
    }
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .get
      .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(q, T0))
    val first = refresh(view, at(1, 1))
    assertMvCorrect(view, frozen(q, at(1, 1)))
    val kept = first.path("clock_window").path("maintained").path(0)
    kept.path("shape").asText() shouldBe "ranked"
    kept.path("slice").asText() shouldBe "node_key"
    ranked(first) shouldBe "rebuilt:no_state"
    view -> q
  }

  /** The highest value of `column` that each data file of `log`'s table records in its statistics. */
  private def highest(log: DeltaLog, column: String): Seq[String] =
    log
      .update()
      .allFiles
      .collect()
      .toSeq
      .map(file => Option(file.stats).fold("")(stats => json.readTree(stats).path("maxValues").path(column).asText()))
      .sorted

  /** The highest node key that each file of the newest generation of the view's ranked state records. */
  private def stateHighest(view: String): Seq[String] = {
    val root = MaintainedReads.rootOf(spark, mvDataLocation(view))
    val fs   = root.getFileSystem(spark.sparkContext.hadoopConfiguration)
    fs.listStatus(root).toSeq.flatMap { folder =>
      MaintainedReads.list(fs, folder.getPath).headOption.toSeq.flatMap { state =>
        highest(DeltaLog.forTable(spark, state.path), "node_key")
      }
    }
  }

  it("recomputes the slice of a removed status whose node key isn't valid UTF-8") {
    tables("rrt_del")
    append("rrt_del", status(Malformed, "a", 1), status(Malformed, "b", 2), status("'n1'", "up", 3))
    tracks("rrt_del", Malformed, "'n1'")
    val (view, q) = seeded("rrt_del")
    sql("DELETE FROM rrt_del_events WHERE status = 'b'")
    refreshed(view, q, at(1, 2)) shouldBe "updated 1"
  }

  it("merges an appended status whose node key isn't valid UTF-8 under that key") {
    tables("rrt_add")
    append("rrt_add", status(Malformed, "a", 1), status("'n1'", "up", 3))
    tracks("rrt_add", Malformed, "'n1'")
    val (view, q) = seeded("rrt_add")
    append("rrt_add", status(Malformed, "c", 5))
    refreshed(view, q, at(1, 2)) shouldBe "updated"
  }

  it("recomputes a removed valid key's slice from an input file whose statistics record U+FFFD as highest") {
    tables("rrt_in")
    append("rrt_in", status(Highest, "up", 1), status(Grin, "old", 2), status(Grin, "new", 3), status("'n1'", "up", 4))
    tracks("rrt_in", Highest, Grin, "'n1'")
    val (view, q) = seeded("rrt_in")
    sql("DELETE FROM rrt_in_events WHERE status = 'new'")
    withClue("the input's file holds X'FF' and U+1F600 and records U+FFFD as its highest key: ") {
      highest(DeltaLog.forTable(spark, TableIdentifier("rrt_in_events")), "node_key") shouldBe Seq("\uFFFD")
    }
    refreshed(view, q, at(1, 2)) shouldBe "updated 1"
  }

  it("keeps the other slices of a state file whose statistics record U+FFFD as its highest key") {
    tables("rrt_st")
    // Two commits write X'FF' and U+1F600 to two files of the input, so only the state's file holds both.
    append("rrt_st", status(Highest, "up", 1))
    append("rrt_st", status(Grin, "old", 2), status(Grin, "new", 3))
    tracks("rrt_st", Highest, Grin)
    val (view, q) = seeded("rrt_st")
    withClue("the state's file holds X'FF' and U+1F600 and records U+FFFD as its highest key: ") {
      stateHighest(view) shouldBe Seq("\uFFFD")
    }
    sql("DELETE FROM rrt_st_events WHERE status = 'new'")
    refreshed(view, q, at(1, 2)) shouldBe "updated 1"
  }

  it("recomputes the slices of removed statuses whose node keys are ASCII") {
    tables("rrt_ok")
    append(
      "rrt_ok",
      status("'n2'", "a", 1),
      status("'n2'", "b", 2),
      status("'n3'", "old", 3),
      status("'n3'", "new", 4),
      status("'n1'", "up", 5)
    )
    tracks("rrt_ok", "'n1'", "'n2'", "'n3'")
    val (view, q) = seeded("rrt_ok")
    sql("DELETE FROM rrt_ok_events WHERE status IN ('b', 'new')")
    refreshed(view, q, at(1, 2)) shouldBe "updated 2"
  }
}
