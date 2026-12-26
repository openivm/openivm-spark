package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import scala.util.Random

/** A clock-window view keeps COUNT_IF, BOOL_OR, BOOL_AND and COUNT(DISTINCT) of an input it reads whole as state, and a
  * refresh applies the changes of every commit since together. A value written and taken again before the refresh, or
  * updated away and back, must leave each aggregate equal to the input. The lookup limit is one byte, so each view
  * keeps its input as state.
  */
class MaintainedReadNettingSpec extends IvmParitySpecBase("maintained-read-netting") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    "spark.sql.session.timeZone"             -> "UTC"
  )

  private val json      = new ObjectMapper()
  private val hash      = "3c5e7a9b1d3f5a7c9e1b3d5f7a9c1e3b"
  private val timestamp = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0        = Instant.parse("2026-03-10T10:30:00Z")

  private def days(n: Long): Instant = T0.plusSeconds(n * 86400L)

  private def frozen(query: String, at: Instant): String =
    query.replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${timestamp.format(at)}'")

  /** Refreshes `view` at `at`, checks that it equals its query there, and returns how its maintained reads moved. */
  private def refreshed(view: String, query: String, at: Instant): Seq[String] = {
    val evidence = EvaluationClock.withFixedClock(at) {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
    }
    assertMvCorrect(view, frozen(query, at))
    val reads = evidence.path("maintained_reads")
    (0 until reads.size()).map { i =>
      val reason = reads.get(i).path("reason")
      reads.get(i).path("outcome").asText() + (if (reason.isTextual) s":${reason.asText()}" else "")
    }
  }

  /** A clock-window view of `aggregates` per `k` over `prefix`_t holding `rows`, created and refreshed once. */
  private def view(prefix: String, rows: String, aggregates: String, columns: String): String = {
    sql(s"CREATE TABLE ${prefix}_t (id INT, k STRING, v INT, s STRING) USING DELTA")
    sql(s"INSERT INTO ${prefix}_t VALUES $rows")
    val query =
      s"""WITH parameters AS (SELECT current_timestamp() AS as_of)
         |SELECT g.k, $columns, p.as_of
         |FROM (SELECT k, $aggregates FROM ${prefix}_t GROUP BY k) g CROSS JOIN parameters p""".stripMargin
    EvaluationClock.withFixedClock(T0) {
      sql(
        s"CREATE MATERIALIZED VIEW ${prefix}_v TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(s"${prefix}_v"))
      .get
      .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    refreshed(s"${prefix}_v", query, days(1))
    query
  }

  private val Rows = "(1, 'a', 5, 'Active'), (2, 'a', 3, 'New'), (3, 'b', 2, 'Closed'), (4, 'b', 4, 'Active')"

  it("keeps BOOL_OR when the changes update a row to true and back") {
    val query = view("mrn_or", Rows, "BOOL_OR(v >= 9) AS hot", "g.hot")
    sql("UPDATE mrn_or_t SET v = 11 WHERE id = 1")
    sql("UPDATE mrn_or_t SET v = 5 WHERE id = 1")
    refreshed("mrn_or_v", query, days(2))
  }

  it("keeps BOOL_AND when the changes insert a false row and delete it again") {
    val query = view("mrn_and", Rows, "BOOL_AND(v > 0) AS positive", "g.positive")
    sql("INSERT INTO mrn_and_t VALUES (5, 'a', 0, 'New')")
    sql("DELETE FROM mrn_and_t WHERE id = 5")
    refreshed("mrn_and_v", query, days(2))
  }

  it("keeps COUNT(DISTINCT) when the changes insert a new value and delete it again") {
    val query = view("mrn_cdi", Rows, "COUNT(DISTINCT v) AS vs, COUNT(*) AS n", "g.vs, g.n")
    sql("INSERT INTO mrn_cdi_t VALUES (5, 'a', 7, 'New')")
    sql("DELETE FROM mrn_cdi_t WHERE id = 5")
    refreshed("mrn_cdi_v", query, days(2))
  }

  it("keeps COUNT(DISTINCT) when the changes update a value away and back") {
    val query = view("mrn_cdu", Rows, "COUNT(DISTINCT v) AS vs, COUNT(DISTINCT s) AS ss", "g.vs, g.ss")
    sql("UPDATE mrn_cdu_t SET v = 7, s = 'Removed' WHERE id = 1")
    sql("UPDATE mrn_cdu_t SET v = 5, s = 'Active' WHERE id = 1")
    refreshed("mrn_cdu_v", query, days(2))
  }

  it("keeps COUNT(DISTINCT) when a copy of a value replaces the row that held it") {
    val query = view("mrn_cdr", Rows, "COUNT(DISTINCT v) AS vs, COUNT_IF(v > 2) AS big", "g.vs, g.big")
    sql("INSERT INTO mrn_cdr_t VALUES (5, 'a', 5, 'New')")
    sql("DELETE FROM mrn_cdr_t WHERE id = 1")
    refreshed("mrn_cdr_v", query, days(2))
    sql("DELETE FROM mrn_cdr_t WHERE id = 5")
    refreshed("mrn_cdr_v", query, days(3))
  }

  it("stays equal to its query across a dozen runs of keyed updates, blips and purges") {
    val rng   = new Random(7)
    val areas = Seq("a0", "a1", "a2", "a3")
    val states = Seq("New", "Active", "Resolved", "Closed")
    val rows = (1 to 40).map { i =>
      s"($i, '${areas(i % 4)}', ${1 + rng.nextInt(4)}, '${states(rng.nextInt(4))}')"
    }
    val query = view(
      "mrn_run",
      rows.mkString(", "),
      """COUNT_IF(s = 'Active') AS active_n, BOOL_OR(v >= 9) AS hot, BOOL_AND(v > 0) AS positive,
        |COUNT(DISTINCT v) AS vs, COUNT(DISTINCT s) AS ss, COUNT(*) AS n""".stripMargin,
      "g.active_n, g.hot, g.positive, g.vs, g.ss, g.n"
    )
    var next     = 100
    val outcomes = Seq.newBuilder[String]
    (2 to 13).foreach { day =>
      val live = sql("SELECT id, v FROM mrn_run_t").collect().map(r => r.getInt(0) -> r.getInt(1)).toVector
      val moved = rng.shuffle(live).take(4).map { case (id, _) =>
        s"($id, '${states(rng.nextInt(4))}', ${1 + rng.nextInt(4)})"
      }
      sql(s"""MERGE INTO mrn_run_t t USING (SELECT * FROM VALUES ${moved.mkString(", ")} AS m(id, s, v)) m
             |ON t.id = m.id WHEN MATCHED THEN UPDATE SET t.s = m.s, t.v = m.v""".stripMargin)
      val (peak, value) = live(rng.nextInt(live.size))
      sql(s"UPDATE mrn_run_t SET v = 9 WHERE id = $peak")
      sql(s"UPDATE mrn_run_t SET v = $value WHERE id = $peak")
      val area = areas(rng.nextInt(4))
      sql(s"INSERT INTO mrn_run_t VALUES (${next}, '$area', 0, 'New'), (${next + 1}, '$area', 2, 'Removed')")
      sql(s"DELETE FROM mrn_run_t WHERE id IN (${next}, ${next + 1})")
      if (day % 3 == 0) sql(s"INSERT INTO mrn_run_t VALUES (${next + 2}, '${areas(day % 4)}', 9, 'Active')")
      if (day % 3 == 1) sql("DELETE FROM mrn_run_t WHERE v = 9")
      if (day % 4 == 0) sql(s"DELETE FROM mrn_run_t WHERE s = 'Closed' AND k = '${areas(day % 4)}'")
      sql(s"INSERT INTO mrn_run_t VALUES (${next + 3}, '${areas(rng.nextInt(4))}', ${1 + rng.nextInt(4)}, 'New')")
      next += 10
      outcomes ++= refreshed("mrn_run_v", query, days(day.toLong))
    }
    val seen = outcomes.result()
    withClue(s"maintained-read outcomes ${seen.groupBy(identity).map { case (o, n) => s"$o=${n.size}" }}: ") {
      seen should contain("updated")
    }
  }
}
