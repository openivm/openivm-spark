package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter

/** A clock-window view keeps the MAX and MIN of an input it reads whole as state, and a refresh applies the changes of
  * every commit since together. Their inserts and deletes of the same values cancel first, so a value inserted and
  * deleted again, or updated away and back, leaves each extremum as it was; a delete that still takes the extremum the
  * state keeps, with no insert at or beyond it, rebuilds the state from the input. The lookup limit is one byte, so
  * each view keeps its input as state.
  */
class ClockWindowMaintainedExtremaSpec extends IvmParitySpecBase("clock-window-maintained-extrema") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    "spark.sql.session.timeZone"             -> "UTC"
  )

  private val json      = new ObjectMapper()
  private val hash      = "5e7a9c1b3d5f7a9c1e3b5d7f9a1c3e5b"
  private val timestamp = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0        = Instant.parse("2026-03-10T10:30:00Z")

  private def days(n: Long): Instant = T0.plusSeconds(n * 86400L)

  private def frozen(query: String, at: Instant): String =
    query.replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${timestamp.format(at)}'")

  /** Refreshes `view` at `at`, checks that it equals its query there, and returns how the refresh brought the state of
    * its one maintained read to the version it read.
    */
  private def refreshed(view: String, query: String, at: Instant): String = {
    val evidence = EvaluationClock.withFixedClock(at) {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
    }
    assertMvCorrect(view, frozen(query, at))
    val read   = evidence.path("maintained_reads").get(0)
    val reason = read.path("reason")
    read.get("outcome").asText() + (if (reason.isTextual) s":${reason.asText()}" else "")
  }

  /** A view of the largest and smallest `v`, per key or over the whole table `prefix`_t of `columns` holding `rows`,
    * created and refreshed once, with its query.
    */
  private def extrema(
      prefix: String,
      rows: String,
      columns: String = "k STRING, v INT",
      keyed: Boolean = true
  ): String = {
    sql(s"CREATE TABLE ${prefix}_t ($columns) USING DELTA")
    sql(s"INSERT INTO ${prefix}_t VALUES $rows")
    val (key, group) = if (keyed) ("g.k, ", "k, ") else ("", "")
    val read = s"SELECT ${group}MAX(v) AS hi, MIN(v) AS lo FROM ${prefix}_t" + (if (keyed) " GROUP BY k" else "")
    val query =
      s"""WITH parameters AS (SELECT current_timestamp() AS as_of)
         |SELECT ${key}g.hi, g.lo, p.as_of FROM ($read) g CROSS JOIN parameters p""".stripMargin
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
    refreshed(s"${prefix}_v", query, days(1)) shouldBe "rebuilt:no_state"
    query
  }

  it("keeps the maximum when the changes insert a larger value and delete it again") {
    val query = extrema("cwme_gone", "('a', 9), ('a', 5), ('b', 3)")
    sql("INSERT INTO cwme_gone_t VALUES ('a', 11)")
    sql("DELETE FROM cwme_gone_t WHERE v = 11")
    refreshed("cwme_gone_v", query, days(2)) shouldBe "updated"
  }

  it("keeps the maximum when the changes update it away and back") {
    val query = extrema("cwme_back", "('a', 9), ('a', 5), ('b', 3)")
    sql("UPDATE cwme_back_t SET v = 11 WHERE v = 9")
    sql("UPDATE cwme_back_t SET v = 9 WHERE v = 11")
    refreshed("cwme_back_v", query, days(2)) shouldBe "updated"
  }

  it("takes the next inserted value when a delete takes the largest of several") {
    val query = extrema("cwme_many", "('a', 9), ('a', 5), ('b', 3)")
    sql("INSERT INTO cwme_many_t VALUES ('a', 11), ('a', 10)")
    sql("DELETE FROM cwme_many_t WHERE v = 11")
    refreshed("cwme_many_v", query, days(2)) shouldBe "updated"
  }

  it("rebuilds when deletes take every copy of a maximum that an insert tied") {
    val query = extrema("cwme_tied", "('a', 9), ('a', 5), ('b', 3)")
    sql("INSERT INTO cwme_tied_t VALUES ('a', 9)")
    sql("DELETE FROM cwme_tied_t WHERE v = 9")
    refreshed("cwme_tied_v", query, days(2)) shouldBe "rebuilt:extremum_deleted"
  }

  it("keeps the minimum when the changes insert a smaller value and delete it again") {
    val query = extrema("cwme_low", "('a', 9), ('a', 5), ('b', 3)")
    sql("INSERT INTO cwme_low_t VALUES ('a', 1)")
    sql("DELETE FROM cwme_low_t WHERE v = 1")
    refreshed("cwme_low_v", query, days(2)) shouldBe "updated"
  }

  it("keeps the extrema of a whole-table read when the changes insert values and delete them again") {
    val query = extrema("cwme_whole", "('a', 9), ('a', 5), ('b', 3)", keyed = false)
    sql("INSERT INTO cwme_whole_t VALUES ('c', 11), ('c', 1)")
    sql("DELETE FROM cwme_whole_t WHERE k = 'c'")
    refreshed("cwme_whole_v", query, days(2)) shouldBe "updated"
  }

  it("keeps the state when an update leaves the values it reads") {
    val query =
      extrema("cwme_same", "('a', 9, 'open'), ('a', 5, 'open'), ('b', 3, 'open')", "k STRING, v INT, s STRING")
    sql("UPDATE cwme_same_t SET s = 'closed' WHERE v IN (9, 5)")
    sql("INSERT INTO cwme_same_t VALUES ('b', 2, 'open')")
    refreshed("cwme_same_v", query, days(2)) shouldBe "updated"
  }

  it("rebuilds when a delete takes the maximum the state keeps and only smaller values arrive") {
    val query = extrema("cwme_lost", "('a', 9), ('a', 5), ('b', 3)")
    sql("DELETE FROM cwme_lost_t WHERE v = 9")
    sql("INSERT INTO cwme_lost_t VALUES ('a', 7)")
    refreshed("cwme_lost_v", query, days(2)) shouldBe "rebuilt:extremum_deleted"
  }

  it("updates the state when no delete reaches either extremum") {
    val query = extrema("cwme_keep", "('a', 9), ('a', 7), ('a', 5), ('b', 3)")
    sql("INSERT INTO cwme_keep_t VALUES ('a', 11), ('b', 4)")
    sql("DELETE FROM cwme_keep_t WHERE v = 7")
    refreshed("cwme_keep_v", query, days(2)) shouldBe "updated"
  }
}
