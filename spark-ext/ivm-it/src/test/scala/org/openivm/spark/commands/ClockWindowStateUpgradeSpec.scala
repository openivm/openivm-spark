package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter

/** An engine that keeps another set of a clock-window view's reads as state, such as one that keeps a COUNT_IF the
  * engine before it read whole, finds no state left by a read with another definition. A refresh after an upgrade or a
  * rollback rebuilds the state of each read that engine did not keep, and never reads the state another read left at
  * its position among the view's reads.
  */
class ClockWindowStateUpgradeSpec extends IvmParitySpecBase("clock-window-state-upgrade") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val json      = new ObjectMapper()
  private val hash      = "3c5e7a9b1d3f5a7c9e1b3d5f7a9c1e3b"
  private val timestamp = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0        = Instant.parse("2026-03-10T10:30:00Z")

  private def days(n: Long): Instant = T0.plusSeconds(n * 86400L)

  private def frozen(query: String, at: Instant): String =
    query.replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${timestamp.format(at)}'")

  private def created(view: String, query: String): Unit = {
    EvaluationClock.withFixedClock(T0) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .get
      .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(query, T0))
  }

  /** Refreshes `view` at `at`, checks that it equals its query there, and returns how the refresh brought the state of
    * each maintained read to the version it read, sorted.
    */
  private def refreshed(view: String, query: String, at: Instant): Seq[String] = {
    val evidence = EvaluationClock.withFixedClock(at) {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
    }
    assertMvCorrect(view, frozen(query, at))
    val reads = evidence.path("maintained_reads")
    (0 until reads.size())
      .map(reads.get)
      .map { read =>
        val reason = read.path("reason")
        read.get("outcome").asText() + (if (reason.isTextual) s":${reason.asText()}" else "")
      }
      .sorted
  }

  // Each team's count of active incidents, which only an engine that runs COUNT_IF as a COUNT keeps as state, and its
  // peak severity, a MAX every engine keeps, both over the same input and both joined to last week's events. Both
  // values are BIGINT, so one read's state has the other's column types.
  private def incidents(prefix: String): String = {
    sql(s"CREATE TABLE ${prefix}_inc (team STRING, state STRING, sev_score BIGINT) USING DELTA")
    sql(s"""INSERT INTO ${prefix}_inc VALUES ('red', 'Active', 40), ('red', 'Closed', 90),
           |  ('blue', 'Active', 10), ('blue', 'Active', 70), ('green', 'Closed', 55)""".stripMargin)
    sql(s"CREATE TABLE ${prefix}_ev (id STRING, team STRING, ts TIMESTAMP) USING DELTA")
    sql(s"""INSERT INTO ${prefix}_ev VALUES ('e1', 'red', TIMESTAMP '2026-03-09 08:00:00'),
           |  ('e2', 'blue', TIMESTAMP '2026-03-10 09:00:00'),
           |  ('e3', 'green', TIMESTAMP '2026-03-08 12:00:00')""".stripMargin)
    s"""WITH a AS (SELECT team, COUNT_IF(state = 'Active') AS n_active FROM ${prefix}_inc GROUP BY team),
       |p AS (SELECT team, MAX(sev_score) AS peak FROM ${prefix}_inc GROUP BY team)
       |SELECT e.id, e.team, e.ts, a.n_active, p.peak
       |FROM ${prefix}_ev e JOIN a ON a.team = e.team JOIN p ON p.team = e.team
       |WHERE e.ts >= current_timestamp() - INTERVAL 7 DAYS""".stripMargin
  }

  it("rebuilds the state of both reads once an upgrade keeps the COUNT_IF, then reuses it") {
    val query = incidents("csu_same")
    MaintainedReads.asOlderEngine {
      created("csu_same_v", query)
      refreshed("csu_same_v", query, days(1)) shouldBe Seq("rebuilt:no_state")
    }
    // The upgraded engine keeps the COUNT_IF first and the MAX second, where the MAX's state was.
    refreshed("csu_same_v", query, days(2)) shouldBe Seq("rebuilt:no_state", "rebuilt:no_state")
    refreshed("csu_same_v", query, days(3)) shouldBe Seq("reused", "reused")
  }

  it("rebuilds the state of both reads when the input changed before the upgrade, then updates it") {
    val query = incidents("csu_changed")
    MaintainedReads.asOlderEngine {
      created("csu_changed_v", query)
      refreshed("csu_changed_v", query, days(1)) shouldBe Seq("rebuilt:no_state")
    }
    sql("INSERT INTO csu_changed_inc VALUES ('red', 'Active', 95)")
    refreshed("csu_changed_v", query, days(2)) shouldBe Seq("rebuilt:no_state", "rebuilt:no_state")
    sql("INSERT INTO csu_changed_inc VALUES ('blue', 'Active', 80)")
    refreshed("csu_changed_v", query, days(3)) shouldBe Seq("updated", "updated")
  }

  it("rebuilds the MAX's state after a rollback to an engine that keeps only the MAX, and both after the upgrade") {
    val query = incidents("csu_back")
    created("csu_back_v", query)
    refreshed("csu_back_v", query, days(1)) shouldBe Seq("rebuilt:no_state", "rebuilt:no_state")
    MaintainedReads.asOlderEngine {
      refreshed("csu_back_v", query, days(2)) shouldBe Seq("rebuilt:no_state")
    }
    refreshed("csu_back_v", query, days(3)) shouldBe Seq("rebuilt:no_state", "rebuilt:no_state")
  }
}
