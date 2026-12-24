package org.openivm.spark.commands

import org.apache.spark.sql.Row
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A window partitioned by a column of a LEFT JOIN's lookup side has one partition for the preserved rows that no
  * lookup row matches, whose column is NULL. A refresh replays that partition from the preserved rows whose join key
  * has no lookup row, also below a latest-row window or a GROUP BY, as rows move into and out of it (#400).
  */
class LookupNullOwnerCdfSpec extends IvmParitySpecBase("lookup-null-owner") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def maintains(view: String, query: String, changes: Seq[String], upstream: Seq[String] = Nil): Unit = {
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    assertMvCorrect(view, query)
    changes.foreach { change =>
      sql(change)
      upstream.foreach(refreshMv)
      withClue(s"$view after $change: ") {
        refresh(view).getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  it("repairs a window partitioned by a lookup column over latest rows that the lookup doesn't match") {
    sql("CREATE TABLE lno_a_fact (k INT, d STRING, v INT) USING DELTA")
    sql("INSERT INTO lno_a_fact VALUES (1, 'a', 1), (1, 'b', 2), (2, 'b', 5), (3, 'c', 4)")
    maintains(
      "lno_a_totals",
      """WITH latest AS (
        | SELECT k, d, v FROM (
        |  SELECT k, d, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC, STRUCT(*)) AS rn FROM lno_a_fact
        | ) WHERE rn = 1
        |), dim (d, attr) AS (VALUES ('a', 'x'), ('b', 'y'))
        |SELECT l.k, x.attr, SUM(l.v) OVER (PARTITION BY x.attr) AS total
        |FROM latest l LEFT JOIN dim x ON l.d = x.d""".stripMargin,
      Seq(
        "INSERT INTO lno_a_fact VALUES (4, 'a', 9), (2, 'c', 7)",
        "INSERT INTO lno_a_fact VALUES (5, 'b', 1)",
        "UPDATE lno_a_fact SET d = 'a' WHERE k = 3",
        "DELETE FROM lno_a_fact WHERE d = 'c'",
        "INSERT INTO lno_a_fact VALUES (6, 'z', 3)"
      )
    )
  }

  it("repairs failure streaks over grouped outcomes whose runs a keyed lookup may not have yet") {
    sql("CREATE TABLE lno_b_tests (build INT, suite STRING, outcome STRING) USING DELTA")
    sql("CREATE TABLE lno_b_runs (build INT, pipeline INT, seq INT, fetched INT) USING DELTA")
    sql(
      "INSERT INTO lno_b_tests VALUES (10, 's', 'Failed'), (10, 's', 'Passed'), (11, 's', 'Failed'), " +
        "(12, 's', 'Failed'), (11, 't', 'Failed'), (20, 's', 'Failed'), (21, 's', 'Failed')"
    )
    sql("INSERT INTO lno_b_runs VALUES (10, 1, 1, 1), (11, 1, 2, 1), (12, 1, 3, 1), (20, 2, 1, 1)")
    // One row per build, as a staging view keeps the runs.
    sql(
      s"CREATE MATERIALIZED VIEW lno_b_run TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        "REFRESH POLICY INCREMENTAL STRICT AS SELECT build, MAX(pipeline) AS pipeline, MAX(seq) AS seq " +
        "FROM lno_b_runs GROUP BY build"
    )
    maintains(
      "lno_b_streaks",
      """WITH outcomes AS (
        | SELECT t.build, t.suite, CAST(COUNT(*) AS INT) AS total,
        |  CAST(SUM(CASE WHEN t.outcome = 'Failed' THEN 1 ELSE 0 END) AS INT) AS failed
        | FROM lno_b_tests t WHERE t.suite IS NOT NULL GROUP BY t.build, t.suite
        |), suite_runs AS (
        | SELECT o.build, r.pipeline, r.seq, o.suite, o.total, o.failed,
        |  CASE WHEN o.failed > 0 THEN 'FAIL' ELSE 'PASS' END AS outcome
        | FROM outcomes o LEFT JOIN lno_b_run r ON o.build = r.build
        |), failed_runs AS (
        | SELECT sr.*, sr.seq - ROW_NUMBER() OVER (PARTITION BY sr.pipeline, sr.suite ORDER BY sr.seq, STRUCT(*)) AS grp
        | FROM suite_runs sr WHERE sr.outcome = 'FAIL'
        |), streaks AS (
        | SELECT pipeline, suite, build, CAST(COUNT(*) OVER (PARTITION BY pipeline, suite, grp
        |  ORDER BY seq, STRUCT(*) ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS INT) AS streak
        | FROM failed_runs
        |)
        |SELECT sr.build, sr.pipeline, sr.seq, sr.suite, sr.total, sr.failed, sr.outcome,
        | COALESCE(fs.streak, 0) AS streak
        |FROM suite_runs sr LEFT JOIN streaks fs
        | ON sr.pipeline = fs.pipeline AND sr.suite = fs.suite AND sr.build = fs.build
        |WHERE sr.seq IS NOT NULL""".stripMargin,
      Seq(
        "INSERT INTO lno_b_tests VALUES (13, 's', 'Failed'), (13, 't', 'Failed'), (22, 's', 'Failed')",
        "INSERT INTO lno_b_runs VALUES (13, 1, 4, 1), (21, 2, 2, 1)",
        "UPDATE lno_b_tests SET outcome = 'Passed' WHERE build = 11 AND suite = 's'",
        "DELETE FROM lno_b_runs WHERE build = 12",
        "INSERT INTO lno_b_runs VALUES (22, 2, 3, 1), (12, 1, 3, 2)",
        "DELETE FROM lno_b_tests WHERE build = 10"
      ),
      upstream = Seq("lno_b_run")
    )
  }
}
