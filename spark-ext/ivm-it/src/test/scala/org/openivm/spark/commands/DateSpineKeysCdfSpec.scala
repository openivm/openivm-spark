package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, Row}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A daily spine crosses the days of a SEQUENCE with a VALUES list of kinds and left joins the events counted by kind
  * and day. Only pairs of the kinds' columns are unique, and the spine is unique on the day with either pair, so
  * windows ordered by day within a kind need no tiebreak beyond the row: also one over another window's running totals,
  * which `STRUCT(*)` doesn't cover. A change that moves the bounds reaches every kind across the cross join. A VALUES
  * list that repeats a row gives no such key.
  */
class DateSpineKeysCdfSpec extends IvmParitySpecBase("date-spine-keys") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def create(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def spine(prefix: String, kinds: String): String =
    s"""WITH kinds (family, variant, flag_a, flag_b) AS (VALUES $kinds),
       |bounds AS (SELECT MIN(event_day) AS lo, MAX(event_day) AS hi FROM ${prefix}_events),
       |days AS (SELECT EXPLODE(SEQUENCE(lo, hi, INTERVAL 1 DAY)) AS cal_day FROM bounds),
       |counted AS (
       | SELECT family, variant, event_day, SUM(n) AS n FROM ${prefix}_events
       | GROUP BY family, variant, event_day
       |),
       |grid AS (
       | SELECT d.cal_day, k.*, COALESCE(c.n, 0) AS n FROM days d CROSS JOIN kinds k
       | LEFT JOIN counted c ON k.family = c.family AND k.variant = c.variant AND d.cal_day = c.event_day
       |),
       |windows AS (
       | SELECT *, SUM(n) OVER year_to_date AS ytd_n, SUM(n) OVER recent AS recent_n FROM grid
       | WINDOW
       |  year_to_date AS (PARTITION BY family, variant, YEAR(cal_day)
       |   ORDER BY cal_day, STRUCT(*) ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW),
       |  recent AS (PARTITION BY family, variant ORDER BY cal_day, STRUCT(*) ROWS BETWEEN 2 PRECEDING AND CURRENT ROW)
       |)
       |SELECT cal_day, family,
       | MIN(CASE WHEN flag_a THEN ytd_n ELSE 0 END) AS a_ytd,
       | MIN(CASE WHEN flag_b THEN recent_n ELSE 0 END) AS b_recent
       |FROM windows
       |GROUP BY cal_day, family""".stripMargin

  private val kinds =
    "('f1', 'v1', TRUE, TRUE), ('f1', 'v2', TRUE, FALSE), ('f2', 'v1', TRUE, TRUE), ('f2', 'v3', FALSE, FALSE)"

  it("keys a daily spine of SEQUENCE days and VALUES kinds unique on a pair of columns, through moving bounds") {
    sql("CREATE TABLE dsk_a_events (family STRING, variant STRING, event_day DATE, n INT) USING DELTA")
    sql(
      "INSERT INTO dsk_a_events VALUES ('f1', 'v1', DATE'2026-12-28', 2), ('f1', 'v2', DATE'2026-12-30', 1), " +
        "('f2', 'v1', DATE'2026-12-29', 4)"
    )
    val query = spine("dsk_a", kinds)
    create("dsk_a_spine", query)
    assertMvCorrect("dsk_a_spine", query)
    Seq(
      "INSERT INTO dsk_a_events VALUES ('f1', 'v1', DATE'2027-01-02', 3), ('f2', 'v1', DATE'2026-12-30', 5)",
      "UPDATE dsk_a_events SET n = 7 WHERE family = 'f1' AND variant = 'v2'",
      "DELETE FROM dsk_a_events WHERE event_day = DATE'2026-12-28'",
      "INSERT INTO dsk_a_events VALUES ('f2', 'v3', DATE'2026-12-31', 1)"
    ).foreach { change =>
      sql(change)
      withClue(s"after $change: ") {
        refresh("dsk_a_spine").getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect("dsk_a_spine", query)
      }
    }
  }

  it("refuses the same windows when the VALUES kinds repeat a row") {
    sql("CREATE TABLE dsk_b_events (family STRING, variant STRING, event_day DATE, n INT) USING DELTA")
    sql("INSERT INTO dsk_b_events VALUES ('f1', 'v1', DATE'2026-12-28', 2)")
    val repeated = "('f1', 'v1', TRUE, TRUE), ('f1', 'v2', TRUE, FALSE), ('f1', 'v1', TRUE, TRUE)"
    val error    = intercept[AnalysisException](create("dsk_b_spine", spine("dsk_b", repeated)))
    error.getMessage should include("NONDETERMINISTIC_WINDOW_ORDER")
    spark.catalog.tableExists("dsk_b_spine") shouldBe false
  }
}
