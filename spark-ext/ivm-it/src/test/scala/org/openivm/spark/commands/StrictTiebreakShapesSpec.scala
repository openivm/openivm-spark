package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StrictTiebreakShapesSpec extends IvmParitySpecBase("strict-tiebreak-shapes") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def raw(prefix: String): String =
    s"${prefix}_src WITH ('changeFeedMode' = 'log', 'skipChangeCommits' = 'true')"

  private def create(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def exists(view: String): Boolean = MvCatalog.lookupReadOnly(spark, TableIdentifier(view)).nonEmpty

  /** A source with tied rows, its latest row per key and its counts per key. */
  private def source(prefix: String): Unit = {
    sql(s"CREATE TABLE ${prefix}_src (k INT, t TIMESTAMP, v STRING, n INT) USING DELTA")
    sql(
      s"INSERT INTO ${prefix}_src VALUES (1, TIMESTAMP'2026-12-20 00:00:00', 'a', 1), " +
        "(1, TIMESTAMP'2026-12-20 00:00:00', 'b', 2), (2, TIMESTAMP'2026-12-21 00:00:00', 'c', 3)"
    )
    create(
      s"${prefix}_latest",
      "WITH r AS (SELECT k, t, v, n, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC, struct(*)) AS rn " +
        s"FROM ${raw(prefix)}) SELECT k, t, v, n FROM r WHERE rn = 1"
    )
    create(s"${prefix}_counts", s"SELECT k, COUNT(*) AS c, MAX(t) AS last_t FROM ${raw(prefix)} GROUP BY k")
  }

  it("maintains a surrogate-key window over a join of two views, ordered by struct(*) or its columns") {
    source("sts_join")
    val star =
      "SELECT CAST(ROW_NUMBER() OVER (ORDER BY a.k, struct(*)) AS INT) AS key, a.k, a.v, b.c " +
        "FROM sts_join_latest a LEFT JOIN sts_join_counts b ON a.k = b.k"
    val listed = star.replace("struct(*)", "a.k, a.t, a.v, a.n, b.k, b.c, b.last_t")
    create("sts_join_star", star)
    create("sts_join_listed", listed)
    Seq("sts_join_star", "sts_join_listed").map { view =>
      MvCatalog.lookupReadOnly(spark, TableIdentifier(view)).map(_.refreshTypeName)
    } shouldBe Seq(Some("WINDOW_PARTITION"), Some("WINDOW_PARTITION"))
    Seq(
      "INSERT INTO sts_join_src VALUES (1, TIMESTAMP'2026-12-22 00:00:00', 'z', 9), " +
        "(3, TIMESTAMP'2026-12-22 00:00:00', 'q', 4), (3, TIMESTAMP'2026-12-22 00:00:00', 'p', 5)",
      "INSERT INTO sts_join_src VALUES (0, TIMESTAMP'2026-12-23 00:00:00', 'y', 7)"
    ).foreach { change =>
      sql(change)
      Seq("sts_join_latest", "sts_join_counts", "sts_join_star", "sts_join_listed").foreach { view =>
        withClue(s"$view after $change")(refresh(view).getAs[String]("outcome") shouldBe "incremental_executed")
      }
      assertMvCorrect("sts_join_star", star)
      assertMvCorrect("sts_join_listed", listed)
    }
  }

  it("refuses a window over every row of a change-feed read and names the view to create first") {
    sql("CREATE TABLE sts_global_src (k INT, t TIMESTAMP, v STRING, n INT) USING DELTA")
    val error = intercept[AnalysisException](
      create(
        "sts_global_keys",
        s"SELECT ROW_NUMBER() OVER (ORDER BY k, struct(*)) AS key, k, v FROM ${raw("sts_global")}"
      )
    )
    error.getMessage should include("`sts_global_keys` cannot use INCREMENTAL STRICT: OPERATOR_NOT_INCREMENTALIZABLE")
    error.getMessage should include(
      "such as this query's window over all rows, are not supported. Create a materialized view over the read first"
    )
    exists("sts_global_keys") shouldBe false
  }

  it("names a clock in the SELECT list and keeps accepting a clock in WHERE") {
    source("sts_clock")
    val error = intercept[AnalysisException](
      create(
        "sts_clock_age",
        "SELECT k, unix_timestamp(current_timestamp()) - unix_timestamp(t) AS age FROM sts_clock_latest"
      )
    )
    error.getMessage should include(
      "- NONDETERMINISTIC_EXPRESSION: current_timestamp() in the SELECT list changes the view's rows as time passes"
    )
    error.getMessage should include("A clock in WHERE, such as a lookback")
    error.getMessage should not include "signed_delta_recompute_verified"
    exists("sts_clock_age") shouldBe false
    create("sts_clock_recent", s"SELECT k, t, v FROM ${raw("sts_clock")} WHERE t >= date_sub(current_date(), 7)")
    exists("sts_clock_recent") shouldBe true
  }

  it(
    "names an aggregate without an incremental plan and keeps a struct(*) after a unique key from changing a verdict"
  ) {
    sql("CREATE TABLE sts_pct_src (k INT, v BIGINT) USING DELTA")
    def explain(query: String): (Boolean, String) = {
      val row = sql(s"EXPLAIN CREATE MATERIALIZED VIEW sts_pct_mv REFRESH POLICY INCREMENTAL STRICT AS $query").head()
      (row.getString(0).contains("\"eligible\":true"), row.getAs[String]("plan"))
    }
    val grouped          = "SELECT k, PERCENTILE(v, 0.5) p50 FROM sts_pct_src GROUP BY k"
    val (eligible, plan) = explain(grouped)
    eligible shouldBe false
    plan should include("- OPERATOR_NOT_INCREMENTALIZABLE: percentile(...) in this query has no incremental plan")
    plan should not include "signed_delta_recompute_verified"
    val ranked = s"SELECT ROW_NUMBER() OVER (ORDER BY a.k) rn, a.* FROM ($grouped) a"
    explain(ranked)._1 shouldBe true
    explain(ranked.replace("ORDER BY a.k", "ORDER BY a.k, STRUCT(*)"))._1 shouldBe true
  }

  it("refuses a window over all rows that a STRICT refresh can't renumber, and maintains the ones it can") {
    sql("CREATE TABLE sts_nest_src (k INT, t TIMESTAMP, v STRING, n INT) USING DELTA")
    sql(
      "INSERT INTO sts_nest_src VALUES (1, TIMESTAMP'2026-12-20 00:00:00', 'a', 1), " +
        "(1, TIMESTAMP'2026-12-21 00:00:00', 'b', 2), (2, TIMESTAMP'2026-12-21 00:00:00', 'c', 3)"
    )
    val latest = "WITH f AS (SELECT k, v, t, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC, struct(*)) AS rn " +
      "FROM sts_nest_src), l AS (SELECT k, v FROM f WHERE rn = 1) "
    val keyed = latest + "SELECT CAST(ROW_NUMBER() OVER (ORDER BY l.k, struct(*)) AS INT) AS key, l.* FROM l"
    val total = "SELECT k, v, SUM(n) OVER () AS total, " +
      "ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC, struct(*)) AS rn FROM sts_nest_src"
    Seq(
      "sts_nest_struct" -> keyed -> "row_number() over all rows sits in a view with a partitioned window",
      "sts_nest_desc"  -> keyed.replace("l.k, struct(*)", "l.k DESC") -> "ordered ASC NULLS FIRST",
      "sts_nest_total" -> total                                       -> "Beside one ranking, it keeps only MIN or MAX"
    ).foreach { case ((view, query), reason) =>
      val error = intercept[AnalysisException](create(view, query))
      error.getMessage should include(s"`$view` cannot use INCREMENTAL STRICT: OPERATOR_NOT_INCREMENTALIZABLE")
      error.getMessage should include(reason)
      exists(view) shouldBe false
    }
    val plan = sql(s"EXPLAIN CREATE MATERIALIZED VIEW sts_nest_struct REFRESH POLICY INCREMENTAL STRICT AS $keyed")
      .head()
      .getAs[String]("plan")
    plan should include("- OPERATOR_NOT_INCREMENTALIZABLE: row_number() over all rows sits in a view")
    sql(s"CREATE MATERIALIZED VIEW sts_nest_auto REFRESH POLICY AUTO AS $keyed")
    intercept[AnalysisException](
      sql("ALTER MATERIALIZED VIEW sts_nest_auto SET REFRESH POLICY INCREMENTAL STRICT")
    ).getMessage should include("OPERATOR_NOT_INCREMENTALIZABLE: row_number() over all rows")
    val accepted = Seq(
      "sts_nest_key" -> keyed.replace("l.k, struct(*)", "l.k"),
      "sts_nest_extrema" -> ("SELECT k, t, v, mx FROM (SELECT *, MAX(t) OVER () AS mx, " +
        "ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC, struct(*)) AS rn FROM sts_nest_src) WHERE rn = 1"),
      "sts_nest_ranked" -> (latest + "SELECT k, v, ROW_NUMBER() OVER (PARTITION BY v ORDER BY k) AS r FROM l")
    )
    accepted.foreach { case (view, query) => create(view, query) }
    Seq(
      "INSERT INTO sts_nest_src VALUES (1, TIMESTAMP'2026-12-22 00:00:00', 'z', 9), " +
        "(4, TIMESTAMP'2026-12-22 00:00:00', 'q', 5)",
      "DELETE FROM sts_nest_src WHERE k = 2",
      "INSERT INTO sts_nest_src VALUES (0, TIMESTAMP'2026-12-23 00:00:00', 'y', 7)"
    ).foreach { change =>
      sql(change)
      accepted.foreach { case (view, query) =>
        withClue(s"$view after $change")(refresh(view).getAs[String]("outcome") shouldBe "incremental_executed")
        assertMvCorrect(view, query)
      }
    }
  }

  it("checks views whose definitions reuse CTEs over a chain of views within seconds") {
    sql("CREATE TABLE sts_deep_src (k INT, t INT, v STRING) USING DELTA")
    // Once its CTEs are inlined, each view reads the view below it four times.
    def reread(below: String, times: Int): String =
      s"WITH r0 AS (SELECT k, t, v FROM $below), " + (1 to times)
        .map { i =>
          s"r$i AS (SELECT * FROM r${i - 1} UNION ALL SELECT * FROM r${i - 1})"
        }
        .mkString(", ") + " "
    create("sts_deep_1", "SELECT k, MAX(t) AS t, MAX(v) AS v FROM sts_deep_src GROUP BY k")
    (2 to 4).foreach { i =>
      create(s"sts_deep_$i", reread(s"sts_deep_${i - 1}", 2) + "SELECT k, MAX(t) AS t, MAX(v) AS v FROM r2 GROUP BY k")
    }
    val query = reread("sts_deep_4", 4) +
      ", ahead AS (SELECT *, LEAD(t) OVER (PARTITION BY k ORDER BY t, struct(*)) AS next_t FROM r4) " +
      "SELECT k, t, v, next_t, MIN(t) OVER (PARTITION BY k) AS first_t, " +
      "ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC, struct(*)) AS rn FROM ahead"
    val analyzed = spark.sql(query).queryExecution.analyzed
    val started  = System.nanoTime()
    TieOrder.findings(spark, analyzed) shouldBe empty
    (System.nanoTime() - started) / 1e9 should be < 10.0
  }
}
