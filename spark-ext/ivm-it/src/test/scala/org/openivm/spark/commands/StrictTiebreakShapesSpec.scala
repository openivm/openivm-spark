package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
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

  it("gives actionable guidance for a global change-feed window with any query-hash form") {
    sql("CREATE TABLE sts_global_src (k INT, t TIMESTAMP, v STRING, n INT) USING DELTA")
    val query =
      s"SELECT ROW_NUMBER() OVER (ORDER BY k, struct(*)) AS key, k, v FROM ${raw("sts_global")}"
    val variants: Seq[(String, Option[String])] = Seq(
      ("sts_global_keys_no_hash", None),
      ("sts_global_keys_placeholder_hash", Some(hash)),
      ("sts_global_keys_query_hash", Some("3888c3786fd5f10571b06410e159ef2e2dbbdc7a003c3bd3dd5502601bf9eb2e"))
    )
    variants.foreach { case (view, queryHash) =>
      val properties = queryHash.fold("") { value =>
        s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$value') "
      }
      val error = intercept[AnalysisException](
        sql(
          s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view $properties" +
            s"REFRESH POLICY INCREMENTAL STRICT AS $query"
        )
      )
      error.getMessage should include(s"`$view` cannot use INCREMENTAL STRICT: OPERATOR_NOT_INCREMENTALIZABLE")
      error.getMessage should include(
        "such as this query's window over all rows, are not supported. Create a materialized view over the read first"
      )
      exists(view) shouldBe false
    }
  }

  it("names a clock in the SELECT list and keeps accepting a clock in WHERE") {
    source("sts_clock")
    val query = "SELECT k, unix_timestamp(current_timestamp()) - unix_timestamp(t) AS age FROM sts_clock_latest"
    // Clock windows maintain this view; with them off, STRICT names the clock it cannot bind.
    spark.conf.set(FeatureGate.ClockWindowEnabledKey, "false")
    val error =
      try intercept[AnalysisException](create("sts_clock_age", query))
      finally spark.conf.unset(FeatureGate.ClockWindowEnabledKey)
    error.getMessage should include(
      "- NONDETERMINISTIC_EXPRESSION: current_timestamp() in the SELECT list changes the view's rows as time passes"
    )
    error.getMessage should include("A clock in WHERE, such as a lookback")
    error.getMessage should not include "signed_delta_recompute_verified"
    exists("sts_clock_age") shouldBe false
    create("sts_clock_age", query)
    MvCatalog.lookup(spark, TableIdentifier("sts_clock_age")).get.refreshTypeName shouldBe
      RefreshTypeCode.ClockWindowRecomputeName
    create("sts_clock_recent", s"SELECT k, t, v FROM ${raw("sts_clock")} WHERE t >= date_sub(current_date(), 7)")
    exists("sts_clock_recent") shouldBe true
  }

  it(
    "repairs exact percentile and median groups, but refuses order-dependent approximate percentiles"
  ) {
    sql("CREATE TABLE sts_pct_src (k INT, v BIGINT) USING DELTA")
    def explain(query: String): (Boolean, String) = {
      val row = sql(s"EXPLAIN CREATE MATERIALIZED VIEW sts_pct_mv REFRESH POLICY INCREMENTAL STRICT AS $query").head()
      (row.getString(0).contains("\"eligible\":true"), row.getAs[String]("plan"))
    }
    val grouped = "SELECT k, PERCENTILE(v, 0.5) p50 FROM sts_pct_src GROUP BY k"
    explain(grouped)._1 shouldBe true
    explain(grouped.replace("PERCENTILE(", "PERCENTILE_APPROX("))._1 shouldBe false
    val exact = grouped.replace(" p50", " p50, MEDIAN(v) med")
    sql("INSERT INTO sts_pct_src VALUES (NULL, 2), (NULL, 2), (NULL, 8), (NULL, 10), (1, NULL), (2, 42), (3, 7)")
    create("sts_pct_base", "SELECT k, v FROM sts_pct_src")
    create("sts_pct_mv", exact.replace("sts_pct_src", "sts_pct_base"))
    val initial = mvDataVersion("sts_pct_mv")
    MvCatalog.lookup(spark, TableIdentifier("sts_pct_mv")).get.refreshType shouldBe RefreshTypeCode.GroupRecompute
    Seq("UPDATE sts_pct_src SET k = 1 WHERE v = 8", "DELETE FROM sts_pct_src WHERE k = 2").foreach { mutation =>
      sql(mutation)
      refresh("sts_pct_base")
      refresh("sts_pct_mv").getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect("sts_pct_mv", exact)
    }
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", initial + 1)
      .load(mvDataLocation("sts_pct_mv"))
      .where("k = 3")
      .count() shouldBe 0L
    val ranked = s"SELECT ROW_NUMBER() OVER (ORDER BY a.k) rn, a.* FROM ($grouped) a"
    explain(ranked)._1 shouldBe true
    explain(ranked.replace("ORDER BY a.k", "ORDER BY a.k, STRUCT(*)"))._1 shouldBe true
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

  it("refuses showing which of two zeros MAX or a rank-one window kept, at CREATE, EXPLAIN and ALTER (#570)") {
    sql("CREATE TABLE sts_zero_src (k INT, t INT, w DOUBLE) USING DELTA")
    sql("INSERT INTO sts_zero_src VALUES (1, 1, CAST('-0.0' AS DOUBLE)), (1, 1, CAST('0.0' AS DOUBLE)), (2, 1, 1.5)")
    // Read in either order, MAX keeps the zero it reads first, which only its text shows. Adding 0.0, or a GROUP BY of
    // the value that aggregates, puts out one zero.
    val zeros = Seq("(1, 1, CAST('-0.0' AS DOUBLE))", "(1, 1, CAST('0.0' AS DOUBLE))")
    def texts(select: String): Set[String] =
      Seq(zeros, zeros.reverse).map { rows =>
        spark.sql(select.replace("sts_zero_src", s"VALUES ${rows.mkString(", ")} AS v(k, t, w)")).head().getString(0)
      }.toSet
    texts("SELECT CAST(MAX(w) AS STRING) FROM sts_zero_src") shouldBe Set("-0.0", "0.0")
    texts("SELECT CAST(MAX(w) + 0.0 AS STRING) FROM sts_zero_src") shouldBe Set("0.0")
    texts("SELECT CAST(m AS STRING), COUNT(*) FROM (SELECT MAX(w) AS m FROM sts_zero_src) GROUP BY m") shouldBe
      Set("0.0")
    val maxed = "SELECT k, CAST(MAX(w) AS STRING) AS s FROM sts_zero_src GROUP BY k"
    val latest = "SELECT k, CAST(w AS STRING) AS s FROM (SELECT k, t, w, " +
      "ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC, struct(*)) AS rn FROM sts_zero_src) WHERE rn = 1"
    Seq(
      ("sts_zero_max", maxed, "NONDETERMINISTIC_AGGREGATE_ORDER"),
      ("sts_zero_latest", latest, "NONDETERMINISTIC_WINDOW_ORDER")
    ).foreach { case (view, query, code) =>
      val created = intercept[AnalysisException](create(view, query)).getMessage
      created should include(s"`$view` cannot use INCREMENTAL STRICT: $code")
      created should include("Add 0.0 to the value first, which turns -0.0 into 0.0")
      exists(view) shouldBe false
      val explained = sql(s"EXPLAIN CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").head()
      explained.getString(0) should include("\"eligible\":false")
      explained.getAs[String]("plan") should include(s"- $code: ")
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY FULL AS $query")
      intercept[AnalysisException](
        sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT")
      ).getMessage should include(s"Cannot set REFRESH POLICY INCREMENTAL STRICT on `$view`: $code")
    }
    // The fixes the findings name are accepted, and stay incremental and exact as either zero comes and goes.
    val fixed = Seq(
      "sts_zero_max_sum"      -> maxed.replace("MAX(w)", "MAX(w) + 0.0"),
      "sts_zero_latest_sum"   -> latest.replace("CAST(w AS STRING)", "CAST(w + 0.0 AS STRING)"),
      "sts_zero_latest_order" -> latest.replace("struct(*))", "struct(*), CAST(w AS STRING))")
    )
    fixed.foreach { case (view, query) => create(view, query) }
    Seq(
      "INSERT INTO sts_zero_src VALUES (2, 2, CAST('0.0' AS DOUBLE)), (2, 2, CAST('-0.0' AS DOUBLE)), " +
        "(3, 1, CAST('-0.0' AS DOUBLE))",
      "UPDATE sts_zero_src SET w = CAST('0.0' AS DOUBLE) WHERE k = 3",
      "DELETE FROM sts_zero_src WHERE k = 2 AND t = 2 AND CAST(w AS STRING) = '0.0'"
    ).foreach { change =>
      sql(change)
      fixed.foreach { case (view, query) =>
        withClue(s"$view after $change")(refresh(view).getAs[String]("outcome") shouldBe "incremental_executed")
        assertMvCorrect(view, query)
      }
    }
  }
}
