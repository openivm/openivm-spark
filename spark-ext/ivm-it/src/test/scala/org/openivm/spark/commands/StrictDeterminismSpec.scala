package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StrictDeterminismSpec extends IvmParitySpecBase("strict-determinism") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(
      FeatureGate.ProfileRefreshKey        -> "true",
      FeatureGate.StateSyncAsyncEnabledKey -> "false",
      FeatureGate.ExplainStandInsKey       -> "true"
    )

  private val json = new ObjectMapper()
  private val hash = "0123456789abcdef0123456789abcdef"
  private val log  = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"

  private def latest(input: String, tiebreak: String = ""): String =
    s"WITH ranked AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC$tiebreak) AS rn FROM $input) " +
      "SELECT k, t, v, w FROM ranked WHERE rn = 1"

  private def create(view: String, policy: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def meta(view: String) = MvCatalog.lookupReadOnly(spark, TableIdentifier(view))

  private def evidence(view: String, refreshId: String): JsonNode =
    json.readTree(RefreshEvidence.evidence(spark, view, refreshId))

  private def explain(view: String, policy: String, query: String): (JsonNode, String) = {
    val row = sql(s"EXPLAIN CREATE MATERIALIZED VIEW $view REFRESH POLICY $policy AS $query").head()
    json.readTree(row.getAs[String]("explain")) -> row.getAs[String]("plan")
  }

  private def table(name: String): Unit = sql(s"CREATE TABLE $name (k INT, t INT, v STRING, w DOUBLE) USING DELTA")

  it("completes only the row number in a window shared with rank and a RANGE aggregate") {
    table("sdt_peers")
    sql("INSERT INTO sdt_peers VALUES (1, 1, 'b', 2.0), (1, 1, 'a', 1.0)")
    val query = "SELECT v, row_number() OVER w AS n, rank() OVER w AS r, sum(t) OVER w AS s FROM sdt_peers " +
      "WINDOW w AS (PARTITION BY k ORDER BY t DESC)"
    val manual =
      query.replace("row_number() OVER w", "row_number() OVER (PARTITION BY k ORDER BY t DESC, STRUCT(k,t,v))")
    val completed = StrictWindowOrder.complete(spark, query, RefreshPolicy.IncrementalStrict)
    completed should not be query
    sql(completed).queryExecution.analyzed.sameResult(sql(manual).queryExecution.analyzed) shouldBe true
    sql(completed).select("v", "n", "r", "s").orderBy("v").collect().toSeq shouldBe Seq(
      Row("a", 1, 1, 2L),
      Row("b", 2, 1, 2L)
    )
    StrictWindowOrder.complete(spark, manual, RefreshPolicy.IncrementalStrict) shouldBe manual
    val range = "SELECT last_value(v) OVER (PARTITION BY k ORDER BY t) AS last FROM sdt_peers"
    StrictWindowOrder.complete(spark, range, RefreshPolicy.IncrementalStrict) shouldBe range
    val unordered = "SELECT k, collect_list(v) OVER (PARTITION BY k) AS vs FROM sdt_peers"
    val ordered   = StrictWindowOrder.complete(spark, unordered, RefreshPolicy.IncrementalStrict)
    ordered should not be unordered
    val whole = unordered.replace(
      "PARTITION BY k)",
      "PARTITION BY k ORDER BY struct(k,v) " +
        "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)"
    )
    sql(ordered).queryExecution.analyzed.sameResult(sql(whole).queryExecution.analyzed) shouldBe true

  }

  it("persists the completed latest-row order through tied inserts, deletes and updates") {
    table("sdt_ties")
    sql("INSERT INTO sdt_ties VALUES (1, 1, 'a', 1.0), (1, 1, 'b', 2.0), (2, 3, 'c', 3.0), (3, 5, 'q', 4.0)")
    val query = latest("sdt_ties", ", struct(*), openivm_raw_float_bits(w)")
    create("sdt_ties_mv", "INCREMENTAL STRICT", latest("sdt_ties"))
    val (report, plan) = explain("sdt_ties_report", "INCREMENTAL STRICT", latest("sdt_ties"))
    val added          = "STRUCT(`k`, `t`, `v`, `w`), openivm_raw_float_bits(`w`)"
    report.get("completed_window_orders").get(0).asText() shouldBe added
    plan should include("Completed window ORDER BY with: " + added)
    val stored = meta("sdt_ties_mv").get.querySql
    StrictWindowOrder
      .normalized(sql(stored).queryExecution.analyzed)
      .sameResult(StrictWindowOrder.normalized(sql(query).queryExecution.analyzed)) shouldBe true
    meta("sdt_ties_mv").get.refreshTypeName shouldBe "WINDOW_PARTITION"
    assertMvCorrect("sdt_ties_mv", query)
    Seq(
      "INSERT INTO sdt_ties VALUES (1, 1, 'A', 0.5), (2, 3, 'a', 1.0), (4, 1, 'x', 1.0), (4, 1, 'x', 1.0)",
      "DELETE FROM sdt_ties WHERE v = 'A' OR (k = 2 AND v = 'a')",
      "UPDATE sdt_ties SET t = 9 WHERE k = 3"
    ).foreach { change =>
      sql(change)
      val row = refresh("sdt_ties_mv")
      withClue(change) {
        row.getAs[String]("outcome") shouldBe "incremental_executed"
        evidence("sdt_ties_mv", row.getAs[String]("refresh_id")).get("tie_dependent").asBoolean() shouldBe false
        assertMvCorrect("sdt_ties_mv", query)
      }
    }
  }

  it("maintains struct(*) latest-row views over a log-mode Delta input and over an upstream view") {
    table("sdt_raw")
    sql("INSERT INTO sdt_raw VALUES (1, 1, 'a', 1.0), (1, 1, 'b', 2.0), (2, 3, 'c', 3.0)")
    create("sdt_proj", "INCREMENTAL STRICT", s"SELECT k, t, v, w FROM sdt_raw $log")
    create("sdt_over_view", "INCREMENTAL STRICT", latest("sdt_proj", ", struct(*)"))
    create("sdt_over_log", "INCREMENTAL STRICT", latest(s"sdt_raw $log", ", struct(*)"))
    val expected = latest("sdt_raw", ", struct(*)")
    Seq(
      "INSERT INTO sdt_raw VALUES (1, 1, '0', 9.0), (2, 3, 'a', 0.0), (5, 7, 'n', 1.0), (5, 7, 'm', 1.0)",
      "INSERT INTO sdt_raw VALUES (3, 9, 'z', 1.0), (1, 2, 'w', 1.0)"
    ).foreach { change =>
      sql(change)
      Seq("sdt_proj", "sdt_over_view", "sdt_over_log").foreach { view =>
        withClue(s"$view after $change")(refresh(view).getAs[String]("outcome") shouldBe "incremental_executed")
      }
      assertMvCorrect("sdt_over_view", expected)
      assertMvCorrect("sdt_over_log", expected)
    }
  }

  it("records tie_dependent for a tie-dependent AUTO view and still replays it") {
    table("sdt_auto")
    sql("INSERT INTO sdt_auto VALUES (1, 1, 'a', 1.0), (1, 1, 'b', 2.0)")
    create("sdt_auto_mv", "AUTO", latest("sdt_auto"))
    val id  = RefreshEvidence.createRefreshId(spark, "sdt_auto_mv")
    val row = evidence("sdt_auto_mv", id)
    row.get("tie_dependent").asBoolean() shouldBe true
    row.get("nondeterministic").asBoolean() shouldBe false
    val expected = RefreshEvidence.expected(spark, "sdt_auto_mv", id).select("k", "t")
    val actual   = RefreshEvidence.actual(spark, "sdt_auto_mv", id).select("k", "t")
    expected.exceptAll(actual).count() shouldBe 0L
    actual.exceptAll(expected).count() shouldBe 0L
  }

  it("refuses ALTER to STRICT for a tie-dependent view and accepts it once the order is total") {
    table("sdt_alter")
    sql("INSERT INTO sdt_alter VALUES (1, 1, 'a', 1.0)")
    create("sdt_alter_tied", "AUTO", latest("sdt_alter"))
    create("sdt_alter_total", "AUTO", latest("sdt_alter", ", struct(*)"))
    val error = intercept[AnalysisException](
      sql("ALTER MATERIALIZED VIEW sdt_alter_tied SET REFRESH POLICY INCREMENTAL STRICT")
    )
    error.getMessage should include(
      "Cannot set REFRESH POLICY INCREMENTAL STRICT on `sdt_alter_tied`: NONDETERMINISTIC_WINDOW_ORDER\n" +
        "- NONDETERMINISTIC_WINDOW_ORDER: "
    )
    meta("sdt_alter_tied").get.refreshPolicy shouldBe RefreshPolicy.Auto
    sql("ALTER MATERIALIZED VIEW sdt_alter_total SET REFRESH POLICY INCREMENTAL STRICT")
    meta("sdt_alter_total").get.refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
  }

  it("orders sortable MAP entries losslessly and still refuses a non-Delta input") {
    sql("CREATE TABLE sdt_maps (k INT, t INT, m MAP<STRING, INT>) USING DELTA")
    val query =
      "WITH ranked AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC) AS rn FROM sdt_maps) " +
        "SELECT k, t, m FROM ranked WHERE rn = 1"
    sql("INSERT INTO sdt_maps VALUES (1, 1, map('b', 2, 'a', 1)), (1, 1, map('a', 1, 'b', 2))")
    create("sdt_maps_mv", "INCREMENTAL STRICT", query)
    val expected = query.replace("t DESC)", "t DESC, k, t, sort_array(map_entries(m)), map_entries(m))")
    def maps(): Unit = {
      val actual = sql("SELECT k, t, map_entries(m) AS entries FROM sdt_maps_mv")
      val oracle = sql(s"SELECT k, t, map_entries(m) AS entries FROM ($expected)")
      actual.exceptAll(oracle).count() shouldBe 0L
      oracle.exceptAll(actual).count() shouldBe 0L
    }
    maps()
    sql("ALTER MATERIALIZED VIEW sdt_maps_mv SET REFRESH POLICY FULL")
    sql("ALTER MATERIALIZED VIEW sdt_maps_mv SET REFRESH POLICY INCREMENTAL STRICT")
    maps()
    sql("INSERT INTO sdt_maps VALUES (1, 1, NULL), (2, 1, map())")
    refresh("sdt_maps_mv").getAs[String]("outcome") shouldBe "incremental_executed"
    maps()

    val manual = query.replace("t DESC)", "t DESC, k, t, sort_array(map_entries(m)), map_entries(m))")
    explain("sdt_maps_auto", "AUTO", manual)._1.get("tie_dependent").asBoolean() shouldBe true
    val computed =
      query.replace("FROM sdt_maps)", "FROM (SELECT k, t, map_from_entries(map_entries(m)) AS m FROM sdt_maps))")
    StrictWindowOrder.complete(spark, computed, RefreshPolicy.IncrementalStrict) shouldBe computed

    spark.sql("CREATE TABLE sdt_parquet (k INT, v STRING) USING parquet")
    val input = intercept[AnalysisException](
      create("sdt_parquet_mv", "INCREMENTAL STRICT", "SELECT k, v FROM sdt_parquet")
    )
    input.getMessage should include("cannot use INCREMENTAL STRICT: INPUT_NOT_IN_DELTA\n- INPUT_NOT_IN_DELTA: Tables ")
    input.getMessage should include("Create them as Delta tables")
    meta("sdt_parquet_mv") shouldBe None
  }

  it("refuses random expressions under STRICT even where AUTO accepts them") {
    sql("CREATE TABLE sdt_rand (k INT, v DOUBLE) USING DELTA")
    sql("INSERT INTO sdt_rand VALUES (1, 1.0)")
    val query = "SELECT k, v * rand() AS r FROM sdt_rand"
    spark.conf.set(FeatureGate.AllowNonDeterministicKey, "true")
    try {
      val error = intercept[AnalysisException](create("sdt_rand_strict", "INCREMENTAL STRICT", query))
      error.getMessage should include("- NONDETERMINISTIC_EXPRESSION: rand")
      meta("sdt_rand_strict") shouldBe None
      create("sdt_rand_auto", "AUTO", query)
      meta("sdt_rand_auto") should not be None
    } finally spark.conf.unset(FeatureGate.AllowNonDeterministicKey)
  }

  it("explains STRICT blockers and AUTO warnings in Databricks' format without creating the view") {
    table("sdt_explain")
    val (strict, strictPlan) = explain("sdt_explain_mv", "INCREMENTAL STRICT", latest("sdt_explain"))
    strict.get("policy").asText() shouldBe "INCREMENTAL STRICT"
    strict.get("eligible").asBoolean() shouldBe true
    strict.get("tie_dependent").asBoolean() shouldBe false
    strict.get("blockers").size() shouldBe 0
    strictPlan should include("The Materialized View can be incrementally refreshed.")
    val (auto, autoPlan) = explain("sdt_explain_mv", "AUTO", latest("sdt_explain"))
    auto.get("eligible").asBoolean() shouldBe true
    auto.get("blockers").size() shouldBe 0
    auto.get("warnings").get(0).get("code").asText() shouldBe TieOrder.WindowCode
    autoPlan should include("The Materialized View can be incrementally refreshed.")
    autoPlan should include("INCREMENTAL STRICT refuses this definition.")
    meta("sdt_explain_mv") shouldBe None
  }

  it("accepts a window ordered by an upstream view's key in a created and in an explained DAG") {
    table("sdt_chain")
    sql("INSERT INTO sdt_chain VALUES (1, 1, 'a', 1.0), (2, 1, 'a', 2.0)")
    def downstream(upstream: String): String =
      "WITH byv AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY v ORDER BY t DESC, k) AS rn " +
        s"FROM $upstream) SELECT k, t, v, w FROM byv WHERE rn = 1"
    create("sdt_chain_up", "INCREMENTAL STRICT", latest("sdt_chain", ", struct(*)"))
    create("sdt_chain_down", "INCREMENTAL STRICT", downstream("sdt_chain_up"))
    sql("INSERT INTO sdt_chain VALUES (3, 2, 'a', 3.0)")
    refresh("sdt_chain_up")
    refresh("sdt_chain_down").getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect("sdt_chain_down", downstream("sdt_chain_up"))

    explain("sdt_cold_up", "INCREMENTAL STRICT", latest("sdt_chain", ", struct(*)"))
    val (cold, _) = explain("sdt_cold_down", "INCREMENTAL STRICT", downstream("sdt_cold_up"))
    cold.get("tie_dependent").asBoolean() shouldBe false
  }

  it("keeps accepting STRICT views whose clock the engine binds") {
    sql("CREATE TABLE sdt_clock (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO sdt_clock VALUES (1, 10), (2, 20)")
    create(
      "sdt_clock_mv",
      "INCREMENTAL STRICT",
      "WITH ranked AS (SELECT k, v, row_number() OVER (PARTITION BY k ORDER BY v DESC) AS r FROM sdt_clock) " +
        "SELECT k, v, current_timestamp() AS checked FROM ranked WHERE r = 1"
    )
    sql("INSERT INTO sdt_clock VALUES (1, 30)")
    refresh("sdt_clock_mv").getAs[String]("outcome") shouldBe "incremental_executed"
  }
}
