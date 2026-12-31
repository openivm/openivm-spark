package org.openivm.spark.commands

import org.apache.spark.sql.Row
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A CREATE MATERIALIZED VIEW IF NOT EXISTS that restates a view exactly as it is registered, as each dbt run does
  * before its REFRESH, returns once its reconciliation leaves the view as it is: without the discovery, locks,
  * dry compile of a CREATE that writes (#545). One that states another definition, query hash, policy or
  * unique key, or whose reconciliation rebuilds the view, takes that path as before.
  */
class RestatementFastPathCdfSpec extends IvmParitySpecBase("restatement-fast-path") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey        -> "true"
  ) ++ DeltaLogListings.SparkConf

  private val hash      = "0123456789abcdef0123456789abcdef"
  private val keyed     = """["k"]"""
  private val fast      = "create_guard_restated"
  private val discovery = "create_guard_discovery"
  private val locks     = "acquire_locks"

  private def summed(source: String) = s"SELECT k, SUM(v) AS s, COUNT(*) AS n FROM $source GROUP BY k"

  private def restate(
      view: String,
      query: String,
      digest: String = hash,
      unique: String = keyed,
      policy: String = "INCREMENTAL STRICT"
  ): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = " +
        s"'$digest', '${MvColumnContract.UniqueKeyProperty}' = '$unique') REFRESH POLICY $policy AS $query"
    ).collect()

  private def registered(view: String) =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  /** The profile rows that `view`'s statements in `body` recorded. */
  private def profiled(view: String)(body: => Unit): Seq[Row] = {
    RefreshProfileCatalog.removeAll(spark)
    body
    sql("SHOW OPENIVM REFRESH PROFILE").collect().toSeq.filter(_.getAs[String]("view_name").endsWith(view))
  }

  /** The steps and the outcome of the one CREATE in `rows`. */
  private def created(rows: Seq[Row]): (Set[String], String) = {
    val statement = rows.filter(_.getAs[String]("refresh_id").contains("_create_mv_"))
    statement.map(_.getAs[String]("refresh_id")).distinct should have size 1
    val outcome = statement
      .filter(_.getAs[String]("step_name") == "query_span")
      .flatMap(_.getAs[String]("detail").split(';').find(_.startsWith("outcome=")))
      .map(_.stripPrefix("outcome="))
    (statement.map(_.getAs[String]("step_name")).toSet, outcome.headOption.getOrElse(""))
  }

  it("admits an exact CDF cut only while the public query hash matches") {
    sql("CREATE TABLE rfp_hash_src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO rfp_hash_src VALUES (1, 4)")
    val query = summed("rfp_hash_src")
    val view  = "rfp_hash"
    restate(view, query)
    val (matched, _) = created(profiled(view)(restate(view, query)))
    matched should contain("create_guard_eligible_cut")
    sql(s"ALTER VIEW $view SET TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='other')")
    val (mismatch, _) = created(profiled(view)(restate(view, query)))
    mismatch should contain(discovery)
    mismatch should not contain "create_guard_eligible_cut"
    assertMvCorrect(view, query)
  }

  it("takes the full restatement path after a session time zone change") {
    val key   = "spark.sql.session.timeZone"
    val saved = spark.conf.get(key)
    try {
      spark.conf.set(key, "UTC")
      sql("CREATE TABLE rfp_zone_src (k STRING, ts TIMESTAMP) USING DELTA")
      sql("INSERT INTO rfp_zone_src VALUES ('a', TIMESTAMP '2020-01-01 12:00:00')")
      val query = "SELECT k, SUM(hour(ts)) AS s, COUNT(*) AS n FROM rfp_zone_src GROUP BY k"
      restate("rfp_zone", query)
      spark.conf.set(key, "America/Los_Angeles")
      val (steps, _) = created(profiled("rfp_zone")(restate("rfp_zone", query)))
      steps should contain(discovery)
      steps should not contain fast
    } finally spark.conf.set(key, saved)
  }

  it("rechecks the live registration when an observed definition no longer resolves") {
    sql("CREATE TABLE rfp_observed_src (k STRING, v INT) USING DELTA")
    sql("INSERT INTO rfp_observed_src VALUES ('a', 1), ('a', 2), ('b', 3)")
    val query = summed("rfp_observed_src")
    val view  = "rfp_observed"
    restate(view, query)
    val live = registered(view)
    val cmd = CreateMaterializedViewCommand(
      name = live.name,
      query = spark.sessionState.sqlParser.parsePlan(query),
      properties = Map(MaterializedViewLifecycle.QueryHashKey -> hash, MvColumnContract.UniqueKeyProperty -> keyed),
      ifNotExists = true,
      provider = None,
      originalQueryText = query,
      refreshPolicy = live.refreshPolicy
    )
    val stale = live.copy(querySql = summed("rfp_observed_removed_src"))
    MaterializedViewReplacement
      .declare(spark, cmd, None, Some(stale), () => fail("read-only restatement attempted a key write"))
      .map(_.meta) shouldBe Some(live)
    registered(view) shouldBe live
    assertMvCorrect(view, query)
    sql("INSERT INTO rfp_observed_src VALUES ('b', 4)")
    refreshMv(view)
    assertMvCorrect(view, query)
  }

  it("takes the full restatement path after a read column changes type") {
    sql("CREATE TABLE rfp_type_src (k STRING, v INT) USING DELTA")
    sql("INSERT INTO rfp_type_src VALUES ('a', 1)")
    val query = summed("rfp_type_src")
    restate("rfp_type", query)
    sql("CREATE OR REPLACE TABLE rfp_type_src USING DELTA AS SELECT 'a' AS k, CAST(1 AS DOUBLE) AS v")
    val (steps, _) = created(profiled("rfp_type")(restate("rfp_type", query)))
    steps should contain(discovery)
    steps should not contain fast
  }

  it("bounds target log listings when a client restates and refreshes an unchanged STRICT projection") {
    sql("CREATE TABLE rfp_quiet_src (k INT) USING DELTA")
    sql("INSERT INTO rfp_quiet_src VALUES (1)")
    val query = "SELECT k FROM rfp_quiet_src"
    def declare(): Unit = sql(
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS rfp_quiet TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = " +
        s"'$hash') REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()
    declare()
    refreshMv("rfp_quiet")
    val (_, createdLogs)   = DeltaLogListings.counted(declare())
    val (_, refreshedLogs) = DeltaLogListings.counted(refreshMv("rfp_quiet"))
    createdLogs("rfp_quiet") should be <= 4
    refreshedLogs("rfp_quiet") should be <= 11
    sql("INSERT INTO rfp_quiet_src VALUES (2)")
    refreshMv("rfp_quiet")
    assertMvCorrect("rfp_quiet", query)
  }

  it("returns an unchanged restatement without discovery or locks, and the view keeps refreshing exactly") {
    sql("CREATE TABLE rfp_v_src (k STRING, v INT) USING DELTA")
    sql("INSERT INTO rfp_v_src VALUES ('a', 1), ('a', 2), ('b', 3)")
    val query = summed("rfp_v_src")
    restate("rfp_v", query)
    refreshMv("rfp_v")
    sql("INSERT INTO rfp_v_src VALUES ('b', 4), ('c', 5)")
    val (steps, outcome) = created(profiled("rfp_v")(restate("rfp_v", query)))
    outcome shouldBe "create_already_exists"
    steps should contain(fast)
    steps should contain noneOf (discovery, locks)
    refreshMv("rfp_v")
    assertMvCorrect("rfp_v", query)
  }

  it("takes the full path for a restatement whose query hash, policy or definition differs, and keeps the view") {
    sql("CREATE TABLE rfp_d_src (k STRING, v INT) USING DELTA")
    sql("INSERT INTO rfp_d_src VALUES ('a', 1), ('b', 2)")
    val query = summed("rfp_d_src")
    restate("rfp_d", query)
    val before = registered("rfp_d")
    Seq[(String, () => Unit)](
      "query hash" -> (() => restate("rfp_d", query, digest = "fedcba9876543210fedcba9876543210")),
      "policy"     -> (() => restate("rfp_d", query, policy = "INCREMENTAL")),
      "definition" -> (() => restate("rfp_d", s"$query HAVING COUNT(*) > 0"))
    ).foreach { case (difference, statement) =>
      withClue(s"$difference: ") {
        val (steps, outcome) = created(profiled("rfp_d")(statement()))
        outcome shouldBe "create_already_exists"
        steps should contain allOf (discovery, locks)
        steps should not contain fast
      }
    }
    registered("rfp_d") shouldBe before
  }

  it("declares a restated unique key on the full path, and returns the next restatement of that key fast") {
    sql("CREATE TABLE rfp_k_src (k STRING, v INT) USING DELTA")
    sql("INSERT INTO rfp_k_src VALUES ('a', 1), ('b', 2)")
    val query = summed("rfp_k_src")
    restate("rfp_k", query)
    val wider            = """["k", "s"]"""
    val (declaring, was) = created(profiled("rfp_k")(restate("rfp_k", query, unique = wider)))
    was shouldBe "create_already_exists"
    declaring should contain allOf (discovery, locks)
    registered("rfp_k").properties.get(MvColumnContract.UniqueKeyProperty) shouldBe Some(wider)
    val (steps, outcome) = created(profiled("rfp_k")(restate("rfp_k", query, unique = wider)))
    outcome shouldBe "create_already_exists"
    steps should contain(fast)
  }

  it("returns fast a restatement whose text differs only in whitespace and comments, as dbt's query comment") {
    sql("CREATE TABLE rfp_c_src (k STRING, v INT) USING DELTA")
    sql("INSERT INTO rfp_c_src VALUES ('a', 1), ('b', 2)")
    val query = summed("rfp_c_src")
    restate("rfp_c", query)
    val commented = query.replace(" FROM ", "\n  FROM ") + "\n/* {\"app\": \"dbt\", \"node_id\": \"model.p.rfp_c\"} */"
    val (steps, outcome) = created(profiled("rfp_c")(restate("rfp_c", commented)))
    outcome shouldBe "create_already_exists"
    steps should contain(fast)
    steps should not contain discovery
  }
}
