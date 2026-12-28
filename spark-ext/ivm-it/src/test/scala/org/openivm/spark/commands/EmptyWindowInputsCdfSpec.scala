package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeWatermark,
  DeltaCommitClassifier,
  FeatureGate,
  MvCatalog,
  RefreshProfileCatalog
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class EmptyWindowInputsCdfSpec extends IvmParitySpecBase("empty-window-inputs") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey               -> "true",
    FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true"
  )

  Seq("rocksdb", "delta").foreach { backend =>
    it(s"rejects a leading $backend cursor before quiet or changing cuts and recovers a lagging one") {
      val previous = spark.conf.getOption(FeatureGate.CatalogBackendKey)
      spark.conf.set(FeatureGate.CatalogBackendKey, backend)
      try {
        val source = s"cut_events_$backend"
        val view   = s"cut_latest_$backend"
        sql(s"CREATE TABLE $source(k STRING, v INT) USING DELTA")
        sql(s"INSERT INTO $source VALUES ('a',1),('b',1)")
        val query = s"""WITH ranked AS (
          | SELECT *,ROW_NUMBER() OVER(PARTITION BY LOWER(TRIM(k)) ORDER BY v DESC,k) rn FROM $source
          |) SELECT LOWER(TRIM(k)) AS owner,v FROM ranked WHERE rn=1""".stripMargin
        sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
        def metadata = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
        val input    = metadata.sourceTables.head
        def ledger   = CdfWatermarkCatalog.get(spark, view, input)
        def head     = DeltaCommitClassifier.latestVersion(spark, source)
        def aligned(): Unit = {
          ledger shouldBe Some(head)
          metadata.changeWatermarks(input) shouldBe ChangeWatermark.DeltaVersion(head)
          assertMvCorrect(view, query)
        }
        def reject(): Unit = {
          val before = (metadata, ledger, mvDataVersion(view))
          intercept[IllegalStateException](refreshMv(view)).getMessage should include("watermark")
          (metadata, ledger, mvDataVersion(view)) shouldBe before
        }
        val seed = head
        sql(s"INSERT INTO $source VALUES ('a',2)")
        CdfWatermarkCatalog.put(spark, view, input, head)
        reject()
        sql(s"INSERT INTO $source VALUES ('b',3)")
        reject()
        CdfWatermarkCatalog.removeForView(spark, view)
        refreshMv(view)
        aligned()

        val version = mvDataVersion(view)
        CdfWatermarkCatalog.removeForView(spark, view)
        CdfWatermarkCatalog.put(spark, view, input, seed)
        refreshMv(view)
        aligned()
        sql(s"INSERT INTO $source VALUES ('c',4)")
        sql(s"DELETE FROM $source WHERE k='c'")
        refreshMv(view)
        aligned()
        refreshMv(view)
        mvDataVersion(view) shouldBe version
        sql(s"INSERT INTO $source VALUES ('a',5)")
        CdfWatermarkCatalog.put(spark, view, input, head)
        sql(s"INSERT INTO $source VALUES ('b',6)")
        reject()
        CdfWatermarkCatalog.removeForView(spark, view)
        CdfWatermarkCatalog.put(spark, view, input, seed)
        refreshMv(view)
        aligned()
      } finally
        previous.fold(spark.conf.unset(FeatureGate.CatalogBackendKey))(spark.conf.set(FeatureGate.CatalogBackendKey, _))
    }
  }

  it("checks a shared singleton and its generated days even when the lookup feed is quiet") {
    sql("CREATE TABLE param_events(owner STRING, d DATE) USING DELTA")
    sql("INSERT INTO param_events VALUES ('east',DATE'2026-01-02')")
    sql("CREATE TABLE param_dates(ref INT, d DATE) USING DELTA")
    sql("INSERT INTO param_dates VALUES (1,DATE'2026-01-01'),(1,DATE'2026-01-02')")
    def query(pick: String, join: String, order: String = "d") = s"""WITH ranked AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY LOWER(owner) ORDER BY $order) rn FROM param_events
      |), picked AS (SELECT ref,$pick(d) v FROM param_dates GROUP BY ref),
      |bounds AS (SELECT MAX(v) hi FROM picked)
      |SELECT LOWER(r.owner) owner,p.hi FROM ranked r $join WHERE r.rn=1""".stripMargin
    val cross  = "CROSS JOIN bounds p"
    val days   = "LEFT JOIN (SELECT EXPLODE(ARRAY(hi)) AS hi FROM bounds) p ON r.d=p.hi"
    val safe   = query("MAX", cross, "d,owner")
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    Incrementalization.asOlderEngine {
      sql(s"CREATE MATERIALIZED VIEW param_cross $policy AS ${query("FIRST", cross)}")
      sql(s"CREATE MATERIALIZED VIEW param_days $policy AS ${query("FIRST", days)}")
    }
    sql(s"CREATE MATERIALIZED VIEW param_stable $policy AS $safe")

    def reject(view: String): Unit = {
      def meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
      def state =
        (meta.changeWatermarks, mvDataVersion(view), CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables))
      val before = state
      intercept[AnalysisException](refreshMv(view)).getMessage should
        (include("MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE") and include("FIRST"))
      state shouldBe before
    }
    sql("INSERT INTO param_events VALUES ('west',DATE'2026-01-02')")
    reject("param_cross")
    reject("param_days")
    refreshMv("param_stable")
    assertMvCorrect("param_stable", safe)
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(r => r.viewName.endsWith("param_stable") && r.stepName == "window_execution_scope")
      .map(_.detail) shouldBe Seq("scope=affected_partitions;changed_keys=1;selected_rows=1")
    sql("DELETE FROM param_dates WHERE d=DATE'2026-01-01'")
    reject("param_cross")
    reject("param_days")
  }

  it("keeps projected CDF verdicts separate for sibling rankings and observes filters") {
    sql("CREATE TABLE offers(id INT, offer STRING, workload STRING, active BOOLEAN) USING DELTA")
    sql("INSERT INTO offers VALUES (1,'a','dev',true),(2,'b',NULL,true),(3,'a','ops',false)")
    def ranked(column: String): String =
      s"""SELECT v, ROW_NUMBER() OVER (ORDER BY v) AS rn
         |FROM (SELECT DISTINCT $column AS v FROM offers WHERE active) t""".stripMargin
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE MATERIALIZED VIEW offer_rank $policy AS ${ranked("offer")}")
    sql(s"CREATE MATERIALIZED VIEW workload_rank $policy AS ${ranked("workload")}")

    val initialVersion = mvDataVersion("offer_rank")
    sql("UPDATE offers SET workload='prod' WHERE id=1")
    refreshMv("offer_rank")
    mvDataVersion("offer_rank") shouldBe initialVersion
    RefreshProfileCatalog
      .scanAll(spark)
      .exists(r =>
        r.viewName.endsWith("offer_rank") &&
          r.stepName == "total_refresh" && r.detail.contains("outcome=cdf_net_zero_skip")
      ) shouldBe true
    refreshMv("workload_rank")
    assertMvCorrect("offer_rank", ranked("offer"))
    assertMvCorrect("workload_rank", ranked("workload"))

    sql("UPDATE offers SET active=false WHERE id=2")
    refreshMv("offer_rank")
    refreshMv("workload_rank")
    assertMvCorrect("offer_rank", ranked("offer"))
    assertMvCorrect("workload_rank", ranked("workload"))
  }

  it("proves emptiness across a filtered union and left join until the first late fact") {
    sql("CREATE TABLE recent(k INT, d DATE) USING DELTA")
    sql("CREATE TABLE archive(k INT, d DATE) USING DELTA")
    sql("CREATE TABLE labels(k INT, label STRING) USING DELTA")
    sql("INSERT INTO recent VALUES (1, DATE'2025-01-02')")
    sql("INSERT INTO archive VALUES (2, NULL)")
    sql("INSERT INTO labels VALUES (1,'one')")
    val query = """
      |WITH events AS (
      |  SELECT a.k, a.d, l.label FROM recent a LEFT JOIN labels l ON a.k = l.k
      |  WHERE a.d < DATE'2025-01-01'
      |  UNION ALL
      |  SELECT k, d, 'archived' AS label FROM archive WHERE d < DATE'2025-01-01'
      |)
      |SELECT k, d, label, ROW_NUMBER() OVER (PARTITION BY k ORDER BY d, label) AS rn FROM events
      |""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW history REFRESH POLICY INCREMENTAL STRICT AS $query")
    def skips = RefreshProfileCatalog.scanAll(spark).count(_.stepName == "window_empty_input_skip")
    def check(): Unit = {
      refreshMv("history")
      assertMvCorrect("history", query)
      skips shouldBe 1
    }
    sql("INSERT INTO labels VALUES (2,'two')")
    sql("INSERT INTO recent VALUES (2, DATE'2025-01-01')")
    check()
    sql("INSERT INTO archive VALUES (3, DATE'2024-12-01')")
    check()
    sql("UPDATE recent SET d = DATE'2024-11-30' WHERE k = 2")
    check()
    sql("DELETE FROM archive WHERE k = 3")
    sql("DELETE FROM recent WHERE k = 2")
    check()
  }
}
