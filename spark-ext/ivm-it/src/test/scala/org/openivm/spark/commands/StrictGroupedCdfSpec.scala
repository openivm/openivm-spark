package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerStageCompleted}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.execution.SparkPlanInfo
import org.apache.spark.sql.execution.ui.{SparkListenerSQLAdaptiveExecutionUpdate, SparkListenerSQLExecutionStart}
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  RefreshPolicy,
  RefreshProfileCatalog
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable

class StrictGroupedCdfSpec extends IvmParitySpecBase("strict-grouped") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")
  private val hash   = "0123456789abcdef0123456789abcdef"
  private val props  = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')"
  private val strict = s"$props REFRESH POLICY INCREMENTAL STRICT"
  private def query(items: String): String = s"""WITH codes AS (
    | SELECT DISTINCT NULLIF(LOWER(TRIM(label)), '') AS k FROM ${items}_codes WHERE NULLIF(TRIM(label), '') IS NOT NULL
    |), enriched AS (
    | SELECT CAST(f.stamp AS DATE) AS d,f.area,f.kind,f.code,c.k IS NOT NULL AS matched,
    | COALESCE(f.active,false) AS active,CONCAT(IF(f.active,'a','b'),IF(c.k IS NULL,'0','1')) AS bucket,
    | f.stamp,f.score,f.note FROM $items f LEFT JOIN codes c ON f.code=c.k
    |), totals AS (
    | SELECT d,area,kind,code,matched,active,bucket,COUNT(*) AS n,
    | SUM(CASE WHEN active THEN 1 ELSE 0 END) AS enabled,
    | SUM(CASE WHEN matched THEN score END) AS total,
    | MIN(CASE WHEN score>0 THEN note END) AS first_note, MAX(stamp) AS latest
    | FROM enriched GROUP BY d,area,kind,code,matched,active,bucket
    |)
    |SELECT SHA2(TO_JSON(NAMED_STRUCT('d',d,'a',area,'k',kind,'c',code,'m',matched,'b',active,'s',bucket)),256) AS id,
    | d,area,kind,code,matched,active,bucket,YEAR(d) AS yr,n,n-enabled AS inactive,
    | CAST(total AS DOUBLE) AS total,first_note,latest FROM totals""".stripMargin

  private def seed(items: String, source: String): Unit = {
    sql(s"""CREATE TABLE $source (stamp TIMESTAMP,area STRING,kind STRING,code STRING,
       | active BOOLEAN,score DOUBLE,note STRING) USING DELTA""".stripMargin)
    sql(s"""INSERT INTO $source SELECT TIMESTAMP '2026-01-01','east','order',IF(id=5,NULL,CONCAT('k',id)),
      | IF(id=5,NULL,true),id,'sample' FROM range(6)""".stripMargin)
    sql(s"CREATE TABLE ${items}_codes (label STRING) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors'='true')")
    sql(s"INSERT INTO ${items}_codes SELECT IF(id=4,'other',CONCAT(' K',id,' ')) FROM range(6)")
  }

  private def guarded(view: String) =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def metadata(view: String) =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  private def state(view: String) = {
    val meta = metadata(view)
    (mvDataVersion(view), meta.changeWatermarks, CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables))
  }

  // Count the actual grouped result before any final key filter, not the rows written by MERGE.
  private def refresh(view: String, body: String, expectedGroups: Long, stable: String): Unit = {
    val version = mvDataVersion(view)
    val groups  = mutable.Set.empty[Long]
    val counts  = mutable.Map.empty[Long, Long]
    val listener = new SparkListener {
      def visit(n: SparkPlanInfo): Unit = {
        val text        = n.simpleString.toLowerCase(java.util.Locale.ROOT)
        val finalTotals = text.contains("min(") && text.contains("sum(") && !text.contains("partial_")
        if (n.nodeName.endsWith("Aggregate") && finalTotals)
          n.metrics.find(_.name == "number of output rows").foreach(m => groups += m.accumulatorId)
        n.children.foreach(visit)
      }
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case s: SparkListenerSQLExecutionStart          => visit(s.sparkPlanInfo)
        case s: SparkListenerSQLAdaptiveExecutionUpdate => visit(s.sparkPlanInfo)
        case _                                          => ()
      }
      override def onStageCompleted(event: SparkListenerStageCompleted): Unit =
        event.stageInfo.accumulables.foreach { case (id, info) =>
          if (groups.contains(id)) info.value.foreach(n => counts(id) = n.toString.toLong)
        }
    }
    val sc = spark.sparkContext
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    val receipt =
      try {
        val row = guarded(view)
        OpenIvmCostCountBus.drain(sc)
        row
      } finally sc.removeSparkListener(listener)
    assertMvCorrect(view, body)
    val refreshId = receipt.getAs[String]("refresh_id")
    val steps     = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == refreshId)
    val cdf = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .load(mvDataLocation(view))
      .where(stable)
      .count()
    withClue(s"groups=$counts stable=$cdf reason=${receipt.getAs[String]("reason")}") {
      cdf shouldBe 0L
      counts should not be empty
      counts.values.max shouldBe expectedGroups
      mvDataVersion(view) shouldBe version + 1
      receipt.schema.fieldNames.toSeq shouldBe Seq(
        "status",
        "query_hash",
        "target",
        "target_table_id",
        "refresh_id",
        "outcome",
        "reason"
      )
      receipt.getAs[String]("outcome") shouldBe "incremental_executed"
      receipt.getAs[String]("reason") shouldBe "group_recompute_keys"
      steps.map(_.stepName) should contain("group_recompute_keys")
      val scope = steps.find(_.stepName == "group_execution_scope").get.detail
      scope should startWith("scope=affected_groups;")
      scope should endWith(s";selected_rows=$expectedGroups")
      RefreshEvidence.evidence(spark, view, refreshId) should include("\"reason\":\"group_recompute_keys\"")
    }
  }

  it("bounds stream appends and both sides of a lookup-only remap, preserving unrelated groups") {
    seed("sg_items", "sg_input")
    def ingest(): Unit = {
      val status = sql("""CREATE STREAMING TABLE sg_items TBLPROPERTIES ('delta.enableChangeDataFeed'='true')
        |OPTIONS ('trigger'='availableNow') AS SELECT * FROM STREAM sg_input""".stripMargin).head()
      Option(spark.streams.get(status.getAs[String]("query_id"))).foreach(_.awaitTermination(120000L) shouldBe true)
    }
    ingest()
    val view = "sg_summary"
    val body = query("sg_items")
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    val meta = metadata(view)
    meta.refreshTypeName shouldBe "GROUP_RECOMPUTE"
    meta.usesBackingDataTable shouldBe true
    spark.table(view).columns.toSeq shouldBe spark.sql(body).columns.toSeq
    sql("INSERT INTO sg_input VALUES ('2026-01-01','east','order','k1',true,1,'sample')")
    ingest()
    refresh(view, body, 1L, "NOT(code <=> 'k1')")
    sql("UPDATE sg_items_codes SET label=' k4 ' WHERE label=' K1 '")
    refresh(view, body, 2L, "code IS NULL OR code NOT IN ('k1','k4')")
    sql("DELETE FROM sg_items_codes WHERE label=' k4 '")
    refresh(view, body, 1L, "NOT(code <=> 'k4')")
    sql("INSERT INTO sg_items_codes VALUES ('k1'), (NULL), (' ')")
    refresh(view, body, 1L, "NOT(code <=> 'k1')")

    val before = mvDataVersion(view)
    sql("INSERT INTO sg_items_codes VALUES (' K1 '),('k2')")
    refreshMv(view)
    assertMvCorrect(view, body)
    guarded(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
    mvDataVersion(view) shouldBe before
  }

  it("limits the read to the fact key and publishes only the changed lookup bucket") {
    seed("sg_detail", "sg_detail")
    sql("INSERT INTO sg_detail VALUES ('2026-01-01','east','order','k1',true,3,'second')")
    val body = query("sg_detail").replace(
      "CONCAT(IF(f.active,'a','b'),IF(c.k IS NULL,'0','1'))",
      "IF(c.k IS NULL,'unknown',f.note)"
    )
    sql(s"CREATE MATERIALIZED VIEW sg_buckets $strict AS $body")
    sql("UPDATE sg_detail SET score=8 WHERE code='k1' AND note='sample'")
    refresh("sg_buckets", body, 2L, "NOT(code <=> 'k1') OR bucket='second'")
    sql("DELETE FROM sg_detail_codes WHERE label=' K1 '")
    refresh("sg_buckets", body, 1L, "NOT(code <=> 'k1')")
  }

  it("includes preimages, postimages and unchanged peers for a mixed move, deletion and NULL insertion") {
    seed("sg_facts", "sg_facts")
    sql("INSERT INTO sg_facts VALUES ('2026-01-01','north','order','k2',true,7,'stable')")
    val body = query("sg_facts")
    sql(s"CREATE MATERIALIZED VIEW sg_mixed $strict AS $body")
    sql("UPDATE sg_facts SET code='k1',active=true WHERE code IS NULL")
    sql("DELETE FROM sg_facts WHERE code='k2' AND area='east'")
    sql("INSERT INTO sg_facts VALUES ('2026-01-01','west','order',NULL,NULL,NULL,NULL)")
    sql("UPDATE sg_facts_codes SET label='k4' WHERE label=' K1 '")
    refresh("sg_mixed", body, 3L, "area='north' OR (code IS NOT NULL AND code NOT IN ('k1','k2','k4'))")
  }

  it("repairs other ranges only when a distinct point enters or leaves them") {
    sql("CREATE TABLE sg_observations(k INT,d INT) USING DELTA")
    sql("INSERT INTO sg_observations VALUES (1,1),(1,5),(2,1),(3,7)")
    val body = """WITH spans AS (SELECT k,MIN(d) lo,MAX(d) hi FROM sg_observations GROUP BY k),
      |points AS (SELECT DISTINCT d FROM sg_observations),
      |hits AS (SELECT s.k,COUNT(*) n FROM spans s JOIN points x ON s.lo <= x.d AND s.hi >= x.d GROUP BY s.k),
      |later AS (SELECT s.k,MIN(x.d) nxt FROM spans s JOIN points x ON s.hi < x.d GROUP BY s.k)
      |SELECT s.k,s.lo,s.hi,h.n,l.nxt FROM spans s LEFT JOIN hits h ON s.k=h.k
      |LEFT JOIN later l ON s.k=l.k""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sg_ranges $strict AS $body")
    def check(change: String): Unit = {
      sql(change)
      val previous = mvDataVersion("sg_ranges")
      guarded("sg_ranges").getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect("sg_ranges", body)
      if (mvDataVersion("sg_ranges") > previous) {
        spark.read
          .format("delta")
          .option("readChangeFeed", "true")
          .option("startingVersion", previous + 1)
          .load(mvDataLocation("sg_ranges"))
          .where("k=3")
          .count() shouldBe 0L
      }
    }
    check("INSERT INTO sg_observations VALUES (4,3),(5,3)")
    check("DELETE FROM sg_observations WHERE k=4")
    check("DELETE FROM sg_observations WHERE k=5")
  }

  it("tracks the parent group when a generated sequence expands and shrinks") {
    sql("CREATE TABLE sg_events(k INT,y INT,t INT) USING DELTA")
    sql("INSERT INTO sg_events VALUES (1,2025,2),(2,2024,5),(NULL,2025,7)")
    val body = """WITH bounds AS (SELECT k,MIN(y) AS first_year FROM sg_events GROUP BY k),
      |periods AS (SELECT *,EXPLODE(SEQUENCE(first_year,2026)) AS yr FROM bounds)
      |SELECT p.k,p.first_year,p.yr,MAX(e.t) AS last_seen FROM periods p
      |LEFT JOIN sg_events e ON p.k <=> e.k AND e.y <= p.yr GROUP BY p.k,p.first_year,p.yr""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sg_years $strict AS $body")
    def check(): Unit = {
      guarded("sg_years").getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect("sg_years", body)
    }
    sql("INSERT INTO sg_events VALUES (1,2023,1),(NULL,2024,8)")
    check()
    sql("DELETE FROM sg_events WHERE y=2023 OR (k IS NULL AND y=2024)")
    check()
  }

  it("uses the owner key of generated periods when only the annual lookup changes") {
    sql("CREATE TABLE sg_bounds(k INT,y INT,n DOUBLE) USING DELTA")
    sql("CREATE TABLE sg_lookup(k INT,y INT,t INT) USING DELTA")
    sql("INSERT INTO sg_bounds VALUES (1,2024,0.2),(1,2024,0.3),(2,2025,1.0),(NULL,2025,2.0)")
    sql("INSERT INTO sg_lookup VALUES (1,2024,3),(2,2025,5),(NULL,2025,7)")
    val body = """WITH annual AS (SELECT k,y,SUM(n) AS v FROM sg_bounds GROUP BY k,y),
      |bounds AS (SELECT k,MIN(CASE WHEN v>0 THEN y END) AS first_year FROM annual GROUP BY k),
      |periods AS (SELECT k,EXPLODE(SEQUENCE(first_year,2026)) AS yr FROM bounds)
      |SELECT p.k,p.yr,MAX(e.t) AS last_seen FROM periods p
      |LEFT JOIN sg_lookup e ON p.k <=> e.k AND e.y <= p.yr GROUP BY p.k,p.yr""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sg_periods $strict AS $body")
    val before = mvDataVersion("sg_periods")
    sql("UPDATE sg_lookup SET t=t+1 WHERE k=1 OR k IS NULL")
    guarded("sg_periods").getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect("sg_periods", body)
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", before + 1)
      .load(mvDataLocation("sg_periods"))
      .where("k=2")
      .count() shouldBe 0L
  }

  it("rejects changed date semantics before repairing a lagging grouped cursor") {
    val zone = "spark.sql.session.timeZone"
    MvCommandHelper.withSessionConf(spark, Map(zone -> "UTC")) {
      seed("sg_zone", "sg_zone")
      val view = "sg_days"
      val body = query("sg_zone")
      sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
      val source = metadata(view).sourceTables.find(_.endsWith(".sg_zone")).get
      CdfWatermarkCatalog.put(spark, view, source, 0L)
      sql("UPDATE sg_zone SET active=false WHERE code='k1'")
      val before = state(view)
      MvCommandHelper.withSessionConf(spark, Map(zone -> "America/Los_Angeles")) {
        intercept[WindowPartitionKeys.Unproven](guarded(view)).getMessage should include(zone)
      }
      state(view) shouldBe before
      refresh(view, body, 1L, "NOT(code <=> 'k1')")
    }
  }

  it("requires a fresh baseline after an AUTO write under different date semantics") {
    val zone = "spark.sql.session.timeZone"
    MvCommandHelper.withSessionConf(spark, Map(zone -> "UTC")) {
      val view = "sg_promoted"
      val body = query("sg_promo")
      seed("sg_promo", "sg_promo")
      sql("UPDATE sg_promo SET stamp=TIMESTAMP '2026-01-01 12:00:00'")
      sql(s"CREATE MATERIALIZED VIEW $view $props AS $body")
      metadata(view).properties should contain key (WindowPartitionKeys.SettingsKey)
      sql("INSERT INTO sg_promo VALUES (TIMESTAMP '2026-01-03 00:30:00Z','west','order','k1',true,9,'late')")
      MvCommandHelper.withSessionConf(spark, Map(zone -> "America/Los_Angeles")) {
        val receipt = guarded(view)
        (receipt.getAs[String]("outcome"), receipt.getAs[String]("reason")) shouldBe
          (("full_refresh_executed", "sql_settings_changed"))
        assertMvCorrect(view, body)
      }
      val written = metadata(view)
      val before  = state(view)
      written.properties should contain key (WindowPartitionKeys.SettingsKey)
      sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT")
      sql("DELETE FROM sg_promo WHERE area='west'")
      intercept[WindowPartitionKeys.Unproven](guarded(view)).getMessage should include("spark.sql.session.timeZone")
      state(view) shouldBe before
      metadata(view).lastVersion shouldBe written.lastVersion

      val unchanged = metadata(view)
      sql(s"CREATE OR REPLACE MATERIALIZED VIEW $view $strict AS $body")
      metadata(view) shouldBe unchanged
      state(view) shouldBe before
      sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY FULL")
      assertMvCorrect(view, body)
      sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT")
      assertMvCorrect(view, body)
      sql("INSERT INTO sg_promo VALUES ('2026-01-01 12:00:00','east','order','k1',true,1,'sample')")
      refresh(view, body, 1L, "NOT(code <=> 'k1')")
    }
  }

  it("refuses a missing source identity proof without writing or advancing either cursor") {
    seed("sg_lost", "sg_lost")
    val view = "sg_incomplete"
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS ${query("sg_lost")}")
    val meta = metadata(view)
    MvCatalog.upsert(spark, meta.copy(properties = meta.properties - CdfCreateSnapshots.Property))
    val before = state(view)
    sql("DELETE FROM sg_lost_codes WHERE label=' K1 '")
    val error = intercept[IllegalArgumentException](guarded(view))
    error.getMessage should include("recorded cut")
    state(view) shouldBe before
  }

  it("refuses an unanchored lookup at CREATE, EXPLAIN and ALTER rather than at its first refresh") {
    seed("sg_unbound", "sg_unbound")
    val view = "sg_unanchored"
    val body = query("sg_unbound").replace("f.code=c.k", "f.code>c.k")
    val traced =
      "INCREMENTAL STRICT refreshes this view by the groups of its join that a change reaches, and can't trace"
    // CREATE builds the trace each refresh after a change would, and refuses the view with its reason (#498).
    val created = intercept[AnalysisException](sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")).getMessage
    created should include("cannot use INCREMENTAL STRICT: OPERATOR_NOT_INCREMENTALIZABLE")
    created should include(traced)
    created should include("equality anchor")
    spark.catalog.tableExists(view) shouldBe false
    val explained =
      sql(s"EXPLAIN CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body")
        .head()
        .getAs[String]("plan")
    explained should include(traced)
    explained should include("equality anchor")
    sql(s"CREATE MATERIALIZED VIEW $view $props REFRESH POLICY AUTO AS $body")
    val altered = intercept[AnalysisException](
      sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT")
    ).getMessage
    altered should include(s"Cannot set REFRESH POLICY INCREMENTAL STRICT on `$view`: OPERATOR_NOT_INCREMENTALIZABLE")
    altered should include(traced)
    metadata(view).refreshPolicy shouldBe RefreshPolicy.Auto
    // A STRICT view of it that an earlier release created refuses its refresh, typed, and writes nothing (#460).
    val meta = metadata(view)
    MvCatalog.upsert(
      spark,
      meta.copy(properties = meta.properties ++ MvMetadata.refreshPolicyProperties(RefreshPolicy.IncrementalStrict))
    )
    val before = state(view)
    sql("INSERT INTO sg_unbound_codes VALUES ('k0a')")
    intercept[AnalysisException](guarded(view)).getMessage should
      (include("MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE") and include("equality anchor"))
    state(view) shouldBe before
  }

  it("allows opt-in repair for a verified overwrite but not for a change feed gap") {
    seed("sg_gap", "sg_gap")
    val body = query("sg_gap")
    val view = "sg_guard"
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    spark.conf.set(FeatureGate.StrictRepairEnabledKey, "true")
    try {
      sql("INSERT OVERWRITE TABLE sg_gap_codes VALUES ('k4')")
      val reset = guarded(view)
      reset.getAs[String]("outcome") shouldBe "correctness_repair_executed"
      reset.getAs[String]("reason") shouldBe "strict_repair:source_replaced"
      assertMvCorrect(view, body)
      val before = state(view)
      sql("ALTER TABLE sg_gap_codes SET TBLPROPERTIES ('delta.enableChangeDataFeed'='false')")
      sql("UPDATE sg_gap_codes SET label='k2'")
      sql("ALTER TABLE sg_gap_codes SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      intercept[IllegalStateException](guarded(view)).getMessage should include("INCREMENTAL STRICT")
      state(view) shouldBe before
    } finally spark.conf.unset(FeatureGate.StrictRepairEnabledKey)
  }

  it("keeps a compatible baseline through an INCREMENTAL write, a quiet cut and promotion by replacement") {
    restartSpark(
      extraSparkConf ++ Map(
        FeatureGate.NoopFastExitEnabledKey          -> "true",
        FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true"
      )
    )
    val view = "sg_kept"
    val body = query("sg_compatible")
    val zone = "spark.sql.session.timeZone"
    MvCommandHelper.withSessionConf(spark, Map(zone -> "UTC")) {
      seed("sg_compatible", "sg_compatible")
      sql(s"CREATE MATERIALIZED VIEW $view $props REFRESH POLICY INCREMENTAL AS $body")
      sql("INSERT INTO sg_compatible VALUES ('2026-01-01','east','order','k1',true,2,'extra')")
      refreshMv(view)
      assertMvCorrect(view, body)
      val written = metadata(view)
      MvCommandHelper.withSessionConf(spark, Map(zone -> "America/Los_Angeles")) {
        guarded(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
        sql("INSERT INTO sg_compatible VALUES ('2026-01-01','east','order','k1',true,3,'transient')")
        sql("DELETE FROM sg_compatible WHERE note='transient'")
        guarded(view).getAs[String]("outcome") shouldBe "cdf_net_zero_skip"
        sql("ALTER TABLE sg_compatible SET TBLPROPERTIES ('sg.marker'='unchanged')")
        guarded(view).getAs[String]("outcome") shouldBe "noop_fast_exit"
      }
      sql(s"CREATE OR REPLACE MATERIALIZED VIEW $view $strict AS $body")
      metadata(view).location shouldBe written.location
      mvDataVersion(view) shouldBe written.lastVersion
      sql("DELETE FROM sg_compatible WHERE note='extra'")
      refresh(view, body, 1L, "NOT(code <=> 'k1')")
    }
  }

  it("rejects an ahead watermark before either a quiet exit or an opt-in grouped repair") {
    restartSpark(
      extraSparkConf ++ Map(
        FeatureGate.CatalogBackendKey                               -> "delta",
        "spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "true",
        FeatureGate.NoopFastExitEnabledKey                          -> "true"
      )
    )
    seed("sg_lookup", "sg_offsets")
    sql(s"CREATE MATERIALIZED VIEW sg_offsets_codes $strict AS SELECT label FROM sg_lookup_codes")
    val body = query("sg_offsets")
    val view = "sg_cursor"
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    val source = metadata(view).sourceTables.find(_.endsWith(".sg_offsets")).get
    sql("INSERT INTO sg_offsets VALUES ('2026-01-01','east','order','k1',true,2,'a')")
    CdfWatermarkCatalog.put(spark, view, source, DeltaTableVersion.requireLatest(spark, source))
    val before = state(view)
    def reject(): Unit = {
      intercept[IllegalStateException](guarded(view)).getMessage should include("watermark")
      state(view) shouldBe before
    }
    reject()
    sql("INSERT INTO sg_offsets VALUES ('2026-01-01','east','order','k2',true,3,'b')")
    reject()
    CdfWatermarkCatalog.removeSources(spark, view, Seq(source))
    refresh(view, body, 2L, "code IS NULL OR code NOT IN ('k1','k2')")
    val version = mvDataVersion(view)
    sql("ALTER TABLE sg_offsets SET TBLPROPERTIES ('sg.marker'='valid')")
    guarded(view).getAs[String]("outcome") shouldBe "noop_fast_exit"
    guarded(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
    mvDataVersion(view) shouldBe version
    sql("INSERT INTO sg_offsets VALUES ('2026-01-01','east','order','k1',true,4,'c')")
    refresh(view, body, 1L, "NOT(code <=> 'k1')")
  }

  it("scopes the opt-in joined repair before aggregation even beyond the date literal limit") {
    restartSpark(extraSparkConf + ("spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "true"))
    seed("sg_ref", "sg_wide")
    sql(s"CREATE MATERIALIZED VIEW sg_wide_codes $strict AS SELECT label FROM sg_ref_codes")
    val body = query("sg_wide")
    sql(s"CREATE MATERIALIZED VIEW sg_daily $strict AS $body")
    sql("""INSERT INTO sg_wide SELECT date_add(DATE '2019-01-01', CAST(id AS INT)),
      | 'east','order','k1',true,2,'other' FROM range(1001)""".stripMargin)
    refresh("sg_daily", body, 1001L, "d = DATE '2026-01-01'")
    sql("INSERT INTO sg_wide VALUES ('2026-01-01','east','order','k1',true,3,'fresh')")
    refresh("sg_daily", body, 1L, "d <> DATE '2026-01-01' OR NOT(code <=> 'k1')")
  }
}
