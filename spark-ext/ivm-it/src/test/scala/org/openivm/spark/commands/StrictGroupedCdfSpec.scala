package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerStageCompleted}
import org.apache.spark.sql.execution.SparkPlanInfo
import org.apache.spark.sql.execution.ui.{SparkListenerSQLAdaptiveExecutionUpdate, SparkListenerSQLExecutionStart}
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaTableVersion, FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable

class StrictGroupedCdfSpec extends IvmParitySpecBase("strict-grouped") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")
  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"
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

  private def refreshExtrema(view: String, expected: String, stable: String, child: Option[String]): Unit = {
    val path  = mvDataLocation(view)
    val start = mvDataVersion(view)
    guarded(view).getAs[String]("outcome") shouldBe "incremental_executed"
    val end = mvDataVersion(view)
    metadata(view).lastVersion shouldBe end
    assertMvCorrect(view, expected)

    val feed = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", start + 1)
      .option("endingVersion", end)
      .load(path)
    val writes = feed.select("_commit_version").distinct().collect()
    writes should have length 1
    feed.where(stable).count() shouldBe 0L
    val previous              = spark.read.format("delta").option("versionAsOf", start).load(path)
    val current               = spark.read.format("delta").option("versionAsOf", writes.head.getLong(0)).load(path)
    def images(kinds: String) = feed.where(s"_change_type IN ($kinds)").selectExpr(current.columns.toSeq: _*)
    val added                 = previous.union(images("'insert','update_postimage'"))
    val removed               = current.union(images("'delete','update_preimage'"))
    added.exceptAll(removed).count() shouldBe 0L
    removed.exceptAll(added).count() shouldBe 0L
    child.foreach { name =>
      refreshMv(name)
      assertMvCorrect(name, expected)
    }
    guarded(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
    mvDataVersion(view) shouldBe end
  }

  private def checkExtrema(view: String, child: Option[String]): Unit = {
    val source = s"${view}_src"
    val body   = s"SELECT k, MIN(v) AS lo, MAX(v) AS hi FROM $source GROUP BY k"
    sql(s"CREATE TABLE $source (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1,10),(1,15),(2,30),(3,50),(3,55),(5,70),(5,NULL)")
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    metadata(view).refreshTypeName shouldBe "AGGREGATE_GROUP"
    child.foreach(name => sql(s"CREATE MATERIALIZED VIEW $name $strict AS SELECT k, lo, hi FROM $view"))

    sql(s"DELETE FROM $source WHERE k=2 OR (k=5 AND v IS NOT NULL) OR (k=1 AND v=10)")
    sql(s"UPDATE $source SET v=25 WHERE k=1 AND v=15")
    sql(s"INSERT INTO $source VALUES (1,5),(4,12),(4,NULL),(4,18),(NULL,NULL),(NULL,NULL)")
    refreshExtrema(view, body, "k = 3", child)
    sql(s"UPDATE $source SET k=2 WHERE k=4")
    sql(s"DELETE FROM $source WHERE k IS NULL")
    refreshExtrema(view, body, "k = 3", child)
  }

  it("publishes terminal grouped extrema in one target commit") {
    checkExtrema("sg_terminal", None)
  }

  it("publishes grouped extrema in one target commit with a STRICT CDF child") {
    checkExtrema("sg_consumed", Some("sg_copy"))
  }

  it("publishes three-key extrema over two managed inputs on an append, remap and retraction") {
    def totals(events: String, owners: String) =
      s"""SELECT o.zone, e.bucket, e.code, COUNT(*) AS n, MAX(e.v) AS high,
         | MAX(e.id) AS last_id, MAX(e.note) AS last_note, MAX(o.grade) AS max_grade,
         | MAX(CASE WHEN e.v > 8 THEN e.note END) AS flagged
         | FROM $events e INNER JOIN $owners o ON e.ref=o.ref
         | GROUP BY o.zone, e.bucket, e.code""".stripMargin
    sql("CREATE TABLE sg_src(id INT, ref INT, bucket INT, code STRING, v INT, note STRING) USING DELTA")
    sql("CREATE TABLE sg_dim(ref INT, zone STRING, grade INT) USING DELTA")
    sql("""INSERT INTO sg_src VALUES (1,1,100,'alpha',10,'a'),(2,1,100,'alpha',20,'b'),
          | (3,2,100,'beta',30,'c'),(4,3,200,'steady',40,'d'),(5,4,NULL,NULL,5,NULL)""".stripMargin)
    sql("INSERT INTO sg_dim VALUES (1,'east',1),(2,'east',2),(3,'west',3),(4,NULL,4),(5,'north',5)")
    sql(s"CREATE MATERIALIZED VIEW sg_events $strict AS SELECT * FROM sg_src")
    sql(s"CREATE MATERIALIZED VIEW sg_owners $strict AS SELECT * FROM sg_dim")
    sql(s"CREATE MATERIALIZED VIEW sg_totals $strict AS ${totals("sg_events", "sg_owners")}")
    sql(s"CREATE MATERIALIZED VIEW sg_totals_copy $strict AS SELECT * FROM sg_totals")
    metadata("sg_totals").refreshTypeName shouldBe "AGGREGATE_GROUP"
    def check(): Unit =
      refreshExtrema("sg_totals", totals("sg_src", "sg_dim"), "code = 'steady'", Some("sg_totals_copy"))

    sql("INSERT INTO sg_src VALUES (6,1,100,'alpha',25,'f'),(7,5,100,'gamma',7,'g')")
    refreshMv("sg_events")
    check()
    sql("DELETE FROM sg_src WHERE id=3")
    sql("UPDATE sg_src SET v=50 WHERE id=1")
    sql("INSERT INTO sg_src VALUES (8,4,NULL,NULL,60,'x'),(9,6,100,'new',10,'z')")
    sql("UPDATE sg_dim SET zone='north', grade=10 WHERE ref=1")
    sql("INSERT INTO sg_dim VALUES (6,'south',6)")
    refreshMv("sg_events")
    refreshMv("sg_owners")
    check()
    sql("UPDATE sg_dim SET zone='south' WHERE ref=5")
    refreshMv("sg_owners")
    check()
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

  it("refuses an unanchored lookup rather than rediscovering groups by a whole-result diff") {
    seed("sg_unbound", "sg_unbound")
    val view = "sg_unanchored"
    val body = query("sg_unbound").replace("f.code=c.k", "f.code>c.k")
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    val before = state(view)
    sql("INSERT INTO sg_unbound_codes VALUES ('k0a')")
    intercept[WindowPartitionKeys.Unproven](guarded(view)).getMessage should include("equality anchor")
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
