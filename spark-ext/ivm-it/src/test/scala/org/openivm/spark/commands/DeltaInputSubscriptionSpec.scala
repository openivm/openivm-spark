package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{InSet, Literal}
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.util.QueryExecutionListener
import org.openivm.spark.common.{DeltaSourceChanges, DeltaTableVersion, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.{File, FileNotFoundException}
import java.net.URI
import java.nio.file.Files
import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters._

class DeltaInputSubscriptionSpec extends IvmParitySpecBase("delta-input-subscription") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StrictRepairEnabledKey   -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash  = "13f140c62070c1fc33dc64e67446f346"
  private val log   = "WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')"
  private val exact = "WITH ('changeFeedMode'='log', 'skipChangeCommits'='false')"
  private val cdf   = "WITH ('changeFeedMode'='cdf', 'skipChangeCommits'='false')"

  private def create(view: String, query: String): Unit = {
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()
  }

  private def guarded(view: String) =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  it("refreshes many changed files without putting their paths in the Spark plan") {
    val src  = "dsu_many_files"
    val view = "dsu_many_files_mv"
    sql(
      s"CREATE TABLE $src (v INT, id INT) USING DELTA PARTITIONED BY (id) " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='false','delta.enableDeletionVectors'='false')"
    )
    sql(s"INSERT INTO $src SELECT 1, CAST(id AS INT) FROM range(65)")
    create(view, s"SELECT id,v FROM $src $exact")
    val files = DeltaTableVersion.registeredDeltaLogOption(spark, src).get.update().allFiles.collect()
    val paths = files.iterator.map(_.path).toSet
    paths.size should be >= 65
    sql(s"UPDATE $src SET v = 2 WHERE id < 64")

    val scans = new ConcurrentLinkedQueue[Boolean]()
    val listener = new QueryExecutionListener {
      override def onSuccess(name: String, qe: QueryExecution, durationNs: Long): Unit = {
        val plan = qe.optimizedPlan
        if (name == "collect" && Set("path", "partitionValues", "dataChange").subsetOf(plan.output.map(_.name).toSet))
          scans.add(plan.exists(_.expressions.exists(_.exists {
            case InSet(_, values) => values.exists(v => v != null && paths(v.toString))
            case Literal(v, _)    => v != null && paths(v.toString)
            case _                => false
          })))
      }
      override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = ()
    }
    OpenIvmCostCountBus.drain(spark.sparkContext)
    spark.listenerManager.register(listener)
    try {
      guarded(view).getAs[String]("outcome") shouldBe "incremental_executed"
      OpenIvmCostCountBus.drain(spark.sparkContext)
    } finally spark.listenerManager.unregister(listener)
    scans.isEmpty shouldBe false
    scans.asScala.exists(identity) shouldBe false
    assertMvCorrect(view, s"SELECT id,v FROM $src")
  }

  it("joins file paths above the broadcast budget without collecting a broadcast build side") {
    val src = "dsu_many_path_keys"
    sql(s"CREATE TABLE $src (id INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1)")
    val files = DeltaTableVersion.registeredDeltaLogOption(spark, src).get.update().allFiles
    val added = files.head()
    val paths = Vector.tabulate(250000)(i => s"not-in-snapshot-$i") :+ added.path
    val hits  = DeltaSourceChanges.filesAtPaths(files, paths)
    hits.queryExecution.sparkPlan.exists(_.nodeName == "SortMergeJoin") shouldBe true
    hits.collect().toSeq shouldBe Seq(added)
  }

  it("keeps a strict CDF consumer incremental across AvailableNow snapshot and empty replacements") {
    val source = "dsu_snapshot"
    val stream = "dsu_available"
    val child  = "dsu_stream_child"
    spark.sql(s"CREATE TABLE $source (id INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1),(1),(2)")
    def run(): String = {
      val status = spark
        .sql(
          s"CREATE STREAMING TABLE $stream TBLPROPERTIES ('delta.enableChangeDataFeed'='true') " +
            s"OPTIONS ('trigger'='availableNow') AS SELECT id FROM STREAM($source) $log"
        )
        .head()
      val queryId = status.getAs[String]("query_id")
      Option(spark.streams.get(queryId)).foreach(q => q.awaitTermination(120000L) shouldBe true)
      queryId
    }
    val queryId = run()
    create(child, s"SELECT id, COUNT(*) AS n FROM $stream GROUP BY id")
    assertMvCorrect(child, "SELECT * FROM VALUES (1,2L),(2,1L) AS t(id,n)")
    sql(s"INSERT OVERWRITE TABLE $source VALUES (3),(3)")
    sql(s"INSERT INTO $source VALUES (4)")
    run() shouldBe queryId
    guarded(child).getString(5) shouldBe "incremental_executed"
    assertMvCorrect(child, "SELECT * FROM VALUES (3,2L),(4,1L) AS t(id,n)")
    sql(s"INSERT OVERWRITE TABLE $source SELECT 0 WHERE false")
    run() shouldBe queryId
    guarded(child).getString(5) shouldBe "incremental_executed"
    assertMvCorrect(child, "SELECT 0 AS id, 1L AS n WHERE false")
  }

  it("keeps independent exact and append subscriptions on the same DV-enabled non-CDF table") {
    val raw       = "dsu_events"
    val kept      = "dsu_kept"
    val corrected = "dsu_corrected"
    spark.sql(
      s"CREATE TABLE $raw (k INT, payload STRING, tombstone BOOLEAN) USING DELTA " +
        "TBLPROPERTIES ('delta.enableDeletionVectors'='true')"
    )
    sql(s"INSERT INTO $raw VALUES (1,'a',false),(1,'a',false),(2,NULL,false)")
    create(kept, s"SELECT * FROM $raw $log")
    create(corrected, s"SELECT * FROM $raw $exact")
    val before = mvDataVersion(kept)
    sql(s"UPDATE $raw SET payload='revised' WHERE k=2")
    sql(s"DELETE FROM $raw WHERE k=1")
    val skip = guarded(kept)
    skip.getString(5) shouldBe "noop_fast_exit"
    skip.getString(6) shouldBe "skip_change_commits"
    mvDataVersion(kept) shouldBe before
    val evidence = new ObjectMapper().readTree(RefreshEvidence.evidence(spark, kept, skip.getString(4)))
    val src      = evidence.get("sources").get(0)
    src.get("skipped_ranges").toString shouldBe "[[2,3]]"
    src.get("skipped_commits").asLong() shouldBe 2L
    src.get("first_skipped").toString shouldBe """{"version":2,"operation":"UPDATE"}"""
    src.get("accepted_ranges").size() shouldBe 0
    guarded(kept).getString(5) shouldBe "no_pending_deltas"
    sql(s"INSERT INTO $raw VALUES (1,'a',true)")
    guarded(kept).getString(5) shouldBe "incremental_executed"
    guarded(corrected).getString(5) shouldBe "incremental_executed"
    spark.table(kept).schema shouldBe spark.table(raw).schema
    assertMvCorrect(
      kept,
      "SELECT * FROM VALUES (1,'a',false),(1,'a',false),(2,NULL,false),(1,'a',true) AS t(k,payload,tombstone)"
    )
    assertMvCorrect(corrected, s"SELECT * FROM $raw")
  }

  it("binds a native view through its stored projection and pins appends on either side of a skipped CDF update") {
    val raw   = "dsu_clock_src"
    val alias = "dsu_clock_alias"
    val mv    = "dsu_clock"
    sql(s"CREATE TABLE $raw (id INT, d DATE, deleted BOOLEAN) USING DELTA")
    sql(s"INSERT INTO $raw VALUES (1,current_date(),false),(9,current_date(),true)")
    sql(s"CREATE VIEW $alias AS SELECT id AS k, d FROM $raw WHERE NOT deleted")
    val source = s"`default`.`$alias` WITH ('CHANGEFEEDMODE'='CDF', 'SkipChangeCommits'='True')"
    create(
      mv,
      s"WITH incoming AS (SELECT x.k, x.d FROM $source AS x) " +
        "SELECT k FROM incoming WHERE d >= date_sub(current_date(), 1) UNION ALL SELECT k FROM incoming WHERE d = current_date()"
    )
    sql(s"INSERT INTO $raw VALUES (2,current_date(),false)")
    sql(s"UPDATE $raw SET deleted=true WHERE id=1")
    sql(s"INSERT INTO $raw VALUES (3,current_date(),false)")
    val row = guarded(mv)
    row.getString(5) shouldBe "incremental_executed"
    val ev = new ObjectMapper().readTree(RefreshEvidence.evidence(spark, mv, row.getString(4)))
    ev.get("previous_clock_micros").asLong() should be <= ev.get("evaluation_clock").get("micros").asLong()
    ev.get("sources").get(0).get("accepted_ranges").toString shouldBe "[[2,2],[4,4]]"
    assertMvCorrect(mv, "SELECT * FROM VALUES (1),(2),(3),(1),(2),(3) AS t(k)")
    sql(s"CREATE OR REPLACE VIEW $alias AS SELECT id AS k, d FROM $raw WHERE deleted")
    val version = mvDataVersion(mv)
    intercept[AnalysisException](guarded(mv)).getMessage should include("MATERIALIZED_VIEW_SUBSCRIPTION_CHANGE_REFUSED")
    mvDataVersion(mv) shouldBe version
  }

  it("refreshes only affected groups when a log fact skips a delete and its exact CDF lookup changes") {
    val fact = "dsu_fact"
    val dim  = "dsu_dim"
    val mv   = "dsu_groups"
    spark.sql(s"CREATE TABLE $fact (k INT, amount BIGINT) USING DELTA")
    sql(s"CREATE TABLE $dim (k INT, label STRING) USING DELTA")
    sql(s"INSERT INTO $fact VALUES (1,4),(1,2),(2,5),(3,1)")
    sql(s"INSERT INTO $dim VALUES (1,'A'),(2,'B')")
    create(
      mv,
      s"SELECT f.k, d.label, SUM(f.amount) AS total FROM $fact $log f " +
        s"LEFT JOIN $dim $cdf AS d ON f.k=d.k GROUP BY f.k, d.label"
    )
    sql(s"DELETE FROM $fact WHERE k=1")
    sql(s"UPDATE $dim SET label='C' WHERE k=1")
    sql(s"INSERT INTO $fact VALUES (2,7)")
    guarded(mv).getString(5) shouldBe "incremental_executed"
    assertMvCorrect(mv, "SELECT * FROM VALUES (1,'C',6L),(2,'B',12L),(3,NULL,1L) AS t(k,label,total)")
    sql(s"INSERT OVERWRITE TABLE $dim VALUES (1,'D'),(3,'E')")
    guarded(mv).getString(6) shouldBe "whole_source_overwrite"
    assertMvCorrect(mv, "SELECT * FROM VALUES (1,'D',6L),(2,NULL,12L),(3,'E',1L) AS t(k,label,total)")
  }

  it("rebaselines at the proven overwrite, not the latest snapshot, and gives downstream MVs signed changes") {
    val raw   = "dsu_reset_source"
    val mv    = "dsu_reset"
    val child = "dsu_reset_child"
    spark.sql(s"CREATE TABLE $raw (k INT) USING DELTA")
    sql(s"INSERT INTO $raw VALUES (1),(2)")
    create(mv, s"SELECT k FROM $raw $log")
    create(child, s"SELECT k, count(*) AS n FROM $mv GROUP BY k")
    sql(s"INSERT INTO $raw VALUES (5)")
    sql(s"INSERT OVERWRITE TABLE $raw VALUES (9),(9)")
    sql(s"DELETE FROM $raw WHERE k=9")
    sql(s"INSERT INTO $raw VALUES (8)")
    val row = guarded(mv)
    row.size shouldBe 7
    row.getString(5) shouldBe "correctness_repair_executed"
    row.getString(6) shouldBe "whole_source_overwrite"
    val ev  = new ObjectMapper().readTree(RefreshEvidence.evidence(spark, mv, row.getString(4)))
    val src = ev.get("sources").get(0)
    src.get("baseline_version").asLong() shouldBe 3L
    src.get("overwrites").get(0).get("version").asLong() shouldBe 3L
    src.get("accepted_ranges").toString shouldBe "[[2,2],[5,5]]"
    src.get("skipped_ranges").toString shouldBe "[[4,4]]"
    assertMvCorrect(mv, "SELECT * FROM VALUES (9),(9),(8) AS t(k)")
    guarded(child).getString(5) shouldBe "incremental_executed"
    assertMvCorrect(child, "SELECT * FROM VALUES (9,2L),(8,1L) AS t(k,n)")
    sql(s"INSERT OVERWRITE TABLE $raw SELECT 0 AS k WHERE false")
    val empty = guarded(mv)
    empty.getString(6) shouldBe "whole_source_overwrite"
    assertMvCorrect(mv, "SELECT 0 AS k WHERE false")
    refreshMv(child)
    assertMvCorrect(child, "SELECT 0 AS k, 1L AS n WHERE false")
  }

  it("removes every old partition on whole and empty resets even with dynamic overwrite enabled") {
    val raw          = "dsu_daily_source"
    val mv           = "dsu_daily_reset"
    val child        = "dsu_daily_counts"
    val key          = "spark.sql.sources.partitionOverwriteMode"
    val saved        = spark.conf.getOption(key)
    val sourceWriter = spark.newSession()
    sourceWriter.conf.set(key, "static")
    spark.conf.set(key, "dynamic")
    try {
      spark.sql(s"CREATE TABLE $raw (id INT, event_day STRING) USING DELTA")
      sql(s"INSERT INTO $raw VALUES (1,'20260101'),(2,'20260102')")
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"PARTITIONED BY (event_day) REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM $raw $log"
      )
      create(child, s"SELECT event_day, COUNT(*) AS n FROM $mv GROUP BY event_day")
      assertMvCorrect(mv, s"SELECT * FROM $raw")
      Seq("VALUES (3,'20260101'),(3,'20260101')", "SELECT 0, '20260101' WHERE false").foreach { rows =>
        sourceWriter.sql(s"INSERT OVERWRITE TABLE $raw $rows").collect()
        val receipt = guarded(mv)
        receipt.getString(5) shouldBe "correctness_repair_executed"
        receipt.getString(6) shouldBe "whole_source_overwrite"
        assertMvCorrect(mv, s"SELECT * FROM $raw")
        guarded(child).getString(5) shouldBe "incremental_executed"
        assertMvCorrect(child, s"SELECT event_day, COUNT(*) AS n FROM $raw GROUP BY event_day")
        guarded(mv).getString(5) shouldBe "no_pending_deltas"
      }
      spark.conf.get(key).toLowerCase(java.util.Locale.ROOT) shouldBe "dynamic"
    } finally saved.fold(spark.conf.unset(key))(spark.conf.set(key, _))
  }

  it("keeps add-only partition overwrites on a listed input but skips the entire mixed write") {
    val raw  = "dsu_partition_db.events"
    val view = "dsu_partition_mv"
    spark.sql("CREATE DATABASE IF NOT EXISTS dsu_partition_db")
    spark.sql(s"CREATE TABLE $raw (id INT, p INT) USING DELTA PARTITIONED BY (p)")
    spark.sql(s"INSERT INTO $raw VALUES (1,1),(2,2)")
    MvCommandHelper.withSessionConf(
      spark,
      Map(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> "dsu_partition_db")
    ) {
      create(view, s"SELECT id, p FROM $raw")
    }
    spark.sql(s"DELETE FROM $raw WHERE p = 1")
    guarded(view)
    spark.sql("SELECT * FROM VALUES (3,3),(3,3),(4,3) AS t(id,p)").writeTo(raw).overwritePartitions()
    guarded(view).getString(5) shouldBe "incremental_executed"
    assertMvCorrect(view, "SELECT * FROM VALUES (1,1),(2,2),(3,3),(3,3),(4,3) AS t(id,p)")
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.SkipOnResetKey -> "fail")) {
      spark.sql(s"INSERT OVERWRITE TABLE $raw PARTITION (p = 4) SELECT 5")
      guarded(view).getString(5) shouldBe "incremental_executed"
      spark.sql("SELECT * FROM VALUES (20,2),(60,6) AS t(id,p)").writeTo(raw).overwritePartitions()
      guarded(view).getString(6) shouldBe "skip_change_commits"
      spark.sql(s"INSERT INTO $raw VALUES (7,7)")
      guarded(view).getString(5) shouldBe "incremental_executed"
      assertMvCorrect(view, "SELECT * FROM VALUES (1,1),(2,2),(3,3),(3,3),(4,3),(5,4),(7,7) AS t(id,p)")
    }
  }

  it("replays a whole partitioned reload once or refuses before publishing a skipping cut") {
    val raw = "dsu_reload_source"
    spark.sql(
      s"CREATE TABLE $raw (id INT, p STRING) USING DELTA PARTITIONED BY (p) " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    sql(s"INSERT INTO $raw VALUES (1,'x'),(2,'y')")
    val views = for (mode <- Seq("cdf", "log"); skip <- Seq(false, true)) yield {
      val view = s"dsu_reload_${mode}_$skip"
      create(view, s"SELECT id, p FROM $raw WITH ('changeFeedMode'='$mode','skipChangeCommits'='$skip')")
      val id      = spark.sessionState.sqlParser.parseTableIdentifier(view)
      val before  = MvCatalog.lookup(spark, id).get.changeWatermarks
      val version = mvDataVersion(view)
      def check(reload: Boolean): Unit = withClue(s"$view reload=$reload: ") {
        if (skip && io.delta.VERSION != "4.2.0") {
          intercept[IllegalArgumentException](guarded(view)).getMessage should include(
            "Ambiguous partitioned Delta overwrite"
          )
          mvDataVersion(view) shouldBe version
          MvCatalog.lookup(spark, id).get.changeWatermarks shouldBe before
          assertMvCorrect(view, "SELECT * FROM VALUES (1,'x'),(2,'y') AS t(id,p)")
        } else {
          val row = guarded(view)
          if (reload) row.getString(6) shouldBe "whole_source_overwrite"
          else row.getString(5) shouldBe "incremental_executed"
          assertMvCorrect(view, s"SELECT * FROM $raw")
          val current = mvDataVersion(view)
          guarded(view).getString(5) shouldBe "no_pending_deltas"
          mvDataVersion(view) shouldBe current
        }
      }
      check _
    }
    sql(s"INSERT OVERWRITE TABLE $raw VALUES (101,'x'),(101,'x'),(102,'y')")
    views.foreach(_(true))
    sql(s"INSERT INTO $raw VALUES (900,'y')")
    views.foreach(_(false))
  }

  it("refuses contradictory source policies, unavailable feeds and managed aliases before publication") {
    val table = "dsu_guard_src"
    val mv    = "dsu_guard_mv"
    spark.sql(s"CREATE TABLE $table (k INT) USING DELTA")
    Seq(
      "'changeFeedMode'='snapshot'",
      "'skipChangeCommits'='true'",
      "'changeFeedMode'='log','skipChangeCommits'='yes'",
      "'changeFeedMode'='log','ignoreDeletes'='true'",
      "'changeFeedMode'='log','CHANGEFEEDMODE'='cdf'"
    ).foreach { option =>
      intercept[ParseException](create(mv, s"SELECT * FROM $table WITH ($option)"))
    }
    intercept[DeltaInputs.ChangeFeedDisabled](create(mv, s"SELECT * FROM $table $cdf"))
    intercept[IllegalArgumentException](create(mv, s"SELECT a.k FROM $table $log a JOIN $table $exact b ON a.k=b.k"))
    create(mv, s"SELECT k FROM $table $log")
    sql(s"CREATE VIEW dsu_guard_alias AS SELECT k FROM $mv")
    intercept[IllegalArgumentException](create("dsu_invalid", s"SELECT * FROM dsu_guard_alias $log"))
    val id     = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    val before = MvCatalog.lookup(spark, id).get
    sql(s"DROP TABLE $table")
    spark.sql(s"CREATE TABLE $table (k INT) USING DELTA")
    intercept[IllegalArgumentException](guarded(mv))
    MvCatalog.lookup(spark, id).get.changeWatermarks shouldBe before.changeWatermarks
  }

  it("does not transfer an annotated CTE reference to a same-named physical UNION arm") {
    sql("CREATE TABLE dsu_shadow (id INT) USING DELTA")
    sql("CREATE TABLE dsu_other (id INT) USING DELTA")
    val hidden = s"WITH dsu_shadow AS (SELECT id FROM dsu_other) SELECT id FROM DSU_SHADOW $log " +
      "UNION ALL SELECT id FROM default.dsu_shadow"
    val statement = s"CREATE MATERIALIZED VIEW dsu_bad_scope REFRESH POLICY INCREMENTAL STRICT AS $hidden"
    intercept[ParseException](DeltaInputPlan.explain(spark, statement)).getMessage should include("CTE reference")
    intercept[ParseException](sql(statement))
    spark.catalog.tableExists("dsu_bad_scope") shouldBe false

    sql("INSERT INTO dsu_shadow VALUES (1)")
    create("dsu_bound_scope", s"WITH dsu_shadow AS (SELECT id FROM dsu_shadow $log) SELECT id FROM dsu_shadow")
    sql("DELETE FROM dsu_shadow WHERE id=1")
    guarded("dsu_bound_scope").getString(6) shouldBe "skip_change_commits"
    assertMvCorrect("dsu_bound_scope", "SELECT 1 AS id")
  }

  it("records exact managed cuts only for the mixed subscription and preserves legacy managed-only evidence") {
    val raw    = "dsu_wire_events"
    val parent = "dsu_wire_parent"
    val plain  = "dsu_wire_plain"
    val mixed  = "dsu_wire_mix"
    val mapper = new ObjectMapper()
    spark.sql(s"CREATE TABLE $raw (id INT) USING DELTA")
    sql(s"INSERT INTO $raw VALUES (1)")
    create(parent, s"SELECT id FROM $raw $exact")
    create(plain, s"SELECT id FROM $parent")
    create(mixed, s"SELECT id FROM $raw $log UNION ALL SELECT id FROM $parent")
    def check(view: String, refresh: Option[String]): Unit = {
      val id     = refresh.getOrElse(RefreshEvidence.createRefreshId(spark, view))
      val node   = mapper.readTree(RefreshEvidence.evidence(spark, view, id))
      val source = node.get("sources").elements().asScala.find(_.get("name").asText().endsWith(parent)).get
      val fields = Set("name", "path", "table_id", "version", "tracked", "binding")
      if (view == plain) {
        source.fieldNames().asScala.toSet shouldBe fields
        source.get("binding").asText() shouldBe (if (refresh.isEmpty) "exact" else "consumed")
      } else {
        source.fieldNames().asScala.toSet shouldBe fields ++ Set(
          "managed",
          "change_feed_mode",
          "skip_change_commits",
          "start_version",
          "baseline_version",
          "source_signature",
          "accepted_ranges",
          "skipped_ranges",
          "maintenance_ranges",
          "overwrites"
        )
        source.get("managed").asBoolean() shouldBe true
        source.get("binding").asText() shouldBe "exact"
        source.get("change_feed_mode").asText() shouldBe "cdf"
        source.get("skip_change_commits").asBoolean() shouldBe false
        source.get("skipped_ranges").size() shouldBe 0
        source.get("accepted_ranges").size() shouldBe refresh.size
      }
    }
    Seq(plain, mixed).foreach(check(_, None))
    sql(s"UPDATE $raw SET id = 2")
    guarded(parent)
    Seq(plain, mixed).foreach(view => check(view, Some(guarded(view).getString(4))))
    assertMvCorrect(plain, "SELECT 2 AS id")
    assertMvCorrect(mixed, "SELECT * FROM VALUES (1),(2) AS t(id)")
  }

  it("consumes a signed net-zero interval once without advancing the output or claiming a repair") {
    val src = "dsu_net_source"
    val mv  = "dsu_net_zero"
    sql(s"CREATE TABLE $src (id INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1)")
    create(mv, s"SELECT * FROM $src $cdf")
    val before = mvDataVersion(mv)
    sql(s"INSERT INTO $src VALUES (2),(2)")
    sql(s"DELETE FROM $src WHERE id = 2")
    val receipt = guarded(mv)
    receipt.getString(5) shouldBe "cdf_net_zero_skip"
    receipt.isNullAt(6) shouldBe true
    mvDataVersion(mv) shouldBe before
    guarded(mv).getString(5) shouldBe "no_pending_deltas"
    sql(s"INSERT INTO $src VALUES (2)")
    guarded(mv)
    assertMvCorrect(mv, s"SELECT * FROM $src")
  }

  it("rebaselines at a whole-source overwrite after the files it replaced expire") {
    def files(table: String): Set[File] =
      new File(spark.sessionState.catalog.getTableMetadata(TableIdentifier(table)).location)
        .listFiles()
        .filter(file => file.isFile && file.getName.endsWith(".parquet"))
        .map(_.getCanonicalFile)
        .toSet
    def live(table: String): Set[File] =
      spark.table(table).inputFiles.map(path => new File(new URI(path)).getCanonicalFile).toSet
    def expire(expired: Set[File]): Unit = {
      expired should not be empty
      expired.foreach(file => Files.delete(file.toPath))
    }
    for (
      mode <- Seq("cdf", "log"); (label, replaced) <- Seq("append" -> "INSERT INTO", "reset" -> "INSERT OVERWRITE")
    ) {
      val raw = s"dsu_expired_${mode}_$label"
      val mv  = s"${raw}_mv"
      sql(s"CREATE TABLE $raw (id INT, g STRING) USING DELTA")
      sql(s"INSERT INTO $raw VALUES (1,'x'),(2,'y')")
      create(mv, s"SELECT id, g FROM $raw WITH ('changeFeedMode'='$mode', 'skipChangeCommits'='true')")
      sql(s"$replaced $raw VALUES (7,'r'),(8,'r')")
      val superseded = files(raw)
      sql(s"INSERT OVERWRITE TABLE $raw VALUES (3,'b'),(4,'b')")
      files(raw) -- live(raw) shouldBe superseded
      expire(superseded)
      val receipt = guarded(mv)
      receipt.getString(5) shouldBe "correctness_repair_executed"
      receipt.getString(6) shouldBe "whole_source_overwrite"
      assertMvCorrect(mv, s"SELECT id, g FROM $raw")
      guarded(mv).getString(5) shouldBe "no_pending_deltas"

      // A skipped update after the last reset leaves that reset snapshot as the logical input.
      sql(s"INSERT OVERWRITE TABLE $raw VALUES (5,'c')")
      val reset = live(raw)
      sql(s"UPDATE $raw SET g = 'd' WHERE id = 5")
      live(raw).intersect(reset) shouldBe empty
      expire(reset)
      val refused = intercept[Exception](guarded(mv))
      Iterator
        .iterate[Throwable](refused)(_.getCause)
        .takeWhile(_ != null)
        .exists(_.isInstanceOf[FileNotFoundException]) shouldBe true
      assertMvCorrect(mv, "SELECT * FROM VALUES (3,'b'),(4,'b') AS t(id,g)")
    }
  }
}
