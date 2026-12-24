package org.openivm.spark.parity

import org.apache.spark.sql.Row
import org.openivm.spark.commands.CommandConcurrencyInjection
import org.openivm.spark.common.{
  BatchVerdict,
  CdfChangePropagation,
  CdfWatermarkCatalog,
  ChangeWatermark,
  DeltaCommitClassifier,
  FeatureGate,
  MvCatalog,
  RefreshProfileCatalog,
  RefreshSqlLogAsyncFlusher,
  RefreshSqlLogCatalog,
  RefreshTypeCode
}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParitySpecBase}

class WindowReplacementCdfSpec extends IvmParitySpecBase("window-replacement-cdf") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.WindowSinglePassReplaceEnabledKey -> "true",
    FeatureGate.QueryLogEnabledKey                -> "true",
    FeatureGate.ProfileRefreshKey                 -> "true",
    FeatureGate.GroupedWindowStateEnabledKey      -> "false"
  )

  private def metadata(view: String) = {
    val id = spark.sessionState.sqlParser.parseTableIdentifier(view)
    MvCatalog.lookup(spark, id).getOrElse(fail(s"Missing MV metadata for $view"))
  }

  private def queryLog(view: String) = {
    RefreshSqlLogAsyncFlusher.awaitQuiescence(30000L) shouldBe true
    RefreshSqlLogCatalog.scanAll(spark).filter(row => row.mode == "refresh" && row.viewName.split('.').last == view)
  }

  it("keeps a marked global window overwrite incremental but rebaselines an ordinary replacement") {
    val upstream   = "wrcdf_rank"
    val downstream = "wrcdf_consumer"
    val rankQuery = "SELECT region, total, DENSE_RANK() OVER (ORDER BY total DESC) AS region_rank " +
      "FROM (SELECT region, SUM(amount) AS total FROM wrcdf_sales GROUP BY region) t"
    val consumerQuery = s"SELECT region, total, region_rank FROM $upstream"

    sql("CREATE TABLE wrcdf_sales(id INT, region STRING, amount INT) USING DELTA")
    sql("INSERT INTO wrcdf_sales VALUES (1, 'east', 10), (2, 'east', 20), (3, 'west', 15)")
    sql(s"CREATE MATERIALIZED VIEW $upstream AS $rankQuery")
    sql(s"CREATE MATERIALIZED VIEW $downstream AS $consumerQuery")
    metadata(upstream).refreshType shouldBe RefreshTypeCode.WindowPartition
    metadata(downstream).refreshType shouldBe RefreshTypeCode.SimpleProjection
    val upstreamBefore   = mvDataVersion(upstream)
    val downstreamBefore = mvDataVersion(downstream)

    sql("INSERT INTO wrcdf_sales VALUES (4, 'west', 35), (5, 'north', 30)")
    refreshMv(upstream)
    val upstreamLog = queryLog(upstream)
    val replaces    = upstreamLog.filter(_.stmtKind == "replace_where_overwrite")
    replaces.size shouldBe 1
    replaces.head.sqlText should startWith("INSERT INTO")
    replaces.head.sqlText should include("REPLACE WHERE true")
    upstreamLog.exists(_.category == "full_refresh_stmt") shouldBe false

    val path       = mvDataLocation(upstream)
    val commit     = sql(s"DESCRIBE HISTORY delta.`$path` LIMIT 1").head()
    val version    = commit.getAs[Long]("version")
    val operation  = commit.getAs[String]("operation")
    val parameters = commit.getAs[Map[String, String]]("operationParameters")
    val verdict    = DeltaCommitClassifier.classify(spark, path, upstreamBefore)
    version shouldBe upstreamBefore + 1L
    operation shouldBe "WRITE"
    parameters.get("mode") shouldBe Some("Overwrite")
    Seq("predicate", "replaceWhere", "partitionPredicate").flatMap(parameters.get).foreach { predicate =>
      Set("", "[]", "true") should contain(predicate)
    }
    DeltaCommitClassifier.marker(commit.getAs[String]("userMetadata")) shouldBe DeltaCommitClassifier.WindowCdfCommit
    verdict shouldBe BatchVerdict.Mutating
    val changes = sql(
      s"SELECT _change_type, region, total, region_rank FROM table_changes_by_path('$path', $version, $version)"
    )
    changes.collect().toSeq should contain theSameElementsAs Seq(
      Row("delete", "east", 30L, 1),
      Row("delete", "west", 15L, 2),
      Row("insert", "west", 50L, 1),
      Row("insert", "east", 30L, 2),
      Row("insert", "north", 30L, 2)
    )

    refreshMv(downstream)
    queryLog(downstream).exists(_.category == "full_refresh_stmt") shouldBe false
    mvDataVersion(downstream) shouldBe downstreamBefore + 1L
    metadata(downstream).refreshType shouldBe RefreshTypeCode.SimpleProjection
    assertMvCorrect(upstream, rankQuery)
    assertMvCorrect(downstream, rankQuery)

    val sourceBeforeOverwrite = DeltaCommitClassifier.latestVersion(spark, "wrcdf_sales")
    sql("INSERT OVERWRITE TABLE wrcdf_sales SELECT 6, 'south', 7")
    DeltaCommitClassifier.classify(spark, "wrcdf_sales", sourceBeforeOverwrite) shouldBe BatchVerdict.Replace
    RefreshSqlLogCatalog.removeAll(spark)
    refreshMv(upstream)
    queryLog(upstream).exists(_.category == "full_refresh_stmt") shouldBe true
    DeltaCommitClassifier.classify(spark, path, version) shouldBe BatchVerdict.Mutating
    refreshMv(downstream)
    queryLog(downstream).exists(_.category == "full_refresh_stmt") shouldBe false
    assertMvCorrect(upstream, rankQuery)
    assertMvCorrect(downstream, rankQuery)

    val beforeReplacement     = mvDataVersion(downstream)
    val parentBeforeOverwrite = mvDataVersion(upstream)
    sql(s"INSERT OVERWRITE TABLE delta.`$path` SELECT 'external', 11L, 1")
    DeltaCommitClassifier.classify(spark, path, parentBeforeOverwrite) shouldBe BatchVerdict.Replace
    val replacement = mvDataVersion(upstream)
    replacement shouldBe parentBeforeOverwrite + 1L
    intercept[IllegalStateException](refreshMv(downstream)).getMessage should include("does not acknowledge")
    mvDataVersion(downstream) shouldBe beforeReplacement

    // Publish only the parent's replacement. The reader must still classify it from its old watermark.
    metadata(upstream).lastVersion shouldBe parentBeforeOverwrite
    acknowledgeTarget(upstream)
    metadata(upstream).lastVersion shouldBe replacement
    RefreshSqlLogCatalog.removeAll(spark)
    refreshMv(downstream)
    val downstreamLog = queryLog(downstream)
    val writes        = downstreamLog.filter(_.category == "full_refresh_stmt")
    writes.map(_.stmtKind) shouldBe Seq("replace_where_writer")
    writes.head.sqlText should startWith(
      "DataFrameWriter.format(\"delta\").mode(\"overwrite\").option(\"replaceWhere\", \"true\")"
    )
    val reasons = RefreshProfileCatalog.scanAll(spark).collect {
      case row if row.refreshId == writes.head.refreshId && row.stepName == "full_refresh_decision" => row.detail
    }
    reasons shouldBe Seq("reason_code=replacement_or_unavailable_classifier;state_lag=false;cdf_rebaseline=false")
    mvDataVersion(downstream) shouldBe beforeReplacement + 1L
    metadata(downstream).refreshType shouldBe RefreshTypeCode.SimpleProjection

    assertMvCorrect(downstream, "SELECT 'external' AS region, 11L AS total, 1 AS region_rank")
  }

  it("replaces a duplicate and null-containing Delta row bag with one ON false MERGE commit") {
    val target = "wrcdf_merge_target"
    sql(
      s"CREATE TABLE $target (id INT, label STRING) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    sql(s"INSERT INTO $target VALUES (1, 'old'), (1, 'old'), (2, NULL), (NULL, NULL)")
    val before = DeltaCommitClassifier.latestVersion(spark, target)

    sql(
      s"MERGE INTO $target AS t USING (SELECT * FROM VALUES (3, 'new'), (3, 'new'), (2, NULL), " +
        "(NULL, 'new') AS incoming(id, label)) AS s ON false " +
        "WHEN NOT MATCHED THEN INSERT * WHEN NOT MATCHED BY SOURCE THEN DELETE"
    ).collect()
    val commit     = sql(s"DESCRIBE HISTORY $target LIMIT 1").head()
    val version    = commit.getAs[Long]("version")
    val operation  = commit.getAs[String]("operation")
    val parameters = commit.getAs[Map[String, String]]("operationParameters")
    version shouldBe before + 1L
    operation shouldBe "MERGE"
    parameters.get("predicate") shouldBe Some("[\"false\"]")
    DeltaCommitClassifier.classify(spark, target, before) shouldBe BatchVerdict.Mutating

    val cdf = sql(s"SELECT _change_type, id, label FROM table_changes('$target', $version, $version)")
    val expectedCdf = Seq(
      Row("delete", 1, "old"),
      Row("delete", 1, "old"),
      Row("delete", 2, null),
      Row("delete", null, null),
      Row("insert", 3, "new"),
      Row("insert", 3, "new"),
      Row("insert", 2, null),
      Row("insert", null, "new")
    )
    cdf.collect().toSeq should contain theSameElementsAs expectedCdf
    sql(s"SELECT id, label FROM $target").collect().toSeq should contain theSameElementsAs
      Seq(Row(3, "new"), Row(3, "new"), Row(2, null), Row(null, "new"))
  }

  it("refreshes grouped-window state and recovers a stale published watermark") {
    spark.conf.set(FeatureGate.GroupedWindowStateEnabledKey, "true")
    try {
      val upstream   = "wrcdf_group_rank"
      val downstream = "wrcdf_group_consumer"
      val query = "WITH grouped AS (SELECT k, COUNT(*) AS n, COUNT(DISTINCT v) AS d, SUM(v) AS s " +
        "FROM wrcdf_group_src GROUP BY k) " +
        "SELECT k, n, d, s, RANK() OVER (ORDER BY n DESC) AS r FROM grouped"
      sql("CREATE TABLE wrcdf_group_src(k BIGINT, v BIGINT) USING DELTA")
      sql("INSERT INTO wrcdf_group_src VALUES (1, 2), (1, 2), (2, 3)")
      sql(s"CREATE MATERIALIZED VIEW $upstream AS $query")
      sql(s"CREATE MATERIALIZED VIEW $downstream AS SELECT k, n, d, s, r FROM $upstream")
      val id = spark.sessionState.sqlParser.parseTableIdentifier(upstream)
      MvCatalog.lookup(spark, id).get.properties.contains("_ivm_grouped_window_input_v1") shouldBe true
      val metaBefore = MvCatalog.lookup(spark, id).get
      val watermarksBefore = metaBefore.sourceTables.map { source =>
        val initial = metaBefore.changeWatermarks(source).asInstanceOf[ChangeWatermark.DeltaVersion].version
        source -> CdfWatermarkCatalog.get(spark, upstream, source).getOrElse(initial)
      }.toMap
      sql("INSERT INTO wrcdf_group_src VALUES (1, 4), (3, 5)")
      RefreshSqlLogCatalog.removeAll(spark)
      refreshMv(upstream)
      val log = queryLog(upstream)
      log.exists(_.sqlText.contains("openivm_grouped_result_")) shouldBe true
      assertMvCorrect(upstream, query)
      refreshMv(downstream)
      queryLog(downstream).exists(_.category == "full_refresh_stmt") shouldBe false
      assertMvCorrect(downstream, query)

      MvCatalog.upsert(spark, metaBefore)
      CdfWatermarkCatalog.putAll(spark, upstream, watermarksBefore)
      RefreshSqlLogCatalog.removeAll(spark)
      refreshMv(upstream)
      queryLog(upstream).exists(_.category == "full_refresh_stmt") shouldBe false
      // The refresh the stale state lost marked its one write final, so the next refresh publishes that write rather
      // than restoring the recorded version: a reader of it never sees older rows (#389).
      val restores = sql(s"DESCRIBE HISTORY delta.`${mvDataLocation(upstream)}`")
        .collect()
        .filter(_.getAs[String]("operation") == "RESTORE")
      restores shouldBe empty
      MvCatalog.lookup(spark, id).get.lastVersion shouldBe mvDataVersion(upstream)
      assertMvCorrect(upstream, query)
      refreshMv(downstream)
      assertMvCorrect(downstream, query)
    } finally spark.conf.set(FeatureGate.GroupedWindowStateEnabledKey, "false")
  }

  it("keeps the normal write for a terminal window or a target without CDF") {
    Seq(false, true).foreach { consumer =>
      val suffix = if (consumer) "nocdf" else "terminal"
      val source = s"wrcdf_${suffix}_src"
      val view   = s"wrcdf_${suffix}_mv"
      val query  = s"SELECT id, DENSE_RANK() OVER (ORDER BY id) AS r FROM $source"
      sql(s"CREATE TABLE $source(id INT) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1), (2)")
      if (consumer) {
        // A legacy target without a feed must already be at its published version.
        val path = s"$warehouseDir/_ivm/views/default/$view"
        CommandConcurrencyInjection.withAfterCreateDataWrite {
          sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('delta.enableChangeDataFeed'='false')").collect()
        }(sql(s"CREATE MATERIALIZED VIEW default.$view AS $query").collect())
        CdfChangePropagation.tableHasCdf(spark, view) shouldBe false
        sql(s"CREATE MATERIALIZED VIEW wrcdf_nocdf_consumer REFRESH POLICY FULL AS SELECT id, r FROM $view")
      } else sql(s"CREATE MATERIALIZED VIEW $view AS $query")
      sql(s"INSERT INTO $source VALUES (3)")
      RefreshSqlLogCatalog.removeAll(spark)
      refreshMv(view)
      val log = queryLog(view)
      log.exists(row =>
        row.stmtKind == "replace_where_overwrite" && row.sqlText.contains("REPLACE WHERE true")
      ) shouldBe true
      assertMvCorrect(view, query)
      if (consumer) {
        refreshMv("wrcdf_nocdf_consumer")
        assertMvCorrect("wrcdf_nocdf_consumer", query)
      }
    }
  }
}

class WindowReplacementInterceptSpec extends IvmParitySpecBase("window-replacement-intercept") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.WindowSinglePassReplaceEnabledKey -> "true",
    FeatureGate.QueryLogEnabledKey                -> "true"
  )

  it("preserves intercept-mode signed propagation for a global window") {
    val source     = "wrint_src"
    val upstream   = "wrint_mv"
    val downstream = "wrint_consumer"
    val query      = s"SELECT id, DENSE_RANK() OVER (ORDER BY id) AS r FROM $source"
    sql(s"CREATE TABLE $source(id INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1), (2)")
    sql(s"CREATE MATERIALIZED VIEW $upstream AS $query")
    sql(s"CREATE MATERIALIZED VIEW $downstream AS SELECT id, r FROM $upstream")
    sql(s"INSERT INTO $source VALUES (3)")
    refreshMv(upstream)
    refreshMv(downstream)
    assertMvCorrect(upstream, query)
    assertMvCorrect(downstream, query)
  }
}
