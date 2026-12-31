package org.openivm.spark.commands

import java.io.File

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog, RefreshPolicy, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.openivm.spark.telemetry.OpenIvmTelemetryContract

class CreateIfNotExistsOutcomeSpec extends IvmParitySpecBase("create-if-not-exists-outcome") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey        -> "true",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val hash = "0123456789abcdef0123456789abcdef"
  private val json = new ObjectMapper()

  private def meta(view: String) = MvCatalog.lookup(spark, TableIdentifier(view)).get

  private def create(view: String, query: String): Row =
    sql(
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view " +
        s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).head()

  private def createWithTelemetry(view: String, query: String, request: String): (Row, Seq[JsonNode]) = {
    val root = new File(warehouseDir, s"telemetry-$request")
    val properties = Map(
      OpenIvmTelemetryContract.CampaignIdProperty  -> "cine-outcomes",
      OpenIvmTelemetryContract.RequestIdProperty   -> request,
      OpenIvmTelemetryContract.CorrelationProperty -> request,
      OpenIvmTelemetryContract.DbtNodeIdProperty   -> s"model.$view",
      OpenIvmTelemetryContract.PhaseProperty       -> "full"
    )
    val sc       = spark.sparkContext
    val previous = properties.keys.map(name => name -> sc.getLocalProperty(name)).toMap
    val result =
      try {
        properties.foreach { case (name, value) => sc.setLocalProperty(name, value) }
        MvCommandHelper.withSessionConf(spark, Map(FeatureGate.TelemetryUriKey -> root.toURI.toString)) {
          create(view, query)
        }
      } finally previous.foreach { case (name, value) => sc.setLocalProperty(name, value) }
    val completed = new File(new File(root, "completed"), "v1")
    val spans = Option(completed.listFiles()).toSeq.flatten
      .filter(file => file.isFile && file.getName.endsWith(".json"))
      .map(file => json.readTree(file))
    result -> spans
  }

  private def expireUnreadCommit(source: String, consumed: Long): Unit = {
    val snapshot  = DeltaTableVersion.requireSnapshot(spark, source)
    val directory = new File(snapshot.deltaLog.logPath.toUri)
    snapshot.version should be > (consumed + 1L)
    directory.listFiles().exists(_.getName.startsWith(f"${snapshot.version}%020d.checkpoint")) shouldBe true
    new File(directory, f"${consumed + 1L}%020d.json").delete() shouldBe true
    DeltaLog.clearCache()
    DeltaTableVersion.requireLatest(spark, source) shouldBe snapshot.version
  }

  for (shape <- Seq("log_window", "cdf_aggregate")) {
    it(s"reports the inner rebuild of a strict $shape restatement and leaves the next restatement a no-op") {
      val source = s"cineo_${shape}_source"
      val view   = s"cineo_${shape}_view"
      sql(
        s"CREATE TABLE $source (k INT, v INT) USING DELTA TBLPROPERTIES ('delta.checkpointInterval'='1')"
      )
      sql(s"INSERT INTO $source VALUES (1,10), (2,20)")
      val oracle =
        if (shape == "log_window")
          s"SELECT k, v, SUM(v) OVER (PARTITION BY k ORDER BY v ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS s FROM $source"
        else s"SELECT k, SUM(v) AS s, COUNT(*) AS n FROM $source GROUP BY k"
      val query =
        if (shape == "log_window")
          oracle.replace(source, s"$source WITH ('changeFeedMode'='log','skipChangeCommits'='false')")
        else oracle
      create(view, query).getAs[String]("outcome") shouldBe "create_executed"
      val consumed = DeltaTableVersion.requireLatest(spark, source)
      val before   = meta(view)
      val version  = mvDataVersion(view)
      sql(s"INSERT INTO $source VALUES (1,30)")
      sql(s"INSERT INTO $source VALUES (2,40)")
      expireUnreadCommit(source, consumed)
      intercept[Exception](refreshMv(view))
      meta(view).changeWatermarks shouldBe before.changeWatermarks
      mvDataVersion(view) shouldBe version

      RefreshProfileCatalog.removeAll(spark)
      val (result, exported) = createWithTelemetry(view, query, s"$view-rebuilt")
      result.getAs[String]("outcome") shouldBe "full_refresh_executed"
      val id     = result.getAs[String]("refresh_id")
      val reason = result.getAs[String]("reason")
      id should not be null
      id should not include "_create_mv_"
      reason should not be null
      reason should not be empty
      val createSpans = exported.filter(_.path("operation").asText() == "create")
      createSpans should have size 1
      val createSpan = createSpans.head
      createSpan.path("outcome").asText() shouldBe "full_refresh_executed"
      createSpan.path("reconciled_refresh_id").asText() shouldBe id
      OpenIvmTelemetryContract.W6RequiredSuccessFields.foreach { field =>
        withClue(s"$field: ") { createSpan.hasNonNull(field) shouldBe true }
      }
      createSpan.path("source_versions").size() should be > 0
      val refreshSpans = exported.filter(_.path("operation").asText() == "refresh")
      refreshSpans should have size 1
      refreshSpans.head.path("outcome").asText() shouldBe "full_refresh_executed"
      refreshSpans.head.has("reconciled_refresh_id") shouldBe false
      val evidence = json.readTree(RefreshEvidence.evidence(spark, view, id))
      evidence.path("operation").asText() shouldBe "refresh"
      evidence.path("refresh_id").asText() shouldBe id
      evidence.path("outcome").asText() shouldBe result.getAs[String]("outcome")
      evidence.path("reason").asText() shouldBe reason
      val spans = sql("SHOW OPENIVM REFRESH PROFILE")
        .collect()
        .filter(row => row.getAs[String]("view_name").endsWith(view))
      spans
        .filter(row => row.getAs[String]("refresh_id") == id && row.getAs[String]("step_name") == "query_span")
        .map(_.getAs[String]("detail").split(';').last)
        .toSeq shouldBe Seq("outcome=full_refresh_executed")
      spans
        .filter(row =>
          row.getAs[String]("refresh_id").contains("_create_mv_") && row.getAs[String]("step_name") == "query_span"
        )
        .map(_.getAs[String]("detail").split(';').last)
        .toSeq shouldBe Seq("outcome=full_refresh_executed")
      spans
        .filter(_.getAs[String]("step_name") == "create_reconciled_refresh")
        .map(_.getAs[String]("detail"))
        .toSeq shouldBe Seq(s"refresh_id=$id;outcome=full_refresh_executed;reason=$reason")
      mvDataVersion(view) should be > version
      meta(view).refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
      assertMvCorrect(view, oracle)

      val resumed                   = meta(view)
      val rebuilt                   = mvDataVersion(view)
      val (replayed, replayedSpans) = createWithTelemetry(view, query, s"$view-rebuilt")
      replayed.getAs[String]("outcome") shouldBe "create_already_exists"
      replayedSpans.toSet shouldBe exported.toSet
      mvDataVersion(view) shouldBe rebuilt
      val (noOp, noOpSpans) = createWithTelemetry(view, query, s"$view-noop")
      noOp.getAs[String]("outcome") shouldBe "create_already_exists"
      noOp.getAs[String]("refresh_id") shouldBe null
      noOp.getAs[String]("reason") shouldBe null
      noOpSpans should have size 1
      noOpSpans.head.path("operation").asText() shouldBe "create"
      noOpSpans.head.path("outcome").asText() shouldBe "create_already_exists"
      noOpSpans.head.has("reconciled_refresh_id") shouldBe false
      meta(view).changeWatermarks shouldBe resumed.changeWatermarks
      meta(view).refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
      mvDataVersion(view) shouldBe rebuilt
      val refreshed = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      refreshed.getAs[String]("outcome") shouldBe "no_pending_deltas"
      mvDataVersion(view) shouldBe rebuilt
      assertMvCorrect(view, oracle)
    }
  }

  it("keeps an ordinary restatement a no-op with pending input rows and telemetry disabled") {
    val source = "cineo_pending_source"
    val view   = "cineo_pending_view"
    sql(s"CREATE TABLE $source (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1,10)")
    val query = s"SELECT k, SUM(v) AS s, COUNT(*) AS n FROM $source GROUP BY k"
    create(view, query)
    val before  = meta(view)
    val version = mvDataVersion(view)
    sql(s"INSERT INTO $source VALUES (1,20)")
    val result = MvCommandHelper.withSessionConf(spark, Map(FeatureGate.ProfileRefreshKey -> "false")) {
      create(view, query)
    }
    result.getAs[String]("outcome") shouldBe "create_already_exists"
    result.getAs[String]("refresh_id") shouldBe null
    result.getAs[String]("reason") shouldBe null
    meta(view).changeWatermarks shouldBe before.changeWatermarks
    mvDataVersion(view) shouldBe version
    assertMvCorrect(view, "SELECT 1 AS k, CAST(10 AS BIGINT) AS s, CAST(1 AS BIGINT) AS n")
    refreshMv(view)
    assertMvCorrect(view, query)
  }
}
