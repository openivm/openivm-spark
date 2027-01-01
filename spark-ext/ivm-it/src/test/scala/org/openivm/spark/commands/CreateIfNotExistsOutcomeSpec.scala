package org.openivm.spark.commands

import java.io.File

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.openivm.spark.telemetry.OpenIvmTelemetryContract

class CreateIfNotExistsOutcomeSpec extends IvmParitySpecBase("create-if-not-exists-outcome") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey        -> "true"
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
    properties.foreach { case (name, value) => spark.sparkContext.setLocalProperty(name, value) }
    try
      MvCommandHelper.withSessionConf(spark, Map(FeatureGate.TelemetryUriKey -> root.toURI.toString)) {
        val result = create(view, query)
        result -> new File(root, "completed/v1")
          .listFiles()
          .toSeq
          .filter(_.getName.endsWith(".json"))
          .map(file => json.readTree(file))
      }
    finally properties.keys.foreach(spark.sparkContext.setLocalProperty(_, null))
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
      val pending = MvCommandHelper.withSessionConf(spark, Map(FeatureGate.ProfileRefreshKey -> "false")) {
        create(view, query)
      }
      pending.toSeq shouldBe Seq(null, "create_already_exists", null)
      meta(view).changeWatermarks shouldBe before.changeWatermarks
      mvDataVersion(view) shouldBe version
      assertMvCorrect(view, oracle.replace(source, s"$source VERSION AS OF $consumed"))
      sql(s"INSERT INTO $source VALUES (2,40)")
      expireUnreadCommit(source, consumed)
      intercept[Exception](refreshMv(view))
      meta(view).changeWatermarks shouldBe before.changeWatermarks
      mvDataVersion(view) shouldBe version

      val (result, exported) = createWithTelemetry(view, query, s"$view-rebuilt")
      result.getAs[String]("outcome") shouldBe "full_refresh_executed"
      val id     = result.getAs[String]("refresh_id")
      val reason = result.getAs[String]("reason")
      id should not be null
      id should not include "_create_mv_"
      reason should not be empty
      exported.map(_.path("operation").asText()).sorted shouldBe Seq("create", "refresh")
      exported.foreach { span =>
        span.path("outcome").asText() shouldBe "full_refresh_executed"
        if (span.path("operation").asText() == "create")
          span.path("reconciled_refresh_id").asText() shouldBe id
        else span.has("reconciled_refresh_id") shouldBe false
      }
      val evidence = json.readTree(RefreshEvidence.evidence(spark, view, id))
      evidence.path("operation").asText() shouldBe "refresh"
      evidence.path("refresh_id").asText() shouldBe id
      evidence.path("outcome").asText() shouldBe result.getAs[String]("outcome")
      evidence.path("reason").asText() shouldBe reason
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
      noOp.toSeq shouldBe Seq(null, "create_already_exists", null)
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

}
