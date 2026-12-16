package org.openivm.spark.common.rocksdb

import java.io.File

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.execution.LogicalRDD
import org.openivm.spark.commands.{
  CommandConcurrencyInjection,
  DeltaInputPlan,
  MaterializedViewLifecycle,
  RefreshEvidence
}
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class RetainedDeltaRecoverySpec extends IvmParitySpecBase("retained-delta-recovery") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StrictRepairEnabledKey   -> "true"
  )

  private val hash    = "20e295026e2a1f39c3916b6fa67fa374"
  private val options = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
  private val json    = new ObjectMapper()

  private def create(name: String, body: String): Unit = {
    sql(
      s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $body"
    ).collect()
  }
  private def guarded(name: String) =
    sql(s"REFRESH MATERIALIZED VIEW $name EXPECT QUERY HASH '$hash' IF EXISTS").head()

  it("republishes an approved refresh after sync fails without applying newly arrived rows in its retry") {
    val src = "rdr_observer_source"
    val mv  = "rdr_observer"
    spark.sql(s"CREATE TABLE $src (k INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1)")
    create(mv, s"SELECT k FROM $src $options")
    sql(s"INSERT INTO $src VALUES (2)")
    val statement = s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS"
    val plan      = json.readTree(DeltaInputPlan.explain(spark, statement))
    val ticket    = DeltaInputPlan.approve(spark, statement, plan.get("approval_sha256").asText())
    try {
      OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() =>
        throw new java.io.IOException("injected before sync")
      )
      try {
        val failure = intercept[Exception](spark.sql(statement).collect())
        Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).map(_.getMessage).toList should contain(
          "injected before sync"
        )
      } finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
      val written = mvDataVersion(mv)
      sql(s"INSERT INTO $src VALUES (3)")
      spark.sql(statement).head().getString(5) shouldBe "incremental_executed"
      mvDataVersion(mv) shouldBe written
      intercept[IllegalArgumentException](spark.sql(statement))
      assertMvCorrect(mv, "SELECT * FROM VALUES (1),(2) AS t(k)")
    } finally DeltaInputPlan.release(spark, ticket)
    guarded(mv).getString(5) shouldBe "incremental_executed"
    assertMvCorrect(mv, s"SELECT * FROM $src")
  }

  it("replays the projected accepted bag, not the raw table or MV, after vacuum and state restore") {
    val src = "rdr_history"
    val mv  = "rdr_rollup"
    spark.sql(s"CREATE TABLE $src (k INT, v BIGINT, ignored STRING) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,3,'x'),(1,3,'x'),(2,NULL,'y')")
    create(mv, s"SELECT k, SUM(v) AS total, COUNT(*) AS n FROM $src $options GROUP BY k")
    val created = RefreshEvidence.createRefreshId(spark, mv)
    sql(s"DELETE FROM $src WHERE k=1")
    val skipped = guarded(mv).getString(4)
    sql(s"INSERT INTO $src VALUES (1,4,'z')")
    val last = guarded(mv).getString(4)
    assertMvCorrect(mv, "SELECT * FROM VALUES (1,10L,3L),(2,NULL,1L) AS t(k,total,n)")

    val vacuum = spark.newSession()
    vacuum.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    vacuum.sql(s"VACUUM $src RETAIN 0 HOURS").collect()
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()
    Seq(created, skipped, last).foreach { id =>
      val source = json.readTree(RefreshEvidence.evidence(spark, mv, id)).get("sources").get(0)
      source.get("retained_columns").toString shouldBe """["k","v"]"""
      val replay = RefreshEvidence.expected(spark, mv, id)
      val leaf   = replay.queryExecution.analyzed.collect { case r: LogicalRDD => r }.head
      leaf.rdd.name shouldBe source.get("retained_scan").asText()
      RefreshEvidence.verifyRetainedInput(spark, mv, id, source.get("name").asText(), leaf.rdd) shouldBe true
      RefreshEvidence.verifyRetainedInput(
        spark,
        mv,
        id,
        source.get("name").asText(),
        spark.sparkContext.emptyRDD[Int]
      ) shouldBe false
      val actual = RefreshEvidence.actual(spark, mv, id)
      actual.exceptAll(replay).count() shouldBe 0L
      replay.exceptAll(actual).count() shouldBe 0L
    }
    sql(s"INSERT INTO $src VALUES (1,5,'w')")
    guarded(mv).getString(5) shouldBe "incremental_executed"
    assertMvCorrect(mv, "SELECT * FROM VALUES (1,15L,4L),(2,NULL,1L) AS t(k,total,n)")
  }

  it("recovers exactly the interrupted transaction without replaying its rows or consuming later commits") {
    val src = "rdr_publish"
    val mv  = "rdr_resume"
    spark.sql(s"CREATE TABLE $src (k INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1)")
    create(mv, s"SELECT k FROM $src $options")
    val initial = MvCatalog.lookup(spark, TableIdentifier(mv)).get
    val source  = initial.sourceTables.head
    sql(s"INSERT INTO $src VALUES (2),(2)")
    val failed = intercept[IllegalStateException] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize(
        throw new IllegalStateException("injected publication failure")
      ) {
        guarded(mv)
      }
    }
    failed.getMessage should include("injected publication failure")
    CdfWatermarkCatalog.get(spark, mv, source) shouldBe Some(1L)
    val written = mvDataVersion(mv)
    OpenIvmRocksDBRegistry.closeAll()
    sql(s"INSERT INTO $src VALUES (3)")
    guarded(mv).getString(5) shouldBe "incremental_executed"
    mvDataVersion(mv) shouldBe written
    assertMvCorrect(mv, "SELECT * FROM VALUES (1),(2),(2) AS t(k)")
    CdfWatermarkCatalog.get(spark, mv, source) shouldBe Some(2L)
    guarded(mv).getString(5) shouldBe "incremental_executed"
    assertMvCorrect(mv, s"SELECT k FROM $src")
    guarded(mv).getString(5) shouldBe "no_pending_deltas"
    spark.sql(s"INSERT INTO delta.`${initial.location}` VALUES (42)")
    intercept[IllegalStateException](guarded(mv)).getMessage should include("state lag")
    CdfWatermarkCatalog.get(spark, mv, source) shouldBe Some(3L)
  }

  it("pins an accepted end before the next append and refuses settings drift even on an overwrite") {
    val src = "rdr_cut_src"
    val mv  = "rdr_cut_mv"
    spark.sql(s"CREATE TABLE $src (id INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1)")
    create(mv, s"SELECT id FROM $src $options")
    sql(s"INSERT INTO $src VALUES (2)")
    CommandConcurrencyInjection.withAfterRefreshCollect(sql(s"INSERT INTO $src VALUES (3)").collect()) {
      guarded(mv)
    }
    assertMvCorrect(mv, "SELECT * FROM VALUES (1),(2) AS t(id)")
    guarded(mv)
    assertMvCorrect(mv, s"SELECT id FROM $src")
    sql(s"INSERT OVERWRITE TABLE $src VALUES (4)")
    val key  = "spark.sql.session.timeZone"
    val zone = spark.conf.get(key)
    spark.conf.set(key, if (zone == "America/New_York") "UTC" else "America/New_York")
    try intercept[IllegalArgumentException](guarded(mv)).getMessage should include("settings changed")
    finally spark.conf.set(key, zone)
    assertMvCorrect(mv, "SELECT * FROM VALUES (1),(2),(3) AS t(id)")
    guarded(mv).getString(6) shouldBe "whole_source_overwrite"
    assertMvCorrect(mv, s"SELECT id FROM $src")
  }
}
