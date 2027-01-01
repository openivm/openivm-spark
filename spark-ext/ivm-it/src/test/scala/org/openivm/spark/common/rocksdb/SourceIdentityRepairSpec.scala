package org.openivm.spark.common.rocksdb

import java.io.File

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.openivm.spark.commands.{
  CommandConcurrencyInjection,
  DeltaInputPlan,
  MaterializedViewLifecycle,
  RefreshEvidence
}
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshPolicy, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A change-feed source whose rows are replaced or that is recreated as a new Delta table. */
class SourceIdentityRepairSpec extends IvmParitySpecBase("source-identity-repair") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey        -> "true"
  )

  private val hash = "0c6f2a9e4b8d1f3a5c7e9b2d4f6a8c0e"
  private val json = new ObjectMapper()

  private def body(p: String): String =
    s"SELECT f.k, s.label, SUM(f.v) AS total, COUNT(*) AS n FROM ${p}_fact f JOIN ${p}_seed s ON f.k = s.k " +
      "GROUP BY f.k, s.label"

  private def create(p: String, policy: String): Unit = {
    sql(s"CREATE TABLE ${p}_fact (k INT, v BIGINT) USING DELTA")
    sql(s"CREATE TABLE ${p}_seed (k INT, label STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_fact VALUES (1, 10), (2, 20), (3, 30)")
    sql(s"INSERT INTO ${p}_seed VALUES (1, 'a'), (2, 'b')")
    sql(
      s"CREATE MATERIALIZED VIEW ${p}_mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$hash') " +
        s"REFRESH POLICY $policy AS ${body(p)}"
    ).collect()
    sql(s"INSERT INTO ${p}_fact VALUES (1, 1)")
    sql(s"INSERT INTO ${p}_seed VALUES (5, 'e')")
    sql(s"INSERT INTO ${p}_seed VALUES (6, 'f')")
    refreshMv(s"${p}_mv")
    assertMvCorrect(s"${p}_mv", body(p))
  }

  private def guarded(p: String) =
    sql(s"REFRESH MATERIALIZED VIEW ${p}_mv EXPECT QUERY HASH '$hash' IF EXISTS").head()

  /** Reserves a dispatch of `statement` under the scope DeltaInputPlan.explain proposes for its exact SQL. */
  private def approve(statement: String): String = {
    val plan = json.readTree(DeltaInputPlan.explain(spark, statement))
    plan.get("requires_scope").asBoolean() shouldBe true
    DeltaInputPlan.approve(spark, statement, plan.get("approval_sha256").asText())
  }

  private def withRepair[T](f: => T): T = {
    spark.conf.set(FeatureGate.StrictRepairEnabledKey, "true")
    try f
    finally spark.conf.unset(FeatureGate.StrictRepairEnabledKey)
  }

  private def latestEvidence(p: String): JsonNode =
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.stepName == RefreshEvidence.StepName)
      .sortBy(_.profileTimestamp.getTime)
      .map(row => json.readTree(row.detail))
      .filter(_.get("view").asText().split('.').last == s"${p}_mv")
      .last

  private def assertReplays(p: String, row: JsonNode): Unit = {
    val refreshId = row.get("refresh_id").asText()
    val actual    = RefreshEvidence.actual(spark, s"${p}_mv", refreshId)
    val columns   = actual.columns.toSeq
    val expected  = RefreshEvidence.expected(spark, s"${p}_mv", refreshId).select(columns.head, columns.tail: _*)
    expected.exceptAll(actual).count() shouldBe 0L
    actual.exceptAll(expected).count() shouldBe 0L
  }

  private def policy(p: String): RefreshPolicy =
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(s"${p}_mv"))
      .getOrElse(fail(s"Missing MV ${p}_mv"))
      .refreshPolicy

  /** Repairs a STRICT view after `replace` from the snapshot that includes a commit made during the repair,
    * and keeps the view incremental afterwards. The recreated source's versions restart below the version
    * the view consumed from the old table.
    */
  private def repairs(p: String, code: String, afterRepair: => Unit = ())(replace: => Unit): Unit = {
    create(p, "INCREMENTAL STRICT")
    replace
    sql(s"INSERT INTO ${p}_seed VALUES (3, 'c')")
    sql(s"INSERT INTO ${p}_fact VALUES (2, 2)")
    // Without the repair the view refuses and names the one statement that recovers it.
    val refused = intercept[Exception](guarded(p)).getMessage
    refused should include(s"Recompute it in place with REFRESH MATERIALIZED VIEW `${p}_mv` FULL")
    refused should not include "CREATE OR REPLACE"
    var fired = false
    val receipt = CommandConcurrencyInjection.withAfterRefreshCollect {
      if (!fired) {
        fired = true
        sql(s"INSERT INTO ${p}_fact VALUES (3, 300)")
      }
    }(withRepair(guarded(p)))
    fired shouldBe true
    receipt.getAs[String]("outcome") shouldBe "correctness_repair_executed"
    receipt.getAs[String]("reason") shouldBe s"strict_repair:$code"
    policy(p) shouldBe RefreshPolicy.IncrementalStrict
    val repaired = latestEvidence(p)
    repaired.get("outcome").asText() shouldBe "correctness_repair_executed"
    repaired.get("basis").asText() shouldBe RefreshEvidence.SnapshotBound
    assertReplays(p, repaired)
    assertMvCorrect(s"${p}_mv", body(p))
    afterRepair

    sql(s"INSERT INTO ${p}_seed VALUES (2, 'b2')")
    guarded(p).getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(s"${p}_mv", body(p))
    sql(s"INSERT INTO ${p}_seed VALUES (6, 'f2')")
    sql(s"INSERT INTO ${p}_fact VALUES (1, 5)")
    guarded(p).getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(s"${p}_mv", body(p))
  }

  it("recomputes a dropped and recreated source instead of applying the new table's change rows") {
    val p = "srp_auto"
    create(p, "INCREMENTAL")
    sql(s"DROP TABLE ${p}_seed")
    sql(s"CREATE TABLE ${p}_seed (k INT, label STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_seed VALUES (1, 'a2'), (3, 'c')")
    sql(s"INSERT INTO ${p}_fact VALUES (2, 2)")
    guarded(p).getAs[String]("reason") shouldBe "cdf_rebaseline"
    assertMvCorrect(s"${p}_mv", body(p))
    sql(s"INSERT INTO ${p}_seed VALUES (2, 'b')")
    guarded(p).getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(s"${p}_mv", body(p))
  }

  it("forgets the old table's consumed version of a source replaced while the view recomputes") {
    val p = "srp_cap"
    create(p, "INCREMENTAL")
    sql(s"INSERT INTO ${p}_fact VALUES (2, 2)")
    sql(s"INSERT INTO ${p}_fact VALUES (3, 3)")
    sql(s"DROP TABLE ${p}_seed")
    sql(s"CREATE TABLE ${p}_seed (k INT, label STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_seed VALUES (1, 'a2'), (2, 'b2'), (3, 'c2')")
    var fired = false
    val receipt = CommandConcurrencyInjection.withBeforeRefreshCapture {
      if (!fired) {
        fired = true
        sql(s"DROP TABLE ${p}_fact")
        sql(s"CREATE TABLE ${p}_fact (k INT, v BIGINT) USING DELTA")
        sql(s"INSERT INTO ${p}_fact VALUES (1, 7)")
      }
    }(guarded(p))
    fired shouldBe true
    receipt.getAs[String]("reason") shouldBe "cdf_rebaseline"
    assertMvCorrect(s"${p}_mv", body(p))
    (1 to 4).foreach(i => sql(s"INSERT INTO ${p}_fact VALUES ($i, ${i * 100})"))
    guarded(p).getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(s"${p}_mv", body(p))
  }

  it("rejects a repair whose source also crosses an upstream HAVING switch") {
    val p = "srp_wrap"
    sql(s"CREATE TABLE ${p}_src (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO ${p}_src VALUES (1, 4), (1, 9), (2, 3), (3, 20)")
    sql(
      s"CREATE MATERIALIZED VIEW ${p}_mid REFRESH POLICY FULL AS " +
        s"SELECT k, SUM(v) AS total FROM ${p}_src GROUP BY k HAVING SUM(v) > 10"
    ).collect()
    sql(
      s"CREATE MATERIALIZED VIEW ${p}_mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS SELECT SUM(total) AS grand, COUNT(*) AS n FROM ${p}_mid"
    ).collect()
    sql(s"INSERT INTO ${p}_src VALUES (2, 9)")
    sql(s"ALTER MATERIALIZED VIEW ${p}_mid SET REFRESH POLICY INCREMENTAL").collect()
    val backing = MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(s"${p}_mid"))
      .getOrElse(fail(s"Missing MV ${p}_mid"))
      .location
    Seq("false", "true").foreach { enabled =>
      sql(s"ALTER TABLE delta.`$backing` SET TBLPROPERTIES ('delta.enableChangeDataFeed' = '$enabled')")
    }
    val before = spark.table(s"${p}_mv").collect().toSet
    val error  = intercept[Exception](withRepair(guarded(p)))
    error.getMessage should include("INCREMENTAL STRICT refuses a full refresh")
    spark.table(s"${p}_mv").collect().toSet shouldBe before
  }

  it("rejects a replaced source under STRICT unless the repair is enabled") {
    val p = "srp_off"
    create(p, "INCREMENTAL STRICT")
    sql(s"DROP TABLE ${p}_seed")
    sql(s"CREATE TABLE ${p}_seed (k INT, label STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_seed VALUES (1, 'a2'), (3, 'c')")
    val before = spark.table(s"${p}_mv").collect().toSet
    val error  = intercept[Exception](guarded(p))
    error.getMessage should include("INCREMENTAL STRICT refuses a full refresh")
    error.getMessage should include("cdf_rebaseline")
    spark.table(s"${p}_mv").collect().toSet shouldBe before
    withRepair(guarded(p)).getAs[String]("outcome") shouldBe "correctness_repair_executed"
    assertMvCorrect(s"${p}_mv", body(p))
  }

  it("repairs a source whose rows were overwritten") {
    repairs("srp_ovw", "source_replaced") {
      sql("ALTER TABLE srp_ovw_seed SET TBLPROPERTIES ('business.owner'='team')")
      sql("INSERT OVERWRITE srp_ovw_seed VALUES (1, 'a2'), (4, 'd')")
    }
  }

  it("keeps a STRICT view incremental across a source CREATE OR REPLACE TABLE gives a new ID in its own log") {
    val p = "srp_rpl"
    create(p, "INCREMENTAL STRICT")
    sql(s"CREATE OR REPLACE TABLE ${p}_seed (k INT, label STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_seed VALUES (1, 'a2'), (4, 'd')")
    sql(s"INSERT INTO ${p}_fact VALUES (2, 2)")
    guarded(p).getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(s"${p}_mv", body(p))
    sql(s"INSERT INTO ${p}_seed VALUES (2, 'b2')")
    guarded(p).getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(s"${p}_mv", body(p))
  }

  it("repairs a source whose change feed was disabled while it changed") {
    repairs("srp_gap", "cdf_change_data_unavailable") {
      sql("ALTER TABLE srp_gap_seed SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false')")
      sql("UPDATE srp_gap_seed SET label = 'a2' WHERE k = 1")
      sql("INSERT INTO srp_gap_seed VALUES (4, 'd')")
      sql("ALTER TABLE srp_gap_seed SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
    }
  }

  it("recomputes a STRICT view in place with the REFRESH ... FULL its refusal names, and keeps it incremental") {
    Seq(
      "srp_rfo" -> Seq(
        "ALTER TABLE srp_rfo_seed SET TBLPROPERTIES ('business.owner'='team')",
        "INSERT OVERWRITE srp_rfo_seed VALUES (1, 'a2'), (4, 'd')"
      ),
      "srp_rfr" -> Seq(
        "DROP TABLE srp_rfr_seed",
        "CREATE TABLE srp_rfr_seed (k INT, label STRING) USING DELTA",
        "INSERT INTO srp_rfr_seed VALUES (1, 'a2'), (4, 'd')"
      ),
      "srp_rfg" -> Seq(
        "ALTER TABLE srp_rfg_seed SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false')",
        "UPDATE srp_rfg_seed SET label = 'a2' WHERE k = 1",
        "INSERT INTO srp_rfg_seed VALUES (4, 'd')",
        "ALTER TABLE srp_rfg_seed SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
      )
    ).foreach { case (p, replace) =>
      withClue(s"$p: ") {
        create(p, "INCREMENTAL STRICT")
        replace.foreach(statement => sql(statement))
        sql(s"INSERT INTO ${p}_fact VALUES (2, 2)")
        val before  = spark.table(s"${p}_mv").collect().toSet
        val refused = intercept[Exception](guarded(p)).getMessage
        refused should include(s"in place with REFRESH MATERIALIZED VIEW `${p}_mv` FULL")
        spark.table(s"${p}_mv").collect().toSet shouldBe before
        sql(s"REFRESH MATERIALIZED VIEW ${p}_mv FULL").collect()
        policy(p) shouldBe RefreshPolicy.IncrementalStrict
        assertMvCorrect(s"${p}_mv", body(p))
        sql(s"INSERT INTO ${p}_seed VALUES (2, 'b2')")
        sql(s"INSERT INTO ${p}_fact VALUES (1, 5)")
        guarded(p).getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(s"${p}_mv", body(p))
      }
    }
  }

  it("approves REFRESH ... FULL for its own SQL under requireScope, which an approved REFRESH doesn't authorize") {
    val p       = "srp_rsc"
    val refresh = s"REFRESH MATERIALIZED VIEW ${p}_mv"
    val full    = s"$refresh FULL"
    create(p, "INCREMENTAL STRICT")
    sql(s"ALTER TABLE ${p}_seed SET TBLPROPERTIES ('business.owner'='team')")
    sql(s"INSERT OVERWRITE ${p}_seed VALUES (1, 'a2'), (4, 'd')")
    sql(s"INSERT INTO ${p}_fact VALUES (2, 2)")
    val before = spark.table(s"${p}_mv").collect().toSet
    spark.conf.set(DeltaInputPlan.RequireScope, "true")
    try {
      val ticket = approve(refresh)
      try {
        intercept[Exception](sql(refresh).collect()).getMessage should include(
          s"Recompute it in place with REFRESH MATERIALIZED VIEW `${p}_mv` FULL"
        )
        intercept[IllegalArgumentException](sql(full).collect()).getMessage should include("substituted")
      } finally DeltaInputPlan.release(spark, ticket)
      intercept[IllegalArgumentException](sql(full).collect()).getMessage should include(
        "Missing Delta input scope approval"
      )
      spark.table(s"${p}_mv").collect().toSet shouldBe before
      val approval = approve(full)
      try sql(full).collect()
      finally DeltaInputPlan.release(spark, approval)
      policy(p) shouldBe RefreshPolicy.IncrementalStrict
      assertMvCorrect(s"${p}_mv", body(p))
    } finally spark.conf.unset(DeltaInputPlan.RequireScope)
    sql(s"INSERT INTO ${p}_seed VALUES (2, 'b2')")
    guarded(p).getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(s"${p}_mv", body(p))
  }

  it("keeps rejecting a full refresh that is not a typed source repair") {
    val p = "srp_lag"
    create(p, "INCREMENTAL STRICT")
    val location = MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(s"${p}_mv"))
      .getOrElse(fail(s"Missing MV ${p}_mv"))
      .location
    spark.sql(s"DELETE FROM delta.`$location` WHERE k = 1")
    sql(s"INSERT INTO ${p}_fact VALUES (2, 2)")
    val before = spark.table(s"${p}_mv").collect().toSet
    val error  = intercept[Exception](withRepair(guarded(p)))
    error.getMessage should include("INCREMENTAL STRICT refuses a full refresh")
    error.getMessage should include("state_lag")
    spark.table(s"${p}_mv").collect().toSet shouldBe before
    policy(p) shouldBe RefreshPolicy.IncrementalStrict
  }

  it("repairs a dropped and recreated source and keeps its consumed version across lost local state") {
    val p = "srp_drc"
    repairs(
      p,
      "source_identity_changed",
      afterRepair = {
        OpenIvmRocksDBRegistry.closeAll()
        deleteDir(new File(warehouseDir, "_openivm"))
        OpenIvmStateSync.resetForTesting()
      }
    ) {
      sql(s"DROP TABLE ${p}_seed")
      sql(s"CREATE TABLE ${p}_seed (k INT, label STRING) USING DELTA")
      sql(s"INSERT INTO ${p}_seed VALUES (1, 'a2'), (4, 'd')")
    }
  }
}
