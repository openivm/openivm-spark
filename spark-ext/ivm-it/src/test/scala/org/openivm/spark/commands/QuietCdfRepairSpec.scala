package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class QuietCdfRepairSpec extends IvmParitySpecBase("quiet-cdf-repair") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey               -> "true",
    FeatureGate.StateSyncAsyncEnabledKey        -> "false",
    FeatureGate.NoopFastExitEnabledKey          -> "true",
    FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true"
  )

  private val hash                = "0123456789abcdef0123456789abcdef"
  private def meta(mv: String)    = MvCatalog.lookup(spark, TableIdentifier(mv)).get
  private def cursors(mv: String) = CdfWatermarkCatalog.getAll(spark, mv, meta(mv).sourceTables)
  private def guarded(mv: String) =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def prepare(mv: String, nested: Boolean = false, verified: Boolean = false): String = {
    Seq("a", "b").foreach { suffix =>
      sql(s"CREATE TABLE ${mv}_$suffix (id INT) USING DELTA")
      sql(s"INSERT INTO ${mv}_$suffix VALUES (1),(2),(3)")
    }
    if (nested) {
      // An array prevents the early scalar net-zero probe, leaving the registered feed to check for rows.
      sql(s"CREATE TABLE ${mv}_c (id INT, xs ARRAY<INT>) USING DELTA")
      sql(s"INSERT INTO ${mv}_c VALUES (1,array(1)),(3,array(3))")
    } else {
      sql(s"CREATE TABLE ${mv}_c (id INT) USING DELTA")
      sql(s"INSERT INTO ${mv}_c VALUES (1),(3)")
    }
    val query = s"SELECT c.id FROM ${mv}_c c JOIN ${mv}_a a ON c.id=a.id JOIN ${mv}_b b ON c.id=b.id"
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY AUTO AS $query"
    )
    val key = if (verified) "test.note" else "delta.logRetentionDuration"
    sql(s"ALTER TABLE ${mv}_b SET TBLPROPERTIES ('$key'='interval 60 days')")
    CdfWatermarkCatalog.putAll(spark, mv, Map(s"default.${mv}_a" -> 0L, s"default.${mv}_b" -> 2L))
    query
  }

  private def checkReceipt(outcome: String): Unit = {
    val mv     = s"qcr_$outcome"
    val query  = prepare(mv, nested = outcome == "runtime_empty_delta_skip")
    val before = mvDataVersion(mv)
    outcome match {
      case "noop_fast_exit" | "runtime_empty_delta_skip" =>
        sql(s"ALTER TABLE ${mv}_c SET TBLPROPERTIES ('test.note'='ok')")
      case "cdf_net_zero_skip" =>
        sql(s"INSERT INTO ${mv}_c VALUES (2)")
        sql(s"DELETE FROM ${mv}_c WHERE id=2")
      case "incremental_executed"  => sql(s"INSERT INTO ${mv}_c VALUES (2)")
      case "full_refresh_executed" => sql(s"INSERT OVERWRITE TABLE ${mv}_c VALUES (2)")
    }
    val result = guarded(mv)
    result.getAs[String]("outcome") shouldBe outcome
    val receipt = new ObjectMapper().readTree(RefreshEvidence.evidence(spark, mv, result.getAs[String]("refresh_id")))
    receipt.get("outcome").asText() shouldBe outcome
    val end = mvDataVersion(mv)
    receipt.get("mv_version").asLong() shouldBe end
    if (outcome.endsWith("_executed")) end should be > before else end shouldBe before
    val active = if (outcome == "cdf_net_zero_skip") 3L else 2L
    cursors(mv) shouldBe Map(s"default.${mv}_a" -> 0L, s"default.${mv}_b" -> 2L, s"default.${mv}_c" -> active)
    assertMvCorrect(mv, query)
  }

  Seq("noop_fast_exit", "cdf_net_zero_skip", "incremental_executed", "full_refresh_executed").foreach { outcome =>
    it(s"keeps the $outcome receipt without repairing a lagging cursor across an unverified peer change") {
      checkReceipt(outcome)
    }
  }

  it("keeps the runtime_empty_delta_skip receipt when the registered feed is empty") {
    restartSpark(extraSparkConf - FeatureGate.NoopFastExitEnabledKey)
    try checkReceipt("runtime_empty_delta_skip")
    finally restartSpark(extraSparkConf)
  }

  it("still repairs the lagging cursor when the peer change is proven harmless") {
    val mv    = "qcr_proven"
    val query = prepare(mv, verified = true)
    sql(s"INSERT INTO ${mv}_c VALUES (2)")
    guarded(mv).getAs[String]("outcome") shouldBe "incremental_executed"
    cursors(mv)(s"default.${mv}_a") shouldBe 1L
    assertMvCorrect(mv, query)
  }

  it("rejects the same unverified peer before promoting a maintained target or repairing any cursor") {
    val mv = "qcr_maintenance"
    prepare(mv)
    val maintenance = spark.newSession()
    maintenance.conf.set("spark.sql.sources.parallelPartitionDiscovery.parallelism", "1")
    val lite = if (spark.version.startsWith("4.")) " LITE" else ""
    val cmd  = s"VACUUM delta.`${mvDataLocation(mv)}`$lite RETAIN 168 HOURS"
    maintenance.sql(s"$cmd DRY RUN").collect() shouldBe empty
    maintenance.sql(cmd).collect()
    mvDataVersion(mv) should be > meta(mv).lastVersion
    def state = (
      meta(mv),
      mvDataVersion(mv),
      cursors(mv),
      RefreshProfileCatalog.scanAll(spark).filter(_.stepName == RefreshEvidence.StepName)
    )
    val before = state
    intercept[IllegalArgumentException](guarded(mv)).getMessage should include("Unverified Delta metadata")
    state shouldBe before
  }
}
