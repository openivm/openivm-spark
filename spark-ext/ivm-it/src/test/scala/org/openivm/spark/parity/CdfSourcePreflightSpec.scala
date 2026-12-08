package org.openivm.spark.parity

import org.openivm.spark.common.{
  CdfChangeAvailability,
  CdfChangeBatch,
  DeltaCommitClassifier,
  FeatureGate,
  MvCatalog,
  RefreshProfileCatalog,
  RefreshTypeCode
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class CdfSourcePreflightSpec extends IvmParitySpecBase("cdf-source-preflight") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.ProfileRefreshKey -> "true")

  it("preserves source availability results and propagates invalid source failures") {
    sql("CREATE TABLE cpsp_a (k INT, v INT) USING DELTA")
    sql("CREATE TABLE cpsp_b (k INT, v INT) USING DELTA")
    val a0 = DeltaCommitClassifier.latestVersion(spark, "cpsp_a")
    val b0 = DeltaCommitClassifier.latestVersion(spark, "cpsp_b")
    sql("INSERT INTO cpsp_a VALUES (1, 10)")
    sql("INSERT INTO cpsp_b VALUES (1, 20)")
    val checks = Seq(
      CdfChangeBatch("cpsp_a", a0, DeltaCommitClassifier.latestVersion(spark, "cpsp_a")),
      CdfChangeBatch("cpsp_b", b0, DeltaCommitClassifier.latestVersion(spark, "cpsp_b")),
      CdfChangeBatch("missing_baseline", CdfChangeBatch.NoBaseline, 1)
    )
    CdfChangeAvailability.unavailableReasons(spark, checks) shouldBe Map("missing_baseline" -> "cdf_watermark_missing")
    intercept[Exception] {
      CdfChangeAvailability.unavailableReasons(spark, checks :+ CdfChangeBatch("cpsp_!invalid", 0, 1))
    }
  }

  it("keeps multi-source refresh incremental and bag-equivalent after the availability preflight") {
    sql("CREATE TABLE cpsp_join_a (k INT, v INT) USING DELTA")
    sql("CREATE TABLE cpsp_join_b (k INT, v INT) USING DELTA")
    sql("INSERT INTO cpsp_join_a VALUES (1, 10)")
    sql("INSERT INTO cpsp_join_b VALUES (1, 20)")
    val query = "SELECT a.k, a.v AS av, b.v AS bv FROM cpsp_join_a a JOIN cpsp_join_b b ON a.k = b.k"
    val mv    = "cpsp_mv"
    sql(s"CREATE MATERIALIZED VIEW $mv AS $query")
    val id = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    MvCatalog.lookup(spark, id).getOrElse(fail(s"Missing $mv")).refreshType should not be RefreshTypeCode.FullRefresh
    sql("INSERT INTO cpsp_join_a VALUES (2, 30)")
    sql("INSERT INTO cpsp_join_b VALUES (2, 40)")
    RefreshProfileCatalog.removeAll(spark)
    refreshMv(mv)
    val profile = RefreshProfileCatalog.scanAll(spark)
    profile.map(_.detail).mkString("\n") should include("outcome=incremental_executed")
    val preflight =
      profile.filter(row => row.stepName == "metadata_pre_sql" && row.detail.contains("cdf_change_availability"))
    preflight.size shouldBe 1
    preflight.head.detail should include("source_count=2")
    assertMvCorrect(mv, query)
  }

  it("keeps multi-source refresh incremental and bag-equivalent with watermark multi-get off and on") {
    sql("CREATE TABLE cpsp_wm_a (k INT, v INT) USING DELTA")
    sql("CREATE TABLE cpsp_wm_b (k INT, v INT) USING DELTA")
    sql("INSERT INTO cpsp_wm_a VALUES (1, 10), (1, 10)")
    sql("INSERT INTO cpsp_wm_b VALUES (1, 20)")
    val query = "SELECT a.k, a.v AS av, b.v AS bv FROM cpsp_wm_a a JOIN cpsp_wm_b b ON a.k = b.k"
    Seq("cpsp_wm_off", "cpsp_wm_on").foreach { mv =>
      sql(s"CREATE MATERIALIZED VIEW $mv AS $query")
      val id = spark.sessionState.sqlParser.parseTableIdentifier(mv)
      MvCatalog.lookup(spark, id).getOrElse(fail(s"Missing $mv")).refreshType should not be RefreshTypeCode.FullRefresh
    }
    sql("INSERT INTO cpsp_wm_a VALUES (2, 30), (2, 30)")
    sql("INSERT INTO cpsp_wm_b VALUES (2, 40)")
    val flag = "spark.openivm.cdf.watermarks.multiGet.enabled"
    try {
      Seq(false -> "cpsp_wm_off", true -> "cpsp_wm_on").foreach { case (enabled, mv) =>
        spark.conf.set(flag, enabled.toString)
        RefreshProfileCatalog.removeAll(spark)
        refreshMv(mv)
        RefreshProfileCatalog.scanAll(spark).map(_.detail).mkString("\n") should include("outcome=incremental_executed")
        assertMvCorrect(mv, query)
      }
    } finally spark.conf.unset(flag)
  }
}
