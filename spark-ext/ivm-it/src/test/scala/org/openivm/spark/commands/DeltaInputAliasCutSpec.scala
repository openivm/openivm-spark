package org.openivm.spark.commands

import java.io.File

import org.openivm.spark.common.{ChangeWatermark, DeltaCommitClassifier, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class DeltaInputAliasCutSpec extends IvmParitySpecBase("delta-input-alias-cut") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false", SourceRebinding.logStore)

  private val options = "WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')"
  private val hash    = "0123456789abcdef0123456789abcdef"
  private def guarded(mv: String) =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()

  it("reads every catalog name of one Delta table at the same captured version") {
    val shared = new File(warehouseDir, "dialias_shared").getAbsolutePath
    val staged = new File(warehouseDir, "dialias_staged").getAbsolutePath
    val mv     = "dialias_mv"
    sql(s"CREATE TABLE dialias_a (id INT, g STRING) USING DELTA LOCATION '$shared'")
    spark.sql(s"CREATE TABLE dialias_b USING DELTA LOCATION '$shared'")
    sql("INSERT INTO dialias_a VALUES (0, 'seed')")
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT id, g FROM dialias_a $options UNION ALL SELECT id, g FROM dialias_b $options"
    ).collect()
    sql("INSERT INTO dialias_a VALUES (1, 'cut')")
    val cut = DeltaCommitClassifier.latestVersion(spark, shared)
    SourceRebinding.copyTable(shared, staged)
    sql(s"INSERT INTO delta.`$staged` VALUES (2, 'late')")

    val receipt = CommandConcurrencyInjection.withBeforeRefreshCapture(
      SourceRebinding.onNextListing(shared)(SourceRebinding.publishCommit(staged, shared, cut + 1))
    )(guarded(mv))
    SourceRebinding.disarm() shouldBe true
    DeltaCommitClassifier.latestVersion(spark, shared) shouldBe cut + 1
    receipt.getAs[String]("outcome") shouldBe "incremental_executed"
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get
    meta.changeWatermarks.values.toSet shouldBe Set(ChangeWatermark.DeltaVersion(cut))
    val atCut = s"SELECT id, g FROM delta.`$shared` VERSION AS OF $cut"
    assertMvCorrect(mv, s"$atCut UNION ALL $atCut")

    guarded(mv).getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(mv, "SELECT id, g FROM dialias_a UNION ALL SELECT id, g FROM dialias_b")
  }
}
