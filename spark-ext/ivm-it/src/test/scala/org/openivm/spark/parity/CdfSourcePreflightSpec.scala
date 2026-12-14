package org.openivm.spark.parity

import org.apache.hadoop.fs.{FileUtil, Path}
import org.apache.spark.sql.delta.actions.AddFile
import org.openivm.spark.common.{
  CdfChangeAvailability,
  CdfChangeBatch,
  BatchVerdict,
  DeltaCommitClassifier,
  DeltaCommitSummaries,
  DeltaTableVersion,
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
    val reads   = DeltaCommitSummaries.logReads
    val checked = CdfChangeAvailability.check(spark, checks, proveAppend = true)
    checked.reasons shouldBe Map("missing_baseline" -> "cdf_watermark_missing")
    checked.appends.keySet shouldBe Set("cpsp_a", "cpsp_b")
    checked
      .appends("cpsp_a")
      .tableId shouldBe DeltaTableVersion.deltaLogOption(spark, "cpsp_a").get.update().metadata.id
    DeltaCommitClassifier.classify(spark, "cpsp_a", a0) shouldBe BatchVerdict.InsertOnly
    DeltaCommitClassifier.classify(spark, "cpsp_b", b0) shouldBe BatchVerdict.InsertOnly
    DeltaCommitSummaries.logReads shouldBe reads
    intercept[Exception] {
      CdfChangeAvailability.unavailableReasons(spark, checks :+ CdfChangeBatch("cpsp_!invalid", 0, 1))
    }

    val log  = DeltaTableVersion.deltaLogOption(spark, "cpsp_b").get
    val add  = log.getChanges(b0 + 1).next()._2.collectFirst { case a: AddFile => a }.get
    val file = new Path(log.dataPath, add.path)
    file.getFileSystem(log.newDeltaHadoopConf()).delete(file, false) shouldBe true
    val missing = CdfChangeAvailability.check(spark, checks, proveAppend = true)
    missing.reasons.keySet shouldBe Set("cpsp_b", "missing_baseline")
    missing.reasons("cpsp_b") should include("1 of 1 change data files no longer exist")
    missing.appends.keySet shouldBe Set("cpsp_a")

    sql("INSERT INTO cpsp_a VALUES (2, 30)")
    val bounded = CdfChangeAvailability.check(spark, checks.take(1), proveAppend = true)
    bounded.reasons shouldBe empty
    bounded.appends shouldBe empty
  }

  it("does not reuse append proofs for a different Delta log with the same table ID and version") {
    val name = "cpsp_original"
    sql(s"CREATE TABLE $name USING DELTA AS SELECT 1 AS k UNION ALL SELECT 2 AS k")
    val log    = DeltaTableVersion.deltaLogOption(spark, name).get
    val before = log.update()
    val conf   = log.newDeltaHadoopConf()
    val source = log.dataPath
    val copy   = new Path(source.getParent, "cpsp_copy")
    val fs     = source.getFileSystem(conf)
    FileUtil.copy(fs, source, fs, copy, false, conf) shouldBe true
    try {
      sql(s"INSERT INTO $name VALUES (3)")
      sql(s"DELETE FROM delta.`$copy` WHERE k = 1")
      val other = DeltaTableVersion.deltaLogOption(spark, copy.toString).get.update()
      other.metadata.id shouldBe before.metadata.id
      other.version shouldBe log.update().version

      def append(path: String): Boolean = {
        val batch   = CdfChangeBatch(path, before.version, other.version)
        val checked = CdfChangeAvailability.check(spark, Seq(batch), proveAppend = true)
        checked.reasons shouldBe empty
        checked.appends.contains(path)
      }
      append(name) shouldBe true
      append(copy.toString) shouldBe false
      DeltaCommitClassifier.classify(spark, copy.toString, before.version) shouldBe BatchVerdict.Mutating
      DeltaCommitClassifier.classify(spark, name, before.version) shouldBe BatchVerdict.InsertOnly
    } finally fs.delete(copy, true)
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
    profile.map(_.stepName) should not contain "cdf_resolved_inputs"
    assertMvCorrect(mv, query)
  }

  it("resolves locked upstream projections once per refresh and sees later key moves and deletes") {
    sql("CREATE TABLE cpsp_source (k INT, v INT) USING DELTA")
    sql("INSERT INTO cpsp_source VALUES (1, 10), (1, 20), (2, 30)")
    val parent = "SELECT k, COUNT(*) AS n FROM cpsp_source GROUP BY k"
    val child  = "SELECT k, n FROM cpsp_parent"
    sql(s"CREATE MATERIALIZED VIEW cpsp_parent REFRESH POLICY INCREMENTAL STRICT AS $parent")
    sql(s"CREATE MATERIALIZED VIEW cpsp_child REFRESH POLICY INCREMENTAL STRICT AS $child")

    Seq("UPDATE cpsp_source SET k = 3 WHERE v = 10", "DELETE FROM cpsp_source WHERE k = 2").foreach { sqlText =>
      sql(sqlText)
      refreshMv("cpsp_parent")
      assertMvCorrect("cpsp_parent", parent)
      RefreshProfileCatalog.removeAll(spark)
      refreshMv("cpsp_child")
      val steps = RefreshProfileCatalog.scanAll(spark)
      steps.filter(_.stepName == "cdf_resolved_inputs").map(_.detail).toSeq shouldBe Seq("count=1")
      steps.map(_.detail).mkString("\n") should include("outcome=incremental_executed")
      assertMvCorrect("cpsp_child", parent)
    }
  }
}
