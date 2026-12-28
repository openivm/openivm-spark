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

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.NoopFastExitEnabledKey -> "true",
    FeatureGate.ProfileRefreshKey      -> "true"
  )

  it("does not use an append verdict from a copied Delta log with the same table ID and version") {
    sql("CREATE TABLE cpsp_original (k INT) USING DELTA")
    sql("INSERT INTO cpsp_original VALUES (1), (2)")
    val log      = DeltaTableVersion.deltaLogOption(spark, "cpsp_original").get
    val snapshot = log.update()
    val copy     = new Path(log.dataPath.getParent, "cpsp_log_copy")
    val conf     = log.newDeltaHadoopConf()
    val fs       = copy.getFileSystem(conf)
    FileUtil.copy(fs, log.dataPath, fs, copy, false, conf) shouldBe true

    sql("INSERT INTO cpsp_original VALUES (3)")
    sql(s"DELETE FROM delta.`$copy` WHERE k = 1")
    val copied = DeltaTableVersion.deltaLogOption(spark, copy.toString).get.update()
    copied.metadata.id shouldBe snapshot.metadata.id
    copied.version shouldBe log.update().version

    val append   = CdfChangeBatch("cpsp_original", snapshot.version, copied.version)
    val deletion = append.copy(baseTable = copy.toString)
    CdfChangeAvailability.check(spark, Seq(append), proveAppend = true).appends.keySet shouldBe Set("cpsp_original")
    val checked = CdfChangeAvailability.check(spark, Seq(deletion), proveAppend = true)
    checked.reasons shouldBe empty
    checked.appends shouldBe empty
    DeltaCommitClassifier.classify(spark, copy.toString, snapshot.version) shouldBe BatchVerdict.Mutating
  }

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

  it("skips CDF availability reads for classifier-proven maintenance-only cuts") {
    sql("CREATE TABLE cpsp_maintenance (k INT) USING DELTA")
    sql("INSERT INTO cpsp_maintenance VALUES (1)")
    sql("INSERT INTO cpsp_maintenance VALUES (2)")
    sql("CREATE MATERIALIZED VIEW cpsp_maintenance_mv AS SELECT k FROM cpsp_maintenance")
    val sourceStart = DeltaCommitClassifier.latestVersion(spark, "cpsp_maintenance")
    sql("OPTIMIZE cpsp_maintenance").collect()
    val sourceEnd = DeltaCommitClassifier.latestVersion(spark, "cpsp_maintenance")
    sourceEnd should be > sourceStart
    DeltaCommitClassifier.classify(spark, "cpsp_maintenance", sourceStart) shouldBe BatchVerdict.Noop

    RefreshProfileCatalog.removeAll(spark)
    refreshMv("cpsp_maintenance_mv")

    val profile = RefreshProfileCatalog.scanAll(spark)
    profile.map(_.detail).mkString("\n") should include("outcome=noop_fast_exit")
    profile.filter(row => row.stepName == "metadata_pre_sql" && row.detail.contains("cdf_change_availability")) shouldBe
      empty
    assertMvCorrect("cpsp_maintenance_mv", "SELECT k FROM cpsp_maintenance")
  }

  it("runs availability preflight when a missing data commit is followed by maintenance") {
    sql("CREATE TABLE cpsp_gap (k INT) USING DELTA")
    sql("INSERT INTO cpsp_gap VALUES (1)")
    sql("CREATE MATERIALIZED VIEW cpsp_gap_mv AS SELECT k FROM cpsp_gap")
    val sourceStart = DeltaCommitClassifier.latestVersion(spark, "cpsp_gap")
    sql("INSERT INTO cpsp_gap VALUES (2)")
    val missingVersion = DeltaCommitClassifier.latestVersion(spark, "cpsp_gap")
    sql("OPTIMIZE cpsp_gap").collect()
    val sourceEnd = DeltaCommitClassifier.latestVersion(spark, "cpsp_gap")
    sourceEnd should be > missingVersion

    val log           = DeltaTableVersion.deltaLogOption(spark, "cpsp_gap").get
    val missingCommit = new Path(log.logPath, f"$missingVersion%020d.json")
    missingCommit.getFileSystem(log.newDeltaHadoopConf()).delete(missingCommit, false) shouldBe true
    DeltaCommitClassifier.classify(spark, "cpsp_gap", sourceStart) shouldBe BatchVerdict.Noop

    RefreshProfileCatalog.removeAll(spark)
    refreshMv("cpsp_gap_mv")

    val profile = RefreshProfileCatalog.scanAll(spark)
    profile
      .filter(row => row.stepName == "metadata_pre_sql" && row.detail.contains("cdf_change_availability"))
      .size shouldBe 1
    profile.map(_.detail).mkString("\n") should include("outcome=cdf_rebaseline_full_refresh")
    assertMvCorrect("cpsp_gap_mv", "SELECT k FROM cpsp_gap")
  }

  it("keeps availability preflight for schema metadata commits") {
    sql("CREATE TABLE cpsp_schema (k INT) USING DELTA")
    sql("INSERT INTO cpsp_schema VALUES (1)")
    sql("CREATE MATERIALIZED VIEW cpsp_schema_mv AS SELECT k FROM cpsp_schema")
    val sourceStart = DeltaCommitClassifier.latestVersion(spark, "cpsp_schema")
    sql("ALTER TABLE cpsp_schema ADD COLUMNS (extra INT)")
    val sourceEnd = DeltaCommitClassifier.latestVersion(spark, "cpsp_schema")
    DeltaCommitClassifier.classify(spark, "cpsp_schema", sourceStart) shouldBe BatchVerdict.Noop
    sourceEnd should be > sourceStart

    RefreshProfileCatalog.removeAll(spark)
    refreshMv("cpsp_schema_mv")

    val profile = RefreshProfileCatalog.scanAll(spark)
    profile
      .filter(row => row.stepName == "metadata_pre_sql" && row.detail.contains("cdf_change_availability"))
      .size shouldBe 1
    assertMvCorrect("cpsp_schema_mv", "SELECT k FROM cpsp_schema")
  }

  it("keeps availability preflight across CDF disable and re-enable commits") {
    sql("CREATE TABLE cpsp_cdf_toggle (k INT) USING DELTA")
    sql("INSERT INTO cpsp_cdf_toggle VALUES (1)")
    sql("CREATE MATERIALIZED VIEW cpsp_cdf_toggle_mv AS SELECT k FROM cpsp_cdf_toggle")
    val sourceStart = DeltaCommitClassifier.latestVersion(spark, "cpsp_cdf_toggle")
    sql("ALTER TABLE cpsp_cdf_toggle SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false')")
    sql("ALTER TABLE cpsp_cdf_toggle SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
    val sourceEnd = DeltaCommitClassifier.latestVersion(spark, "cpsp_cdf_toggle")
    DeltaCommitClassifier.classify(spark, "cpsp_cdf_toggle", sourceStart) shouldBe BatchVerdict.Noop
    sourceEnd should be > sourceStart

    RefreshProfileCatalog.removeAll(spark)
    refreshMv("cpsp_cdf_toggle_mv")

    val profile = RefreshProfileCatalog.scanAll(spark)
    profile
      .filter(row => row.stepName == "metadata_pre_sql" && row.detail.contains("cdf_change_availability"))
      .size shouldBe 1
    profile.map(_.detail).mkString("\n") should include("outcome=cdf_rebaseline_full_refresh")
    assertMvCorrect("cpsp_cdf_toggle_mv", "SELECT k FROM cpsp_cdf_toggle")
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

  it("binds a full policy query to the current public projection and its changing base input") {
    sql("CREATE TABLE cpsp_dim(k INT,v STRING) USING DELTA")
    sql("CREATE TABLE cpsp_events(k INT) USING DELTA")
    sql("INSERT INTO cpsp_dim VALUES (1,'x'),(1,'x'),(2,'z')")
    sql("INSERT INTO cpsp_events VALUES (1),(2),(3),(NULL)")
    val parent = "SELECT DISTINCT k,v FROM default.cpsp_dim"
    sql(s"CREATE MATERIALIZED VIEW default.cpsp_labels REFRESH POLICY INCREMENTAL STRICT AS $parent")
    val child = """WITH labels AS (SELECT * FROM default.cpsp_labels)
      |SELECT e.k,l.v FROM default.cpsp_events e LEFT JOIN labels l ON e.k=l.k""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW default.cpsp_policy REFRESH POLICY FULL AS $child")
    def check(): Unit = {
      refreshMv("default.cpsp_labels")
      RefreshProfileCatalog.removeAll(spark)
      refreshMv("default.cpsp_policy")
      val steps = RefreshProfileCatalog.scanAll(spark)
      steps.filter(_.stepName == "cdf_resolved_inputs").map(_.detail).toSeq shouldBe Seq("count=1")
      steps.map(_.detail).mkString("\n") should include("reason_code=policy_full")
      assertMvCorrect("cpsp_policy", child.replace("default.cpsp_labels", s"($parent) p"))
    }
    sql("UPDATE cpsp_dim SET k=3 WHERE k=1")
    sql("INSERT INTO cpsp_events VALUES (3)")
    check()
    sql("DELETE FROM cpsp_dim WHERE k=2")
    sql("DELETE FROM cpsp_events WHERE k IS NULL")
    check()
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
