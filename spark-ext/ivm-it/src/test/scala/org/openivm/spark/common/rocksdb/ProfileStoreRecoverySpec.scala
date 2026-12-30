package org.openivm.spark.common.rocksdb

import java.io.File
import java.nio.file.{Files, Path}

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

abstract class ProfileStoreRecoveryBase(slug: String, profiling: Boolean, prefix: String)
    extends IvmParitySpecBase(slug)
    with InterceptMode {
  private val remote = new File(warehouseDir, "profile-remote")
  private val state  = new File(warehouseDir, "_openivm")

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey              -> profiling.toString,
    FeatureGate.QueryLogEnabledKey             -> "true",
    FeatureGate.StateSyncUriKey                -> remote.toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey       -> "false",
    FeatureGate.StateSyncIncrementalEnabledKey -> "false"
  )

  private def cold(): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(state)
    OpenIvmStateSync.resetForTesting()
  }

  private def newest = new File(remote, ".openivm-state-sync/commits").list().filter(_.endsWith(".commit")).max

  protected def recoveryCase(kind: String, i: Int): Unit =
    it(s"recovers a damaged diagnostic $kind before refreshing pending input and publishing the next cut") {
      val source = s"${prefix}_src_$i"
      val view   = s"${prefix}_mv_$i"
      val query  = s"SELECT k, SUM(v) AS s FROM $source GROUP BY k"
      sql(s"CREATE TABLE $source (k INT, v INT) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1,10),(2,20)")
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
      refreshMv(view)
      if (!profiling) requireEvidenceOnly()
      val version = mvDataVersion(view)
      sql(s"INSERT INTO $source VALUES (1,30)")
      OpenIvmStateSync.backupNow(spark)
      val generation = newest
      cold()
      var injected = false
      OpenIvmStateSync.beforeRestoreValidationForTesting = (path: Path) => {
        if (path.getParent.getFileName.toString == "refresh_profile") {
          val file = path.toFile.listFiles().find(f => f.getName.startsWith(kind) || f.getName.endsWith(kind)).get
          Files.write(file.toPath, Array.emptyByteArray)
          injected = true
        }
      }
      try refreshMv(view)
      finally OpenIvmStateSync.beforeRestoreValidationForTesting = null
      injected shouldBe true
      mvDataVersion(view) should be > version
      newest should not be generation
      assertMvCorrect(view, query)
      val repairedVersion = mvDataVersion(view)
      cold()
      refreshMv(view)
      mvDataVersion(view) shouldBe repairedVersion
      assertMvCorrect(view, query)
      if (profiling) RefreshProfileCatalog.scanAll(spark) should not be empty else requireEvidenceOnly()
      Seq(s"INSERT INTO $source VALUES (3,9)", s"UPDATE $source SET v=2 WHERE k=2", s"DELETE FROM $source WHERE k=1")
        .foreach { dml =>
          sql(dml)
          refreshMv(view)
          assertMvCorrect(view, query)
        }
    }

  private def requireEvidenceOnly(): Unit = {
    FeatureGate.profileRefreshEnabled(spark) shouldBe false
    RefreshProfileCatalog.scanAll(spark).map(_.stepName).toSet shouldBe Set(RefreshProfileCatalog.EvidenceStep)
  }
}

class ProfileStoreRecoverySpec extends ProfileStoreRecoveryBase("profile-recovery", true, "pr681") {
  it("reports native corruption to a committed reader instead of waiting for a writer") {
    val path = Files.createTempDirectory(new File(warehouseDir).toPath, "pr681-read-")
    val db   = new OpenIvmRocksDB(path.toString, OpenIvmRocksDBConf.default, Seq("rows"))
    try db.withSession(())
    finally db.close()
    Files.write(path.resolve("CURRENT"), Array.emptyByteArray)
    val error = intercept[OpenIvmStateCorruptException] {
      OpenIvmRocksDBRegistry.read(spark, path.toString, Set("rows"), None)(_.get("rows", Array[Byte](1)))
    }
    error.condition shouldBe "OPENIVM_STATE_CORRUPT"
  }

  Seq("MANIFEST-", ".sst", "CURRENT").zipWithIndex.foreach { case (kind, i) => recoveryCase(kind, i) }
}

class EvidenceOnlyStoreRecoverySpec extends ProfileStoreRecoveryBase("evidence-only-recovery", false, "ev681") {
  recoveryCase("MANIFEST-", 0)

  it("uses the issuing session's SET for the next refresh without disabling query-log evidence") {
    val other  = spark.newSession()
    val key    = FeatureGate.ProfileRefreshKey
    val before = spark.conf.getOption(key)
    sql("CREATE TABLE ev682_src (k INT) USING DELTA")
    sql("INSERT INTO ev682_src VALUES (1)")
    sql("CREATE MATERIALIZED VIEW ev682_mv AS SELECT k FROM ev682_src")
    def steps(): Set[String] = {
      val prior = RefreshProfileCatalog.scanAll(spark).iterator.map(_.refreshId).toSet
      refreshMv("ev682_mv")
      RefreshProfileCatalog.scanAll(spark).filterNot(r => prior(r.refreshId)).map(_.stepName).toSet
    }
    try {
      sql(s"SET $key=true").collect()
      steps() should contain("command_span")
      FeatureGate.profileRefreshEnabled(other) shouldBe false
      sql(s"SET $key=false").collect()
      steps() shouldBe Set(RefreshProfileCatalog.EvidenceStep)
    } finally before.fold(spark.conf.unset(key))(spark.conf.set(key, _))
  }
}
