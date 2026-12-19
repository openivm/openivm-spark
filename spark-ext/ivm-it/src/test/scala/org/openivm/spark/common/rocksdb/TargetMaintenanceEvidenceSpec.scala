package org.openivm.spark.common.rocksdb

import java.io.File
import java.net.URI
import java.nio.file.Files

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.{CommandConcurrencyInjection, MaterializedViewLifecycle, RefreshEvidence}
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class TargetMaintenanceEvidenceSpec extends IvmParitySpecBase("target-maintenance-evidence") with CdfMode {
  private val local = new File(warehouseDir, "local")
  override protected val extraSparkConf: Map[String, String] = Map(
    "spark.sql.catalogImplementation"             -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true",
    FeatureGate.StatePathKey                      -> local.getCanonicalPath,
    FeatureGate.StateSyncUriKey                   -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey          -> "false",
    FeatureGate.ProfileRefreshKey                 -> "true",
    FeatureGate.StrictRepairEnabledKey            -> "true"
  )

  private def restore(settings: Map[String, String] = Map.empty): Unit = {
    DeltaLog.clearCache()
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(local)
    OpenIvmStateSync.resetForTesting()
    startSpark(extraSparkConf ++ settings)
  }

  private val hash = "0123456789abcdef0123456789abcdef"
  private def create(mv: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()

  private def guarded(mv: String, outcome: String): String = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") shouldBe outcome
    row.getAs[String]("refresh_id")
  }

  private def assertCut(mv: String, id: String, target: Long, input: Long): Unit = {
    val row = new ObjectMapper().readTree(RefreshEvidence.evidence(spark, mv, id))
    row.get("mv_version").asLong() shouldBe target
    row.get("sources").get(0).get("version").asLong() shouldBe input
    row.get("evaluation_clock").isNull shouldBe true
  }

  private def maintain(mv: String, compact: Boolean, zOrder: String = ""): Long = {
    val location = mvDataLocation(mv)
    def files = spark.read
      .format("delta")
      .load(location)
      .inputFiles
      .map(f => new File(new URI(f)).toPath.toRealPath())
      .toSet
    val beforeFiles = files
    val maintenance = spark.newSession()
    maintenance.conf.set("spark.sql.sources.parallelPartitionDiscovery.parallelism", "1")
    val target = s"delta.`$location`"
    if (compact) maintenance.sql(s"OPTIMIZE $target $zOrder").collect()
    val lite   = if (spark.version.startsWith("4.")) " LITE" else ""
    val vacuum = s"VACUUM $target$lite RETAIN 168 HOURS"
    maintenance.sql(s"$vacuum DRY RUN").collect() shouldBe empty
    maintenance.sql(vacuum).collect()
    if (compact) {
      // Simulate normal retention retiring one obsolete file, never an active file.
      val obsolete = beforeFiles -- files
      obsolete should not be empty
      Files.move(obsolete.head, new File(warehouseDir, s"$mv-retired.parquet").toPath)
    }
    mvDataVersion(mv)
  }

  Seq(false, true).foreach { compact =>
    it(s"restores the maintained target cut without consuming input (compaction: $compact)") {
      val src    = s"tme_${compact}_src"
      val mv     = s"tme_${compact}_mv"
      val query  = if (compact) s"SELECT k FROM $src" else s"SELECT k, COUNT(*) AS n FROM $src GROUP BY k"
      def meta   = MvCatalog.lookup(spark, TableIdentifier(mv)).get
      def cursor = CdfWatermarkCatalog.get(spark, mv, meta.sourceTables.head)
      sql(s"CREATE TABLE $src (k INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1),(2),(2)")
      create(mv, query)
      val prior = if (compact) {
        sql(s"INSERT INTO $src VALUES (3)")
        guarded(mv, "incremental_executed")
      } else guarded(mv, "no_pending_deltas")
      val previous = RefreshEvidence.evidence(spark, mv, prior)
      val before   = meta
      val input    = if (compact) 2L else 1L
      val consumed = if (compact) Some(input) else None
      cursor shouldBe consumed
      val schema = spark.table(mv).schema
      val end    = maintain(mv, compact)
      end should be > before.lastVersion

      restore()
      meta shouldBe before
      val id = guarded(mv, "no_pending_deltas")
      restore()
      meta shouldBe before.copy(lastVersion = end)
      mvDataVersion(mv) shouldBe end
      cursor shouldBe consumed
      RefreshEvidence.evidence(spark, mv, prior) shouldBe previous
      assertCut(mv, id, end, input)
      assertMvCorrect(mv, query)

      sql(s"INSERT INTO $src VALUES (4)")
      guarded(mv, "incremental_executed")
      cursor shouldBe Some(input + 1L)
      assertMvCorrect(mv, query)
      val actual   = RefreshEvidence.actual(spark, mv, id)
      val expected = RefreshEvidence.expected(spark, mv, id)
      actual.schema shouldBe schema
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    }
  }

  Seq(false, true).foreach { net =>
    it(s"retracts one duplicate on the first cold refresh after target compaction (net projection: $net)") {
      val src    = s"tme_bag_${net}_src"
      val mv     = s"tme_bag_${net}_mv"
      val query  = s"SELECT id, tag FROM $src"
      def meta   = MvCatalog.lookup(spark, TableIdentifier(mv)).get
      def cursor = CdfWatermarkCatalog.get(spark, mv, meta.sourceTables.head)
      sql(s"CREATE TABLE $src (id INT, tag STRING, seq INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,'a',1),(2,'b',2),(2,'b',3),(3,'c',4)")
      create(mv, query)
      val prior    = RefreshEvidence.createRefreshId(spark, mv)
      val previous = RefreshEvidence.evidence(spark, mv, prior)
      val before   = meta
      val end      = maintain(mv, compact = true, zOrder = "ZORDER BY (id)")
      val settings = Map(
        FeatureGate.StrictRepairEnabledKey                   -> "false",
        "spark.openivm.refresh.appendOnlyProjection.enabled" -> net.toString
      )
      restore(settings)
      meta shouldBe before
      sql(s"UPDATE $src SET tag='b2' WHERE seq=2")
      val id = CommandConcurrencyInjection.withBeforeRefreshFinalize {
        meta.lastVersion shouldBe before.lastVersion
        meta.changeWatermarks shouldBe before.changeWatermarks
        cursor shouldBe None
      }(guarded(mv, "incremental_executed"))
      val steps = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == id)
      steps.exists(_.stepName == "projection_cdf_net") shouldBe net
      val applied = mvDataVersion(mv)
      applied should be > end
      assertMvCorrect(mv, query)

      restore()
      meta.lastVersion shouldBe applied
      cursor shouldBe Some(2L)
      RefreshEvidence.evidence(spark, mv, prior) shouldBe previous
      assertCut(mv, id, applied, 2L)
      assertCut(mv, guarded(mv, "no_pending_deltas"), applied, 2L)
      mvDataVersion(mv) shouldBe applied
      sql(s"DELETE FROM $src WHERE seq=3")
      guarded(mv, "incremental_executed")
      cursor shouldBe Some(3L)
      assertMvCorrect(mv, query)
    }
  }

  it("keeps a pending retraction incremental after a rollback to the recorded version") {
    val mv    = "tme_rollback_mv"
    val query = "SELECT k FROM tme_rollback_src"
    sql("CREATE TABLE tme_rollback_src (k INT) USING DELTA")
    sql("INSERT INTO tme_rollback_src VALUES (1),(2)")
    create(mv, query)
    val before = MvCatalog.lookup(spark, TableIdentifier(mv)).get
    val target = s"delta.`${before.location}`"
    sql(s"INSERT INTO $target VALUES (3)").collect()
    sql(s"RESTORE TABLE $target TO VERSION AS OF ${before.lastVersion}").collect()
    sql("DELETE FROM tme_rollback_src WHERE k=1")
    guarded(mv, "incremental_executed")
    assertMvCorrect(mv, query)
  }

  it("rejects foreign rows and transient property changes after the initial lag check") {
    def reject(mv: String, pending: Boolean)(interfere: String => Unit): Unit = {
      create(mv, "SELECT k FROM tme_race_src")
      def meta     = MvCatalog.lookup(spark, TableIdentifier(mv)).get
      def receipts = RefreshProfileCatalog.scanAll(spark).filter(_.stepName == RefreshEvidence.StepName)
      val before   = meta
      val recorded = receipts
      if (pending) sql("UPDATE tme_race_src SET k=k+1")
      var interfered = -1L
      val failure = intercept[IllegalArgumentException] {
        CommandConcurrencyInjection.withAfterRefreshCollect {
          interfere(s"delta.`${before.location}`")
          interfered = mvDataVersion(mv)
        } {
          guarded(mv, if (pending) "incremental_executed" else "no_pending_deltas")
        }
      }
      failure.getMessage should include("Unproven target maintenance")
      mvDataVersion(mv) shouldBe interfered
      CdfWatermarkCatalog.get(spark, mv, before.sourceTables.head) shouldBe None
      meta shouldBe before
      receipts shouldBe recorded
    }
    sql("CREATE TABLE tme_race_src USING DELTA AS SELECT 1 AS k")
    Seq(false, true).foreach { pending =>
      reject(s"tme_race_write_$pending", pending)(t => spark.sql(s"INSERT INTO $t VALUES (2)").collect())
      reject(s"tme_race_meta_$pending", pending) { t =>
        spark.sql(s"ALTER TABLE $t SET TBLPROPERTIES ('test.marker'='1')").collect()
        spark.sql(s"ALTER TABLE $t UNSET TBLPROPERTIES ('test.marker')").collect()
      }
    }
  }
}
