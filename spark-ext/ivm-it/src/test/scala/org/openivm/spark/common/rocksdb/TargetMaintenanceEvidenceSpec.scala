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

  private def restore(): Unit = {
    DeltaLog.clearCache()
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(local)
    OpenIvmStateSync.resetForTesting()
    startSpark(extraSparkConf)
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
      def files = spark.read
        .format("delta")
        .load(before.location)
        .inputFiles
        .map(f => new File(new URI(f)).toPath.toRealPath())
        .toSet
      val beforeFiles = files
      val maintenance = spark.newSession()
      maintenance.conf.set("spark.sql.sources.parallelPartitionDiscovery.parallelism", "1")
      val target = s"delta.`${before.location}`"
      if (compact) maintenance.sql(s"OPTIMIZE $target").collect()
      val lite   = if (spark.version.startsWith("4.")) " LITE" else ""
      val vacuum = s"VACUUM $target$lite RETAIN 168 HOURS"
      maintenance.sql(s"$vacuum DRY RUN").collect() shouldBe empty
      maintenance.sql(vacuum).collect()
      val end = mvDataVersion(mv)
      end should be > before.lastVersion
      if (compact) {
        // Simulate normal retention retiring one obsolete file, never an active file.
        val obsolete = beforeFiles -- files
        obsolete should not be empty
        Files.move(obsolete.head, new File(warehouseDir, "retired.parquet").toPath)
      }

      restore()
      meta shouldBe before
      val id = guarded(mv, "no_pending_deltas")
      restore()
      meta shouldBe before.copy(lastVersion = end)
      mvDataVersion(mv) shouldBe end
      cursor shouldBe consumed
      RefreshEvidence.evidence(spark, mv, prior) shouldBe previous
      val row = new ObjectMapper().readTree(RefreshEvidence.evidence(spark, mv, id))
      row.get("mv_version").asLong() shouldBe end
      row.get("sources").get(0).get("version").asLong() shouldBe input
      row.get("evaluation_clock").isNull shouldBe true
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

  it("repairs only the committed AUTO cut after checking the target, not an unread append") {
    val mv = "tme_auto"
    sql("CREATE TABLE tme_auto_rows (k INT) USING DELTA")
    sql("CREATE TABLE tme_auto_lookup (k INT, v INT) USING DELTA")
    sql("INSERT INTO tme_auto_rows VALUES (1), (2)")
    sql("INSERT INTO tme_auto_lookup VALUES (1, 10)")
    val query = "SELECT l.k, r.v FROM tme_auto_rows l LEFT JOIN tme_auto_lookup r ON l.k = r.k"
    sql(s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') AS $query")
    def meta   = MvCatalog.lookup(spark, TableIdentifier(mv)).get
    val source = meta.sourceTables.find(_.endsWith(".tme_auto_lookup")).get
    def cursor = CdfWatermarkCatalog.get(spark, mv, source)
    CdfWatermarkCatalog.put(spark, mv, source, 0L)
    val id = CommandConcurrencyInjection.withAfterRefreshCollect {
      cursor shouldBe Some(0L)
      sql("INSERT INTO tme_auto_lookup VALUES (2, 20)").collect()
    }(guarded(mv, "no_pending_deltas"))
    cursor shouldBe Some(1L)
    guarded(mv, "incremental_executed")
    cursor shouldBe Some(2L)
    assertMvCorrect(mv, query)
    val actual   = RefreshEvidence.actual(spark, mv, id)
    val expected = RefreshEvidence.expected(spark, mv, id)
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L

    CdfWatermarkCatalog.put(spark, mv, source, 1L)
    val before = meta
    val failure = intercept[IllegalArgumentException] {
      CommandConcurrencyInjection.withAfterRefreshCollect {
        spark.sql(s"ALTER TABLE delta.`${before.location}` SET TBLPROPERTIES ('test.marker'='1')").collect()
      }(guarded(mv, "no_pending_deltas"))
    }
    failure.getMessage should include("Unproven target maintenance")
    cursor shouldBe Some(1L)
    meta shouldBe before
  }

  it("rejects a same-version replacement of a quiet peer before repairing a lagging cursor") {
    val mv = "tme_peer"
    sql("CREATE TABLE tme_events (id INT) USING DELTA")
    sql("INSERT INTO tme_events VALUES (1)")
    sql("CREATE TABLE tme_items USING DELTA AS SELECT 1 AS id, 'old' AS label")
    create(mv, "SELECT e.id, i.label FROM tme_events e LEFT JOIN tme_items i ON e.id=i.id")
    def meta   = MvCatalog.lookup(spark, TableIdentifier(mv)).get
    val before = meta
    val source = before.sourceTables.find(_.endsWith(".tme_events")).get
    CdfWatermarkCatalog.put(spark, mv, source, 0L)
    val failure = intercept[IllegalArgumentException] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize {
        sql("DROP TABLE tme_items")
        sql("CREATE TABLE tme_items USING DELTA AS SELECT 1 AS id, 'new' AS label")
      }(guarded(mv, "no_pending_deltas"))
    }
    failure.getMessage should include("Cannot verify the committed CDF source default.tme_items")
    CdfWatermarkCatalog.get(spark, mv, source) shouldBe Some(0L)
    meta shouldBe before
  }

  it("rejects foreign rows and transient property changes after the initial lag check") {
    def reject(mv: String)(interfere: String => Unit): Unit = {
      create(mv, "SELECT k FROM tme_race_src")
      def meta     = MvCatalog.lookup(spark, TableIdentifier(mv)).get
      def receipts = RefreshProfileCatalog.scanAll(spark).filter(_.stepName == RefreshEvidence.StepName)
      val before   = meta
      val recorded = receipts
      val failure = intercept[IllegalArgumentException] {
        CommandConcurrencyInjection.withAfterRefreshCollect(interfere(s"delta.`${before.location}`")) {
          guarded(mv, "no_pending_deltas")
        }
      }
      failure.getMessage should include("Unproven target maintenance")
      meta shouldBe before
      receipts shouldBe recorded
    }
    sql("CREATE TABLE tme_race_src USING DELTA AS SELECT 1 AS k")
    reject("tme_race_write")(t => spark.sql(s"INSERT INTO $t VALUES (2)").collect())
    reject("tme_race_meta") { t =>
      spark.sql(s"ALTER TABLE $t SET TBLPROPERTIES ('test.marker'='1')").collect()
      spark.sql(s"ALTER TABLE $t UNSET TBLPROPERTIES ('test.marker')").collect()
    }
  }
}
