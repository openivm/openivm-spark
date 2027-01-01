package org.openivm.spark.common.rocksdb

import java.io.File
import java.net.URI
import java.nio.file.Files

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.commons.codec.digest.DigestUtils
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.{CommandConcurrencyInjection, MaterializedViewLifecycle, RefreshEvidence}
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog, MvMetadata, RefreshProfileCatalog}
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

  private def maintained(before: MvMetadata, version: Long): MvMetadata = {
    val log    = DeltaLog.forTable(spark, before.location)
    val head   = log.update()
    val file   = new Path(log.logPath, f"$version%020d.json")
    val stream = file.getFileSystem(log.newDeltaHadoopConf()).open(file)
    val hash =
      try DigestUtils.sha256Hex(stream)
      finally stream.close()
    before.copy(
      lastVersion = version,
      properties = before.properties + ("_ivm_target_history" -> s"$version:${head.metadata.id}:${log.dataPath}:$hash")
    )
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
      meta shouldBe maintained(before, end)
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
    CommandConcurrencyInjection.withAfterRefreshCollect {
      spark.sql(s"ALTER TABLE delta.`${before.location}` SET TBLPROPERTIES ('test.marker'='1')").collect()
    }(guarded(mv, "no_pending_deltas"))
    cursor shouldBe Some(2L)
    meta shouldBe maintained(before, mvDataVersion(mv))
    assertMvCorrect(mv, query)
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
    def cursors = CdfWatermarkCatalog.getAll(spark, mv, before.sourceTables)
    val saved   = cursors
    val version = mvDataVersion(mv)
    val rows    = spark.read.format("delta").load(before.location).collect().toSeq
    val failure = intercept[IllegalArgumentException] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize {
        sql("DROP TABLE tme_items")
        sql("CREATE TABLE tme_items USING DELTA AS SELECT 1 AS id, 'new' AS label")
      }(guarded(mv, "no_pending_deltas"))
    }
    failure.getMessage should include("CDF input 'default.tme_items' changed physical identity after collection")
    CdfWatermarkCatalog.get(spark, mv, source) shouldBe Some(0L)
    cursors shouldBe saved
    mvDataVersion(mv) shouldBe version
    spark.read.format("delta").load(before.location).collect().toSeq should contain theSameElementsAs rows
    meta shouldBe before
  }

  private def restoreProjection(net: Boolean): Unit =
    restore(
      Map(
        FeatureGate.StrictRepairEnabledKey                   -> "false",
        "spark.openivm.refresh.appendOnlyProjection.enabled" -> net.toString
      )
    )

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
      val target   = s"delta.`${before.location}`"
      spark.sql(s"ALTER TABLE $target SET TBLPROPERTIES ('test.marker'='1')").collect()
      spark.sql(s"ALTER TABLE $target SET TBLPROPERTIES ('delta.feature.allowColumnDefaults'='supported')").collect()
      val end = maintain(mv, compact = true, zOrder = "ZORDER BY (id)")
      restoreProjection(net)
      meta shouldBe before
      sql(s"UPDATE $src SET tag='b2' WHERE seq=2")
      val id = CommandConcurrencyInjection.withBeforeRefreshFinalize {
        meta.lastVersion shouldBe before.lastVersion
        meta.changeWatermarks shouldBe before.changeWatermarks
        cursor shouldBe None
        val written = mvDataVersion(mv)
        written should be > end
        spark.newSession().sql(s"OPTIMIZE delta.`${before.location}` ZORDER BY (id)").collect()
        mvDataVersion(mv) should be > written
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

  it("keeps the original ordinary pin for legacy projections without granting guarded refresh") {
    Seq(false, true).foreach { net =>
      restoreProjection(net)
      val src   = s"tme_legacy_${net}_src"
      val mv    = s"tme_legacy_${net}_mv"
      val query = s"SELECT k FROM $src"
      def meta  = MvCatalog.lookup(spark, TableIdentifier(mv)).get
      sql(s"CREATE TABLE $src (k INT, seq INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,1),(2,2),(2,3)")
      create(mv, query)
      MvCatalog.upsert(spark, meta.copy(properties = meta.properties - MvMetadata.TargetDeltaTableIdKey))
      val before = meta
      val end    = maintain(mv, compact = false)
      end should be > before.lastVersion
      sql(s"DELETE FROM $src WHERE seq=2")
      intercept[IllegalStateException](guarded(mv, "incremental_executed")).getMessage should
        include("no matching persisted physical Delta table ID")
      meta shouldBe before
      mvDataVersion(mv) shouldBe end
      refreshMv(mv)
      assertMvCorrect(mv, query)
      meta.properties.contains(MvMetadata.TargetDeltaTableIdKey) shouldBe false
      CdfWatermarkCatalog.get(spark, mv, before.sourceTables.head) shouldBe Some(2L)
    }
    restore()
  }

  it("refuses to publish a projection after another writer restores or appends to the target") {
    for (net <- Seq(false, true); rollback <- Seq(true, false)) {
      val src      = s"tme_post_${net}_${rollback}_src"
      val mv       = s"tme_post_${net}_${rollback}_mv"
      val query    = s"SELECT id, tag FROM $src"
      def meta     = MvCatalog.lookup(spark, TableIdentifier(mv)).get
      def receipts = RefreshProfileCatalog.scanAll(spark).filter(_.stepName == RefreshEvidence.StepName)
      sql(s"CREATE TABLE $src (id INT, tag STRING, seq INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,'a',1),(2,'b',2),(2,'b',3)")
      create(mv, query)
      val before = meta
      val end    = maintain(mv, compact = true, zOrder = "ZORDER BY (id)")
      restoreProjection(net)
      sql(s"UPDATE $src SET tag='b2' WHERE seq=2")
      val previous = receipts
      val other    = spark.newSession()
      val target   = s"delta.`${before.location}`"
      var raced    = -1L
      val failure = intercept[IllegalStateException] {
        CommandConcurrencyInjection.withBeforeRefreshFinalize {
          val written = mvDataVersion(mv)
          written should be > end
          assertMvCorrect(mv, query)
          other
            .sql(
              if (rollback) s"RESTORE TABLE $target TO VERSION AS OF $end"
              else s"INSERT INTO $target VALUES (9,'foreign')"
            )
            .collect()
          raced = mvDataVersion(mv)
          raced should be > written
        }(guarded(mv, "incremental_executed"))
      }
      failure.getMessage should include("Unproven projection")
      mvDataVersion(mv) shouldBe raced
      meta shouldBe before
      CdfWatermarkCatalog.get(spark, mv, before.sourceTables.head) shouldBe None
      receipts shouldBe previous
      assertMvCorrect(
        mv,
        if (rollback) s"SELECT id, tag FROM $src VERSION AS OF 1" else s"$query UNION ALL SELECT 9,'foreign'"
      )
    }
    restore()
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
    val restored = mvDataVersion(mv)
    refreshMv(mv)
    assertCut(mv, guarded(mv, "no_pending_deltas"), before.lastVersion, 1L)
    mvDataVersion(mv) shouldBe restored
    MvCatalog.lookup(spark, before.name) shouldBe Some(before)
    CdfWatermarkCatalog.get(spark, mv, before.sourceTables.head) shouldBe None
    assertMvCorrect(mv, query)
    sql("DELETE FROM tme_rollback_src WHERE k=1")
    guarded(mv, "incremental_executed")
    assertMvCorrect(mv, query)
  }

  it("rejects foreign rows and transient feed changes after the initial lag check") {
    def reject(mv: String, pending: Boolean)(interfere: String => Unit): Unit = {
      create(mv, "SELECT k FROM tme_race_src")
      def meta     = MvCatalog.lookup(spark, TableIdentifier(mv)).get
      def receipts = RefreshProfileCatalog.scanAll(spark).filter(_.stepName == RefreshEvidence.StepName)
      val before   = meta
      val recorded = receipts
      if (pending) sql("UPDATE tme_race_src SET k=k+1")
      var interfered = -1L
      val failure = intercept[IllegalStateException] {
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
        spark.sql(s"ALTER TABLE $t SET TBLPROPERTIES ('delta.enableChangeDataFeed'='false')").collect()
        spark.sql(s"ALTER TABLE $t SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')").collect()
      }
    }
  }
}
