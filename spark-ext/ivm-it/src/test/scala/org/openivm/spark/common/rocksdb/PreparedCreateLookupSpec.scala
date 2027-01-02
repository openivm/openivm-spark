package org.openivm.spark.common.rocksdb

import java.io.File
import java.nio.file.{Files, Paths}
import java.security.MessageDigest
import java.nio.charset.StandardCharsets.UTF_8

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog, OpenIvmStatePaths, RocksDbMvCatalogBackend}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class PreparedCreateLookupSpec extends IvmParitySpecBase("prepared-create-lookup") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey       -> "false",
    FeatureGate.StateSyncIncrementalEnabledKey -> "false",
    "spark.openivm.lookupCache.enabled"        -> "true"
  )

  Seq(false, true).foreach { changed =>
    it(s"runs ordinary dbt recovery after a synchronized empty preparation (changed SQL=$changed)") {
      val suffix   = if (changed) "changed" else "same"
      val source   = s"default.pcl_${suffix}_src"
      val view     = s"default.pcl_${suffix}_mv"
      val sibling  = s"default.pcl_${suffix}_healthy"
      val name     = spark.sessionState.sqlParser.parseTableIdentifier(view)
      val original = s"SELECT v FROM $source WHERE v >= 7"
      val query    = if (changed) original.replace("v >= 7", "v >= 8") else original
      val hash     = MessageDigest.getInstance("MD5").digest(query.getBytes(UTF_8)).map(b => f"${b & 255}%02x").mkString
      sql(s"CREATE TABLE $source (v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      sql(s"INSERT INTO $source VALUES (7), (7), (8), (9), (NULL)")
      MvCatalog.prepareCreate(spark, name)
      sql(s"CREATE MATERIALIZED VIEW $sibling REFRESH POLICY INCREMENTAL STRICT AS $original")
      val healthy   = MvCatalog.lookupStored(spark, spark.sessionState.sqlParser.parseTableIdentifier(sibling)).get
      val healthyId = DeltaTableVersion.requireSnapshot(spark, healthy.location).metadata.id
      OpenIvmStateSync.backupNow(spark)
      OpenIvmRocksDBRegistry.closeAll()
      deleteDir(new File(warehouseDir, "_openivm"))
      OpenIvmStateSync.resetForTesting()
      OpenIvmStateSync.maybeRestore(spark)
      Files.isRegularFile(Paths.get(OpenIvmStatePaths.perMvDbPath(spark, view)).resolve("CURRENT")) shouldBe true
      spark.catalog.tableExists(view) shouldBe false
      val probe = sql(s"SHOW OPENIVM REFRESH ELIGIBILITY $view EXPECT QUERY HASH '$hash'").head()
      probe.getAs[String]("status") shouldBe "lifecycle_required"
      probe.getAs[String]("reason") shouldBe "registration_missing"
      sql(
        s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view " +
          s"TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
      assertMvCorrect(view, query)
      sql(s"INSERT INTO $source VALUES (9), (6)")
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").collect()
      assertMvCorrect(view, query)
      DeltaTableVersion.requireSnapshot(spark, healthy.location).metadata.id shouldBe healthyId
      sql(s"REFRESH MATERIALIZED VIEW $sibling").collect()
      assertMvCorrect(sibling, original)
    }
  }

  it("keeps the read-only publication guard for an unpublished intent") {
    val name   = TableIdentifier("pcl_intent", Some("default"))
    val intent = "unpublished-first-create".getBytes(UTF_8)
    RocksDbMvCatalogBackend.preparePublication(spark, name, intent)
    intercept[IllegalStateException](MvCatalog.lookupReadOnly(spark, name)).getMessage should include(
      "Incomplete MV registration"
    )
    RocksDbMvCatalogBackend.pendingPublication(spark, name, intent) shouldBe true
  }

  Seq("meta", "properties").foreach { family =>
    it(s"refuses partial registration in $family without changing its bytes") {
      val name  = TableIdentifier(s"pcl_partial_$family", Some("default"))
      val path  = OpenIvmStatePaths.perMvDbPath(spark, name.unquotedString)
      val db    = OpenIvmRocksDBRegistry.getOrOpen(spark, path, OpenIvmStatePaths.PerMvColumnFamilies)
      val key   = RocksDBCodec.utf8(if (family == "meta") "name" else "unknown.owner")
      val value = RocksDBCodec.utf8(name.unquotedString)
      db.withBatch(batch => OpenIvmRocksDBBatchOps.put(db, batch, family, key, value))
      intercept[IllegalStateException](MvCatalog.lookupReadOnly(spark, name)).getMessage should include(
        "Incomplete MV registration"
      )
      db.get(family, key).get.toVector shouldBe value.toVector
    }
  }
}
