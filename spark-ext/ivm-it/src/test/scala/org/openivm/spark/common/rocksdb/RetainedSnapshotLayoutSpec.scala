package org.openivm.spark.common.rocksdb

import java.io.File
import java.util.UUID

import org.openivm.spark.common.{FeatureGate, OpenIvmStatePaths, RetainedDeltaRows}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class RetainedSnapshotLayoutSpec extends IvmParitySpecBase("retained-snapshot-layout") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey       -> "false",
    FeatureGate.StateSyncIncrementalEnabledKey -> "true"
  )

  it("restores a mixed retained chain and reclaims unsealed blocks without moving recovery markers") {
    val view     = "mixed_layout"
    val identity = "source"
    val path     = RetainedDeltaRows.statePath(spark, view)
    def db       = OpenIvmRocksDBRegistry.getOrOpen(spark, path, OpenIvmStatePaths.PerMvColumnFamilies)
    def key(head: RetainedDeltaRows.Head, index: Int) = RocksDBCodec.utf8(s"accepted_input:v1:${head.id}:$index")
    def append(n: Long, parent: Option[RetainedDeltaRows.Head]) =
      RetainedDeltaRows.append(spark.range(n, n + 1).toDF(), view, identity, n, parent)

    val first = append(1L, None)
    UUID.fromString(first.id).version() shouldBe 4
    RetainedDeltaRows.committed(spark, view)
    db.hasColumnFamily("retained_blocks") shouldBe false
    db.get("default", key(first, 0)) should not be empty
    OpenIvmStateSync.backupNow(spark)
    OpenIvmStateSync.incrementalSnapshotCommitted(spark) shouldBe true

    val second = append(2L, Some(first))
    UUID.fromString(second.id).version() shouldBe 7
    UUID.fromString(second.id).variant() shouldBe 2
    RetainedDeltaRows.prepare(spark, view, "intent")
    db.get("default", key(second, 0)) shouldBe None
    db.get("retained_blocks", key(second, 0)) should not be empty
    db.get("retained_blocks", key(second, -2)) should not be empty
    val seal = RocksDBCodec.fromUtf8(db.get("default", key(second, -1)).get)
    seal.split("\n", -1).length shouldBe 7
    db.get("default", RocksDBCodec.utf8("accepted_input:pending")).map(RocksDBCodec.fromUtf8) shouldBe Some("intent")
    db.get("default", RocksDBCodec.utf8(s"accepted_input:staged:${second.id}")) should not be empty
    OpenIvmStateSync.backupNow(spark)

    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()
    OpenIvmStateSync.maybeRestore(spark)
    OpenIvmStateSync.incrementalSnapshotCommitted(spark) shouldBe true
    RetainedDeltaRows.pending(spark, view) shouldBe Some("intent")
    RetainedDeltaRows.committed(spark, view)
    RetainedDeltaRows.pending(spark, view) shouldBe None

    val abandoned = append(3L, Some(second))
    val store     = db
    store.withBatch(batch => store.delete(batch, "default", key(abandoned, -1)))
    RetainedDeltaRows.reclaim(spark, view, Set(second.id))
    db.get("retained_blocks", key(abandoned, 0)) shouldBe None
    val restored = RetainedDeltaRows.read(spark, view, second, identity, "mixed", spark.range(1).schema)
    restored.collect().map(_.getLong(0)).sorted.toList shouldBe List(1L, 2L)

    RetainedDeltaRows.retire(spark, view)
    Seq("default", "retained_blocks").foreach { family =>
      db.reader.scan(family, RocksDBCodec.utf8("accepted_input:")) shouldBe empty
    }
  }
}
