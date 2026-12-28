package org.openivm.spark.common.rocksdb

import java.io.File
import java.security.MessageDigest
import java.util.UUID

import org.openivm.spark.common.{FeatureGate, OpenIvmStatePaths, RetainedDeltaRows}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class RetainedSnapshotLayoutSpec extends IvmParitySpecBase("retained-snapshot-layout") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey       -> "false",
    FeatureGate.StateSyncIncrementalEnabledKey -> "true",
    FeatureGate.StateSyncIncrementalOneWayKey  -> "true"
  )

  it("restores a mixed retained chain and reclaims unsealed blocks without moving recovery markers") {
    val view     = "mixed_layout"
    val identity = "source"
    val path     = RetainedDeltaRows.statePath(spark, view)
    def db       = OpenIvmRocksDBRegistry.getOrOpen(spark, path, OpenIvmStatePaths.PerMvColumnFamilies)
    def key(head: RetainedDeltaRows.Head, index: Int) = RocksDBCodec.utf8(s"accepted_input:v1:${head.id}:$index")
    def append(n: Long, parent: Option[RetainedDeltaRows.Head]) =
      RetainedDeltaRows.append(spark.range(n, n + 1).toDF(), view, identity, n, parent)

    val blocks = OpenIvmRocksDB.RetainedBlocks
    def orderedKey(head: RetainedDeltaRows.Head, ordinal: Long) =
      RocksDBCodec.utf8(s"accepted_input:v1:${head.id}:b") ++ RocksDBCodec.encodeLongBE(ordinal)

    val first = append(1L, None)
    RetainedDeltaRows.committed(spark, view)
    db.hasColumnFamily(blocks) shouldBe false
    db.get("default", key(first, 0)) should not be empty
    OpenIvmStateSync.backupNow(spark)
    OpenIvmStateSync.incrementalSnapshotCommitted(spark) shouldBe true

    // A previous V3 seal names the family but stores decimal keys. Give it a v4 ID and the
    // same row as its parent, so recovery has to preserve duplicates across all three layouts.
    val oldId       = UUID.randomUUID().toString
    val oldSeal     = RocksDBCodec.utf8(s"$identity\n2\n1\n${first.id}\n1\n${first.digest}\n$blocks")
    val oldChecksum = db.get("default", key(first, -2)).get
    val oldDigest   = MessageDigest.getInstance("SHA-256").digest(oldChecksum ++ oldSeal)
    val old         = RetainedDeltaRows.Head(oldId, 2L, oldDigest.map(b => f"${b & 255}%02x").mkString)
    val writer      = db
    val row         = writer.get("default", key(first, 0)).get
    writer.withBatch { batch =>
      writer.ensureColumnFamilyInBatch(blocks)
      writer.put(batch, blocks, key(old, 0), row)
      writer.put(batch, blocks, key(old, -2), oldChecksum)
      writer.put(batch, "default", key(old, -1), oldSeal)
    }

    val second = append(3L, Some(old))
    UUID.fromString(second.id).version() shouldBe 7
    UUID.fromString(second.id).variant() shouldBe 2
    RetainedDeltaRows.prepare(spark, view, "intent")
    db.get("default", key(second, 0)) shouldBe None
    db.get(blocks, orderedKey(second, 0)) should not be empty
    db.get(blocks, orderedKey(second, 1)) should not be empty
    val seal = RocksDBCodec.fromUtf8(db.get("default", key(second, -1)).get)
    seal.split("\n", -1).length shouldBe 7
    seal.endsWith(s"\n$blocks:2") shouldBe true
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

    val abandoned = append(4L, Some(second))
    val store     = db
    store.withBatch(batch => store.delete(batch, "default", key(abandoned, -1)))
    RetainedDeltaRows.reclaim(spark, view, Set(second.id))
    db.reader.scan(blocks, RocksDBCodec.utf8(s"accepted_input:v1:${abandoned.id}:")) shouldBe empty
    val restored = RetainedDeltaRows.read(spark, view, second, identity, "mixed", spark.range(1).schema)
    restored.collect().map(_.getLong(0)).sorted.toList shouldBe List(1L, 1L, 3L)

    RetainedDeltaRows.retire(spark, view)
    Seq("default", blocks).foreach { family =>
      db.reader.scan(family, RocksDBCodec.utf8("accepted_input:")) shouldBe empty
    }
  }
}

/** A single segment larger than several flushes, with a tiny driver pull budget. */
class RetainedSegmentFlushSpec extends IvmParitySpecBase("retained-segment-flush") with CdfMode {
  import scala.jdk.CollectionConverters._

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey       -> "false",
    FeatureGate.StateSyncIncrementalEnabledKey -> "true",
    FeatureGate.StateSyncIncrementalOneWayKey  -> "true",
    OpenIvmRocksDBConf.WalEnabledKey           -> "false",
    OpenIvmRocksDBConf.MultiProcessKey         -> "false"
  )

  it("keeps a grouped append in disjoint SST ranges across three flushes and restores every row") {
    val view         = "grouped_flush"
    val identity     = "source"
    val path         = RetainedDeltaRows.statePath(spark, view)
    def db           = OpenIvmRocksDBRegistry.getOrOpen(spark, path, OpenIvmStatePaths.PerMvColumnFamilies)
    def rows(n: Int) = spark.range(0L, n.toLong, 1L, n).selectExpr("CAST(42 AS BIGINT) AS k")

    // Calibrate one block on the legacy layout, then commit V3 before creating the optional family.
    val first = RetainedDeltaRows.append(rows(1), view, identity, 1L, None)
    val size  = db.get("default", RocksDBCodec.utf8(s"accepted_input:v1:${first.id}:0")).get.length
    RetainedDeltaRows.committed(spark, view)
    OpenIvmStateSync.backupNow(spark)
    OpenIvmStateSync.incrementalSnapshotCommitted(spark) shouldBe true

    // Twelve identical single-row partitions in groups of four cross the 9/10 boundary.
    // With WAL disabled each pull flushes synchronously. Stay below the four-file L0 trigger.
    val grouped = RetainedDeltaRows.append(rows(12), view, identity, 2L, Some(first), pullBytes = 4L * size)
    RetainedDeltaRows.committed(spark, view)
    val files = db.withCheckpointIdentity { store =>
      store.handle.getLiveFilesMetaData.asScala.iterator
        .filter(meta => RocksDBCodec.fromUtf8(meta.columnFamilyName()) == OpenIvmRocksDB.RetainedBlocks)
        .map(meta => (meta.smallestKey(), meta.largestKey()))
        .toVector
        .sortWith((a, b) => java.util.Arrays.compareUnsigned(a._1, b._1) < 0)
    }.get
    files.size shouldBe 3
    files.zip(files.tail).foreach { case ((_, end), (start, _)) =>
      java.util.Arrays.compareUnsigned(end, start) should be < 0
    }

    OpenIvmStateSync.backupNow(spark)
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()
    OpenIvmStateSync.maybeRestore(spark)
    val restored = RetainedDeltaRows.read(spark, view, grouped, identity, "grouped", rows(1).schema)
    restored.collect().map(_.getLong(0)).toList shouldBe List.fill(13)(42L)
  }
}
