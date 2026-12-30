package org.openivm.spark.common

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBBatchOps, OpenIvmRocksDBRegistry, OpenIvmStatePaths, RocksDBCodec}
import org.rocksdb.RocksDB

/** Durable, rebuildable lookup entries for the current rows of an append-maintained view. */
private[spark] object AppendStateTargetIndexStore {
  private val Family      = RocksDBCodec.fromUtf8(RocksDB.DEFAULT_COLUMN_FAMILY)
  private val EntryPrefix = RocksDBCodec.utf8("append_state_target_index:v1:entry:")
  private val Manifest   = RocksDBCodec.utf8("append_state_target_index:v1:manifest")

  private def open(spark: SparkSession, view: String) =
    OpenIvmRocksDBRegistry.getOrOpen(
      spark,
      RetainedDeltaRows.statePath(spark, view),
      OpenIvmStatePaths.PerMvColumnFamilies
    )

  private def entryKey(key: Array[Byte]): Array[Byte] = EntryPrefix ++ key

  def manifest(spark: SparkSession, view: String): Option[Array[Byte]] = open(spark, view).get(Family, Manifest)

  def lookup(spark: SparkSession, view: String, keys: Seq[Array[Byte]]): Seq[Option[Array[Byte]]] =
    if (keys.isEmpty) Seq.empty else open(spark, view).multiGet(Family, keys.map(entryKey))

  def clear(spark: SparkSession, view: String): Unit = {
    val db = open(spark, view)
    db.withBatch { batch =>
      db.foreachPrefix(Family, EntryPrefix) { (key, _) =>
        OpenIvmRocksDBBatchOps.delete(db, batch, Family, key)
      }
      OpenIvmRocksDBBatchOps.delete(db, batch, Family, Manifest)
    }
    ()
  }

  /** Apply a target-version change and its manifest atomically; the cache is invalidated by a missing manifest. */
  def update(
      spark: SparkSession,
      view: String,
      deletes: Seq[Array[Byte]],
      puts: Seq[(Array[Byte], Array[Byte])],
      manifest: Array[Byte]
  ): Unit = {
    val db = open(spark, view)
    db.withBatch { batch =>
      deletes.foreach(key => OpenIvmRocksDBBatchOps.delete(db, batch, Family, entryKey(key)))
      puts.foreach { case (key, value) =>
        OpenIvmRocksDBBatchOps.put(db, batch, Family, entryKey(key), value)
      }
      OpenIvmRocksDBBatchOps.put(db, batch, Family, Manifest, manifest)
    }
    ()
  }

  /** Append one seed page without publishing a manifest until the full seed is durable. */
  def seedPage(spark: SparkSession, view: String, page: Seq[(Array[Byte], Array[Byte])]): Unit = {
    if (page.isEmpty) return
    val db = open(spark, view)
    db.withBatch { batch =>
      page.foreach { case (key, value) =>
        OpenIvmRocksDBBatchOps.put(db, batch, Family, entryKey(key), value)
      }
    }
    ()
  }

  def finishSeed(spark: SparkSession, view: String, manifest: Array[Byte]): Unit = {
    val db = open(spark, view)
    db.withBatch(batch => OpenIvmRocksDBBatchOps.put(db, batch, Family, Manifest, manifest))
    ()
  }
}
