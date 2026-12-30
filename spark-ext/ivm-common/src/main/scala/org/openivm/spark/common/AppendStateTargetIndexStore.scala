package org.openivm.spark.common

import java.nio.ByteBuffer

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDB, OpenIvmRocksDBBatchOps, OpenIvmRocksDBRegistry, RocksDBCodec}
import org.rocksdb.RocksDB

/** Durable, rebuildable lookup entries for the current rows of an append-maintained view. */
private[spark] object AppendStateTargetIndexStore {
  private val Family          = RocksDBCodec.fromUtf8(RocksDB.DEFAULT_COLUMN_FAMILY)
  private val EntryPrefix     = RocksDBCodec.utf8("append_state_target_index:v1:entry:")
  private val FileCountPrefix = RocksDBCodec.utf8("append_state_target_index:v1:file_count:")
  private val OrderedPrefix   = RocksDBCodec.utf8("append_state_target_index:v1:ordered:")
  private val Manifest        = RocksDBCodec.utf8("append_state_target_index:v1:manifest")

  private def open(spark: SparkSession, view: String) =
    OpenIvmRocksDBRegistry.getOrOpen(
      spark,
      RetainedDeltaRows.statePath(spark, view),
      OpenIvmStatePaths.PerMvColumnFamilies
    )

  private def entryKey(key: Array[Byte]): Array[Byte] = EntryPrefix ++ key
  private def fileCountKey(path: String): Array[Byte] = FileCountPrefix ++ RocksDBCodec.utf8(path)

  def manifest(spark: SparkSession, view: String): Option[Array[Byte]] = open(spark, view).get(Family, Manifest)

  def lookup(spark: SparkSession, view: String, keys: Seq[Array[Byte]]): Seq[Option[Array[Byte]]] =
    if (keys.isEmpty) Seq.empty else open(spark, view).multiGet(Family, keys.map(entryKey))

  def orderedRange(
      spark: SparkSession,
      view: String,
      lower: Option[Array[Byte]],
      upper: Option[Array[Byte]],
      maxEntries: Int,
      maxBytes: Long
  ): Option[Vector[Array[Byte]]] = {
    val from  = lower.fold(OrderedPrefix)(bytes => OrderedPrefix ++ bytes)
    val until = upper.map(bytes => OrderedPrefix ++ bytes)
    try Some(open(spark, view).boundedRangeScan(Family, OrderedPrefix, from, until, maxEntries, maxBytes).map(_._2))
    catch { case _: OpenIvmRocksDB.PrefixReadLimitExceeded => None }
  }

  def fileCounts(spark: SparkSession, view: String): Map[String, Long] = {
    val result = scala.collection.mutable.Map.empty[String, Long]
    open(spark, view).foreachPrefix(Family, FileCountPrefix) { (key, value) =>
      result(RocksDBCodec.fromUtf8(key.drop(FileCountPrefix.length))) = ByteBuffer.wrap(value).getLong
    }
    result.toMap
  }

  def clear(spark: SparkSession, view: String): Unit = {
    val db = open(spark, view)
    db.withBatch { batch =>
      db.foreachPrefix(Family, EntryPrefix) { (key, _) =>
        OpenIvmRocksDBBatchOps.delete(db, batch, Family, key)
      }
      db.foreachPrefix(Family, FileCountPrefix) { (key, _) =>
        OpenIvmRocksDBBatchOps.delete(db, batch, Family, key)
      }
      db.foreachPrefix(Family, OrderedPrefix) { (key, _) =>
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
      removedFiles: Seq[String],
      fileCounts: Map[String, Long],
      manifest: Array[Byte],
      orderedDeletes: Seq[Array[Byte]] = Seq.empty,
      orderedPuts: Seq[(Array[Byte], Array[Byte])] = Seq.empty
  ): Unit = {
    val db = open(spark, view)
    db.withBatch { batch =>
      deletes.foreach(key => OpenIvmRocksDBBatchOps.delete(db, batch, Family, entryKey(key)))
      puts.foreach { case (key, value) =>
        OpenIvmRocksDBBatchOps.put(db, batch, Family, entryKey(key), value)
      }
      removedFiles.foreach(path => OpenIvmRocksDBBatchOps.delete(db, batch, Family, fileCountKey(path)))
      fileCounts.foreach { case (path, count) =>
        OpenIvmRocksDBBatchOps.put(db, batch, Family, fileCountKey(path), ByteBuffer.allocate(8).putLong(count).array())
      }
      orderedDeletes.foreach(key => OpenIvmRocksDBBatchOps.delete(db, batch, Family, OrderedPrefix ++ key))
      orderedPuts.foreach { case (key, value) =>
        OpenIvmRocksDBBatchOps.put(db, batch, Family, OrderedPrefix ++ key, value)
      }
      OpenIvmRocksDBBatchOps.put(db, batch, Family, Manifest, manifest)
    }
    ()
  }

  /** Append one seed page without publishing a manifest until the full seed is durable. */
  def seedPage(
      spark: SparkSession,
      view: String,
      page: Seq[(Array[Byte], Array[Byte])],
      orderedPage: Seq[(Array[Byte], Array[Byte])] = Seq.empty
  ): Unit = {
    if (page.isEmpty) return
    val db = open(spark, view)
    db.withBatch { batch =>
      page.foreach { case (key, value) =>
        OpenIvmRocksDBBatchOps.put(db, batch, Family, entryKey(key), value)
      }
      orderedPage.foreach { case (key, value) =>
        OpenIvmRocksDBBatchOps.put(db, batch, Family, OrderedPrefix ++ key, value)
      }
    }
    ()
  }

  def finishSeed(spark: SparkSession, view: String, counts: Map[String, Long], manifest: Array[Byte]): Unit = {
    val db = open(spark, view)
    db.withBatch { batch =>
      counts.foreach { case (path, count) =>
        OpenIvmRocksDBBatchOps.put(db, batch, Family, fileCountKey(path), ByteBuffer.allocate(8).putLong(count).array())
      }
      OpenIvmRocksDBBatchOps.put(db, batch, Family, Manifest, manifest)
    }
    ()
  }
}
