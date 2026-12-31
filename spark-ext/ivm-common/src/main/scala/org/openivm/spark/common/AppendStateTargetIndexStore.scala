package org.openivm.spark.common

import java.nio.ByteBuffer
import java.util.Arrays
import java.util.concurrent.ConcurrentHashMap

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDB, OpenIvmRocksDBBatchOps, OpenIvmRocksDBRegistry, RocksDBCodec}
import org.rocksdb.RocksDB

/** Durable, rebuildable lookup entries for the current rows of an append-maintained view. */
private[spark] object AppendStateTargetIndexStore {
  private val Family               = RocksDBCodec.fromUtf8(RocksDB.DEFAULT_COLUMN_FAMILY)
  private val EntryPrefix          = RocksDBCodec.utf8("append_state_target_index:v1:entry:")
  private val FileCountPrefix      = RocksDBCodec.utf8("append_state_target_index:v1:file_count:")
  private val OrderedPrefix        = RocksDBCodec.utf8("append_state_target_index:v1:ordered:")
  private val Manifest             = RocksDBCodec.utf8("append_state_target_index:v1:manifest")
  private val SeedIntent           = RocksDBCodec.utf8("append_state_target_index:v1:seed_intent")
  private val SeedPagePrefix       = RocksDBCodec.utf8("append_state_target_index:v1:seed_page:")
  private val maintenanceLocks     = new ConcurrentHashMap[String, Object]()
  private val MutationPageSize     = 8192
  private val MaxMutationPageBytes = 8L * 1024L * 1024L

  private def open(spark: SparkSession, view: String) =
    OpenIvmRocksDBRegistry.getOrOpen(
      spark,
      OpenIvmStatePaths.appendIndexDbPath(spark, view),
      OpenIvmStatePaths.PerMvColumnFamilies
    )

  private def entryKey(key: Array[Byte]): Array[Byte]        = EntryPrefix ++ key
  private def fileCountKey(path: String): Array[Byte]        = FileCountPrefix ++ RocksDBCodec.utf8(path)
  private def seedPageKey(pageId: Vector[Byte]): Array[Byte] = (SeedPagePrefix ++ pageId).toArray

  def withMaintenanceLock[A](spark: SparkSession, view: String)(body: => A): A = {
    val path = OpenIvmStatePaths.appendIndexDbPath(spark, view)
    maintenanceLocks.computeIfAbsent(path, _ => new Object).synchronized(body)
  }

  def manifest(spark: SparkSession, view: String): Option[Array[Byte]] =
    if (OpenIvmStatePaths.isExistingDb(OpenIvmStatePaths.appendIndexDbPath(spark, view)))
      open(spark, view).get(Family, Manifest)
    else None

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

  def clear(spark: SparkSession, view: String): Unit = withMaintenanceLock(spark, view) {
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
      db.foreachPrefix(Family, SeedPagePrefix) { (key, _) =>
        OpenIvmRocksDBBatchOps.delete(db, batch, Family, key)
      }
      OpenIvmRocksDBBatchOps.delete(db, batch, Family, Manifest)
      OpenIvmRocksDBBatchOps.delete(db, batch, Family, SeedIntent)
    }
    ()
  }

  /** Start or resume a seed fenced to the exact target manifest. Page receipts live beside the index data. */
  def beginSeed(spark: SparkSession, view: String, expectedManifest: Array[Byte]): Set[Vector[Byte]] =
    withMaintenanceLock(spark, view) {
      val db = open(spark, view)
      db.get(Family, SeedIntent) match {
        case Some(intent) if Arrays.equals(intent, expectedManifest) =>
          db.prefixScan(Family, SeedPagePrefix).map { case (key, _) => key.drop(SeedPagePrefix.length).toVector }.toSet
        case _ =>
          clear(spark, view)
          val fresh = open(spark, view)
          fresh.withBatch { batch =>
            OpenIvmRocksDBBatchOps.put(fresh, batch, Family, SeedIntent, expectedManifest)
          }
          Set.empty
      }
    }

  /** Apply target-version changes behind an absent manifest and publish only after the staged writes are durable. */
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
  ): Unit = withMaintenanceLock(spark, view) {
    val db = open(spark, view)
    db.withNativeHandle("append_state_index_update") {
      val hasMutations =
        deletes.nonEmpty || puts.nonEmpty || removedFiles.nonEmpty || fileCounts.nonEmpty || orderedDeletes.nonEmpty ||
          orderedPuts.nonEmpty
      if (hasMutations) {
        db.withBatch { batch => OpenIvmRocksDBBatchOps.delete(db, batch, Family, Manifest) }
        val allDeletes =
          deletes.iterator.map(entryKey) ++ removedFiles.iterator.map(fileCountKey) ++
            orderedDeletes.iterator.map(key => OrderedPrefix ++ key)
        stageDeletes(db, allDeletes)
        val allPuts =
          puts.iterator.map { case (key, value) => entryKey(key) -> value } ++
            fileCounts.iterator.map { case (path, count) =>
              fileCountKey(path) -> ByteBuffer.allocate(8).putLong(count).array()
            } ++
            orderedPuts.iterator.map { case (key, value) => (OrderedPrefix ++ key) -> value }
        stagePuts(db, allPuts)
      }
      db.withBatch { batch => OpenIvmRocksDBBatchOps.put(db, batch, Family, Manifest, manifest) }
    }
    db.cleanup(db.conf.minVersionsToRetain)
    ()
  }

  private def stageDeletes(db: OpenIvmRocksDB, keys: Iterator[Array[Byte]]): Unit = {
    val input = keys.buffered
    while (input.hasNext) {
      val page  = Vector.newBuilder[Array[Byte]]
      var count = 0
      var bytes = 0L
      while (input.hasNext && count < MutationPageSize && bytes < MaxMutationPageBytes) {
        val key = input.next()
        page += key
        count += 1
        bytes += key.length
      }
      db.mutateStaged(Family, page.result(), Seq.empty)
    }
  }

  private def stagePuts(db: OpenIvmRocksDB, puts: Iterator[(Array[Byte], Array[Byte])]): Unit = {
    val input = puts.buffered
    while (input.hasNext) {
      val page  = Vector.newBuilder[(Array[Byte], Array[Byte])]
      var count = 0
      var bytes = 0L
      while (input.hasNext && count < MutationPageSize && bytes < MaxMutationPageBytes) {
        val put = input.next()
        page += put
        count += 1
        bytes += put._1.length.toLong + put._2.length.toLong
      }
      db.mutateStaged(Family, Seq.empty, page.result())
    }
  }

  /** Commit a bounded seed page and its receipt atomically, so resume never trusts a receipt ahead of its rows. */
  def seedPage(
      spark: SparkSession,
      view: String,
      pageId: Vector[Byte],
      page: Seq[(Array[Byte], Array[Byte])],
      orderedPage: Seq[(Array[Byte], Array[Byte])] = Seq.empty
  ): Unit = withMaintenanceLock(spark, view) {
    if (page.isEmpty) return
    val db = open(spark, view)
    db.withBatch { batch =>
      page.foreach { case (key, value) => OpenIvmRocksDBBatchOps.put(db, batch, Family, entryKey(key), value) }
      orderedPage.foreach { case (key, value) =>
        OpenIvmRocksDBBatchOps.put(db, batch, Family, OrderedPrefix ++ key, value)
      }
      OpenIvmRocksDBBatchOps.put(db, batch, Family, seedPageKey(pageId), Array.emptyByteArray)
    }
  }

  def finishSeed(spark: SparkSession, view: String, counts: Map[String, Long], manifest: Array[Byte]): Unit =
    withMaintenanceLock(spark, view) {
      val db = open(spark, view)
      require(db.get(Family, SeedIntent).exists(Arrays.equals(_, manifest)), "Append-state seed fence changed")
      db.withBatch { batch =>
        counts.foreach { case (path, count) =>
          OpenIvmRocksDBBatchOps.put(
            db,
            batch,
            Family,
            fileCountKey(path),
            ByteBuffer.allocate(8).putLong(count).array()
          )
        }
        OpenIvmRocksDBBatchOps.put(db, batch, Family, Manifest, manifest)
        db.prefixScan(Family, SeedPagePrefix).foreach { case (key, _) =>
          OpenIvmRocksDBBatchOps.delete(db, batch, Family, key)
        }
        OpenIvmRocksDBBatchOps.delete(db, batch, Family, SeedIntent)
      }
      // Retire superseded commit manifests before publication. Otherwise background maintenance changes
      // the checkpoint fence after publication and the next unrelated refresh ships compacted tables.
      db.cleanup(db.conf.minVersionsToRetain)
      ()
    }

}
