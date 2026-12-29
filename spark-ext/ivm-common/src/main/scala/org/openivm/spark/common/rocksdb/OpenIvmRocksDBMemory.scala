package org.openivm.spark.common.rocksdb

import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.mutable

import org.apache.spark.SparkEnv
import org.apache.spark.network.util.JavaUtils
import org.rocksdb.{
  BlockBasedTableConfig,
  BloomFilter,
  ColumnFamilyOptions,
  Env,
  LRUCache,
  Priority,
  WriteBufferManager
}
import org.slf4j.LoggerFactory

/** The native memory that the OpenIVM RocksDB stores of a process share (#530).
  *
  * With RocksDB's defaults, each column family of each open store has its own 32 MiB block cache, keeps the index and
  * filter blocks of its open files outside any cache, and writes into its own 64 MiB write buffers, so a driver that
  * keeps hundreds of stores open has no bound on RocksDB's native memory. Every store instead reads through one LRU
  * block cache of `capacity` bytes, which also holds the index and filter blocks, and charges its write buffers to that
  * cache through one write buffer manager targeting three quarters of the capacity. Small arenas keep idle transaction
  * families from reserving megabytes per store; native background flushes handle aggregate write-buffer pressure.
  * The manager requests flushes without stalling a writer on memory held by unrelated idle stores.
  * Concurrent writes can transiently exceed the target; the cache admits a block past its
  * capacity rather than fail a read. This is not a bound on total process RSS or allocations outside the cache.
  * Idle stores can flush their memtables under aggregate pressure, but retain their native handles and locks.
  * Per-store metadata is outside this budget.
  *
  * Whole-key bloom filters let a point read skip each file that cannot hold its key, as the reads of a retained chain's
  * stamps and checksums do across files that each span the key space (#522). Prefix scans still visit every file: their
  * prefixes differ in length within one family, so no prefix extractor fits them all.
  *
  * Files written from now on also carry a filter block, which RocksDB ignores when it opens a store without these
  * options. A store therefore needs no rebuild, and a rollback still opens it.
  */
private[common] final class OpenIvmRocksDBMemory(val capacity: Long) extends AutoCloseable {
  require(capacity >= 2L, s"The RocksDB block cache needs at least two bytes, found $capacity")

  private val nativeStores = mutable.LinkedHashSet.empty[OpenIvmRocksDB]
  private val flushing     = new AtomicBoolean()

  private[rocksdb] def register(store: OpenIvmRocksDB): Unit = synchronized {
    nativeStores += store
    ()
  }

  private[rocksdb] def release(store: OpenIvmRocksDB): Unit = synchronized {
    nativeStores -= store
    ()
  }

  // WBM reservations are pinned cache entries; pinned reads can conservatively trigger a drain too.
  private[rocksdb] def flushIdle(): Unit =
    if (cache.getPinnedUsage > capacity - capacity / 4L && flushing.compareAndSet(false, true))
      try {
        val stores = synchronized { nativeStores.toVector }
        stores.iterator
          .takeWhile(_ => cache.getPinnedUsage > capacity - capacity / 4L)
          .foreach(_.tryFlushIdleMemtables())
      } finally flushing.set(false)

  private[rocksdb] def openStoreCount: Int = synchronized { nativeStores.size }

  // One native flush worker cannot drain hundreds of stores sharing the write-buffer budget promptly.
  Env.getDefault.incBackgroundThreadsIfNeeded(16, Priority.HIGH)

  // Pinned reservations must share the whole budget rather than strand capacity in individual cache shards.
  val cache: LRUCache                  = new LRUCache(capacity, 0, false, OpenIvmRocksDBMemory.HighPriorityRatio)
  val writeBuffers: WriteBufferManager = new WriteBufferManager(capacity - capacity / 4L, cache, false)
  private val filter                   = new BloomFilter(OpenIvmRocksDBMemory.BloomBitsPerKey)
  private val table = new BlockBasedTableConfig()
    .setBlockCache(cache)
    .setFilterPolicy(filter)
    .setCacheIndexAndFilterBlocks(true)
    .setCacheIndexAndFilterBlocksWithHighPriority(true)

  /** Options for one column family. A store copies them when it opens, so the caller closes them once it is open. */
  def familyOptions(): ColumnFamilyOptions =
    new ColumnFamilyOptions().setTableFormatConfig(table).setArenaBlockSize(4L << 10)

  /** Frees the cache, the manager and the filter. Only once no store this memory opened is still open. */
  override def close(): Unit = {
    filter.close()
    writeBuffers.close()
    cache.close()
  }
}

private[common] object OpenIvmRocksDBMemory {
  val DefaultCapacity: Long     = 1L << 30
  private val HighPriorityRatio = 0.1
  private val BloomBitsPerKey   = 10.0
  private val log               = LoggerFactory.getLogger(classOf[OpenIvmRocksDBMemory])

  @volatile private var processWide: OpenIvmRocksDBMemory = _

  /** This process's memory, sized by [[OpenIvmRocksDBConf.BlockCacheSizeKey]] in the Spark configuration of the
    * application that opens the first store. It lives as long as the process.
    */
  def shared: OpenIvmRocksDBMemory = {
    val current = processWide
    if (current != null) current
    else
      synchronized {
        if (processWide == null) {
          processWide = new OpenIvmRocksDBMemory(configuredCapacity)
          log.info(s"[openivm-rocksdb] stores share one block cache of ${processWide.capacity} bytes")
        }
        processWide
      }
  }

  private def configuredCapacity: Long =
    Option(SparkEnv.get)
      .flatMap(_.conf.getOption(OpenIvmRocksDBConf.BlockCacheSizeKey))
      .map(JavaUtils.byteStringAsBytes)
      .getOrElse(DefaultCapacity)
}
