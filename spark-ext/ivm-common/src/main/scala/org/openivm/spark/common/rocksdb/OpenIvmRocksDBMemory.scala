package org.openivm.spark.common.rocksdb

import org.apache.spark.network.util.JavaUtils
import org.rocksdb.{
  BlockBasedTableConfig,
  BloomFilter,
  ColumnFamilyDescriptor,
  ColumnFamilyHandle,
  ColumnFamilyOptions,
  DBOptions,
  LRUCache,
  ReadOptions,
  RocksDB,
  WriteBufferManager
}

private[rocksdb] object OpenIvmRocksDBMemory {
  val BudgetProperty = "openivm.rocksdb.memory.maxBytes"

  lazy val capacityBytes: Option[Long] = sys.props.get(BudgetProperty).map { value =>
    val bytes = JavaUtils.byteStringAsBytes(value)
    require(bytes >= (16L << 20), s"$BudgetProperty must be at least 16 MiB")
    bytes
  }

  def enabled: Boolean = capacityBytes.isDefined

  // These native owners live as long as the JVM. Read-only and recovery opens can precede any Spark session.
  private final class Shared(capacity: Long) {
    RocksDB.loadLibrary()
    val cache = new LRUCache(capacity, -1, false)
    // Do not stall unrelated databases while cold stores still own memtables.
    val writers            = new WriteBufferManager(capacity / 4L, cache, false)
    lazy val retainedBloom = new BloomFilter(10.0)
    lazy val noFill        = new ReadOptions().setFillCache(false)
  }

  private lazy val shared = capacityBytes.map(new Shared(_))

  def cacheUsageBytes: Long = shared.fold(0L)(_.cache.getUsage)

  def dbOptions(): DBOptions = shared match {
    case Some(memory) => new DBOptions().setWriteBufferManager(memory.writers)
    case None         => new DBOptions()
  }

  def familyOptions(name: String): ColumnFamilyOptions = shared match {
    case Some(memory) =>
      val table = new BlockBasedTableConfig()
        .setBlockCache(memory.cache)
        .setCacheIndexAndFilterBlocks(true)
        .setCacheIndexAndFilterBlocksWithHighPriority(true)
        .setPinL0FilterAndIndexBlocksInCache(false)
        .setPinTopLevelIndexAndFilter(false)
        .setFormatVersion(5) // Also readable by the older JNI line.
      if (name == OpenIvmRocksDB.RetainedBlocks) table.setFilterPolicy(memory.retainedBloom)
      new ColumnFamilyOptions().setTableFormatConfig(table)
    case None => new ColumnFamilyOptions()
  }

  def withDescriptors[A](names: Seq[String], shareLegacyOptions: Boolean = false)(
      use: Seq[ColumnFamilyDescriptor] => A
  ): A = {
    if (shareLegacyOptions && !enabled) {
      val defaults = new ColumnFamilyOptions()
      try use(names.map(name => new ColumnFamilyDescriptor(RocksDBCodec.utf8(name), defaults)))
      finally defaults.close()
    } else {
      val descriptors = names.map(name => new ColumnFamilyDescriptor(RocksDBCodec.utf8(name), familyOptions(name)))
      try use(descriptors)
      finally descriptors.foreach(d => d.getOptions.close())
    }
  }

  def get(
      db: RocksDB,
      name: String,
      handle: ColumnFamilyHandle,
      key: Array[Byte],
      fillCache: Boolean = true
  ): Array[Byte] =
    if (!fillCache || name == OpenIvmRocksDB.RetainedBlocks) shared match {
      case Some(memory) => db.get(handle, memory.noFill, key)
      case None         => db.get(handle, key)
    }
    else db.get(handle, key)

  def multiGet(
      db: RocksDB,
      name: String,
      handles: java.util.List[ColumnFamilyHandle],
      keys: java.util.List[Array[Byte]]
  ): java.util.List[Array[Byte]] =
    if (name == OpenIvmRocksDB.RetainedBlocks) shared match {
      case Some(memory) => db.multiGetAsList(memory.noFill, handles, keys)
      case None         => db.multiGetAsList(handles, keys)
    }
    else db.multiGetAsList(handles, keys)
}
