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

  // These native owners live as long as the JVM. Read-only and recovery opens can precede any Spark session.
  lazy val capacityBytes: Long = {
    val bytes = JavaUtils.byteStringAsBytes(sys.props.getOrElse(BudgetProperty, "128m"))
    require(bytes >= (16L << 20), s"$BudgetProperty must be at least 16 MiB")
    bytes
  }
  private lazy val cache = {
    RocksDB.loadLibrary()
    new LRUCache(capacityBytes, -1, false)
  }
  // Do not stall unrelated databases while cold stores still own memtables.
  private lazy val writers       = new WriteBufferManager(capacityBytes / 4L, cache, false)
  private lazy val retainedBloom = new BloomFilter(10.0)
  private lazy val noFill        = new ReadOptions().setFillCache(false)

  def cacheUsageBytes: Long = cache.getUsage

  def dbOptions(): DBOptions = {
    val manager = writers
    new DBOptions().setWriteBufferManager(manager)
  }

  def familyOptions(name: String): ColumnFamilyOptions = {
    val table = new BlockBasedTableConfig()
      .setBlockCache(cache)
      .setCacheIndexAndFilterBlocks(true)
      .setCacheIndexAndFilterBlocksWithHighPriority(true)
      .setPinL0FilterAndIndexBlocksInCache(false)
      .setPinTopLevelIndexAndFilter(false)
      .setFormatVersion(5) // Also readable by the older JNI line.
    if (name == OpenIvmRocksDB.RetainedBlocks) table.setFilterPolicy(retainedBloom)
    new ColumnFamilyOptions().setTableFormatConfig(table)
  }

  def withDescriptors[A](names: Seq[String])(use: Seq[ColumnFamilyDescriptor] => A): A = {
    val descriptors = names.map(name => new ColumnFamilyDescriptor(RocksDBCodec.utf8(name), familyOptions(name)))
    try use(descriptors)
    finally descriptors.foreach(d => d.getOptions.close())
  }

  def get(
      db: RocksDB,
      name: String,
      handle: ColumnFamilyHandle,
      key: Array[Byte],
      fillCache: Boolean = true
  ): Array[Byte] =
    if (!fillCache || name == OpenIvmRocksDB.RetainedBlocks) db.get(handle, noFill, key)
    else db.get(handle, key)

  def multiGet(
      db: RocksDB,
      name: String,
      handles: java.util.List[ColumnFamilyHandle],
      keys: java.util.List[Array[Byte]]
  ): java.util.List[Array[Byte]] =
    if (name == OpenIvmRocksDB.RetainedBlocks) db.multiGetAsList(noFill, handles, keys)
    else db.multiGetAsList(handles, keys)
}
