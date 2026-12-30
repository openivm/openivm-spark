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

  val DefaultCapacityBytes: Long = 512L << 20
  private val MaxWriteBufferBytes: Long = 32L << 20

  lazy val capacityBytes: Long = {
    val bytes = JavaUtils.byteStringAsBytes(sys.props.getOrElse(BudgetProperty, "512m"))
    require(bytes >= (16L << 20), s"$BudgetProperty must be at least 16 MiB")
    bytes
  }

  def enabled: Boolean = true

  // These native owners live as long as the JVM. Read-only and recovery opens can precede any Spark session.
  private final class Shared(capacity: Long) {
    RocksDB.loadLibrary()
    val cache = new LRUCache(capacity, -1, true)
    // Do not stall unrelated databases while cold stores still own memtables.
    val writers            = new WriteBufferManager(math.min(capacity / 4L, MaxWriteBufferBytes), cache, false)
    lazy val retainedBloom = new BloomFilter(10.0)
    lazy val noFill        = new ReadOptions().setFillCache(false)
  }

  private lazy val shared = new Shared(capacityBytes)

  def cacheUsageBytes: Long = shared.cache.getUsage

  def dbOptions(): DBOptions = new DBOptions().setWriteBufferManager(shared.writers)

  def familyOptions(name: String): ColumnFamilyOptions = {
    val table = new BlockBasedTableConfig()
      .setBlockCache(shared.cache)
      .setCacheIndexAndFilterBlocks(true)
      .setCacheIndexAndFilterBlocksWithHighPriority(true)
      .setPinL0FilterAndIndexBlocksInCache(false)
      .setPinTopLevelIndexAndFilter(false)
      .setFormatVersion(5) // Also readable by the older JNI line.
    if (name == OpenIvmRocksDB.RetainedBlocks) table.setFilterPolicy(shared.retainedBloom)
    new ColumnFamilyOptions().setTableFormatConfig(table)
  }

  def withDescriptors[A](names: Seq[String], shareLegacyOptions: Boolean = false)(
      use: Seq[ColumnFamilyDescriptor] => A
  ): A = {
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
    if (!fillCache || name == OpenIvmRocksDB.RetainedBlocks) db.get(handle, shared.noFill, key)
    else db.get(handle, key)

  def multiGet(
      db: RocksDB,
      name: String,
      handles: java.util.List[ColumnFamilyHandle],
      keys: java.util.List[Array[Byte]]
  ): java.util.List[Array[Byte]] =
    if (name == OpenIvmRocksDB.RetainedBlocks) db.multiGetAsList(shared.noFill, handles, keys)
    else db.multiGetAsList(handles, keys)
}
