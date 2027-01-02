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

  private val MinimumCapacityBytes: Long = 16L << 20

  def enabled: Boolean = sys.props.contains(BudgetProperty)

  private[rocksdb] lazy val capacityBytes: Long = {
    require(enabled, s"$BudgetProperty must be set to enable a shared RocksDB memory budget")
    val bytes = JavaUtils.byteStringAsBytes(sys.props(BudgetProperty))
    require(bytes >= MinimumCapacityBytes, s"$BudgetProperty must be at least 16 MiB")
    bytes
  }

  private[rocksdb] def writeBufferCapacityBytes(capacity: Long): Long = math.min(capacity / 4L, 32L << 20)
  private[rocksdb] def cacheCapacityBytes(capacity: Long): Long       = capacity - writeBufferCapacityBytes(capacity)

  // These owners live for the JVM lifetime so closing one store cannot invalidate another or a later reopen.
  private final class Shared(capacity: Long) {
    RocksDB.loadLibrary()
    val cache              = new LRUCache(cacheCapacityBytes(capacity), -1, false)
    val writers            = new WriteBufferManager(writeBufferCapacityBytes(capacity), cache, false)
    lazy val retainedBloom = new BloomFilter(10.0)
  }

  private lazy val shared = new Shared(capacityBytes)
  private lazy val noFill = new ReadOptions().setFillCache(false)

  def cacheUsageBytes: Long = if (enabled) shared.cache.getUsage else 0L

  def dbOptions(): DBOptions = {
    val options = new DBOptions()
      .setMaxLogFileSize(1L << 20)
      .setKeepLogFileNum(OpenIvmRocksDB.InfoLogFiles)
    if (enabled) options.setWriteBufferManager(shared.writers)
    options
  }

  def familyOptions(name: String): ColumnFamilyOptions = {
    val options = new ColumnFamilyOptions()
    if (enabled) {
      val table = new BlockBasedTableConfig()
        .setBlockCache(shared.cache)
        .setCacheIndexAndFilterBlocks(true)
        .setCacheIndexAndFilterBlocksWithHighPriority(true)
        .setPinL0FilterAndIndexBlocksInCache(false)
        .setPinTopLevelIndexAndFilter(false)
        .setFormatVersion(5) // Also readable by the older JNI line.
      if (name == OpenIvmRocksDB.RetainedBlocks) table.setFilterPolicy(shared.retainedBloom)
      options.setTableFormatConfig(table)
    }
    options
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
    if (!fillCache || name == OpenIvmRocksDB.RetainedBlocks) db.get(handle, noFill, key)
    else db.get(handle, key)

  def multiGet(
      db: RocksDB,
      name: String,
      handles: java.util.List[ColumnFamilyHandle],
      keys: java.util.List[Array[Byte]]
  ): java.util.List[Array[Byte]] = {
    val values =
      if (name == OpenIvmRocksDB.RetainedBlocks) db.multiGetAsList(noFill, handles, keys)
      else db.multiGetAsList(handles, keys)
    // RocksJava returns null for both NotFound and read errors; a point read distinguishes them.
    var i = 0
    while (i < values.size()) {
      if (values.get(i) == null) values.set(i, get(db, name, handles.get(i), keys.get(i)))
      i += 1
    }
    values
  }
}
