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

import java.io.IOException
import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}

private[rocksdb] object OpenIvmRocksDBMemory {
  val BudgetProperty = "openivm.rocksdb.memory.maxBytes"

  private val MinimumCapacityBytes: Long        = 512L << 20
  private val FallbackPhysicalMemoryBytes: Long = 2L << 30
  private val MaxWriteBufferBytes: Long         = 32L << 20

  private[rocksdb] def budgetFor(physicalMemoryBytes: Long, containerLimitBytes: Option[Long]): Long = {
    require(physicalMemoryBytes > 0L, "physical memory must be positive")
    val available = containerLimitBytes.filter(_ > 0L).fold(physicalMemoryBytes)(math.min(physicalMemoryBytes, _))
    math.max(MinimumCapacityBytes, available / 4L)
  }

  private def physicalMemoryBytes: Long = {
    val detected = ManagementFactory.getOperatingSystemMXBean match {
      case bean: com.sun.management.OperatingSystemMXBean =>
        Seq("getTotalMemorySize", "getTotalPhysicalMemorySize").iterator
          .flatMap { methodName =>
            try {
              classOf[com.sun.management.OperatingSystemMXBean].getMethod(methodName).invoke(bean) match {
                case bytes: java.lang.Number => Some(bytes.longValue())
                case _                       => None
              }
            } catch {
              case _: ReflectiveOperationException => None
              case _: SecurityException            => None
            }
          }
          .find(_ > 0L)
      case _ => None
    }
    detected.getOrElse(FallbackPhysicalMemoryBytes)
  }

  private def parseContainerLimit(value: String): Option[Long] = {
    val trimmed = value.trim
    if (trimmed.isEmpty || trimmed == "max") None
    else {
      try {
        val bytes = java.lang.Long.parseLong(trimmed)
        if (bytes > 0L) Some(bytes) else None
      } catch {
        case _: NumberFormatException => None
      }
    }
  }

  private def readContainerLimit(path: java.nio.file.Path): Option[Long] =
    try {
      if (!Files.isRegularFile(path) || !Files.isReadable(path)) None
      else parseContainerLimit(new String(Files.readAllBytes(path), StandardCharsets.US_ASCII))
    } catch {
      case _: IOException       => None
      case _: SecurityException => None
    }

  private def containerMemoryLimitBytes: Option[Long] =
    Seq(Paths.get("/sys/fs/cgroup/memory.max"), Paths.get("/sys/fs/cgroup/memory/memory.limit_in_bytes")).iterator
      .flatMap(readContainerLimit)
      .toSeq
      .headOption

  val DefaultCapacityBytes: Long = budgetFor(physicalMemoryBytes, containerMemoryLimitBytes)
  private[rocksdb] def writeBufferCapacityBytes(capacity: Long): Long = math.min(capacity / 4L, MaxWriteBufferBytes)
  private[rocksdb] def cacheCapacityBytes(capacity: Long): Long       = capacity - writeBufferCapacityBytes(capacity)

  lazy val capacityBytes: Long = {
    val bytes =
      sys.props.get(BudgetProperty).map(value => JavaUtils.byteStringAsBytes(value)).getOrElse(DefaultCapacityBytes)
    require(bytes >= (16L << 20), s"$BudgetProperty must be at least 16 MiB")
    bytes
  }

  def enabled: Boolean = true

  // These native owners live as long as the JVM. Read-only and recovery opens can precede any Spark session.
  private final class Shared(capacity: Long) {
    RocksDB.loadLibrary()
    val cache = new LRUCache(cacheCapacityBytes(capacity), -1, true)
    // Do not stall unrelated databases while cold stores still own memtables.
    val writers            = new WriteBufferManager(writeBufferCapacityBytes(capacity), cache, false)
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
