package org.openivm.spark.common.rocksdb

import org.apache.spark.network.util.JavaUtils
import org.apache.spark.sql.SparkSession

final case class OpenIvmRocksDBConf(
    minVersionsToRetain: Int,
    maintenanceIntervalMs: Long,
    compactionThresholdSstCount: Int,
    walEnabled: Boolean,
    changelogEnabled: Boolean,
    multiProcess: Boolean,
    lockTimeoutMs: Long,
    maxWriteBatchBytes: Long
)

object OpenIvmRocksDBConf {
  val MinVersionsToRetainKey         = "spark.openivm.rocksdb.minVersionsToRetain"
  val MaintenanceIntervalKey         = "spark.openivm.rocksdb.maintenanceInterval"
  val CompactionThresholdSstCountKey = "spark.openivm.rocksdb.compactionThresholdSstCount"
  val WalEnabledKey                  = "spark.openivm.rocksdb.wal.enabled"
  val ChangelogEnabledKey            = "spark.openivm.rocksdb.changelog.enabled"
  val MaxWriteBatchBytesKey          = "spark.openivm.rocksdb.writeBatch.maxBytes"

  /** Bytes of the one block cache that every store of the process reads through, with a write-buffer target
    * of three quarters of its capacity (default 1g). Read once, from the Spark configuration of the application that opens
    * the first store: see [[OpenIvmRocksDBMemory]].
    */
  val BlockCacheSizeKey   = "spark.openivm.rocksdb.blockCache.size"
  val NativeStoreLimitKey = "spark.openivm.rocksdb.nativeStores.maxOpen"

  /** Multi-process mode: when true, every catalog operation acquires a POSIX
    * file lock on `<dbPath>/openivm-jvm.lock`, opens RocksDB, performs the
    * operation, then closes RocksDB and releases the lock. This is required
    * when multiple JVMs (e.g. multiple Livy session drivers) write the same
    * stores of a single openivm warehouse directory, because RocksDB itself
    * rejects concurrent multi-process opens with `IOError: Resource temporarily
    * unavailable`, which OpenIVM reports as [[OpenIvmStateLockedException]].
    * Scans of other views' and sources' stores never need it: they read a
    * read-only snapshot. Default `false` — single-JVM deployments cache native handles within the
    * process-wide limit, reopening an evicted idle handle on demand.
    */
  val MultiProcessKey = "spark.openivm.rocksdb.multiProcess"

  /** How long an external-lock acquisition waits before failing. Defaults to
    * 60s — plenty for the slowest catalog op (a full warehouse-index scan).
    */
  val LockTimeoutKey = "spark.openivm.rocksdb.lockTimeout"

  val default: OpenIvmRocksDBConf = OpenIvmRocksDBConf(
    minVersionsToRetain = 3,
    maintenanceIntervalMs = JavaUtils.timeStringAsMs("60s"),
    compactionThresholdSstCount = 32,
    walEnabled = true,
    changelogEnabled = false,
    multiProcess = false,
    lockTimeoutMs = JavaUtils.timeStringAsMs("60s"),
    maxWriteBatchBytes = 16L * 1024L * 1024L
  )

  def fromSpark(spark: SparkSession): OpenIvmRocksDBConf = {
    val sparkConf = spark.conf
    OpenIvmRocksDBConf(
      minVersionsToRetain = sparkConf.get(MinVersionsToRetainKey, default.minVersionsToRetain.toString).toInt,
      maintenanceIntervalMs = JavaUtils.timeStringAsMs(
        sparkConf.get(MaintenanceIntervalKey, s"${default.maintenanceIntervalMs}ms")
      ),
      compactionThresholdSstCount = sparkConf
        .get(CompactionThresholdSstCountKey, default.compactionThresholdSstCount.toString)
        .toInt,
      walEnabled = sparkConf.get(WalEnabledKey, default.walEnabled.toString).toBoolean,
      changelogEnabled = sparkConf.get(ChangelogEnabledKey, default.changelogEnabled.toString).toBoolean,
      multiProcess = sparkConf.get(MultiProcessKey, default.multiProcess.toString).toBoolean,
      lockTimeoutMs = JavaUtils.timeStringAsMs(sparkConf.get(LockTimeoutKey, s"${default.lockTimeoutMs}ms")),
      maxWriteBatchBytes = JavaUtils.byteStringAsBytes(
        sparkConf.get(MaxWriteBatchBytesKey, s"${default.maxWriteBatchBytes}b")
      )
    )
  }
}
