package org.openivm.spark.common.rocksdb

import java.io.IOException

final class OpenIvmStateCorruptException(val path: String, cause: Throwable)
    extends IOException(
      s"[OPENIVM_STATE_CORRUPT] RocksDB reported corrupt state at $path: ${cause.getMessage}",
      cause
    ) {
  def condition: String  = "OPENIVM_STATE_CORRUPT"
  def retryable: Boolean = false
}
