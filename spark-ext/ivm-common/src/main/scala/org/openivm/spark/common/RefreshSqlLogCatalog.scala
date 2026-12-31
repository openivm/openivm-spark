package org.openivm.spark.common

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.rocksdb.{
  DiagnosticHistoryProjection,
  DiagnosticHistoryTransport,
  OpenIvmRocksDB,
  OpenIvmRocksDBBatchOps,
  OpenIvmRocksDBRegistry,
  RocksDBCodec
}

import java.io.File
import java.nio.file.{Path, Paths}
import java.sql.Timestamp

/** One persisted CREATE / REFRESH logger row: full SQL, original query text,
  * or a related diagnostic/plan representation, distinguished by category.
  *
  * Sibling to [[RefreshProfileRow]] — shares `refreshId` so the two
  * catalogs can be joined to align "what ran" against "how long it took".
  *
  *   - `refresh_id        STRING`    — `<view>_<nanos>` (REFRESH) or `<view>_create_mv_<nanos>` (CREATE)
  *   - `view_name         STRING`    — fully-qualified `db.table` form
  *   - `profile_timestamp TIMESTAMP` — wall-clock when the statement finished (`-1` duration for events that did NOT execute, e.g. `original_query`)
  *   - `stmt_order        INT`       — monotonic per-refresh, 0-based; matches the order Spark actually executed statements
  *   - `attempt_idx       INT`       — 0 for the first attempt; 1+ for Delta-OCC retries. Each retry attempt is recorded as its own row so the bench can see all the work Spark did.
  *   - `mode              STRING`    — `create` or `refresh`
  *   - `category          STRING`    — e.g. `original_query`, `rewritten_stmt`, `full_refresh_stmt`, `compiler_program_native`, `compiler_program_normalized`
  *   - `stmt_kind         STRING`    — reuses [[org.openivm.spark.commands.RefreshPerf.classify]] (e.g. `merge` / `insert_into` / `view_delta_ctas`)
  *   - `duration_ms       BIGINT`    — wall-clock for this single execution (-1 if the statement was not executed by us, e.g. `original_query` capture, or 0 for synthetic events)
  *   - `sql_text          STRING`    — full SQL — **no truncation**
  */
final case class RefreshSqlLogRow(
    refreshId: String,
    viewName: String,
    profileTimestamp: Timestamp,
    stmtOrder: Int,
    attemptIdx: Int,
    mode: String,
    category: String,
    stmtKind: String,
    durationMs: Long,
    sqlText: String
)

/** RocksDB-backed catalog for refresh-sql-log rows.
  *
  * Sibling to [[RefreshProfileCatalog]] — same composite key + value pattern,
  * separate column family (`refresh_sql_log`) inside a dedicated RocksDB DB at
  * `<warehouse>/_openivm/refresh_sql_log/rocksdb` so write-hot SQL appends do
  * not contend with read-hot MV / staging-index lookups.
  *
  * Cumulative within [[FeatureGate.QueryLogRetentionKey]]: `scanAll` returns every row written since then and since
  * the last `removeAll`. The `SHOW OPENIVM QUERY LOG` statement reads via
  * `scanAll`; bench-side exporters tag rows with their batch number at SELECT
  * time, so no on-engine drain is needed.
  *
  * New keys include the category, preserving SQL and EXPLAIN rows that share
  * the same timestamp, statement order and attempt. Four-component legacy
  * keys remain readable; a replay in the new format is returned only once.
  *
  * Opt-in [[QueryLogExport]] rows are also atomically stored in a separate
  * request-prefixed column family. Releasing that index leaves SHOW unchanged.
  */
object RefreshSqlLogCatalog {

  private[common] val CfName: String              = "refresh_sql_log"
  private[common] val ExportCfName: String        = "refresh_sql_log_export"
  private[common] val ColumnFamilies: Seq[String] = Seq(CfName, ExportCfName)

  private def warehouseRoot(spark: SparkSession): Path =
    Paths.get(
      new File(
        RocksDBCodec.requireLocalPath(FeatureGate.stateWarehouse(spark))
      ).getCanonicalPath
    )

  /** Filesystem path of the RocksDB DB backing this catalog. */
  def dbPath(spark: SparkSession): String =
    warehouseRoot(spark).resolve("_openivm").resolve("refresh_sql_log").resolve("rocksdb").toString

  // Applications that share a state root all write here. Each write opens the store for itself alone and each read
  // takes a read-only snapshot, so no application keeps the store, or its lock, from another.
  private def withStore[A](spark: SparkSession)(body: OpenIvmRocksDB => A): A =
    OpenIvmRocksDBRegistry.withTransient(spark, dbPath(spark), ColumnFamilies)(body)

  private def committedRows(
      spark: SparkSession,
      columnFamily: String,
      prefix: Array[Byte]
  ): Vector[(Array[Byte], Array[Byte])] =
    OpenIvmRocksDBRegistry
      .read(spark, dbPath(spark), Set(columnFamily), cacheKey = None)(_.scan(columnFamily, prefix))
      .getOrElse(Vector.empty)

  /** Idempotent — creates the DB and its column families if absent, without keeping it open. */
  def ensureTables(spark: SparkSession): Unit =
    if (!new File(dbPath(spark), "CURRENT").isFile) withStore(spark)(_ => ())

  private def tsToMicros(ts: Timestamp): Long =
    ts.getTime * 1000L + ((ts.getNanos.toLong % 1000000L) / 1000L)

  private def microsToTs(micros: Long): Timestamp = {
    val out = new Timestamp(micros / 1000L)
    out.setNanos(((micros % 1000000L) * 1000L).toInt)
    out
  }

  // BE-encoded Int prefix so iteration order matches numeric (stmtOrder, attemptIdx) ordering.
  // We use `encodeLongBE` with a widened Long so we can reuse the existing codec helper.
  private def encodeKey(
      refreshId: String,
      profileTsMicros: Long,
      stmtOrder: Int,
      attemptIdx: Int,
      category: String
  ): Array[Byte] =
    RocksDBCodec.compositeKey(
      Seq(
        RocksDBCodec.encodeLongBE(profileTsMicros),
        RocksDBCodec.utf8(refreshId),
        RocksDBCodec.encodeLongBE(stmtOrder.toLong),
        RocksDBCodec.encodeLongBE(attemptIdx.toLong),
        RocksDBCodec.utf8(category)
      )
    )

  private def decodeKey(key: Array[Byte]): (Long, String, Int, Int) = {
    val parts = RocksDBCodec.splitComposite(key, maxParts = 5)
    require(parts.length == 4 || parts.length == 5, s"Malformed refresh_sql_log key (found ${parts.length} parts)")
    val tsMicros = RocksDBCodec.decodeLongBE(parts(0))
    val refresh  = RocksDBCodec.fromUtf8(parts(1))
    val stmtOrd  = RocksDBCodec.decodeLongBE(parts(2)).toInt
    val attempt  = RocksDBCodec.decodeLongBE(parts(3)).toInt
    (tsMicros, refresh, stmtOrd, attempt)
  }

  private def encodeValue(row: RefreshSqlLogRow): Array[Byte] =
    RocksDBCodec.compositeKey(
      Seq(
        RocksDBCodec.utf8(row.viewName),
        RocksDBCodec.utf8(row.mode),
        RocksDBCodec.utf8(row.category),
        RocksDBCodec.utf8(row.stmtKind),
        RocksDBCodec.encodeLongBE(row.durationMs),
        RocksDBCodec.utf8(row.sqlText)
      )
    )

  private def decodeValue(value: Array[Byte]): (String, String, String, String, Long, String) = {
    val parts = RocksDBCodec.splitComposite(value, maxParts = 6)
    require(parts.length == 6, s"Malformed refresh_sql_log value (expected 6 parts, found ${parts.length})")
    val viewName = RocksDBCodec.fromUtf8(parts(0))
    val mode     = RocksDBCodec.fromUtf8(parts(1))
    val category = RocksDBCodec.fromUtf8(parts(2))
    val stmtKind = RocksDBCodec.fromUtf8(parts(3))
    val durMs    = RocksDBCodec.decodeLongBE(parts(4))
    val sql      = RocksDBCodec.fromUtf8(parts(5))
    (viewName, mode, category, stmtKind, durMs, sql)
  }

  /** Batch-write all sql-log rows for a single refresh / create lifecycle. */
  def record(spark: SparkSession, rows: Seq[RefreshSqlLogRow]): Unit =
    record(spark, rows, None)

  private[common] def record(
      spark: SparkSession,
      rows: Seq[RefreshSqlLogRow],
      exportTicket: Option[QueryLogExport.FlushTicket]
  ): Unit = {
    if (rows.isEmpty) return
    withStore(spark) { db =>
      write(db, rows, exportTicket)
      expire(spark, db)
    }
  }

  // When this application last dropped expired statements, by store.
  private val expiredAt        = new java.util.concurrent.ConcurrentHashMap[String, java.lang.Long]()
  private val ExpiryIntervalMs = 60L * 60L * 1000L

  /** Drops statements older than [[FeatureGate.QueryLogRetentionKey]], at most hourly per store and application. */
  private def expire(spark: SparkSession, db: OpenIvmRocksDB): Unit = {
    val retention = FeatureGate.queryLogRetentionMs(spark)
    val now       = System.currentTimeMillis()
    val store     = dbPath(spark)
    if (retention > 0L && now - Option(expiredAt.get(store)).fold(0L)(_.longValue) >= ExpiryIntervalMs) {
      expiredAt.put(store, now)
      val cutoffMicros = math.max(0L, now - retention) * 1000L
      db.expireUnsynced(CfName, RocksDBCodec.compositeKey(Seq(RocksDBCodec.encodeLongBE(cutoffMicros))))
      ()
    }
  }

  private def write(
      db: OpenIvmRocksDB,
      rows: Seq[RefreshSqlLogRow],
      exportTicket: Option[QueryLogExport.FlushTicket]
  ): Unit = {
    db.withBatch { batch =>
      rows.zipWithIndex.foreach { case (row, index) =>
        val key = encodeKey(
          row.refreshId,
          tsToMicros(row.profileTimestamp),
          row.stmtOrder,
          row.attemptIdx,
          row.category
        )
        val value = encodeValue(row)
        OpenIvmRocksDBBatchOps.put(db, batch, CfName, key, value)
        exportTicket.foreach { ticket =>
          val invocation = ticket.invocation
          val exportKey = RocksDBCodec.compositeKey(
            Seq(
              RocksDBCodec.utf8(invocation.applicationId),
              RocksDBCodec.utf8(invocation.requestId),
              RocksDBCodec.encodeLongBE(invocation.ordinal.toLong),
              RocksDBCodec.encodeLongBE(ticket.firstRecord.toLong + index)
            )
          )
          // Self-contained rows, rather than pointers to legacy timestamp keys:
          // e.g. EXPLAIN and its SQL can share a millisecond/order/attempt.
          // The export ordinal preserves both without changing the SHOW schema.
          OpenIvmRocksDBBatchOps.put(
            db,
            batch,
            ExportCfName,
            exportKey,
            RocksDBCodec.compositeKey(Seq(key, value))
          )
        }
      }
    }
    ()
  }

  private def decodeRow(key: Array[Byte], value: Array[Byte]): RefreshSqlLogRow = {
    val (tsMicros, refreshId, stmtOrder, attemptIdx)              = decodeKey(key)
    val (viewName, mode, category, stmtKind, durationMs, sqlText) = decodeValue(value)
    RefreshSqlLogRow(
      refreshId,
      viewName,
      microsToTs(tsMicros),
      stmtOrder,
      attemptIdx,
      mode,
      category,
      stmtKind,
      durationMs,
      sqlText
    )
  }

  private def exportPrefix(applicationId: String, requestId: String): Array[Byte] =
    RocksDBCodec.compositeKey(
      Seq(RocksDBCodec.utf8(applicationId), RocksDBCodec.utf8(requestId), Array.emptyByteArray)
    )

  private[common] final case class ExportRow(invocationOrder: Int, recordOrder: Int, row: RefreshSqlLogRow)

  private[common] def readExport(
      spark: SparkSession,
      applicationId: String,
      requestId: String,
      maxRows: Int,
      maxBytes: Long
  ): Vector[ExportRow] = {
    val out   = scala.collection.mutable.ArrayBuffer.empty[ExportRow]
    val expand = DiagnosticHistoryProjection.reader(DiagnosticHistoryTransport.readSegment(spark, _))
    var bytes = 0L
    // Capture already bounds each request's rows, so its committed rows are read whole.
    committedRows(spark, ExportCfName, exportPrefix(applicationId, requestId)).foreach { case (key, value) =>
      if (out.size >= maxRows) throw QueryLogExport.SnapshotLimit
      val keyParts   = RocksDBCodec.splitComposite(key, maxParts = 4)
      val valueParts = RocksDBCodec.splitComposite(expand(value), maxParts = 2)
      require(keyParts.length == 4 && valueParts.length == 2, "Malformed query-log export index row")
      val row = decodeRow(valueParts(0), valueParts(1))
      bytes += QueryLogExport.rowBytes(row)
      if (bytes > maxBytes) throw QueryLogExport.SnapshotLimit
      out += ExportRow(
        RocksDBCodec.decodeLongBE(keyParts(2)).toInt,
        RocksDBCodec.decodeLongBE(keyParts(3)).toInt,
        row
      )
    }
    out.toVector
  }

  private[common] def removeExport(spark: SparkSession, applicationId: String, requestId: String): Unit = {
    val prefix = exportPrefix(applicationId, requestId)
    // The exact component prefix ends in 00 00; incrementing its final byte
    // gives the exclusive upper bound without touching neighboring requests.
    val end = prefix.clone()
    end(end.length - 1) = 1.toByte
    withStore(spark) { db =>
      db.withBatch { batch => OpenIvmRocksDBBatchOps.deleteRange(db, batch, ExportCfName, prefix, end) }
    }
    ()
  }

  /** Scan every row in the catalog, ordered by
    * `(profile_timestamp, refresh_id, stmt_order, attempt_idx)` so the bench
    * exporter can write `.sql` files in execution order.
    */
  def scanAll(spark: SparkSession): Seq[RefreshSqlLogRow] = {
    val out = scala.collection.mutable.LinkedHashMap.empty[(Long, String, Int, Int, String), RefreshSqlLogRow]
    val expand = DiagnosticHistoryProjection.reader(DiagnosticHistoryTransport.readSegment(spark, _))
    committedRows(spark, CfName, Array.emptyByteArray).foreach { case (key, value) =>
      val row = decodeRow(key, expand(value))
      // A replay of a legacy key may coexist with its category-qualified replacement.
      // The legacy key sorts first, so the replacement wins without duplicating SHOW rows.
      out.update((tsToMicros(row.profileTimestamp), row.refreshId, row.stmtOrder, row.attemptIdx, row.category), row)
    }
    // Composite-key ordering already gives us (ts, refresh, stmt, attempt) order.
    // Sort defensively to make the contract explicit; cheap (≤ thousands of rows).
    out.values.toSeq
      .sortBy(r => (r.profileTimestamp.getTime, r.refreshId, r.stmtOrder, r.attemptIdx))
      .toSeq
  }

  /** Test helper — purge every row in the column family. */
  def removeAll(spark: SparkSession): Unit = {
    withStore(spark) { db =>
      db.withBatch { batch =>
        ColumnFamilies.foreach { columnFamily =>
          OpenIvmRocksDBBatchOps.deleteRange(
            db,
            batch,
            columnFamily,
            Array.emptyByteArray,
            Array.fill(128)(0xff.toByte)
          )
        }
      }
    }
    ()
  }
}
