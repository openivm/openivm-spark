package org.openivm.spark.common

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.rocksdb.{
  DiagnosticHistoryProjection,
  DiagnosticHistoryTransport,
  OpenIvmRocksDB,
  OpenIvmRocksDBBatchOps,
  OpenIvmRocksDBRegistry,
  OpenIvmStateBarrier,
  RocksDBCodec
}

import java.io.File
import java.nio.file.{Path, Paths}
import java.sql.Timestamp
import scala.util.Try

/** One persisted refresh-profile row, mirroring DuckDB-OpenIVM's
  * `openivm_refresh_profile` table 1:1.
  *
  * Reference schema (see `.temp/openivm/src/openivm_extension.cpp:268-271`):
  *   - `refresh_id        STRING`    — view + `_` + nanos (REFRESH) or view + `_create_mv_` + nanos (CREATE)
  *   - `view_name         STRING`    — fully-qualified `db.table` form
  *   - `profile_timestamp TIMESTAMP` — wall-clock at the moment the step finished
  *   - `step_order        INT`       — monotonic per-refresh, 0-based
  *   - `step_name         STRING`    — DuckDB step-name vocabulary
  *   - `duration_ms       BIGINT`    — wall-clock for this step only
  *   - `detail            STRING`    — optional `key=value;k2=v2` blob
  */
final case class RefreshProfileRow(
    refreshId: String,
    viewName: String,
    profileTimestamp: Timestamp,
    stepOrder: Int,
    stepName: String,
    durationMs: Long,
    detail: String
)

/** RocksDB-backed catalog for refresh-profile rows.
  *
  * Mirrors the DuckDB-OpenIVM `openivm_refresh_profile` table. Storage layout:
  * a single column family `refresh_profile` in a dedicated RocksDB DB at
  * `<warehouse>/_openivm/refresh_profile/rocksdb` — separate from the
  * read-hot index DB so write-hot profile commits don't contend with
  * MV/staging-index reads.
  *
  * Rows older than [[FeatureGate.ProfileRetentionKey]] go as the query log's do. The `refresh_evidence` row of each
  * view's latest command is also kept by view in the column family `refresh_evidence_latest`, so it outlives that
  * retention and `VERIFY MATERIALIZED VIEW` reads it without scanning the profile. `scanAll` returns every row within
  * the retention and each view's latest evidence. Bench-side exporters tag exported rows with their batch number at
  * SELECT time, so no on-engine drain is needed.
  */
object RefreshProfileCatalog {

  private[common] val CfName: String = "refresh_profile"
  private[common] val LocalPhases    = "refresh_profile/local_phases"

  /** The `refresh_evidence` row that each view's latest command recorded, by view. */
  private[common] val LatestEvidenceCfName: String = "refresh_evidence_latest"
  private[common] val ColumnFamilies: Seq[String]  = Seq(CfName, LatestEvidenceCfName)

  /** Step name of the rows that record a command's refresh evidence. */
  val EvidenceStep: String = "refresh_evidence"

  // Marks a store whose earlier evidence is indexed by view. No view name is a NUL byte.
  private[common] val IndexedKey = Array[Byte](0)

  private val json = new ObjectMapper()

  private def warehouseRoot(spark: SparkSession): Path =
    Paths.get(
      new File(
        RocksDBCodec.requireLocalPath(FeatureGate.stateWarehouse(spark))
      ).getCanonicalPath
    )

  /** Filesystem path of the RocksDB DB backing this catalog. */
  def dbPath(spark: SparkSession): String =
    warehouseRoot(spark).resolve("_openivm").resolve("refresh_profile").resolve("rocksdb").toString

  private def phasePath(spark: SparkSession): String =
    warehouseRoot(spark).resolve("_openivm").resolve(LocalPhases).toString

  // Applications that share a state root all write here. Each write opens the store for itself alone and each read
  // takes a read-only snapshot, so no application keeps the store, or its lock, from another.
  private def withStore[A](spark: SparkSession)(body: OpenIvmRocksDB => A): A =
    OpenIvmRocksDBRegistry.withTransient(spark, dbPath(spark), ColumnFamilies)(body)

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

  private def encodeKey(refreshId: String, profileTsMicros: Long, stepOrder: Int): Array[Byte] =
    RocksDBCodec.compositeKey(
      Seq(
        RocksDBCodec.encodeLongBE(profileTsMicros),
        RocksDBCodec.utf8(refreshId),
        RocksDBCodec.encodeLongBE(stepOrder.toLong)
      )
    )

  private def decodeKey(key: Array[Byte]): (Long, String, Int) = {
    val parts = RocksDBCodec.splitComposite(key, maxParts = 3)
    require(parts.length == 3, s"Malformed refresh_profile key (expected 3 parts, found ${parts.length})")
    val tsMicros = RocksDBCodec.decodeLongBE(parts(0))
    val refresh  = RocksDBCodec.fromUtf8(parts(1))
    val stepOrd  = RocksDBCodec.decodeLongBE(parts(2)).toInt
    (tsMicros, refresh, stepOrd)
  }

  private def encodeValue(row: RefreshProfileRow): Array[Byte] =
    RocksDBCodec.compositeKey(
      Seq(
        RocksDBCodec.utf8(row.viewName),
        RocksDBCodec.utf8(row.stepName),
        RocksDBCodec.encodeLongBE(row.durationMs),
        RocksDBCodec.utf8(row.detail)
      )
    )

  private def decodeValue(value: Array[Byte]): (String, String, Long, String) = {
    val parts = RocksDBCodec.splitComposite(value, maxParts = 4)
    require(parts.length >= 3, s"Malformed refresh_profile value (expected >=3 parts, found ${parts.length})")
    val viewName = RocksDBCodec.fromUtf8(parts(0))
    val stepName = RocksDBCodec.fromUtf8(parts(1))
    val durMs    = RocksDBCodec.decodeLongBE(parts(2))
    val detail   = if (parts.length >= 4) RocksDBCodec.fromUtf8(parts(3)) else ""
    (viewName, stepName, durMs, detail)
  }

  private def keyOf(row: RefreshProfileRow): Array[Byte] =
    encodeKey(row.refreshId, tsToMicros(row.profileTimestamp), row.stepOrder)

  private def decodeRow(key: Array[Byte], value: Array[Byte]): RefreshProfileRow = {
    val (tsMicros, refreshId, stepOrder)         = decodeKey(key)
    val (viewName, stepName, durationMs, detail) = decodeValue(value)
    RefreshProfileRow(refreshId, viewName, microsToTs(tsMicros), stepOrder, stepName, durationMs, detail)
  }

  // The order `SHOW OPENIVM REFRESH PROFILE` lists rows in, which the composite keys also sort in.
  private val order: Ordering[RefreshProfileRow] =
    Ordering.by((row: RefreshProfileRow) => (row.profileTimestamp.getTime, row.refreshId, row.stepOrder))

  private def rowId(row: RefreshProfileRow): (Long, String, Int) =
    (tsToMicros(row.profileTimestamp), row.refreshId, row.stepOrder)

  // The view a refresh evidence row names, as `VERIFY MATERIALIZED VIEW` matches it.
  private def evidenceView(row: RefreshProfileRow): Option[String] =
    if (row.stepName != EvidenceStep) None
    else Try(json.readTree(row.detail).path("view")).toOption.filter(_.isTextual).map(_.asText())

  private def latestKey(view: String): Array[Byte] = RocksDBCodec.utf8(view)

  private def encodeLatest(row: RefreshProfileRow): Array[Byte] =
    RocksDBCodec.compositeKey(Seq(keyOf(row), encodeValue(row)))

  private def decodeLatest(value: Array[Byte]): RefreshProfileRow = {
    val parts = RocksDBCodec.splitComposite(value, maxParts = 2)
    require(parts.length == 2, s"Malformed refresh_evidence_latest value (expected 2 parts, found ${parts.length})")
    decodeRow(parts(0), parts(1))
  }

  private def latestRows(reader: OpenIvmRocksDB.StateReader): Vector[RefreshProfileRow] =
    reader.scan(LatestEvidenceCfName, Array.emptyByteArray).collect {
      case (key, value) if !java.util.Arrays.equals(key, IndexedKey) => decodeLatest(value)
    }

  /** Write all profile rows for a single refresh / create lifecycle as one batch.
    *
    * Profiles are diagnostics: they are written after the refresh committed and
    * never read back to maintain a view. They skip the WAL fsync that a catalog
    * commit pays, which under disk writeback costs up to hundreds of
    * milliseconds per refresh on the command's critical path.
    *
    * A `refresh_evidence` row among them becomes its view's latest evidence, whatever its timestamp: a later
    * driver's clock can run behind an earlier one's.
    */
  def record(spark: SparkSession, rows: Seq[RefreshProfileRow]): Unit = {
    if (rows.isEmpty) return
    withStore(spark) { db =>
      expire(spark, db)
      val evidence = rows.flatMap(row => evidenceView(row).map(view => latestKey(view) -> encodeLatest(row)))
      // Ahead of the profile rows, so a write stopped in between still leaves the evidence readable.
      db.appendUnsynced(LatestEvidenceCfName, evidence)
      db.appendUnsynced(CfName, rows.map(row => keyOf(row) -> encodeValue(row)))
      // Under the barrier this write holds, so a publication's capture counts exactly the evidence it holds.
      if (evidence.nonEmpty) OpenIvmStateBarrier.evidenceRecorded(spark)
    }
  }

  /** Buffered timings are local diagnostics, unlike the receipt written before publication. */
  private[openivm] def recordPhases(spark: SparkSession, rows: Seq[RefreshProfileRow]): Unit = {
    require(!rows.exists(_.stepName == EvidenceStep), "refresh evidence must be recorded before publication")
    val path = phasePath(spark)
    OpenIvmRocksDBRegistry.withTransient(spark, path, Seq(CfName)) { db =>
      expireRows(spark, db, path)(())
      db.appendUnsynced(CfName, rows.map(row => keyOf(row) -> encodeValue(row)))
    }
  }

  // When this application last dropped expired rows, by store.
  private val expiredAt        = new java.util.concurrent.ConcurrentHashMap[String, java.lang.Long]()
  private val ExpiryIntervalMs = 60L * 60L * 1000L

  /** Drops rows older than [[FeatureGate.ProfileRetentionKey]], at most hourly per store and application. A store
    * written before views' latest evidence was kept by view first keeps the newest evidence of each view, and commits
    * it before any row goes.
    */
  private def expire(spark: SparkSession, db: OpenIvmRocksDB): Unit =
    expireRows(spark, db, dbPath(spark)) {
      if (db.get(LatestEvidenceCfName, IndexedKey).isEmpty) indexEarlierEvidence(spark, db)
    }

  private def expireRows(spark: SparkSession, db: OpenIvmRocksDB, store: String)(before: => Unit): Unit = {
    val retention = FeatureGate.profileRetentionMs(spark)
    val now       = System.currentTimeMillis()
    if (retention > 0L && now - Option(expiredAt.get(store)).fold(0L)(_.longValue) >= ExpiryIntervalMs) {
      expiredAt.put(store, now)
      before
      val cutoffMicros = math.max(0L, now - retention) * 1000L
      db.expireUnsynced(CfName, RocksDBCodec.compositeKey(Seq(RocksDBCodec.encodeLongBE(cutoffMicros))))
      ()
    }
  }

  // Keeps the newest evidence row of each view that has no latest evidence yet. Those rows are synced, unlike the
  // profile writes: no expiry may remove a row they replace before they are durable. A lost marker only repeats this.
  private[common] def earlierEvidence(
      scan: ((Array[Byte], Array[Byte]) => Unit) => Unit,
      hasLatest: Array[Byte] => Boolean
  ): Vector[(Array[Byte], Array[Byte])] = {
    val newest = scala.collection.mutable.Map.empty[String, RefreshProfileRow]
    scan { (key, value) =>
      val row = decodeRow(key, value)
      evidenceView(row).foreach { view =>
        if (newest.get(view).forall(order.lt(_, row))) newest.update(view, row)
      }
    }
    newest.iterator.collect {
      case (view, row) if !hasLatest(latestKey(view)) => latestKey(view) -> encodeLatest(row)
    }.toVector
  }

  private def historyReader(spark: SparkSession): Array[Byte] => Array[Byte] =
    DiagnosticHistoryProjection.reader(DiagnosticHistoryTransport.readSegment(spark, _))

  private def indexEarlierEvidence(spark: SparkSession, db: OpenIvmRocksDB): Unit = {
    val expand = historyReader(spark)
    val newest = earlierEvidence(
      visit => db.reader.scan(CfName, Array.emptyByteArray).foreach { case (key, value) => visit(key, expand(value)) },
      key => db.get(LatestEvidenceCfName, key).nonEmpty
    )
    if (newest.isEmpty) db.appendUnsynced(LatestEvidenceCfName, Seq(IndexedKey -> Array.emptyByteArray))
    else {
      db.withBatch { batch =>
        newest.foreach { case (key, value) =>
          OpenIvmRocksDBBatchOps.put(db, batch, LatestEvidenceCfName, key, value)
        }
        OpenIvmRocksDBBatchOps.put(db, batch, LatestEvidenceCfName, IndexedKey, Array.emptyByteArray)
      }
      ()
    }
  }

  /** Every row within [[FeatureGate.ProfileRetentionKey]] and each view's latest evidence, ordered by
    * `(profile_timestamp, refresh_id, step_order)` to match DuckDB's
    * `SELECT * FROM openivm_refresh_profile ORDER BY ...`.
    */
  def scanAll(spark: SparkSession): Seq[RefreshProfileRow] = {
    val durable = OpenIvmRocksDBRegistry
      .read(spark, dbPath(spark), ColumnFamilies.toSet, cacheKey = None) { reader =>
        val expand = historyReader(spark)
        val rows = reader.scan(CfName, Array.emptyByteArray).map { case (key, value) => decodeRow(key, expand(value)) }
        val kept = rows.iterator.map(rowId).toSet
        rows ++ latestRows(reader).filterNot(row => kept(rowId(row)))
      }
      .getOrElse(Vector.empty)
    val phases = OpenIvmRocksDBRegistry.read(spark, phasePath(spark), Set(CfName), cacheKey = None) { reader =>
      reader.scan(CfName, Array.emptyByteArray).map { case (key, value) => decodeRow(key, value) }
    }
    (durable ++ phases.getOrElse(Vector.empty)).sorted(order)
  }

  /** The refresh evidence rows of `view`, oldest first: those within [[FeatureGate.ProfileRetentionKey]] and its latest.
    * Of the latest evidence it reads only that of `view`.
    */
  def evidence(spark: SparkSession, view: String): Seq[RefreshProfileRow] =
    OpenIvmRocksDBRegistry
      .read(spark, dbPath(spark), ColumnFamilies.toSet, cacheKey = None) { reader =>
        val expand = historyReader(spark)
        val rows = reader
          .scan(CfName, Array.emptyByteArray)
          .iterator
          .map { case (key, value) => decodeRow(key, expand(value)) }
          .filter(row => evidenceView(row).contains(view))
          .toVector
        val kept = rows.iterator.map(rowId).toSet
        rows ++ reader.get(LatestEvidenceCfName, latestKey(view)).map(decodeLatest).filterNot(row => kept(rowId(row)))
      }
      .getOrElse(Vector.empty)
      .sorted(order)

  /** The refresh evidence row that the latest command on `view` recorded, read by itself. */
  def latestEvidence(spark: SparkSession, view: String): Option[RefreshProfileRow] =
    OpenIvmRocksDBRegistry
      .read(spark, dbPath(spark), Set(LatestEvidenceCfName), cacheKey = None)(
        _.get(LatestEvidenceCfName, latestKey(view))
      )
      .flatten
      .map(decodeLatest)

  /** Forgets the latest evidence of `view`, as `DROP MATERIALIZED VIEW` does. Its profile rows age out as before. A
    * store that has not yet kept the newest evidence of each view does so first: that would otherwise find `view`
    * without latest evidence later and keep its newest row again, past the retention of every profile row.
    */
  def forgetView(spark: SparkSession, view: String): Unit =
    if (new File(dbPath(spark), "CURRENT").isFile)
      withStore(spark) { db =>
        if (db.get(LatestEvidenceCfName, IndexedKey).isEmpty) indexEarlierEvidence(spark, db)
        if (db.get(LatestEvidenceCfName, latestKey(view)).nonEmpty) {
          db.withBatch(batch => OpenIvmRocksDBBatchOps.delete(db, batch, LatestEvidenceCfName, latestKey(view)))
          ()
        }
      }

  /** Lets the next write of each store drop expired rows again, as it would an hour later. */
  private[common] def resetExpiryForTesting(): Unit = expiredAt.clear()

  /** Test helper — purge every row in the column families. */
  def removeAll(spark: SparkSession): Unit = {
    def clear(db: OpenIvmRocksDB, families: Seq[String]): Unit = {
      db.withBatch { batch =>
        families.foreach { columnFamily =>
          OpenIvmRocksDBBatchOps.deleteRange(
            db,
            batch,
            columnFamily,
            Array.emptyByteArray,
            Array.fill(128)(0xff.toByte)
          )
        }
      }
      ()
    }
    withStore(spark)(clear(_, ColumnFamilies))
    val path = phasePath(spark)
    if (new File(path, "CURRENT").isFile)
      OpenIvmRocksDBRegistry.withTransient(spark, path, Seq(CfName))(clear(_, Seq(CfName)))
  }
}
