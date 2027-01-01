package org.openivm.spark.common

import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.rocksdb.{
  OpenIvmRocksDB,
  OpenIvmRocksDBBatchOps,
  OpenIvmRocksDBRegistry,
  OpenIvmStateBarrier,
  OpenIvmStateLockedException,
  OpenIvmStateSync,
  RocksDBCodec
}

import java.nio.file.attribute.BasicFileAttributes
import java.nio.file.{FileVisitResult, Files, Path, Paths, SimpleFileVisitor}
import java.sql.Timestamp
import scala.collection.mutable

/**
 * A single DML delta written by the DML interceptor for one base table.
 *
 * @param baseTable   qualified name of the base table being modified
 * @param opType      operation type. See [[StagingDelta.OpTypes]] for the
 *                    formal set + multiplicity-handling contract.
 * @param stagingPath path of the Delta table holding the staged rows
 * @param txnTs       publication stamp: the originating transaction's wall clock, raised above every
 *                    stamp the base table assigned before (see [[StagingCatalog.record]])
 * @param consumedBy  MV names that have already applied this delta (idempotency guard)
 * @param producerRefreshId refresh of an upstream materialized view that staged this delta; absent
 *                    for source DML and for stages recorded before producers were stored
 */
final case class StagingDelta(
    baseTable: String,
    opType: String,
    stagingPath: String,
    txnTs: Timestamp,
    consumedBy: Seq[String],
    producerRefreshId: Option[String] = None
)

/** Formal set of supported `opType` values + their multiplicity-handling
  * contract.
  *
  * `StagingDeltaView.buildSourceDeltaViewSql` decides how to assemble the
  * `openivm_delta_<source>` temp view per opType:
  *
  *  - `INSERT`, `OVERWRITE`, `UPDATE_AFTER` — synthesise
  *    `openivm_multiplicity = +1` for every row at the staging path.
  *  - `DELETE`, `UPDATE_BEFORE` — synthesise `openivm_multiplicity = -1`.
  *  - `MERGE_SRC` — currently dropped (returns None from the multiplicity
  *    helper); rows fall through to the empty-view fallback.
  *  - `MV_VIEW_DELTA` — **preserves the existing multiplicity column at the
  *    staging path** rather than synthesising one. Used by the MV-over-MV
  *    cascade: an upstream MV's incremental refresh writes a view-delta
  *    Delta table with `openivm_multiplicity` + `openivm_timestamp` columns
  *    already populated; the downstream's refresh consumes it as-is.
  *
  * Invariants:
  *  - Any code that introduces a new opType MUST also extend
  *    `StagingDeltaView.buildSourceDeltaViewSql` and add a docstring entry
  *    here.
  *  - Never treat `MV_VIEW_DELTA` like an `INSERT`/`OVERWRITE` — doing so
  *    would overwrite the upstream's signed multiplicities to +1 and silently
  *    corrupt downstream aggregates.
  */
object StagingDelta {
  object OpTypes {
    val Insert       = "INSERT"
    val Delete       = "DELETE"
    val UpdateBefore = "UPDATE_BEFORE"
    val UpdateAfter  = "UPDATE_AFTER"
    val MergeSrc     = "MERGE_SRC"
    val Overwrite    = "OVERWRITE"

    /** Marker for an upstream MV's persisted view-delta. The staging path
      * IS a Delta table whose columns are `<userCols> + openivm_timestamp +
      * openivm_multiplicity`. Downstream's `openivm_delta_<src>` temp view
      * preserves these columns verbatim.
      */
    val MvViewDelta = "MV_VIEW_DELTA"
  }
}

/** Committed Delta version of a base table up to which staging records describe every change.
  *
  * @param tableId Delta table identity (`metaData.id`) the version belongs to
  * @param version committed Delta version
  */
final case class SourceLedgerEntry(tableId: String, version: Long)

/** RocksDB-backed catalog for DML staging records. */
object StagingCatalog {

  private val MvDbColumnFamilies   = OpenIvmStatePaths.PerMvColumnFamilies
  private val BaseDbColumnFamilies = OpenIvmStatePaths.BaseTableColumnFamilies

  private val StagingCf                = "staging"
  private val ConsumedCf               = "consumed"
  private val MetaCf                   = "meta"
  private val LedgerCf                 = "ledger"
  private val GcCf                     = "gc"
  private val LedgerKey                = RocksDBCodec.utf8("source")
  private val StampFloorKey            = RocksDBCodec.utf8("stamp")
  private val CompletedRefreshKey      = RocksDBCodec.utf8("_ivm_completed_refresh_witness")
  val CompletedRefreshTokenKey: String = "_ivm_completed_refresh_token"

  /** Catalog property recording the witness a view's CREATE published, as `<data version>:<token>`. */
  val CreatedRefreshKey: String = "_ivm_created_refresh"

  final case class CompletedRefreshWitness(token: String, dataVersion: Long, tableId: String)

  def createdRefresh(token: String, dataVersion: Long): String = s"$dataVersion:$token"

  /** The witness `meta`'s CREATE published, while its catalog row is still that publication.
    *
    * Every refresh replaces the row's token, so a row that still carries its CREATE's token and data
    * version proves no refresh of this generation committed. Any stored witness with another token then
    * predates the CREATE: a dropped generation's, or none if the CREATE stopped before writing it.
    */
  def createdWitness(meta: MvMetadata): Option[CompletedRefreshWitness] =
    for {
      token   <- meta.properties.get(CompletedRefreshTokenKey)
      tableId <- meta.properties.get(MvMetadata.TargetDeltaTableIdKey) if tableId.nonEmpty
      if meta.properties.get(CreatedRefreshKey).contains(createdRefresh(token, meta.lastVersion))
    } yield CompletedRefreshWitness(token, meta.lastVersion, tableId)

  def completedRefreshWitness(spark: SparkSession, viewName: String): Option[CompletedRefreshWitness] =
    OpenIvmRocksDBRegistry
      .read(spark, OpenIvmStatePaths.perMvDbPath(spark, viewName), Set(MetaCf), Some("completed-refresh-witness"))(
        _.get(MetaCf, CompletedRefreshKey)
      )
      .flatten
      .map { value =>
        val parts = RocksDBCodec.splitComposite(value, 3)
        require(parts.length == 3, s"Invalid completed refresh witness for $viewName")
        val token = RocksDBCodec.fromUtf8(parts.head)
        require(token.nonEmpty, s"Empty completed refresh witness for $viewName")
        val tableId = RocksDBCodec.fromUtf8(parts(2))
        require(tableId.nonEmpty, s"Empty completed refresh table identity for $viewName")
        CompletedRefreshWitness(token, RocksDBCodec.decodeLongBE(parts(1)), tableId)
      }

  def recordCompletedRefresh(
      spark: SparkSession,
      viewName: String,
      token: String,
      dataVersion: Long,
      tableId: String
  ): Unit = {
    require(token.nonEmpty, "Completed refresh token must not be empty")
    require(tableId.nonEmpty, "Completed refresh table identity must not be empty")
    val db = OpenIvmRocksDBRegistry.getOrOpen(
      spark,
      OpenIvmStatePaths.perMvDbPath(spark, viewName),
      MvDbColumnFamilies
    )
    val value = RocksDBCodec.compositeKey(
      Seq(RocksDBCodec.utf8(token), RocksDBCodec.encodeLongBE(dataVersion), RocksDBCodec.utf8(tableId))
    )
    db.withBatch(batch => OpenIvmRocksDBBatchOps.put(db, batch, MetaCf, CompletedRefreshKey, value))
  }

  /** Delete a dropped view's witness, so no later generation of the name reads it. */
  def retireCompletedRefresh(spark: SparkSession, viewName: String): Unit =
    openTrackedMvDb(spark, viewName).foreach { db =>
      if (db.get(MetaCf, CompletedRefreshKey).nonEmpty)
        db.withBatch(batch => OpenIvmRocksDBBatchOps.delete(db, batch, MetaCf, CompletedRefreshKey))
    }

  /** The staging locations `viewName` has consumed, sorted, or `None` when the view has no state. */
  def consumedStagingPaths(spark: SparkSession, viewName: String): Option[Seq[String]] =
    readConsumed(spark, OpenIvmStatePaths.perMvDbPath(spark, viewName)).map(_.toVector.sorted)

  /** The staging locations the view with state at `dbPath` consumed, read without taking or keeping its store, or
    * `None` when it has no state.
    */
  private def readConsumed(
      spark: SparkSession,
      dbPath: String,
      patienceMs: Option[Long] = None
  ): Option[Set[String]] =
    OpenIvmRocksDBRegistry.read(spark, dbPath, Set(ConsumedCf), Some("consumed"), patienceMs)(
      _.scan(ConsumedCf, Array.emptyByteArray).map { case (key, _) => RocksDBCodec.fromUtf8(key) }.toSet
    )

  /** [[readConsumed]] for pruning, which keeps every record of a reader whose commit it cannot read in time. */
  private def consumedOrNothing(spark: SparkSession, viewName: String): Set[String] =
    try
      readConsumed(
        spark,
        OpenIvmStatePaths.perMvDbPath(spark, viewName),
        Some(OpenIvmRocksDBRegistry.HousekeepingPatienceMs)
      ).getOrElse(Set.empty)
    catch { case _: OpenIvmStateLockedException => Set.empty }

  /** Every staging location any view consumed. */
  private def consumedByAnyView(spark: SparkSession): Set[String] =
    OpenIvmStatePaths.existingMvDbPaths(spark).flatMap(readConsumed(spark, _)).flatten.toSet

  /** Staging records of the base-table store at `dbPath`, read without taking or keeping it. */
  private def stagingRecords(spark: SparkSession, dbPath: String): Vector[(Array[Byte], Array[Byte])] =
    OpenIvmRocksDBRegistry
      .read(spark, dbPath, Set(StagingCf), Some("staging-records"))(_.scan(StagingCf, Array.emptyByteArray))
      .getOrElse(Vector.empty)

  private def stagingLocations(spark: SparkSession, dbPath: String): Set[String] =
    stagingRecords(spark, dbPath).map { case (key, _) => decodeStagingKey(key)._2 }.toSet

  /** Tombstoned staging locations of the base-table store at `dbPath`, read without taking or keeping it. */
  private def tombstones(spark: SparkSession, dbPath: String): Set[String] =
    OpenIvmRocksDBRegistry
      .read(spark, dbPath, Set(GcCf), Some("gc-tombstones"))(
        _.scan(GcCf, Array.emptyByteArray).map { case (key, _) => RocksDBCodec.fromUtf8(key) }.toSet
      )
      .getOrElse(Set.empty)

  private def baseTableDbPath(spark: SparkSession, baseTable: String): String =
    OpenIvmStatePaths.baseTableDbPath(spark, baseTable)

  private def openBaseTableDb(spark: SparkSession, baseTable: String): OpenIvmRocksDB =
    OpenIvmRocksDBRegistry.getOrOpen(spark, baseTableDbPath(spark, baseTable), BaseDbColumnFamilies)

  private def openTrackedMvDb(spark: SparkSession, viewName: String): Option[OpenIvmRocksDB] = {
    // A fresh driver's synced state is absent until restored, so restore before testing that the store exists.
    OpenIvmStateSync.maybeRestore(spark)
    val path = OpenIvmStatePaths.perMvDbPath(spark, viewName)
    if (OpenIvmStatePaths.isExistingDb(path)) {
      Some(OpenIvmRocksDBRegistry.getOrOpen(spark, path, MvDbColumnFamilies))
    } else None
  }

  private def decodeStagingKey(key: Array[Byte]): (Long, String) = {
    val parts = RocksDBCodec.splitComposite(key, 2)
    require(parts.length == 2, s"Expected 2-part staging key, found ${parts.length} part(s).")
    RocksDBCodec.decodeLongBE(parts.head) -> RocksDBCodec.fromUtf8(parts(1))
  }

  private def decodeOpType(value: Array[Byte]): String = {
    val parts = RocksDBCodec.splitComposite(value, 2)
    require(parts.nonEmpty, "Expected at least one part in staging value.")
    RocksDBCodec.fromUtf8(parts.head)
  }

  private def deleteRecursively(path: Path): Unit =
    if (Files.exists(path)) {
      Files.walkFileTree(
        path,
        new SimpleFileVisitor[Path] {
          override def visitFile(file: Path, attrs: BasicFileAttributes): FileVisitResult = {
            Files.deleteIfExists(file)
            FileVisitResult.CONTINUE
          }

          override def postVisitDirectory(dir: Path, exc: java.io.IOException): FileVisitResult = {
            if (exc != null) throw exc
            Files.deleteIfExists(dir)
            FileVisitResult.CONTINUE
          }
        }
      )
    }

  private def stagingPathStillTracked(spark: SparkSession, stagingPath: String): Boolean =
    OpenIvmStatePaths.existingBaseTableDbPaths(spark).exists(stagingLocations(spark, _).contains(stagingPath))

  def ensureTables(spark: SparkSession): Unit = {
    Files.createDirectories(OpenIvmStatePaths.tablesRoot(spark))
    ()
  }

  // `consumedBy` is intentionally not persisted: consumed state lives in each MV's dedicated
  // RocksDB under the `consumed` column family.
  private def stagingKey(delta: StagingDelta): Array[Byte] =
    RocksDBCodec.compositeKey(
      Seq(RocksDBCodec.encodeLongBE(delta.txnTs.getTime), RocksDBCodec.utf8(delta.stagingPath))
    )

  // The producer follows the op type, which readers of the op type alone keep reading.
  private def stagingValue(delta: StagingDelta): Array[Byte] =
    RocksDBCodec.compositeKey(RocksDBCodec.utf8(delta.opType) +: delta.producerRefreshId.toSeq.map(RocksDBCodec.utf8))

  private def decodeProducer(value: Array[Byte]): Option[String] =
    RocksDBCodec.splitComposite(value, 2).lift(1).map(RocksDBCodec.fromUtf8).filter(_.nonEmpty)

  private val stampLocks = new java.util.concurrent.ConcurrentHashMap[String, AnyRef]()

  // Writers reach a table's database by name, pruning also by path; both take one lock.
  private def stampLock(dbPath: String): AnyRef =
    stampLocks.computeIfAbsent(Paths.get(dbPath).toAbsolutePath.normalize.toString, _ => new Object)

  // Pruning already holds the root read lock. Taking the stamp first can deadlock behind a queued capture.
  private def withStampLock[A](spark: SparkSession, dbPath: String, registering: Boolean)(body: => A): A =
    OpenIvmStateBarrier.withStagingWrite(spark, registering)(stampLock(dbPath).synchronized(body))

  /** Highest stamp the table has assigned. A database written before the floor was persisted
    * starts from its newest record and from the exact cuts of its RocksDB-catalog readers, which
    * may outlive the records that defined them. The Delta catalog never prunes a record by a cut.
    * Hold the table's stamp lock.
    */
  private def stampFloor(spark: SparkSession, baseTable: Option[String], baseDb: OpenIvmRocksDB): Long =
    baseDb.get(LedgerCf, StampFloorKey).map(RocksDBCodec.decodeLongBE).getOrElse {
      val newest = baseDb.prefixScan(StagingCf, Array.emptyByteArray).foldLeft(Long.MinValue) { case (max, (key, _)) =>
        math.max(max, decodeStagingKey(key)._1)
      }
      val cuts = baseTable match {
        case Some(table) if !FeatureGate.deltaCatalogEnabled(spark) => RocksDbMvCatalogBackend.exactCuts(spark, table)
        case _                                                      => Nil
      }
      (newest +: cuts).max
    }

  /** Delete the staging `keys` of one table and persist its floor in the same write, so the next
    * stamp still passes every deleted one.
    */
  private def deleteStamped(
      spark: SparkSession,
      dbPath: String,
      baseTable: Option[String],
      baseDb: OpenIvmRocksDB,
      keys: Seq[Array[Byte]]
  )(also: org.rocksdb.WriteBatch => Unit): Unit =
    withStampLock(spark, dbPath, registering = false) {
      val floor = stampFloor(spark, baseTable, baseDb)
      baseDb.withBatch { batch =>
        OpenIvmRocksDBBatchOps.put(baseDb, batch, LedgerCf, StampFloorKey, RocksDBCodec.encodeLongBE(floor))
        keys.foreach(key => OpenIvmRocksDBBatchOps.delete(baseDb, batch, StagingCf, key))
        also(batch)
      }
    }

  // The shard directory spells the table name unless the name was too long for it.
  private def baseTableOf(dbPath: String): Option[String] =
    Option(Paths.get(dbPath).getParent).map(_.getFileName.toString).flatMap { segment =>
      scala.util
        .Try(RocksDBCodec.fromUtf8(java.util.Base64.getUrlDecoder.decode(segment)))
        .toOption
        .filter(RocksDBCodec.safePathSegment(_) == segment)
    }

  /** Write `deltas` for `baseTable`, stamped above every stamp it assigned before, in order.
    *
    * A CREATE cut is the newest stamp of a source and every later REFRESH skips records at or
    * below it, so a stamp must never go back: a wall clock that stepped back would otherwise
    * hide the change from every view created after the newer record. Each record keeps its wall
    * clock unless that has not passed the floor, and the floor is persisted in the same write.
    *
    * @param also further writes committed with the records
    * @return the records as stored
    */
  private def writeStamped(spark: SparkSession, baseTable: String, deltas: Seq[StagingDelta])(
      also: (OpenIvmRocksDB, org.rocksdb.WriteBatch) => Unit
  ): Seq[StagingDelta] = {
    val baseDb = openBaseTableDb(spark, baseTable)
    withStampLock(spark, baseTableDbPath(spark, baseTable), registering = deltas.nonEmpty) {
      var floor = if (deltas.isEmpty) 0L else stampFloor(spark, Some(baseTable), baseDb)
      val stamped = deltas.map { delta =>
        floor = math.max(delta.txnTs.getTime, Math.addExact(floor, 1L))
        delta.copy(txnTs = new Timestamp(floor))
      }
      baseDb.withBatch { batch =>
        stamped.foreach { delta =>
          OpenIvmRocksDBBatchOps.put(baseDb, batch, StagingCf, stagingKey(delta), stagingValue(delta))
        }
        if (stamped.nonEmpty)
          OpenIvmRocksDBBatchOps.put(baseDb, batch, LedgerCf, StampFloorKey, RocksDBCodec.encodeLongBE(floor))
        also(baseDb, batch)
      }
      stamped
    }
  }

  /** Record one staging delta; see [[writeStamped]] for the stamp it is stored with. */
  def record(spark: SparkSession, delta: StagingDelta): StagingDelta =
    writeStamped(spark, delta.baseTable, Seq(delta))((_, _) => ()).head

  /** Ledger position of `baseTable`, if one was ever published. */
  def ledger(spark: SparkSession, baseTable: String): Option[SourceLedgerEntry] = {
    val dbPath = baseTableDbPath(spark, baseTable)
    if (!OpenIvmStatePaths.isExistingDb(dbPath)) None
    else
      openBaseTableDb(spark, baseTable).get(LedgerCf, LedgerKey).map { value =>
        val parts = RocksDBCodec.splitComposite(value, 2)
        require(parts.length == 2, s"Expected 2-part ledger value for $baseTable, found ${parts.length} part(s).")
        SourceLedgerEntry(RocksDBCodec.fromUtf8(parts.head), RocksDBCodec.decodeLongBE(parts(1)))
      }
  }

  private[openivm] def clearLedgerForTesting(spark: SparkSession, baseTable: String): Unit = {
    val baseDb = openBaseTableDb(spark, baseTable)
    baseDb.withBatch(batch => OpenIvmRocksDBBatchOps.delete(baseDb, batch, LedgerCf, LedgerKey))
  }

  /** Atomically publish the records describing changes of `baseTable` up to `ledger` and advance
    * its ledger to that position.
    *
    * @param spark     active session
    * @param baseTable qualified name of the changed base table
    * @param deltas    records for every change after the previous ledger position
    * @param ledger    committed position the records bring the table to
    * @return the records as stored, with their stamps
    */
  def publish(
      spark: SparkSession,
      baseTable: String,
      deltas: Seq[StagingDelta],
      ledger: SourceLedgerEntry
  ): Seq[StagingDelta] = {
    val value =
      RocksDBCodec.compositeKey(Seq(RocksDBCodec.utf8(ledger.tableId), RocksDBCodec.encodeLongBE(ledger.version)))
    writeStamped(spark, baseTable, deltas) { (baseDb, batch) =>
      OpenIvmRocksDBBatchOps.put(baseDb, batch, LedgerCf, LedgerKey, value)
    }
  }

  /** Unconsumed records of `sources` stamped after each source's exact cut, ordered by stamp. */
  def collectFor(
      spark: SparkSession,
      viewName: String,
      sources: Seq[String],
      watermarks: Map[String, Timestamp] = Map.empty
  ): Seq[StagingDelta] =
    collect(spark, viewName, sources, watermarks.map { case (source, cut) => source -> ChangeWatermark.TxnTs(cut) })

  /** [[collectFor]] with the cuts persisted for `viewName`, including legacy local-time cuts, which
    * are proved against the records or refused; see [[legacyCut]].
    */
  def collectForView(
      spark: SparkSession,
      viewName: String,
      sources: Seq[String],
      cuts: Map[String, ChangeWatermark]
  ): Seq[StagingDelta] =
    collect(
      spark,
      viewName,
      sources,
      cuts.collect { case (source, cut: ChangeWatermark.TransactionTime) =>
        source -> cut
      }
    )

  private def collect(
      spark: SparkSession,
      viewName: String,
      sources: Seq[String],
      cuts: Map[String, ChangeWatermark.TransactionTime]
  ): Seq[StagingDelta] = {
    if (sources.isEmpty) return Seq.empty

    // The view's own refresh already holds its store; a recovery that inspects another view only reads it.
    val consumed = readConsumed(spark, OpenIvmStatePaths.perMvDbPath(spark, viewName))
    val deltas = sources.distinct.iterator.flatMap { source =>
      val dbPath = baseTableDbPath(spark, source)
      if (!Files.exists(Paths.get(dbPath))) {
        Iterator.empty
      } else {
        val baseDb = openBaseTableDb(spark, source)
        val records = baseDb
          .prefixScan(StagingCf, Array.emptyByteArray)
          .map { case (key, value) =>
            val (txnTsMillis, stagingPath) = decodeStagingKey(key)
            val alreadyConsumed            = consumed.exists(_.contains(stagingPath))
            (txnTsMillis, stagingPath, alreadyConsumed, decodeOpType(value), decodeProducer(value))
          }
          .toVector
        val cut = cuts.get(source).map {
          case ChangeWatermark.TxnTs(exact) => exact.getTime
          case legacy: ChangeWatermark.LegacyTxnTs =>
            legacyCut(viewName, source, legacy, records.map(r => r._1 -> r._3))
        }
        records.iterator.collect {
          case (txnTsMillis, stagingPath, false, opType, producer) if cut.forall(txnTsMillis > _) =>
            StagingDelta(
              baseTable = source,
              opType = opType,
              stagingPath = stagingPath,
              txnTs = new Timestamp(txnTsMillis),
              // The RocksDB layout tracks consumption per MV, not per staging row. Verified
              // callers only consult `collectFor` for presence/path/op/timestamp, so the
              // informational `consumedBy` field stays empty on read-back.
              consumedBy = Seq.empty,
              producerRefreshId = producer
            )
        }
      }
    }.toVector

    deltas.sortBy(_.txnTs.getTime)
  }

  /** The instant a legacy cut stands for, given `records` as (stamp, consumed by the reader).
    *
    * The text spells a stamp in the writer's unrecorded zone, so the instant lies within a day of
    * the text read as UTC, and the reader selects its unconsumed records after that instant. If no
    * unconsumed record lies within that day, every reading selects the same records. Otherwise the
    * stamp must be the one record a region zone renders as the text, a record the reader has not
    * consumed, with nothing consumed at or below it: the stamp the cut was taken from, which
    * pruning keeps while the reader has not consumed it. Anything else would guess the zone. A
    * recompute never asks: it collects every record it has not consumed.
    */
  private def legacyCut(
      viewName: String,
      source: String,
      legacy: ChangeWatermark.LegacyTxnTs,
      records: Seq[(Long, Boolean)]
  ): Long = {
    val (earliest, latest) = legacy.window
    val within             = records.filter { case (stamp, _) => stamp >= earliest && stamp <= latest }
    if (within.forall { case (_, consumed) => consumed }) latest
    else
      within.filter { case (stamp, _) => legacy.couldDenote(stamp) } match {
        case Seq((cut, false)) if !records.exists { case (stamp, consumed) => consumed && stamp <= cut } => cut
        case _ =>
          throw new IllegalStateException(
            s"Cannot read the CREATE cut '${legacy.encode}' of materialized view $viewName on $source: an " +
              "earlier release wrote it as a local time without a time zone, and the staged changes do not " +
              s"prove which instant it denotes. Rebuild it with ALTER MATERIALIZED VIEW $viewName SET REFRESH " +
              "POLICY FULL followed by SET REFRESH POLICY with its policy, or DROP and CREATE it, to reload it " +
              "with an exact cut"
          )
      }
  }

  def currentWatermarks(spark: SparkSession, sources: Seq[String]): Map[String, Timestamp] = {
    if (sources.isEmpty) return Map.empty

    sources.distinct.iterator.flatMap { source =>
      val dbPath = baseTableDbPath(spark, source)
      if (!Files.exists(Paths.get(dbPath))) {
        None
      } else {
        val baseDb = openBaseTableDb(spark, source)
        var found  = false
        var maxTs  = 0L
        baseDb.prefixScan(StagingCf, Array.emptyByteArray).foreach { case (key, _) =>
          found = true
          maxTs = math.max(maxTs, decodeStagingKey(key)._1)
        }
        if (found) Some(source -> new Timestamp(maxTs)) else None
      }
    }.toMap
  }

  private[common] def markConsumedInBatch(
      mvDb: OpenIvmRocksDB,
      batch: org.rocksdb.WriteBatch,
      paths: Seq[String]
  ): Unit =
    paths.distinct.foreach { path =>
      OpenIvmRocksDBBatchOps.put(mvDb, batch, ConsumedCf, RocksDBCodec.utf8(path), Array.emptyByteArray)
    }

  def markConsumed(spark: SparkSession, viewName: String, paths: Seq[String]): Unit = {
    if (paths.isEmpty) return

    def writeConsumed(mvDb: OpenIvmRocksDB): Unit =
      mvDb.withBatch(batch => markConsumedInBatch(mvDb, batch, paths))

    if (FeatureGate.deltaCatalogEnabled(spark))
      consumptionLifecycleLock(spark, viewName).synchronized {
        val name = org.apache.spark.sql.catalyst.parser.CatalystSqlParser.parseTableIdentifier(viewName)
        if (MvCatalog.lookupStored(spark, name).isEmpty)
          throw new IllegalStateException(s"Cannot mark staging consumed for untracked materialized view $viewName")
        val mvDb =
          OpenIvmRocksDBRegistry.getOrOpen(spark, OpenIvmStatePaths.perMvDbPath(spark, viewName), MvDbColumnFamilies)
        writeConsumed(mvDb)
      }
    else openTrackedMvDb(spark, viewName).foreach(writeConsumed)
  }

  private val consumptionLifecycleLocks = Array.fill(128)(new Object)

  private[common] def consumptionLifecycleLock(spark: SparkSession, viewName: String): Object = {
    val hash = OpenIvmStatePaths.perMvDbPath(spark, viewName).hashCode & Int.MaxValue
    consumptionLifecycleLocks(hash % consumptionLifecycleLocks.length)
  }

  private[common] def removeConsumedForView(spark: SparkSession, viewName: String): Unit =
    openTrackedMvDb(spark, viewName).foreach { mvDb =>
      val keys = mvDb.prefixScan(ConsumedCf, Array.emptyByteArray).map { case (key, _) => key.clone() }.toList
      if (keys.nonEmpty)
        mvDb.withBatch(batch => keys.foreach(key => OpenIvmRocksDBBatchOps.delete(mvDb, batch, ConsumedCf, key)))
    }

  private[spark] def pruneAfterRefresh(
      spark: SparkSession,
      viewName: String,
      views: Seq[MvMetadata],
      pruneOwnDelta: Boolean
  ): Unit = OpenIvmStateBarrier.withMutation(spark) {
    import RocksDbMvCatalogBackend.{currentReaders, serializeName}

    val rocks = !FeatureGate.deltaCatalogEnabled(spark)
    val readers =
      views.filterNot(m => m.refreshPolicy == RefreshPolicy.Full || m.properties.contains(DeltaSourcePolicy.Property))
    val byTable = readers
      .flatMap(m => m.sourceTables.map(t => t -> serializeName(m.name)))
      .groupBy(_._1)
      .map { case (t, pairs) => t -> pairs.map(_._2) }
    // Only RocksDB publishes reverse edges before registration. The Delta catalog still requires receipts.
    val baselines =
      if (!rocks) Map.empty[(String, String), ChangeWatermark.TxnTs]
      else
        readers.iterator.flatMap { view =>
          view.changeWatermarks.iterator.collect { case (source, cut: ChangeWatermark.TxnTs) =>
            (serializeName(view.name), source) -> cut
          }
        }.toMap
    val consumedSets = mutable.HashMap.empty[String, Set[String]]
    def consumed(reader: String, stagingPath: String): Boolean =
      consumedSets.getOrElseUpdate(reader, consumedOrNothing(spark, reader)).contains(stagingPath)
    // The listing is not atomic: a reader can be created, redefined or switch policy during it. A
    // reader registering after the scan captures a cut covering every stage the scan found.
    def confirm(source: String, candidates: List[Candidate]): List[Candidate] =
      if (!rocks || candidates.isEmpty) candidates
      else
        currentReaders(spark, source).fold(List.empty[Candidate]) { fresh =>
          candidates.filter { case (_, stagingPath, txnTsMillis) =>
            fresh.forall { case (reader, cut) =>
              cut.exists(_.timestamp.getTime >= txnTsMillis) || consumed(reader, stagingPath)
            }
          }
        }
    pruneFullyConsumedUnderBarrier(spark, byTable, baselines, confirm)
    val sources = byTable.collect { case (source, names) if names.contains(viewName) => source }.toSeq
    forgetConsumedUnderBarrier(spark, viewName, sources)
    if (pruneOwnDelta && !byTable.contains(viewName))
      pruneUnconsumed(spark, viewName, confirm)
  }

  private type Candidate = (Array[Byte], String, Long)

  def pruneFullyConsumed(spark: SparkSession, viewsByTable: Map[String, Seq[String]]): Unit =
    if (viewsByTable.nonEmpty) OpenIvmStateBarrier.withMutation(spark) {
      pruneFullyConsumedUnderBarrier(spark, viewsByTable, Map.empty, (_, candidates) => candidates)
    }

  private def pruneFullyConsumedUnderBarrier(
      spark: SparkSession,
      viewsByTable: Map[String, Seq[String]],
      baselines: Map[(String, String), ChangeWatermark.TxnTs],
      confirm: (String, List[Candidate]) => List[Candidate]
  ): Unit = {
    val consumedSets = mutable.HashMap.empty[String, Set[String]]

    def consumedBy(viewName: String, stagingPath: String): Boolean =
      consumedSets.getOrElseUpdate(viewName, consumedOrNothing(spark, viewName)).contains(stagingPath)

    viewsByTable.foreach { case (baseTable, rawMvs) =>
      val mvs    = rawMvs.distinct
      val dbPath = baseTableDbPath(spark, baseTable)
      // Pruning is housekeeping: a source store this JVM does not hold is left to the application that holds it.
      if (mvs.nonEmpty && Files.exists(Paths.get(dbPath)) && OpenIvmRocksDBRegistry.holds(spark, dbPath)) {
        val baseDb = openBaseTableDb(spark, baseTable)
        val toDelete = baseDb
          .prefixScan(StagingCf, Array.emptyByteArray)
          .flatMap { case (key, _) =>
            val (txnTsMillis, stagingPath) = decodeStagingKey(key)
            val consumedByAll = mvs.forall { mvName =>
              // collectFor never returns a stage already included in this consumer's initial load.
              baselines.get(mvName -> baseTable).exists(_.timestamp.getTime >= txnTsMillis) ||
              consumedBy(mvName, stagingPath)
            }
            if (consumedByAll) Iterator.single((key.clone(), stagingPath, txnTsMillis)) else Iterator.empty
          }
          .toList

        deleteRecords(spark, baseTable, baseDb, confirm(baseTable, toDelete).map { case (key, path, _) => key -> path })
      }
    }
  }

  /** Prune every record of `baseTable`, a key no materialized view reads, such as the view-delta
    * records a view without consumers leaves under its own name. A view created later starts
    * after them, so none is ever consumed.
    *
    * @param spark     active session
    * @param baseTable staging key without dependents
    */
  def pruneUnconsumed(spark: SparkSession, baseTable: String): Unit =
    pruneUnconsumed(spark, baseTable, (_, candidates) => candidates)

  private def pruneUnconsumed(
      spark: SparkSession,
      baseTable: String,
      confirm: (String, List[Candidate]) => List[Candidate]
  ): Unit = {
    val dbPath = baseTableDbPath(spark, baseTable)
    if (OpenIvmStatePaths.isExistingDb(dbPath)) {
      val baseDb = openBaseTableDb(spark, baseTable)
      val toDelete = baseDb
        .prefixScan(StagingCf, Array.emptyByteArray)
        .map { case (key, _) =>
          val (txnTsMillis, stagingPath) = decodeStagingKey(key)
          (key.clone(), stagingPath, txnTsMillis)
        }
        .toList
      deleteRecords(spark, baseTable, baseDb, confirm(baseTable, toDelete).map { case (key, path, _) => key -> path })
    }
  }

  /** Delete `records` and tombstone their locations in one write. Locations stay on disk until a
    * published state no longer references them; see [[pendingGarbage]].
    */
  private def deleteRecords(
      spark: SparkSession,
      baseTable: String,
      baseDb: OpenIvmRocksDB,
      records: List[(Array[Byte], String)]
  ): Unit =
    deleteRecordsAt(spark, baseTableDbPath(spark, baseTable), Some(baseTable), baseDb, records)

  private def deleteRecordsAt(
      spark: SparkSession,
      dbPath: String,
      baseTable: Option[String],
      baseDb: OpenIvmRocksDB,
      records: List[(Array[Byte], String)]
  ): Unit =
    if (records.nonEmpty) {
      deleteStamped(spark, dbPath, baseTable, baseDb, records.map(_._1)) { batch =>
        records.foreach { case (_, stagingPath) =>
          if (StagingDeltaView.CachedViewDeltaRef.decode(stagingPath).isEmpty)
            OpenIvmRocksDBBatchOps.put(baseDb, batch, GcCf, RocksDBCodec.utf8(stagingPath), Array.emptyByteArray)
        }
      }
      records
        .map { case (_, stagingPath) => stagingPath }
        .flatMap(p => StagingDeltaView.CachedViewDeltaRef.decode(p).map(p -> _))
        .filterNot { case (stagingPath, _) => stagingPathStillTracked(spark, stagingPath) }
        .foreach { case (_, globalView) =>
          try spark.catalog.uncacheTable(s"global_temp.$globalView")
          catch { case _: Throwable => () }
          try spark.catalog.dropGlobalTempView(globalView)
          catch { case _: Throwable => () }
          StagingDeltaView.CachedViewDeltaRef.forgetInputs(globalView)
        }
    }

  final case class GarbageCollectionPaths(tombstoned: Set[String], referenced: Set[String])

  /** Reuse one shard inventory for both scans; skip live staging reads only if there are no
    * tombstones and the caller does not need references for a sweep. References come from every
    * store. Tombstones come only from stores this JVM holds: an application deletes a location only
    * while no other application can still hold a view delta built from it.
    */
  private[common] def garbageCollectionPaths(
      spark: SparkSession,
      sweepDue: => Boolean
  ): Option[GarbageCollectionPaths] = {
    val dbPaths    = OpenIvmStatePaths.existingBaseTableDbPaths(spark)
    val tombstoned = dbPaths.filter(OpenIvmRocksDBRegistry.holds(spark, _)).flatMap(tombstones(spark, _)).toSet
    if (tombstoned.isEmpty && !sweepDue) None
    else Some(GarbageCollectionPaths(tombstoned, dbPaths.flatMap(stagingLocations(spark, _)).toSet))
  }

  /** Staging locations whose records were pruned and that await deletion. A location may only be
    * deleted once a durable state that no longer references it exists: with state sync enabled,
    * after the next published snapshot; otherwise immediately, since local RocksDB is durable.
    */
  def pendingGarbage(spark: SparkSession): Set[String] =
    OpenIvmStatePaths.existingBaseTableDbPaths(spark).iterator.flatMap(tombstones(spark, _)).toSet

  /** Staging locations referenced by any published staging record. */
  def referencedStagingPaths(spark: SparkSession): Set[String] =
    OpenIvmStatePaths.existingBaseTableDbPaths(spark).iterator.flatMap(stagingLocations(spark, _)).toSet

  /** Drop the tombstones of deleted staging locations from the stores this JVM holds, the only
    * ones [[garbageCollectionPaths]] collects.
    *
    * @param spark active session
    * @param paths staging locations no record references any more and that no longer exist
    */
  def forgetGarbage(spark: SparkSession, paths: Set[String]): Unit = {
    if (paths.isEmpty) return
    OpenIvmStatePaths.existingBaseTableDbPaths(spark).filter(OpenIvmRocksDBRegistry.holds(spark, _)).foreach { dbPath =>
      val baseDb = OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, BaseDbColumnFamilies)
      val victims = baseDb
        .prefixScan(GcCf, Array.emptyByteArray)
        .collect { case (key, _) if paths.contains(RocksDBCodec.fromUtf8(key)) => key.clone() }
        .toList
      if (victims.nonEmpty)
        baseDb.withBatch(batch => victims.foreach(key => OpenIvmRocksDBBatchOps.delete(baseDb, batch, GcCf, key)))
    }
  }

  /** Drop `viewName`'s consumption markers for staging locations no record of its `sources`
    * references any more, so markers do not outlive the records they guard. Hold the view's
    * refresh lock.
    *
    * @param spark    active session
    * @param viewName serialized materialized-view name
    * @param sources  the view's qualified source names
    */
  def forgetConsumed(spark: SparkSession, viewName: String, sources: Seq[String]): Unit =
    OpenIvmStateBarrier.withMutation(spark) {
      forgetConsumedUnderBarrier(spark, viewName, sources)
    }

  private def forgetConsumedUnderBarrier(spark: SparkSession, viewName: String, sources: Seq[String]): Unit =
    openTrackedMvDb(spark, viewName).foreach { mvDb =>
      val referenced = sources.distinct.iterator.flatMap { source =>
        val dbPath = baseTableDbPath(spark, source)
        if (!OpenIvmStatePaths.isExistingDb(dbPath)) Iterator.empty
        else
          openBaseTableDb(spark, source)
            .prefixScan(StagingCf, Array.emptyByteArray)
            .map { case (key, _) => decodeStagingKey(key)._2 }
            .toVector
      }.toSet
      val stale = mvDb
        .prefixScan(ConsumedCf, Array.emptyByteArray)
        .collect { case (key, _) if !referenced.contains(RocksDBCodec.fromUtf8(key)) => key.clone() }
        .toList
      if (stale.nonEmpty)
        mvDb.withBatch(batch => stale.foreach(key => OpenIvmRocksDBBatchOps.delete(mvDb, batch, ConsumedCf, key)))
    }

  /** Remove every staging and per-MV consumption record for one exact staging
    * path. Used by source-version advancement rollback before the operation is
    * published as committed metadata.
    */
  def removeStagingPathEverywhere(spark: SparkSession, stagingPath: String): Unit =
    OpenIvmStateBarrier.withMutation(spark) {
      removeStagingPathEverywhereUnderBarrier(spark, stagingPath)
    }

  private def removeStagingPathEverywhereUnderBarrier(spark: SparkSession, stagingPath: String): Unit = {
    OpenIvmStatePaths.existingBaseTableDbPaths(spark).filter(stagingLocations(spark, _).contains(stagingPath)).foreach {
      dbPath =>
        OpenIvmRocksDBRegistry.withTransient(spark, dbPath, BaseDbColumnFamilies) { baseDb =>
          val victims = baseDb
            .prefixScan(StagingCf, Array.emptyByteArray)
            .flatMap { case (key, _) =>
              if (decodeStagingKey(key)._2 == stagingPath) Iterator.single(key.clone()) else Iterator.empty
            }
            .toList
          if (victims.nonEmpty) deleteStamped(spark, dbPath, baseTableOf(dbPath), baseDb, victims)(_ => ())
        }
    }

    val consumedKey = RocksDBCodec.utf8(stagingPath)
    OpenIvmStatePaths.existingMvDbPaths(spark).filter(readConsumed(spark, _).exists(_.contains(stagingPath))).foreach {
      dbPath =>
        OpenIvmRocksDBRegistry.withTransient(spark, dbPath, MvDbColumnFamilies) { mvDb =>
          if (mvDb.get(ConsumedCf, consumedKey).nonEmpty)
            mvDb.withBatch(batch => OpenIvmRocksDBBatchOps.delete(mvDb, batch, ConsumedCf, consumedKey))
        }
    }

    StagingDeltaView.CachedViewDeltaRef.decode(stagingPath).foreach { globalView =>
      try spark.catalog.uncacheTable(s"global_temp.$globalView")
      catch { case _: Throwable => () }
      try spark.catalog.dropGlobalTempView(globalView)
      catch { case _: Throwable => () }
      StagingDeltaView.CachedViewDeltaRef.forgetInputs(globalView)
    }
  }

  private def producedRecords(spark: SparkSession, producers: Set[String]): Seq[(String, Array[Byte], String)] =
    OpenIvmStatePaths.existingBaseTableDbPaths(spark).flatMap { dbPath =>
      stagingRecords(spark, dbPath).collect {
        case (key, value) if decodeProducer(value).exists(producers.contains) =>
          (dbPath, key.clone(), decodeStagingKey(key)._2)
      }
    }

  /** Staging locations that a refresh in `producers` recorded and some view already consumed. */
  def consumedProducedBy(spark: SparkSession, producers: Set[String]): Seq[String] =
    if (producers.isEmpty) Seq.empty
    else {
      val produced = producedRecords(spark, producers).map(_._3).distinct
      if (produced.isEmpty) Seq.empty
      else {
        val consumed = consumedByAnyView(spark)
        produced.filter(consumed.contains)
      }
    }

  /** Records among `deltas` whose staged Delta table no longer exists, so no view can apply them.
    *
    * @param spark  active session
    * @param deltas pending records of one view
    * @return the records without staged data
    */
  def missingStages(spark: SparkSession, deltas: Seq[StagingDelta]): Seq[StagingDelta] =
    if (deltas.isEmpty) Seq.empty
    else {
      val conf = spark.sessionState.newHadoopConf()
      val gone = deltas
        .map(_.stagingPath)
        .distinct
        .filter { stagingPath =>
          StagingDeltaView.CachedViewDeltaRef.decode(stagingPath).isEmpty && {
            val log = new org.apache.hadoop.fs.Path(stagingPath, "_delta_log")
            !log.getFileSystem(conf).exists(log)
          }
        }
        .toSet
      deltas.filter(delta => gone.contains(delta.stagingPath))
    }

  /** Withdraw every record a refresh in `producers` staged and tombstone its location, so no view
    * consumes the changes of a refresh whose target was restored. Refuses without changes when a
    * view already consumed one of them.
    *
    * @param spark     active session
    * @param producers refresh ids of stopped refreshes
    * @return the withdrawn staging locations
    */
  def withdrawProducedBy(spark: SparkSession, producers: Set[String]): Seq[String] =
    if (producers.isEmpty) Seq.empty
    else
      OpenIvmStateBarrier.withMutation(spark) {
        val records = producedRecords(spark, producers)
        val paths   = records.map(_._3).distinct
        val consumed =
          if (paths.isEmpty) Seq.empty
          else {
            val consumedByViews = consumedByAnyView(spark)
            paths.filter(consumedByViews.contains)
          }
        if (consumed.nonEmpty)
          throw new IllegalStateException(s"Staged changes were already consumed: ${consumed.mkString(", ")}")
        records.groupBy(_._1).foreach { case (dbPath, rows) =>
          deleteRecordsAt(
            spark,
            dbPath,
            baseTableOf(dbPath),
            OpenIvmRocksDBRegistry.getOrOpen(spark, dbPath, BaseDbColumnFamilies),
            rows.map { case (_, key, path) => key -> path }.toList
          )
        }
        paths
      }

  def removeForBaseTable(spark: SparkSession, baseTable: String): Unit = {
    val dbPath = baseTableDbPath(spark, baseTable)
    if (OpenIvmStatePaths.isExistingDb(dbPath)) {
      // Close and filesystem removal form one atomic lifecycle step; see
      // OpenIvmRocksDBRegistry.closeAndDelete for the per-path exclusion contract.
      OpenIvmRocksDBRegistry.closeAndDelete(dbPath)(canonical => deleteRecursively(Paths.get(canonical)))
    }
  }
}
