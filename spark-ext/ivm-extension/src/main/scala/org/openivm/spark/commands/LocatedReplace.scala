package org.openivm.spark.commands

import scala.util.Try

import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader
import org.apache.parquet.hadoop.util.HadoopInputFile
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.PredicateHelper
import org.apache.spark.sql.catalyst.expressions.Literal.TrueLiteral
import org.apache.spark.sql.catalyst.optimizer.ConstantFolding
import org.apache.spark.sql.catalyst.plans.logical.Filter
import org.apache.spark.sql.catalyst.plans.logical.statsEstimation.EstimationUtils
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, OptimisticTransaction, Snapshot}
import org.apache.spark.sql.delta.actions.{Action, AddCDCFile, AddFile, Metadata, Protocol, SetTransaction}
import org.apache.spark.sql.delta.commands.{
  DeletionVectorBitmapGenerator,
  DeletionVectorUtils,
  DMLWithDeletionVectorsHelper
}
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.delta.files.TahoeBatchFileIndex
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.util.DeltaFileOperations
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.metric.SQLMetrics
import org.apache.spark.sql.functions.{array, col, count, explode, lit}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.SnapshotFacts

/** Replaces stored rows whose positions a refresh already knows.
  *
  * The refresh already reads changed keys and their old rows for comparison. Keep their positions to publish CDF
  * from those rows rather than rescan the target for delete images. With deletion vectors, data files need no reread;
  * otherwise read only mixed files, keeping the complement of the complete delete keys as data (not change images).
  */
private[commands] object LocatedReplace extends PredicateHelper {
  private[commands] val File     = "openivm_stored_file"
  private[commands] val Position = "openivm_stored_position"

  def countsByFile(rows: DataFrame): DataFrame =
    rows.groupBy(col(File)).agg(col(File).as("path"), count(lit(1)).as("copies")).select("path", "copies")

  // The stored rows of the keys are kept beside the recomputed ones, and the file list is collected on the driver.
  // Beyond these sizes the scans are a small part of a MERGE that rewrites its files. Deletion vectors remove rows by
  // position instead, so a caller that measured that cost may lift the row limit (`anySize`).
  private val MaxRows  = 1L << 20
  private val MaxFiles = 10000L

  // The rows to remove are kept on the executors, and their positions as bitmaps per file.
  private val MaxRemoved = 1L << 24

  def simpleProtocol(head: Snapshot): Boolean =
    simpleProtocol(head.protocol, head.metadata)

  def simpleProtocol(protocol: Protocol, metadata: Metadata): Boolean =
    protocol.writerFeatures match {
      case Some(features) => features.subsetOf(Set("appendOnly", "invariants", "changeDataFeed", "deletionVectors"))
      // Legacy CDF protocol makes generated columns available even for ordinary tables that have none.
      case None =>
        protocol.minReaderVersion == 1 && protocol.minWriterVersion <= 4 &&
        !metadata.schema.exists(_.metadata.contains("delta.generationExpression"))
    }

  private[commands] def useVectors(head: Snapshot, spark: SparkSession): Boolean =
    spark.sessionState.conf.getConf(DeltaSQLConf.MERGE_USE_PERSISTENT_DELETION_VECTORS) &&
      spark.sessionState.conf.getConf(DeltaSQLConf.DELETION_VECTORS_USE_METADATA_ROW_INDEX) &&
      DeletionVectorUtils.deletionVectorsWritable(head)

  // Whether the rows of a table with these columns can be found by position, and replaced, in a commit built here.
  private def positional(head: Snapshot, columns: Seq[String], spark: SparkSession): Boolean = {
    val names = Set(File, Position, "_metadata", CDCReader.CDC_TYPE_COLUMN_NAME)
    SnapshotFacts.files(head) <= MaxFiles &&
    CDCReader.isCDCEnabledOnTable(head.metadata, spark) && simpleProtocol(head) &&
    head.metadata.partitionColumns.isEmpty && !columns.exists(c => names.exists(_.equalsIgnoreCase(c))) &&
    head.metadata.schema.forall(f => CharVarcharUtils.getRawType(f.metadata).isEmpty)
  }

  /** The rows of `stored`, the table at `head`, with their positions, or None where only a MERGE may replace them. */
  def locate(
      stored: DataFrame,
      head: Snapshot,
      recomputed: Long,
      allowDistributed: Boolean = false,
      wholeKeys: Boolean = false,
      compactCopy: Boolean = false,
      marker: Option[SetTransaction] = None,
      anySize: Boolean = false
  ): Option[DataFrame] = {
    val spark = stored.sparkSession
    val conf  = spark.sessionState.conf
    val eligible = (allowDistributed || spark.sparkContext.isLocal) && (anySize || recomputed <= MaxRows) &&
      positional(head, stored.columns.toSeq, spark) &&
      // A DV-capable table can still contain only ordinary files. The transaction checks every file
      // for a vector before using physical row counts for a whole-key rewrite.
      (useVectors(head, spark) || (wholeKeys && (compactCopy || !DeletionVectorUtils.deletionVectorsWritable(head)))) &&
      conf.getConf(DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_APP_ID) == marker.map(_.appId) &&
      conf.getConf(DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_VERSION) == marker.map(_.version)
    if (!eligible) None
    else {
      val fields   = stored.columns.toSeq.map(c => stored.col(DistinctPresence.quote(c)))
      val file     = col("_metadata.file_path").as(File)
      val locators = if (useVectors(head, spark)) Seq(file, col("_metadata.row_index").as(Position)) else Seq(file)
      Some(stored.select((fields ++ locators): _*))
    }
  }

  def rows(located: DataFrame): DataFrame = located.drop(File, Position)

  /** The rows of the table at `location` as of `head`. A missing or corrupt file fails the read. */
  def read(
      spark: SparkSession,
      location: String,
      head: Snapshot,
      filter: Option[String] = None
  ): DataFrame = {
    val rows = spark.read
      .format("delta")
      .option("ignoreMissingFiles", "false")
      .option("ignoreCorruptFiles", "false")
      .option("versionAsOf", head.version)
      .load(location)
    filter match {
      case Some(predicate)                    => candidates(rows, head, predicate)
      case None if spark.sparkContext.isLocal => LockedDeltaScan.pinned(rows, head.version)
      case None                               => rows
    }
  }

  private def candidates(rows: DataFrame, head: Snapshot, predicate: String): DataFrame = {
    val spark = rows.sparkSession
    ConstantFolding(rows.where(predicate).queryExecution.analyzed) match {
      case Filter(condition, child) =>
        // Restrict files, not rows: Parquet must keep assigning the same row
        // indexes for the deletion vectors, including within a partially live file.
        val plan = child.transformUp { case leaf: LogicalRelation =>
          leaf.relation match {
            case relation: HadoopFsRelation =>
              val files = head.filesForScan(splitConjunctivePredicates(condition), keepNumRecords = false).files
              val index = new TahoeBatchFileIndex(
                spark,
                "openivm_reconcile_candidates",
                files,
                head.deltaLog,
                head.deltaLog.dataPath,
                head
              )
              leaf.copy(relation = relation.copy(location = index)(spark))
            case _ => leaf
          }
        }
        if (plan eq child) rows else StreamingDatasetAccess.ofRows(spark, plan)
      case _ => rows
    }
  }

  /** The stored rows that a refresh read, with their positions, and the version it read them from. */
  final class Held(log: DeltaLog, head: Snapshot, val located: DataFrame) {
    def rows: DataFrame = LocatedReplace.rows(located)

    /** Whether the rows of `current` and the columns of `keys` have the names and types of the stored ones. */
    def matches(keys: DataFrame, current: DataFrame): Boolean = UnionRepairKeys.matches(keys, current, rows.schema)

    /** [[commit]]s the removal of the held rows `removed` and the insertion of `current`, about `bytes` large. Returns
      * a description of the commit, or None, with nothing written, where the caller must MERGE.
      */
    def replace(
        removed: DataFrame,
        current: DataFrame,
        bytes: Long,
        deleteKeys: Option[DataFrame] = None
    ): Option[String] =
      if (log.update().version != head.version) None
      else {
        val spark = current.sparkSession
        val writers =
          if (bytes <= spark.sessionState.conf.filesOpenCostInBytes) 1
          else current.rdd.getNumPartitions.min(spark.sparkContext.defaultParallelism).max(1)
        commit(log, head, removed, current, writers, deleteKeys).map(files => s"files=$files;writers=$writers")
      }
  }

  /** Runs `use` with the rows that `select` keeps of the table at `location`, read once, or with None where only a MERGE
    * may replace them. `select` returns its argument where it can't narrow it.
    */
  def hold(
      spark: SparkSession,
      location: String,
      recomputed: Long,
      allowDistributed: Boolean = false,
      wholeKeys: Boolean = false
  )(
      select: DataFrame => DataFrame
  )(use: Option[Held] => Unit): Unit = {
    val log  = DeltaLog.forTable(spark, new Path(location))
    val head = log.update()
    val selected =
      if (head.version < 0L) None
      else
        locate(read(spark, location, head), head, recomputed, allowDistributed, wholeKeys).map(all =>
          all -> select(all)
        )
    selected match {
      case Some((all, some)) if all ne some =>
        WindowRankOne.withStagedChanges(some)(rows => use(Some(new Held(log, head, rows))))
      case _ => use(None)
    }
  }

  /** Removes every stored copy of `keys` by position and inserts what `insert` makes of those copies, in one commit.
    * False, with nothing written, where a MERGE is as fast or the only way. A MERGE reads the target three times: for
    * the files that match, for their change rows and for their deletion vectors. It also shuffles the entire insert
    * stream against the target, even though only delete keys can match. The commit must remove and insert
    * as many rows as `counts` says, or as a read before it counts. It reads `keys` and the rows to insert one after
    * the other, so only a MERGE may write changes that are not `repeatable`.
    */
  def mixed(
      path: String,
      keys: DataFrame,
      deletes: Long,
      additions: Long,
      version: Option[Long],
      counts: Option[(Long, Long)] = None,
      repeatable: => Boolean = true
  )(insert: DataFrame => DataFrame): Boolean = {
    if (
      deletes > MaxRemoved || deletes + additions <= 0L ||
      !keys.schema.forall(f => CdfNetChangeGrouping.supports(f.dataType))
    ) return false
    val spark = keys.sparkSession
    val conf  = spark.sessionState.conf
    val log   = DeltaLog.forTable(spark, new Path(path))
    val small = MvCommandHelper.smallTarget(log.unsafeVolatileSnapshot)
    if (small && (additions < 100000L || deletes > MaxRows || deletes >= additions)) return false
    val marker = transaction(spark)
    // Started before the rows are read: Delta then reports another writer's commit as a conflict, which is retried.
    val txn  = log.startTransaction(None, None)
    val head = txn.snapshot
    if (
      version.exists(_ != head.version) ||
      marker.exists(m => SnapshotFacts.transaction(head, m.appId).exists(_ >= m.version)) ||
      !useVectors(head, spark) || head.metadata.schema.map(f => f.name -> f.dataType) != keys.schema
        .map(f => f.name -> f.dataType) || !repeatable
    ) return false
    val bounds =
      if (
        deletes <= 1024L && head.metadata.partitionColumns.isEmpty &&
        keys.schema.forall(f => CdfNetChangeGrouping.lossless(f.dataType))
      )
        RemovalScanBounds
          .predicate(keys, head, timestampRanges = true)
          // Many copies of one key can hide a missing key in the total retirement count.
          .filter(RemovalScanBounds.includesAll(keys, _))
      else None
    val all = locate(
      read(spark, path, head, bounds),
      head,
      deletes,
      allowDistributed = true,
      marker = marker,
      anySize = true
    )
    var written = false
    all.foreach { stored =>
      WindowRankOne.withStagedChanges(holding(stored, keys)) { removed =>
        val incoming = insert(rows(removed))
        val expected = counts.getOrElse(removed.count() -> incoming.count())
        val bytes =
          (BigInt(additions) + deletes) * EstimationUtils.getSizePerRow(incoming.queryExecution.analyzed.output)
        written = RefreshProfile.timeActiveStep("located_mixed_write") {
          val writers = WriteSizing.writers(spark, bytes)
          commit(log, head, removed, incoming, writers, None, marker, Some(expected), Some(txn)).isDefined
        }
      }
    }
    written
  }

  // The marker of the write a refresh runs in. `locate` refuses a session that sets only one of the two.
  private def transaction(spark: SparkSession): Option[SetTransaction] = {
    val conf = spark.sessionState.conf
    for {
      id <- conf.getConf(DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_APP_ID)
      v  <- conf.getConf(DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_VERSION)
    } yield SetTransaction(id, v, Some(System.currentTimeMillis()))
  }

  /** Whether a [[keyed]] write can replace rows of the table at `head`: a MERGE suits a smaller table, a partitioned,
    * clustered or constrained one, and keys of another type than their column.
    */
  def keyedTarget(spark: SparkSession, head: Snapshot, keys: StructType, rows: StructType): Boolean = {
    def types(schema: StructType) = schema.map(f => f.name -> f.dataType)
    val stored                    = types(head.metadata.schema)
    head.version >= 0L && !MvCommandHelper.smallTarget(head) && useVectors(head, spark) &&
    positional(head, stored.map(_._1), spark) && types(rows) == stored && keys.nonEmpty &&
    keys.forall(k => CdfNetChangeGrouping.lossless(k.dataType) && stored.contains(k.name -> k.dataType)) &&
    !transaction(spark).exists(m => SnapshotFacts.transaction(head, m.appId).exists(_ >= m.version))
  }

  /** Removes every row of the table whose key is in `keys` by position and inserts the staged `rows`, in one commit that
    * reads the table once, where a MERGE reads it three times. `among` is as in [[WindowActiveKeys.replaceKeys]]. False,
    * with nothing written, where only a MERGE may replace the rows.
    */
  def keyed(log: DeltaLog, keys: DataFrame, rows: DataFrame, among: Option[String]): Boolean = {
    val spark = rows.sparkSession
    // Maintenance may have rewritten the table's files while the rows were staged.
    val txn  = log.startTransaction(None, None)
    val head = txn.snapshot
    if (!keyedTarget(spark, head, keys.schema, rows.schema)) return false
    val marker = transaction(spark)
    val all    = read(spark, log.dataPath.toString, head)
    val stored = locate(
      among.fold(all)(candidates(all.alias("v"), head, _)),
      head,
      0L,
      allowDistributed = true,
      marker = marker,
      anySize = true
    )
    stored.exists { all =>
      WindowRankOne.withStagedChanges(UnionRepairKeys.restrict(all, keys.distinct())) { removed =>
        val (deletes, additions) = (removed.count(), rows.count())
        if (deletes > MaxRemoved || deletes + additions == 0L) false
        else
          RefreshProfile.timeActiveStep("located_mixed_write") {
            val bytes =
              (BigInt(additions) + deletes) * EstimationUtils.getSizePerRow(rows.queryExecution.analyzed.output)
            val writers = WriteSizing.writers(spark, bytes)
            commit(log, head, removed, rows, writers, None, marker, Some(deletes -> additions), Some(txn)).isDefined
          }
      }
    }
  }

  // Floating-point values match by their bits, as the change counts group them: a stored 0.0 is not a removed -0.0.
  private def holding(stored: DataFrame, keys: DataFrame): DataFrame = {
    val fields = keys.schema.fields.toSeq
    if (fields.forall(f => CdfNetChangeGrouping.lossless(f.dataType))) UnionRepairKeys.restrict(stored, keys)
    else {
      val bits = fields.zipWithIndex.map { case (f, i) => f -> s"openivm_removed_key_$i" }
      stored.join(
        keys.select(bits.map { case (f, name) => CdfNetChangeGrouping.key(f).as(name) }: _*),
        bits.map { case (f, name) => CdfNetChangeGrouping.key(f) <=> col(name) }.reduce(_ && _),
        "left_semi"
      )
    }
  }

  /** Commits, on top of `head`, the removal of the `removed` located rows and the insertion of `rows`. Returns the
    * number of files that lost rows, or None, with nothing written, if a bounded replacement cannot be proven. Fails
    * before the commit if it would not remove and insert as many rows as `counts` says. `started` is a transaction on
    * `head` that began before the rows were located.
    */
  def commit(
      log: DeltaLog,
      head: Snapshot,
      removed: DataFrame,
      rows: DataFrame,
      writers: Int,
      deleteKeys: Option[DataFrame] = None,
      marker: Option[SetTransaction] = None,
      counts: Option[(Long, Long)] = None,
      started: Option[OptimisticTransaction] = None
  ): Option[Int] = {
    val spark = rows.sparkSession
    def transact(use: OptimisticTransaction => Option[Int]): Option[Int] =
      started.fold(log.withNewTransaction(None)(use))(txn => OptimisticTransaction.withActive(txn)(use(txn)))
    val touched = transact { txn =>
      require(
        txn.snapshot.version == head.version && txn.metadata.id == head.metadata.id,
        "The target changed after its rows were located"
      )
      marker.foreach(m => require(txn.txnVersion(m.appId) < m.version, "Mixed write transaction already committed"))
      // For a short log use the same verified file list as the pinned row scan.
      // The transaction still tracks every file, including its deletion vector.
      val files =
        Try(LockedDeltaScan.committedFiles(txn.snapshot, spark.sessionState.conf, whole = true)).toOption.flatten
          .getOrElse(txn.snapshot.allFiles.collect().toSeq)
      val vectors = useVectors(head, spark)
      val conf    = spark.sessionState.conf
      if (
        !vectors && (
          deleteKeys.isEmpty || files.exists(_.numPhysicalRecords.isEmpty) ||
            files.exists(
              _.deletionVector != null
            ) || conf.ignoreMissingFiles || conf.ignoreCorruptFiles ||
            !conf.getConf(DeltaSQLConf.DELTA_COLLECT_STATS)
        )
      ) None
      else {
        DeltaLog.assertRemovable(txn.snapshot)
        txn.readWholeTable()
        txn.trackFilesRead(files)
        val retirement = if (vectors) {
          val (actions, deleted, count) = retire(spark, log, txn, files, removed)
          Some(Retirement(actions, deleted, count, None, 0L))
        } else deleteKeys.flatMap(keys => rewriteMixed(log, txn, files, removed, keys))
        retirement.map { result =>
          // Delta routes tagged rows to change files and untagged rows to the new snapshot. Without a removed row the
          // feed reads the new files themselves.
          val kind = CDCReader.CDC_TYPE_COLUMN_NAME
          val output =
            if (result.deleted == 0L) rows
            else {
              val inserted =
                rows.withColumn(kind, explode(array(lit(null).cast("string"), lit(CDCReader.CDC_TYPE_INSERT))))
              val changes =
                this.rows(removed).withColumn(kind, lit(CDCReader.CDC_TYPE_DELETE_STRING)).unionByName(inserted)
              result.survivors.fold(changes)(kept =>
                changes.unionByName(kept.withColumn(kind, lit(null).cast("string")))
              )
            }
          val written = txn.writeFiles(output.coalesce(writers))
          val data    = written.collect { case f: AddFile => f }
          if (!vectors) {
            require(data.forall(_.numLogicalRecords.nonEmpty), "Missing row counts for rewritten window files")
            require(result.deleted == 0L || written.exists(_.isInstanceOf[AddCDCFile]), "Missing window change files")
          }
          val inserted = data.map(f => f.numLogicalRecords.getOrElse(physicalRows(log, f))).sum - result.copied
          require(inserted >= 0L, "Cannot account for surviving and inserted window rows")
          require(counts.forall(_ == (result.deleted -> inserted)), "The rows to replace changed between reads")
          // Readers of the log tell an insert-only MERGE, and one without an effect, by the target metrics. Delta fails
          // the commit of a MERGE that counts no source rows.
          val source = if (inserted > 0L) inserted else result.deleted
          val metrics = Map(
            "operationNumSourceRows" -> source,
            "numSourceRows"          -> source,
            "numTargetRowsInserted"  -> inserted,
            "numTargetRowsUpdated"   -> 0L,
            "numTargetRowsDeleted"   -> result.deleted,
            "numTargetRowsCopied"    -> result.copied
          ).map { case (name, value) =>
            val metric = SQLMetrics.createMetric(spark.sparkContext, name)
            metric.set(value)
            name -> metric
          }
          txn.registerSQLMetrics(spark, metrics)
          val operation = DeltaOperations.Merge(
            None,
            None,
            None,
            None,
            Seq(DeltaOperations.MergePredicate(None, "delete")),
            Seq(DeltaOperations.MergePredicate(None, "insert")),
            Nil
          )
          txn.commitIfNeeded(result.actions ++ written ++ marker, operation)
          result.count
        }
      }
    }
    // Direct commits bypass Delta's normal cache refresh after a write.
    touched.foreach(_ => spark.catalog.refreshByPath(log.dataPath.toString))
    touched
  }

  private final case class Retirement(
      actions: Seq[Action],
      deleted: Long,
      count: Int,
      survivors: Option[DataFrame],
      copied: Long
  )

  private def rewriteMixed(
      log: DeltaLog,
      txn: OptimisticTransaction,
      files: Seq[AddFile],
      removed: DataFrame,
      keys: DataFrame
  ): Option[Retirement] = {
    // The left-semi join only removes rows of this pinned snapshot. When it has one file there is no file
    // grouping to shuffle, and an empty match must still leave the commit append-only.
    val matched = if (files.size == 1) {
      val count = RefreshProfile.timeActiveStep("window_single_file_count")(removed.queryExecution.toRdd.count())
      if (count == 0L) Nil else Seq(files.headOption.filter(_.numPhysicalRecords.exists(_ >= count)).map(_ -> count))
    } else {
      val byName = DMLWithDeletionVectorsHelper.generateCandidateFileMap(log.dataPath, files)
      val counts = countsByFile(removed).limit((MaxFiles + 1).toInt).collect().toSeq
      if (counts.size > MaxFiles) return None
      counts.map { row =>
        val file = byName.get(DeltaFileOperations.absolutePath(log.dataPath.toString, row.getString(0)).toString)
        file.filter(_.numPhysicalRecords.exists(_ >= row.getLong(1))).map(_ -> row.getLong(1))
      }
    }
    if (matched.exists(_.isEmpty)) return None
    val touched = matched.flatten
    if (touched.map(_._1.path).distinct.size != touched.size) return None
    val mixed = touched.filter { case (file, n) => file.numPhysicalRecords.get != n }
    if (mixed.map(_._1.numPhysicalRecords.get).sum > MaxRows) return None
    val survivors =
      if (mixed.isEmpty) None
      else
        Some {
          val rows = log.createDataFrame(txn.snapshot, mixed.map(_._1).toList, isStreaming = false)
          UnionRepairKeys.restrict(rows, keys, exclude = true)
        }
    Some(
      Retirement(
        touched.map(_._1.remove),
        touched.map(_._2).sum,
        touched.size,
        survivors,
        mixed.map { case (file, n) => file.numPhysicalRecords.get - n }.sum
      )
    )
  }

  private def physicalRows(log: DeltaLog, file: AddFile): Long = {
    val path   = DeltaFileOperations.absolutePath(log.dataPath.toString, file.path)
    val reader = ParquetFileReader.open(HadoopInputFile.fromPath(path, log.newDeltaHadoopConf()))
    try reader.getRecordCount
    finally reader.close()
  }

  // The file actions that remove the located rows, how many rows that is, and from how many files.
  private[commands] def retire(
      spark: SparkSession,
      log: DeltaLog,
      txn: org.apache.spark.sql.delta.OptimisticTransaction,
      files: Seq[AddFile],
      removed: DataFrame
  ) = {
    val vectors = DeletionVectorBitmapGenerator.buildRowIndexSetsForFilesMatchingCondition(
      spark,
      txn,
      files.exists(_.deletionVector != null),
      removed.select(File, Position),
      files,
      TrueLiteral,
      Some(col(File)),
      Some(col(Position))
    )
    val byName  = DMLWithDeletionVectorsHelper.generateCandidateFileMap(log.dataPath, files)
    val touched = DMLWithDeletionVectorsHelper.findFilesWithMatchingRows(txn, byName, vectors)
    val deleted = vectors.map(_.matchedRowCount).sum
    // Each vector must keep the rows its file had already lost, and none of them may be among the located ones.
    val gained = touched.map { t =>
      t.newDeletionVector.cardinality - Option(t.fileLogEntry.deletionVector).fold(0L)(_.cardinality)
    }.sum
    require(gained == deleted, s"Located $deleted stored rows but removed $gained")
    val actions = touched.flatMap { t =>
      val file = t.fileLogEntry
      // Delta requires a physical count for a file with a deletion vector, even when stats collection is off.
      val counted =
        if (file.numPhysicalRecords.nonEmpty) file
        else file.copy(stats = s"""{"numRecords":${physicalRows(log, file)}}""")
      if (counted.numPhysicalRecords.contains(t.newDeletionVector.cardinality)) Seq(file.remove)
      else {
        val (kept, old) = counted.removeRows(t.newDeletionVector, updateStats = true)
        Seq(kept, old)
      }
    }
    (actions, deleted, touched.size)
  }
}
