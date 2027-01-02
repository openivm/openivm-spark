package org.openivm.spark.commands

import scala.util.Try
import scala.util.control.NonFatal

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.delta.{DeltaConfigs, DeltaLog, DeltaOperations, OptimisticTransaction, Snapshot}
import org.apache.spark.sql.delta.actions.{Action, AddCDCFile, AddFile, Metadata, Protocol}
import org.apache.spark.sql.delta.commands.DeletionVectorUtils
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{col, count, lit, min, row_number, struct, sum, when}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.openivm.spark.analyzer.WindowChangeFiles
import org.openivm.spark.common.{
  CdfChangeAvailability,
  CollectedChangeFeed,
  DeltaCommitClassifier,
  FeatureGate,
  MvMetadata,
  MvProjectionSource,
  PublicOutputNames
}

private[commands] object PublishedChanges {
  import DistinctPresence.SignColumn
  import LocatedReplace.{File, Position}

  private def difference(current: DataFrame, prior: DataFrame): DataFrame =
    current.withColumn(SignColumn, lit(1L)).unionByName(prior.withColumn(SignColumn, lit(-1L)))

  private def padStored(txn: OptimisticTransaction, rows: DataFrame): DataFrame =
    txn.metadata.schema.filterNot(f => txn.snapshot.schema.fieldNames.contains(f.name)).foldLeft(rows) {
      (frame, field) => frame.withColumn(field.name, lit(null).cast(field.dataType))
    }

  /** Whether [[replaceSlice]] can write `current` into the view's table as it is now. */
  def acceptsSlice(meta: MvMetadata, current: DataFrame): Boolean =
    accepts(meta, current, DeltaLog.forTable(current.sparkSession, new Path(meta.location)).update())

  private def accepts(meta: MvMetadata, current: DataFrame, head: Snapshot): Boolean = {
    val spark  = current.sparkSession
    val schema = head.metadata.schema
    head.version == meta.lastVersion && supportsExactSlice(spark, head) &&
    UnionRepairKeys.matches(current.select(), current, schema)
  }

  def replaceSlice(meta: MvMetadata, current: DataFrame)(scope: DataFrame => DataFrame): Boolean = {
    val spark  = current.sparkSession
    val log    = DeltaLog.forTable(spark, new Path(meta.location))
    val head   = log.update()
    val schema = head.metadata.schema
    if (!accepts(meta, current, head)) return false
    val committed = RefreshProfile.timeActiveStep("calendar_exact_publication") {
      log.withNewTransaction(None) { txn =>
        require(
          txn.snapshot.version == head.version && meta.properties
            .get(MvMetadata.TargetDeltaTableIdKey)
            .contains(txn.metadata.id),
          "Calendar target changed after its rows were selected"
        )
        txn.readWholeTable()
        val stored  = scope(LocatedReplace.read(spark, meta.location, head))
        val changes = reconcile(spark, txn, schema, _ => stored, difference(current, stored), explicitCdf = true)
        if (changes.nonEmpty) {
          val mode = if (changes.exists(_.isInstanceOf[AddCDCFile])) SaveMode.Overwrite else SaveMode.Append
          val tag  = DeltaCommitClassifier.tagged(spark, DeltaCommitClassifier.WindowCdfCommit)
          txn.commit(changes, DeltaOperations.Write(mode, Some(Nil), userMetadata = Some(tag)))
          true
        } else false
      }
    }
    if (committed) spark.catalog.refreshByPath(meta.location)
    true
  }

  private val Reserved = Set(File, Position, SignColumn, "_metadata", "_change_type")

  def comparable(schema: StructType): Boolean =
    RecomputeDiff.supports(schema) && !schema.exists(f => Reserved.exists(_.equalsIgnoreCase(f.name)))

  val SourceFreeClockRefusal: Finding = Finding(
    "SOURCE_FREE_CLOCK_CHANGES_NOT_EXACT",
    "Cannot preserve exact source-free clock changes: use an unpartitioned, unclustered Delta view " +
      "with change data feed, a supported protocol and comparable scalar columns, without idempotent DML settings"
  )

  private def supportsExactSlice(spark: SparkSession, schema: StructType, partitioned: Boolean): Boolean = {
    val conf = spark.sessionState.conf
    !partitioned && comparable(schema) &&
    schema.forall(f => CharVarcharUtils.getRawType(f.metadata).isEmpty) &&
    conf.getConf(DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_APP_ID).isEmpty &&
    conf.getConf(DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_VERSION).isEmpty
  }

  def supportsNewExactSlice(
      spark: SparkSession,
      schema: StructType,
      partitioned: Boolean,
      clustered: Boolean,
      properties: Map[String, String]
  ): Boolean =
    !clustered && supportsExactSlice(spark, schema, partitioned) && {
      val required = FeatureGate.mvDataTblProperties(spark, Nil)
      val configuration = DeltaConfigs.mergeGlobalConfigs(
        spark.sessionState.conf,
        properties.map { case (key, value) => DeltaConfigs.normalizeConfigKey(Some(key)).getOrElse(key) -> value } ++
          required
      )
      val metadata = Metadata(schemaString = schema.json, configuration = configuration)
      CDCReader.isCDCEnabledOnTable(metadata, spark) &&
      LocatedReplace.simpleProtocol(Protocol.forNewTable(spark, Some(metadata)), metadata)
    }

  def supportsExactSlice(spark: SparkSession, head: Snapshot): Boolean =
    CDCReader.isCDCEnabledOnTable(head.metadata, spark) && LocatedReplace.simpleProtocol(head) &&
      supportsExactSlice(spark, head.metadata.schema, head.metadata.partitionColumns.nonEmpty)

  /** A takeover must not report unchanged rows as changes to readers of the published change feed. */
  def requireExact(spark: SparkSession, metadata: Metadata, schema: StructType): Unit =
    require(
      comparable(schema) || !CDCReader.isCDCEnabledOnTable(metadata, spark),
      "Cannot preserve exact publication changes for this schema; disable the destination's change data feed " +
        "or publish to a new table"
    )

  /** A filter or a projection commutes with signed images. A global limit does not: compare its bounded
    * public rows instead. An unavailable feed must never be interpreted as an empty change set.
    */
  def actions(
      spark: SparkSession,
      meta: MvMetadata,
      source: Snapshot,
      previous: Long,
      txn: OptimisticTransaction,
      schema: StructType,
      rows: => DataFrame,
      exactFeed: Boolean = false
  ): Seq[Action] = {
    if (previous >= 0L && DeltaInputRefresh.provesMaintenance(source.deltaLog, previous, source)) return Nil
    if (!comparable(schema)) {
      if (exactFeed) requireExact(spark, txn.metadata, schema)
      return PublishedTable.replace(txn, rows)
    }
    val head = txn.snapshot
    def read(filter: Option[String]): DataFrame =
      padStored(txn, LocatedReplace.read(spark, head.deltaLog.dataPath.toString, head, filter))
    lazy val wholeStored                          = read(None)
    def stored(filter: Option[String]): DataFrame = filter.fold(wholeStored)(p => read(Some(p)))
    def fromSnapshot(exact: Boolean): Seq[Action] =
      reconcile(spark, txn, schema, stored, difference(rows, wholeStored), explicitCdf = false, exactFeed = exact)

    if (previous < 0L || meta.backingViewSuffix.nonEmpty || !CDCReader.isCDCEnabledOnTable(source.metadata, spark))
      fromSnapshot(exactFeed)
    else {
      val signed =
        try {
          val feed    = CollectedChangeFeed.read(spark, meta.location, previous + 1L, source, byteExact = true)
          val visible = meta.properties.get("_ivm_having_pred").fold(feed)(p => feed.where(p))
          MvProjectionSource
            .project(visible, schema, Seq("_change_type"), PublicOutputNames.of(meta.properties))
            .withColumn(SignColumn, NetProjection.changeWeight)
            .drop("_change_type")
        } catch {
          case NonFatal(error) if CdfChangeAvailability.isChangeDataUnavailable(error) =>
            return fromSnapshot(exactFeed)
        }
      try
        reconcile(
          spark,
          txn,
          schema,
          stored,
          signed,
          explicitCdf = false,
          exactFeed = exactFeed,
          retry = Some(() => fromSnapshot(exactFeed)),
          currentRows = Some(() => rows)
        )
      catch {
        // Older publishers could normalize malformed UTF-8. Reconcile the actual stored copies at this cut.
        case _: MissingPublishedCopies => fromSnapshot(exact = true)
      }
    }
  }

  private final class MissingPublishedCopies extends IllegalArgumentException("Published row multiplicity changed")

  /** `written`, unless it holds other than `expected` rows. The changed rows are read once to remove the stored copies
    * and again to write the new ones, and a lost executor makes Spark compute them anew in between.
    */
  private def complete(written: Seq[Action], expected: BigInt): Seq[Action] = {
    val rows = written.collect { case file: AddFile => file.numLogicalRecords }
    if (rows.forall(_.nonEmpty) && BigInt(rows.flatten.sum) != expected) throw new MissingPublishedCopies
    written
  }

  private def reconcile(
      spark: SparkSession,
      txn: OptimisticTransaction,
      schema: StructType,
      stored: Option[String] => DataFrame,
      signed: DataFrame,
      explicitCdf: Boolean,
      exactFeed: Boolean = false,
      retry: Option[() => Seq[Action]] = None,
      currentRows: Option[() => DataFrame] = None
  ): Seq[Action] = {
    val head = txn.snapshot
    def observed[A](step: String)(body: => A): A =
      if (explicitCdf) body else RefreshProfile.timeObservedActiveStep(step)(body)
    def write(data: DataFrame): Seq[Action] =
      if (explicitCdf) txn.writeFiles(data) else PublishedTable.write(txn, data)
    val budget          = math.max(0L, spark.sessionState.conf.autoBroadcastJoinThreshold)
    var readComplete    = false
    lazy val inputBytes = ShuffleSizing.inputBytes(signed.queryExecution.analyzed)
    def staged: Seq[Action] =
      WindowRankOne.withStagedChanges(NetProjection.consolidated(signed), budget, Some(inputBytes)) { net =>
        val sign = col(SignColumn)
        val stats = observed("publish_read") {
          ShuffleSizing.withSized(spark, inputBytes) {
            net
              .agg(
                min(sign),
                sum(when(sign < 0, -sign).otherwise(0L)),
                sum(when(sign > 0, sign).otherwise(0L)),
                count(lit(1))
              )
              .head()
          }
        }
        readComplete = true
        // Only the rows that differ remain, in the partitions of every row the comparison read. Read and write them
        // by the counts the aggregation above measured, so a few changed rows make one file (#830).
        lazy val changed       = WriteSizing.measured(net, BigInt(stats.getLong(3)))
        lazy val removedCopies = BigInt(stats.getLong(1))
        lazy val addedCopies   = BigInt(stats.getLong(2))
        if (stats.isNullAt(0)) Nil
        else if (stats.getLong(0) > 0)
          complete(write(WriteSizing.measured(NetProjection.expand(changed), addedCopies)), addedCopies)
        else {
          DeltaLog.assertRemovable(head)
          val canVectorize =
            spark.sessionState.conf.getConf(DeltaSQLConf.DELETION_VECTORS_USE_METADATA_ROW_INDEX) &&
              spark.sessionState.conf.getConf(DeltaSQLConf.MERGE_USE_PERSISTENT_DELETION_VECTORS) &&
              DeletionVectorUtils.deletionVectorsWritable(txn.protocol, txn.metadata)
          // filterFiles drops the row counts required to distinguish partial from complete file retirement.
          val files = observed("publish_read") {
            if (canVectorize) {
              val tracked =
                Try(LockedDeltaScan.committedFiles(head, spark.sessionState.conf, whole = true)).toOption.flatten
                  .getOrElse(head.allFiles.collect().toSeq)
              txn.trackFilesRead(tracked)
              tracked
            } else txn.filterFiles()
          }
          val vectors = canVectorize && (explicitCdf || files.forall(_.numPhysicalRecords.nonEmpty))
          if (
            vectors && !explicitCdf && !exactFeed && currentRows.nonEmpty &&
            CDCReader.isCDCEnabledOnTable(txn.metadata, spark) &&
            files.forall(_.numLogicalRecords.exists(_ >= 0L))
          ) {
            val total   = files.foldLeft(BigInt(0))((count, file) => count + file.numLogicalRecords.get)
            val deleted = BigInt(stats.getLong(1))
            // With more than half the rows removed, copying the result writes fewer rows than data plus explicit CDF.
            if (deleted <= total && deleted * 2 > total)
              return observed("publish_replace")(PublishedTable.replace(txn, currentRows.get()))
          }
          val key      = struct(schema.fields.toSeq.map(CdfNetChangeGrouping.key): _*)
          val negative = changed.filter(col(SignColumn) < 0)
          val removed  = negative.select(key.as("removedKey"), (-col(SignColumn)).as("copies"))
          val filter = observed("publish_read") {
            if (explicitCdf) None
            else RemovalScanBounds.predicate(negative, head).filter(RemovalScanBounds.includesAll(negative, _))
          }
          val located = stored(filter).select(
            key.as("storedKey"),
            col("_metadata.file_path").as(File),
            (if (vectors) col("_metadata.row_index") else lit(0L)).as(Position)
          )
          val rank = Window.partitionBy(col("storedKey")).orderBy(col(File), col(Position))
          val selected = located
            .join(removed, col("storedKey") <=> col("removedKey"))
            .withColumn("ordinal", row_number().over(rank))
            .filter(col("ordinal") <= col("copies"))
          def dataActions: Seq[Action] = {
            val (retired, replacement, expected) = if (vectors) {
              val (actions, deleted, _) = observed("publish_write") {
                ShuffleSizing.withSized(spark, ShuffleSizing.inputBytes(selected.queryExecution.analyzed)) {
                  LocatedReplace.retire(spark, head.deltaLog, txn, files, selected)
                }
              }
              if (deleted != stats.getLong(1)) throw new MissingPublishedCopies
              val added = WriteSizing.measured(NetProjection.expand(changed.filter(col(SignColumn) > 0)), addedCopies)
              (actions, added, Option(addedCopies))
            } else {
              // Without deletion vectors, rewrite only files holding the requested copies, not the whole table.
              val counts = observed("publish_read") {
                ShuffleSizing.withSized(spark, ShuffleSizing.inputBytes(selected.queryExecution.analyzed)) {
                  LocatedReplace.countsByFile(selected).collect()
                }
              }
              if (counts.iterator.map(_.getLong(1)).sum != stats.getLong(1)) throw new MissingPublishedCopies
              val paths = counts.iterator.map(r => new Path(java.net.URI.create(r.getString(0))).toUri.getPath).toSet
              val touched = files.filter(f =>
                paths(new Path(head.deltaLog.dataPath, new Path(java.net.URI.create(f.path))).toUri.getPath)
              )
              require(paths.nonEmpty && paths.size == touched.size, "Cannot locate published rows")
              val existing  = head.deltaLog.createDataFrame(head, touched, isStreaming = false)
              val rewritten = NetProjection.replacement(padStored(txn, existing), changed)
              val kept      = touched.map(_.numLogicalRecords)
              val rows =
                if (kept.forall(_.nonEmpty)) Some(BigInt(kept.flatten.sum) - removedCopies + addedCopies) else None
              val sized = rows.fold(WriteSizing.sized(rewritten, BigInt(touched.map(_.size).sum), computed = true))(
                WriteSizing.measured(rewritten, _)
              )
              (touched.map(_.remove), sized, rows)
            }
            val written =
              if (!explicitCdf && (vectors || exactFeed) && CDCReader.isCDCEnabledOnTable(txn.metadata, spark)) {
                // The change feed describes the signed copies, not the files re-added with a new deletion vector.
                val data    = replacement.withColumn(CDCReader.CDC_TYPE_COLUMN_NAME, lit(null).cast("string"))
                val images  = WriteSizing.measured(NetProjection.images(changed), addedCopies + removedCopies)
                val actions = write(data.unionByName(images))
                require(actions.exists(_.isInstanceOf[AddCDCFile]), "Missing publication change files")
                actions
              } else write(replacement)
            retired ++ expected.fold(written)(complete(written, _))
          }
          if (!explicitCdf) dataActions
          else {
            val inserts = NetProjection.expand(changed.filter(sign > 0)).withColumn("_change_type", lit("insert"))
            val deletes = NetProjection
              .expand(changed.filter(sign < 0).withColumn(SignColumn, -sign))
              .withColumn("_change_type", lit("delete"))
            val images = WriteSizing.measured(inserts.unionByName(deletes), addedCopies + removedCopies)
            WindowChangeFiles.withImages(head.metadata.id, head.version, images) {
              WindowChangeFiles.forCommit(txn, dataActions)
            }
          }
        }
      }
    try staged
    catch {
      case NonFatal(error) if !readComplete && retry.nonEmpty && CdfChangeAvailability.isChangeDataUnavailable(error) =>
        retry.get()
    }
  }
}
