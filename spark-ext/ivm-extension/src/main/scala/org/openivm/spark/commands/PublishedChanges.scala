package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.delta.{DeltaConfigs, DeltaLog, DeltaOperations, OptimisticTransaction, Snapshot}
import org.apache.spark.sql.delta.actions.{Action, AddCDCFile, Metadata, Protocol}
import org.apache.spark.sql.delta.commands.DeletionVectorUtils
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions.{col, count, first, lit, min, row_number, struct, sum, when}
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.openivm.spark.analyzer.WindowChangeFiles
import org.openivm.spark.common.{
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

  def replaceSlice(meta: MvMetadata, current: DataFrame)(scope: DataFrame => DataFrame): Boolean = {
    val spark  = current.sparkSession
    val log    = DeltaLog.forTable(spark, new Path(meta.location))
    val head   = log.update()
    val schema = head.metadata.schema
    if (
      head.version != meta.lastVersion || !supportsExactSlice(spark, head) ||
      !UnionRepairKeys.matches(current.select(), current, schema)
    ) return false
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
    if (previous < 0L || meta.backingViewSuffix.nonEmpty || !CDCReader.isCDCEnabledOnTable(source.metadata, spark))
      reconcile(spark, txn, schema, stored, difference(rows, wholeStored), explicitCdf = false, exactFeed = exactFeed)
    else {
      val feed    = CollectedChangeFeed.read(spark, meta.location, previous + 1L, source, byteExact = true)
      val visible = meta.properties.get("_ivm_having_pred").fold(feed)(p => feed.where(p))
      val signed = MvProjectionSource
        .project(visible, schema, Seq("_change_type"), PublicOutputNames.of(meta.properties))
        .withColumn(SignColumn, NetProjection.changeWeight)
        .drop("_change_type")
      try reconcile(spark, txn, schema, stored, signed, explicitCdf = false, exactFeed = exactFeed)
      catch {
        // Older publishers could normalize malformed UTF-8. Reconcile the actual stored copies at this cut.
        case _: MissingPublishedCopies =>
          reconcile(spark, txn, schema, stored, difference(rows, wholeStored), explicitCdf = false, exactFeed = true)
      }
    }
  }

  private final class MissingPublishedCopies extends IllegalArgumentException("Published row multiplicity changed")

  private def reconcile(
      spark: SparkSession,
      txn: OptimisticTransaction,
      schema: StructType,
      stored: Option[String] => DataFrame,
      signed: DataFrame,
      explicitCdf: Boolean,
      exactFeed: Boolean = false
  ): Seq[Action] = {
    val head = txn.snapshot
    def observed[A](step: String)(body: => A): A =
      if (explicitCdf) body else RefreshProfile.timeObservedActiveStep(step)(body)
    def write(data: DataFrame): Seq[Action] =
      if (explicitCdf) txn.writeFiles(data) else PublishedTable.write(txn, data)
    val net = NetProjection.cacheWithAdaptivePartitioning(NetProjection.consolidated(signed))
    try {
      val sign = col(SignColumn)
      val stats = observed("publish_read") {
        net.agg(min(sign), sum(when(sign < 0, -sign).otherwise(0L))).head()
      }
      if (stats.isNullAt(0)) Nil
      else if (stats.getLong(0) > 0) write(NetProjection.expand(net))
      else {
        DeltaLog.assertRemovable(head)
        val canVectorize =
          spark.sessionState.conf.getConf(DeltaSQLConf.DELETION_VECTORS_USE_METADATA_ROW_INDEX) &&
            spark.sessionState.conf.getConf(DeltaSQLConf.MERGE_USE_PERSISTENT_DELETION_VECTORS) &&
            DeletionVectorUtils.deletionVectorsWritable(txn.protocol, txn.metadata)
        // filterFiles drops the row counts required to distinguish partial from complete file retirement.
        val files = observed("publish_read") {
          if (canVectorize) {
            val tracked = head.allFiles.collect().toSeq
            txn.trackFilesRead(tracked)
            tracked
          } else txn.filterFiles()
        }
        val vectors  = canVectorize && (explicitCdf || files.forall(_.numPhysicalRecords.nonEmpty))
        val key      = struct(schema.fields.toSeq.map(CdfNetChangeGrouping.key): _*)
        val negative = net.filter(col(SignColumn) < 0)
        val removed  = negative.select(key.as("removedKey"), (-col(SignColumn)).as("copies"))
        val filter = observed("publish_read") {
          if (explicitCdf) None else RemovalScanBounds.predicate(negative, head)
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
          val (retired, replacement) = if (vectors) {
            val (actions, deleted, _) = observed("publish_write") {
              LocatedReplace.retire(spark, head.deltaLog, txn, files, selected)
            }
            if (deleted != stats.getLong(1)) throw new MissingPublishedCopies
            actions -> NetProjection.expand(net.filter(col(SignColumn) > 0))
          } else {
            // Without deletion vectors, rewrite only files holding the requested copies, not the whole table.
            val counts = observed("publish_read") {
              selected
                .groupBy(col(File))
                .agg(first(col(File)).as("path"), count(lit(1)).as("copies"))
                .select("path", "copies")
                .collect()
            }
            if (counts.iterator.map(_.getLong(1)).sum != stats.getLong(1)) throw new MissingPublishedCopies
            val paths = counts.iterator.map(r => new Path(java.net.URI.create(r.getString(0))).toUri.getPath).toSet
            val touched = files.filter(f =>
              paths(new Path(head.deltaLog.dataPath, new Path(java.net.URI.create(f.path))).toUri.getPath)
            )
            require(paths.nonEmpty && paths.size == touched.size, "Cannot locate published rows")
            val existing = head.deltaLog.createDataFrame(head, touched, isStreaming = false)
            touched.map(_.remove) -> NetProjection.replacement(padStored(txn, existing), net)
          }
          val written =
            if (!explicitCdf && (vectors || exactFeed) && CDCReader.isCDCEnabledOnTable(txn.metadata, spark)) {
              // The change feed describes the signed copies, not the files re-added with a new deletion vector.
              val data   = replacement.withColumn(CDCReader.CDC_TYPE_COLUMN_NAME, lit(null).cast("string"))
              val output = data.unionByName(NetProjection.images(net))
              val sized =
                if (vectors)
                  WriteSizing.sized(output, output.queryExecution.optimizedPlan.stats.sizeInBytes, computed = true)
                else output
              val actions = write(sized)
              require(actions.exists(_.isInstanceOf[AddCDCFile]), "Missing publication change files")
              actions
            } else write(replacement)
          retired ++ written
        }
        if (!explicitCdf) dataActions
        else {
          val inserts = NetProjection.expand(net.filter(sign > 0)).withColumn("_change_type", lit("insert"))
          val deletes = NetProjection
            .expand(net.filter(sign < 0).withColumn(SignColumn, -sign))
            .withColumn("_change_type", lit("delete"))
          WindowChangeFiles.withImages(head.metadata.id, head.version, inserts.unionByName(deletes)) {
            WindowChangeFiles.forCommit(txn, dataActions)
          }
        }
      }
    } finally net.unpersist()
  }
}
