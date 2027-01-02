package org.openivm.spark.common

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.hadoop.security.UserGroupInformation
import org.apache.spark.sql.{Column, DataFrame, Dataset, Encoders, Row, SparkSession}
import org.apache.spark.sql.catalyst.expressions.Cast
import org.apache.spark.sql.delta.{DeltaColumnMapping, DeltaLog, NoMapping, RowId, Snapshot}
import org.apache.spark.sql.delta.actions.{
  Action,
  AddCDCFile,
  AddFile,
  CommitInfo,
  DeletionVectorDescriptor,
  DomainMetadata,
  Metadata,
  Protocol,
  RemoveFile,
  SetTransaction
}
import org.apache.spark.sql.functions.{broadcast, col, lit, raise_error, when}
import org.apache.spark.sql.types.{StructField, StructType}
import org.openivm.spark.common.DeltaCommits._

import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.security.PrivilegedAction
import java.sql.Timestamp
import java.util.Locale
import java.util.concurrent.{Callable, ExecutionException, Executors, Future, ThreadFactory}
import java.util.concurrent.atomic.AtomicInteger
import scala.collection.mutable
import scala.util.Try
import scala.util.control.NonFatal

/** A relation-local replay of an immutable (start, end] Delta interval. No watermark or session state is modified. */
object DeltaSourceChanges {

  /** A reset of an input at `version`: `replacement` when a whole-table replacement, such as CREATE OR REPLACE TABLE,
    * made it, rather than an overwrite or TRUNCATE.
    */
  final case class Overwrite(
      version: Long,
      operation: String,
      previousFiles: Long,
      removedFiles: Long,
      addedFiles: Long,
      replacement: Boolean = false
  )

  /** A commit changed how an input's rows are read. Subscriptions stop before writing or advancing a cursor. */
  final class ReadContractChange private[spark] (
      val path: String,
      val version: Long,
      val changes: Seq[String],
      val subscription: Option[(String, String)] = None,
      advice: String = ""
  ) extends IllegalArgumentException(contractMessage(path, version, changes, subscription) + advice) {
    private[spark] def named(view: String, input: String, warning: String): ReadContractChange =
      new ReadContractChange(path, version, changes, Some(view -> input), " " + warning)
  }

  /** A whole-table replacement, such as REPLACE TABLE, dropped or retyped a column that an input's reader reads, so
    * its reset cannot be read as the input. Subscriptions stop before writing or advancing a cursor.
    */
  final class IncompatibleReplacement private[spark] (
      val path: String,
      val version: Long,
      val operation: String,
      val changes: Seq[String],
      val subscription: Option[(String, String)] = None,
      advice: String = ""
  ) extends IllegalArgumentException(replacementMessage(path, version, operation, changes, subscription) + advice) {
    private[spark] def named(view: String, input: String, warning: String): IncompatibleReplacement =
      new IncompatibleReplacement(path, version, operation, changes, Some(view -> input), " " + warning)
  }

  /** A skipping input would lose accepted rows, or an untagged partition overwrite needs explicit reset intent. */
  final class DestructiveReset private[spark] (
      val view: String,
      val input: String,
      val operation: String,
      val resetVersion: Long,
      val fromTableId: String,
      val fromVersion: Long,
      val toTableId: String,
      val toVersion: Long,
      val deletedRows: Long,
      val acceptance: String,
      val ambiguousVersions: Seq[Long]
  ) extends IllegalStateException(
        s"MATERIALIZED_VIEW_DESTRUCTIVE_RESET: $operation at version $resetVersion on skipping input $input of " +
          s"materialized view $view ($fromTableId@$fromVersion -> $toTableId@$toVersion) would delete " +
          s"$deletedRows accepted rows. " +
          (if (ambiguousVersions.isEmpty) ""
           else
             s"Ambiguous partitioned Delta overwrite at ${ambiguousVersions.mkString(",")}; accept only for a full reload. ") +
          s"No target rows or cursors were advanced. To accept this cut, SET " +
          s"${FeatureGate.SkipAcceptResetKey}=$acceptance and retry REFRESH, then RESET ${FeatureGate.SkipAcceptResetKey}."
      )

  /** The log at an input's path no longer holds the version its reader last read under the table ID it read: the
    * table was dropped and created again, and no commit connects the two tables.
    */
  final class RecreatedTable private[spark] (
      val path: String,
      val version: Long,
      val recorded: String,
      val found: String,
      val subscription: Option[(String, String)] = None,
      advice: String = ""
  ) extends IllegalArgumentException(recreatedMessage(path, version, recorded, found, subscription) + advice) {
    private[spark] def named(view: String, input: String, warning: String): RecreatedTable =
      new RecreatedTable(path, version, recorded, found, Some(view -> input), " " + warning)
  }

  private def stopping(path: String, subscription: Option[(String, String)]): (String, String, String) =
    subscription match {
      case Some((view, input)) =>
        (
          s"Delta input $input ($path)",
          s"materialized view $view stopped before writing or moving a cursor",
          s"DROP MATERIALIZED VIEW $view and CREATE it again"
        )
      case None =>
        (
          s"Delta table $path",
          "its subscriptions stop before reading past it",
          "rebuild the materialized view or streaming table from a compatible schema"
        )
    }

  private def contractMessage(
      path: String,
      version: Long,
      changes: Seq[String],
      subscription: Option[(String, String)]
  ): String = {
    val (subject, stop, remedy) = stopping(path, subscription)
    val recovery = subscription.fold(s"$remedy to adopt the new table contract.") { case (view, _) =>
      s"If its stored query still analyzes, try ALTER MATERIALIZED VIEW $view RESUME INPUTS FROM CURRENT SNAPSHOT " +
        s"to adopt the new table contract. If RESUME refuses, verify retained rows are backed up before you $remedy."
    }
    s"Delta metadata changed at version $version of $subject: ${changes.mkString("; ")}. This can change the rows " +
      s"read, so $stop. Retention, checkpoint, statistics, auto-optimize, file-size, V-Order and deletion vector " +
      s"properties, and CHECK constraints, do not stop a subscription. $recovery"
  }

  private def replacementMessage(
      path: String,
      version: Long,
      operation: String,
      changes: Seq[String],
      subscription: Option[(String, String)]
  ): String = {
    val (subject, stop, remedy) = stopping(path, subscription)
    val by                      = if (operation.isEmpty) "" else s" by $operation"
    s"$subject was replaced at version $version$by, and the new table changed columns its reader reads: " +
      s"${changes.mkString("; ")}. A replacement resets an input only while each column its reader reads keeps its " +
      s"name and type, so $stop. $remedy to read the new table."
  }

  private def recreatedMessage(
      path: String,
      version: Long,
      recorded: String,
      found: String,
      subscription: Option[(String, String)]
  ): String = {
    val (subject, stop, remedy) = stopping(path, subscription)
    s"$subject was dropped and created again: version $version of its Delta log belongs to table ID $found, not " +
      s"$recorded, which it last read, and no commit connects the two tables. Its history since then cannot be " +
      s"read, so $stop. $remedy to read the new table."
  }

  private val ChangeType      = "_change_type"
  private val TimestampColumn = "_commit_timestamp"
  private val Version         = "_commit_version"
  private val FeedColumns     = Vector(ChangeType, TimestampColumn, Version)
  private val json =
    new ObjectMapper().enable(com.fasterxml.jackson.databind.DeserializationFeature.FAIL_ON_TRAILING_TOKENS)

  private final case class Change(
      version: Long,
      timestamp: Timestamp,
      added: Vector[AddFile],
      removed: Vector[AddFile],
      cdc: Vector[AddCDCFile],
      insertOnly: Boolean,
      restores: Boolean = false
  )

  /** The three inclusive range lists and the separate overwrite versions partition the requested interval. */
  final class Plan private[DeltaSourceChanges] (
      log: DeltaLog,
      snapshot: Snapshot,
      end: Long,
      cdf: Boolean,
      changes: Vector[Change],
      private[spark] val beforeImageVersion: Long,
      firstRetirement: Option[Long],
      val accepted: Vector[(Long, Long)],
      val skipped: Vector[(Long, Long)],
      val maintenance: Vector[(Long, Long)],
      val overwrites: Vector[Overwrite],
      readColumns: Option[Set[String]],
      baseMetadata: Metadata,
      metadataChanges: Vector[(Long, Metadata)],
      val skippedCommits: Long = 0L,
      val firstSkipped: Option[(Long, String)] = None,
      skippedChanges: Vector[Change] = Vector.empty,
      missingSkipBaseline: Boolean = false,
      resetFiles: Vector[AddFile] = Vector.empty
  ) {
    val insertOnly: Boolean = overwrites.isEmpty && changes.nonEmpty && changes.forall(_.insertOnly)
    // Only whole-table resets: no change after the last one needs its change rows read.
    private[spark] def resetsOnly: Boolean           = overwrites.nonEmpty && changes.isEmpty
    private[spark] def retiresOriginalFiles: Boolean = firstRetirement.nonEmpty
    private[spark] def compactedBeforeImage: Boolean = firstRetirement.exists(_ <= beforeImageVersion)
    private[spark] def provablyAppendOnly: Boolean =
      overwrites.isEmpty && metadataChanges.isEmpty && changes.forall(_.insertOnly) &&
        skippedChanges.forall(_.insertOnly)

    private[spark] def onlyNewFiles: Boolean = provablyAppendOnly &&
      changes.forall(c => c.removed.isEmpty && c.cdc.isEmpty && !c.restores && c.added.forall(_.deletionVector == null))

    private[spark] def hasSkippedRows: Boolean = skippedChanges.nonEmpty

    private[spark] def acceptedAppendFiles: Option[Vector[AddFile]] =
      if (overwrites.isEmpty && changes.forall(c => c.insertOnly && c.removed.isEmpty && c.cdc.isEmpty && !c.restores))
        Some(changes.flatMap(_.added))
      else None

    private[spark] def skippedPartitions: Option[Vector[Map[String, String]]] =
      if (skippedChanges.forall(c => !c.restores && c.cdc.isEmpty && (c.added.nonEmpty || c.removed.nonEmpty)))
        Some(skippedChanges.flatMap(c => c.added ++ c.removed).map(_.partitionValues))
      else None

    private[spark] def missingAppendFiles: Option[Vector[AddFile]] =
      acceptedAppendFiles.map(_.filter { file =>
        try {
          verifyFiles(log, Seq(file))
          false
        } catch { case _: java.io.FileNotFoundException => true }
      })

    private def skippedFeed(
        spark: SparkSession,
        selected: Vector[Change],
        byteExact: Boolean
    ): (DataFrame, DataFrame) = {
      val skippedPlan = new Plan(
        log,
        snapshot,
        end,
        cdf,
        selected,
        beforeImageVersion,
        firstRetirement,
        accepted,
        skipped,
        maintenance,
        Vector.empty,
        readColumns,
        baseMetadata,
        metadataChanges,
        skippedCommits,
        firstSkipped
      )
      val rows = skippedPlan.read(spark, byteExact = byteExact)
      val before = rows
        .filter(col(ChangeType).isin("delete", "update_preimage"))
        .drop(FeedColumns: _*)
      val after = rows
        .filter(col(ChangeType).isin("insert", "update_postimage"))
        .drop(FeedColumns: _*)
      before -> after
    }

    /** Prepare an unpublished compensation generation. Explicit CDC rows omit unchanged copies on both sides of a
      * file rewrite, which cancel in the signed multiset even after projection/filtering. CDC is optional here: if its
      * scan fails, retry only this preparation against the original files, never the publication or source cursor.
      */
    private[spark] def prepareSkipped[A](spark: SparkSession)(prepare: Vector[(DataFrame, DataFrame)] => A): A = {
      val conf = spark.sessionState.conf
      require(!conf.ignoreMissingFiles && !conf.ignoreCorruptFiles, "Delta replay requires strict file reads")
      if (missingSkipBaseline && skippedChanges.nonEmpty) {
        if (!cdf)
          throw new java.io.FileNotFoundException(
            s"Cannot reconstruct skipped changes for ${log.dataPath} without its expired baseline or a readable CDF"
          )
        prepare(Vector(skippedFeed(spark, skippedChanges, byteExact = false)))
      } else {
        def scan(files: Vector[AddFile]): DataFrame =
          log.createDataFrame(snapshot, files.toList, isStreaming = false).select(dataColumns(snapshot): _*)
        def raw(cs: Vector[Change]) = cs.map(c => scan(c.removed) -> scan(c.added))
        val (fed, others) = skippedChanges.partition { c =>
          cdf && metadataChanges.isEmpty && c.cdc.nonEmpty && Try {
            // Never mask missing data/DV files that would have required the existing recovery path.
            new FileChecks(log, cdf = false).verify(c)
            new FileChecks(log, cdf = true).verify(c)
          }.isSuccess
        }
        if (fed.isEmpty) prepare(raw(others))
        else {
          def unavailable(failure: Throwable): Boolean = {
            val files = fed.flatMap(_.cdc).map(f => new Path(f.path).getName)
            CdfChangeAvailability.isChangeDataUnavailable(failure) ||
            Iterator.iterate(failure)(_.getCause).takeWhile(_ != null).exists { cause =>
              Option(cause.getMessage).exists(text => files.exists(text.contains))
            }
          }
          try prepare(raw(others) :+ skippedFeed(spark, fed, byteExact = true))
          catch { case NonFatal(failure) if unavailable(failure) => prepare(raw(skippedChanges)) }
        }
      }
    }

    private[spark] def missingSkippedFiles: Vector[Long] = skippedChanges.flatMap { change =>
      try {
        new FileChecks(log, cdf = missingSkipBaseline && cdf).verify(change)
        None
      } catch { case _: java.io.FileNotFoundException => Some(change.version) }
    }

    /** This plan without the skipped commits whose files are gone, as VACUUM leaves those of a commit no reader read
      * in time, and their versions. A reader that resumes past such a commit accepts its change, since nothing can tell
      * which rows it removed.
      */
    private[spark] def readableSkipped: (Plan, Vector[Long]) = {
      val checks         = new FileChecks(log, cdf = missingSkipBaseline && cdf)
      val (kept, unread) = skippedChanges.partition(change => Try(checks.verify(change)).isSuccess)
      val plan = new Plan(
        log,
        snapshot,
        end,
        cdf,
        changes,
        beforeImageVersion,
        firstRetirement,
        accepted,
        skipped,
        maintenance,
        overwrites,
        readColumns,
        baseMetadata,
        metadataChanges,
        skippedCommits,
        firstSkipped,
        kept,
        missingSkipBaseline,
        resetFiles
      )
      plan -> unread.map(_.version)
    }

    /** The caller supplies the last overwrite snapshot. Replay only the accepted commits following that snapshot. */
    def read(spark: SparkSession): DataFrame = read(spark, byteExact = false)

    /** The change rows Delta's change-feed reader gives each accepted commit: all rows of a file it removed or added
      * whole, and for a file it removed and added back under another deletion vector, the rows only the new vector
      * hides as deletes and those only the old one hides as inserts. Unlike [[read]], rows of one file never cancel rows
      * of another. Only files whose paths `admit` keeps are read, as a stream's `excludeRegex` admits them.
      */
    private[spark] def changeFeed(spark: SparkSession, admit: String => Boolean = _ => true): DataFrame = {
      require(overwrites.isEmpty, "A whole-table overwrite has no change rows of its files")
      checkIdentity(log, snapshot.metadata.id, end)
      val conf = spark.sessionState.conf
      require(
        changes.isEmpty || (!conf.ignoreMissingFiles && !conf.ignoreCorruptFiles),
        "Delta replay requires strict file reads"
      )
      val admitted = changes
        .map(change =>
          change
            .copy(added = change.added.filter(f => admit(f.path)), removed = change.removed.filter(f => admit(f.path)))
        )
        .filter(change => change.added.nonEmpty || change.removed.nonEmpty)
      if (admitted.isEmpty)
        stamp(
          spark.createDataFrame(spark.sparkContext.emptyRDD[Row], snapshot.schema),
          "insert",
          new Timestamp(0L),
          end
        )
      else admitted.map(readEachFile(log, snapshot, _)).reduce(_.unionByName(_))
    }

    private[spark] def pastRetention(version: Long): Boolean = CollectedChangeFeed.pastRetention(snapshot, version)

    // Only the accepted images after the final overwrite can need a change file.
    private[spark] lazy val agedFeed: Boolean =
      changes.headOption.exists(c => pastRetention(c.version))

    private[spark] def verifyFeedFiles(includeReset: Boolean = false): Unit = {
      val checks = new FileChecks(log, cdf)
      if (includeReset) checks.data(resetFiles)
      checks.verifyAll(changes)
    }

    private[spark] def read(spark: SparkSession, byteExact: Boolean, collected: Boolean = false): DataFrame = {
      val live = checkIdentity(log, snapshot.metadata.id, end)
      val conf = spark.sessionState.conf
      require(
        changes.isEmpty || (!conf.ignoreMissingFiles && !conf.ignoreCorruptFiles),
        "Delta replay requires strict file reads"
      )
      if (changes.isEmpty) {
        val empty = spark.createDataFrame(spark.sparkContext.emptyRDD[Row], snapshot.schema)
        stamp(empty, "insert", new Timestamp(0L), end)
      } else if (cdf) {
        val drift = readContractChanges(snapshot.metadata, live.metadata, readColumns) ++
          protocolChanges(snapshot.protocol, live.protocol)
        if (drift.nonEmpty) throw new ReadContractChange(log.dataPath.toString, live.version, drift)
        // A commit whose deletion vectors outgrow what Delta's reader passes inline is replayed from its files.
        val limit      = InlineDeletionVectors.limit(spark)
        val comparable = InlineDeletionVectors.comparable(snapshot.schema)
        val (replayed, fed) = changes.partition { change =>
          val removed = change.removed.map(file => file.path -> file.deletionVector)
          change.cdc.isEmpty && InlineDeletionVectors.atRisk(removed, change.added, limit, change.restores) &&
          (comparable || InlineDeletionVectors.overflows(log, removed, change.added, limit, change.restores))
        }
        val replays = replayed.map { change =>
          val version = change.version
          val at      = if (beforeMapping(version)) StatementSnapshots.version(log, version) else snapshot
          val rows    = InlineDeletionVectors.stamped(spark, log, version, readFiles(log, at, change))
          if (beforeMapping(version))
            rows.select((projected(rows, at.schema, version, version) ++ FeedColumns.map(col)): _*)
          else rows
        }
        val (legacy, mapped) = fed.map(_.version).partition(beforeMapping)
        val rows = ((ranges(legacy) ++ ranges(mapped))
          .map { case (first, last) =>
            // The current mapped snapshot cannot decode a legacy CDF range using its new physical names.
            val own     = schemaAt(last)
            lazy val at = if (sameColumns(own)) snapshot else StatementSnapshots.version(log, last)
            val frame =
              try {
                if (byteExact || beforeMapping(last))
                  CollectedChangeFeed.changes(spark, at, first, last, at.schema.fieldNames.toSeq ++ FeedColumns)
                else if (collected)
                  CollectedChangeFeed.read(spark, log.dataPath.toString, first, StatementSnapshots.version(log, last))
                else
                  spark.read
                    .format("delta")
                    .option("readChangeFeed", "true")
                    .option("startingVersion", first.toString)
                    .option("endingVersion", last.toString)
                    .option("ignoreMissingFiles", "false")
                    .option("ignoreCorruptFiles", "false")
                    .load(log.dataPath.toString)
              } catch {
                case unreadable: CollectedChangeFeed.IncompatibleSchema =>
                  throw new ReadContractChange(log.dataPath.toString, last, Seq(unreadable.getMessage))
              }
            val valid = col(ChangeType).isin("insert", "delete", "update_preimage", "update_postimage") &&
              col(Version).between(first, last) && col(TimestampColumn).isNotNull
            frame
              .filter(when(valid, lit(true)).otherwise(raise_error(lit(s"Invalid Delta CDF row in [$first,$last]"))))
              .select((projected(frame, own, first, last) ++ FeedColumns.map(col)): _*)
          } ++ replays)
          .reduce(_.unionByName(_))
        // Without explicit CDC files, CDF can report copied target rows on both sides of an insert-only MERGE.
        val rewrites = changes.filter(c => c.insertOnly && c.removed.nonEmpty && c.cdc.isEmpty).map(_.version)
        if (rewrites.isEmpty) rows
        else {
          val rewritten = col(Version).isin(rewrites: _*)
          val images    = rows.filter(rewritten)
          val positive  = images.filter(col(ChangeType).isin("insert", "update_postimage")).drop(ChangeType)
          val negative  = images.filter(col(ChangeType).isin("delete", "update_preimage")).drop(ChangeType)
          rows
            .filter(!rewritten)
            .unionByName(FloatingPointBits.exceptAll(positive, negative).withColumn(ChangeType, lit("insert")))
        }
      } else changes.map(readFiles(log, snapshot, _)).reduce(_.union(_))
    }

    private lazy val mappingActivation: Option[(Long, Metadata)] =
      if (baseMetadata.columnMappingMode == NoMapping && snapshot.metadata.columnMappingMode != NoMapping)
        metadataChanges.find(_._2.columnMappingMode != NoMapping)
      else None

    private def beforeMapping(version: Long): Boolean = mappingActivation.exists { case (at, _) => version < at }

    // The schema the accepted commits up to `version` wrote with.
    private def schemaAt(version: Long): StructType =
      metadataChanges.takeWhile(_._1 <= version).lastOption.fold(baseMetadata)(_._2).schema

    // A comment changes no column a change feed reads.
    private def sameColumns(schema: StructType): Boolean =
      SourceColumns.withoutComments(schema) == SourceColumns.withoutComments(snapshot.schema)

    /** The end snapshot's data columns from `frame`, a change feed of [first, last] read with schema `own` (#320).
      * Column mapping identifies a column renamed after `last`. A column added after it reads as NULL, as Delta reads
      * it in every row written before it existed, and so does an unread one whose type changed beyond an up-cast.
      */
    private def projected(frame: DataFrame, own: StructType, first: Long, last: Long): Seq[Column] =
      if (sameColumns(own)) dataColumns(snapshot)
      else {
        val available = frame.columns.toSet
        val mapped    = snapshot.metadata.columnMappingMode != NoMapping
        def unreadable(detail: String): Nothing =
          throw new ReadContractChange(log.dataPath.toString, last, Seq(s"change data of [$first,$last] $detail"))
        snapshot.schema.fields.toSeq.map { field =>
          val isRead = readColumns.forall(_.contains(field.name))
          val counterpart =
            if (!mapped) own.fields.find(_.name == field.name)
            else {
              val id = mappingIdentity(field).getOrElse(
                unreadable(s"cannot map column `${field.name}` by column-mapping identity")
              )
              if (beforeMapping(last)) {
                mappingActivation.flatMap { case (_, activated) =>
                  activated.schema.fields
                    .find(mappingIdentity(_).contains(id))
                    .flatMap(f => own.fields.find(_.name == f.name))
                }
              } else {
                own.fields.find(mappingIdentity(_).contains(id))
              }
            }
          counterpart match {
            case None if beforeMapping(last) && isRead =>
              unreadable(s"cannot bind read column `${field.name}` before column mapping was enabled")
            case None => lit(null).cast(field.dataType).as(field.name)
            case Some(source) if !available(source.name) =>
              unreadable(s"lacks column `${source.name}` of its schema")
            case Some(source) if source.dataType == field.dataType => dataColumn(source.name).as(field.name)
            case Some(source) if Cast.canUpCast(source.dataType, field.dataType) =>
              dataColumn(source.name).cast(field.dataType).as(field.name)
            case Some(_) if !isRead => lit(null).cast(field.dataType).as(field.name)
            case Some(source) =>
              unreadable(
                s"types column `${source.name}` ${source.dataType.simpleString}, not ${field.dataType.simpleString}"
              )
          }
        }
      }
  }

  /** Plans the interval for a reader of the columns in `readColumns`, or of every column when it is `None`. A
    * metadata change of another column, or of a comment, leaves that reader's rows unchanged. Without `verify` it does
    * not check that the files the interval's accepted commits and resets wrote still exist, for a reader that reads
    * the end snapshot instead of them.
    */
  /** The change rows Delta's change-feed reader gives `version` of the table `tableId` at `log`, read from the commit's
    * files whose paths `admit` keeps (see [[Plan.changeFeed]]).
    */
  private[spark] def commitChangeFeed(
      spark: SparkSession,
      log: DeltaLog,
      tableId: String,
      version: Long,
      admit: String => Boolean = _ => true
  ): DataFrame =
    plan(log, tableId, version - 1L, version, "log", skip = false, managed = false).changeFeed(spark, admit)

  private[spark] def filesAtPaths(files: Dataset[AddFile], paths: Seq[String]): Dataset[AddFile] = {
    if (paths.isEmpty) return files.limit(0)
    // RDD slices carry a bounded batch of paths per task; a local relation can be folded into one task payload.
    val spark      = files.sparkSession
    val partitions = (paths.size - 1) / 1024 + 1
    val keys = spark
      .createDataset(spark.sparkContext.parallelize(paths, partitions))(Encoders.STRING)
      .toDF("path")
    val fits =
      paths.size <= 250000 && paths.iterator.map(path => 24L + path.getBytes(UTF_8).length).sum <= 64L * 1024 * 1024
    files.join(if (fits) broadcast(keys) else keys.hint("merge"), Seq("path"), "left_semi").as[AddFile](files.encoder)
  }

  def plan(
      log: DeltaLog,
      tableId: String,
      start: Long,
      end: Long,
      mode: String,
      skip: Boolean,
      managed: Boolean,
      readColumns: Option[Set[String]] = None,
      verify: Boolean = true,
      allowMissingSkipBaseline: Boolean = false,
      reviewAmbiguous: Long => Unit = _ => throw new IllegalArgumentException("Ambiguous partitioned Delta overwrite")
  ): Plan = {
    require(
      start >= -1L && end >= 0L && end >= start && end - start >= 0 && end - start <= Int.MaxValue,
      s"Invalid Delta range ($start,$end]"
    )
    val cdf = mode.toLowerCase(Locale.ROOT) match {
      case "log" => false
      case "cdf" => true
      case _     => throw new IllegalArgumentException(s"Unknown Delta replay mode '$mode'")
    }
    // The table ID can change in the interval, at a whole-table replacement. It is checked against the end below.
    val live = StatementSnapshots.latest(log)
    require(
      tableId.nonEmpty && live.version >= end,
      s"Delta table $tableId at ${log.dataPath} no longer contains version $end"
    )
    val commits = log
      .commits(start + 1L, failOnDataLoss = true)
      .take((end - start).toInt)
      .zipWithIndex
      .map { case ((version, actions), index) =>
        require(version == start + index + 1L, s"Non-contiguous Delta log in ($start,$end] at $version")
        version -> actions.toVector
      }
      .toVector
    require(commits.size.toLong == end - start, s"Incomplete Delta log in ($start,$end]")
    val actions         = commits.flatMap(_._2)
    val changesMetadata = actions.exists { case _: Metadata | _: Protocol => true; case _ => false }
    val needsOldFiles = actions.exists {
      case _: RemoveFile => true
      case f: AddFile    => changesMetadata || f.deletionVector != null
      case _             => false
    }
    // A replacement gives the table new rows, and often new metadata and a new table ID: a reset at its version.
    val replacements = if (managed) Set.empty[Long] else replaced(tableId, commits)
    val needCoverage = !managed && (replacements.nonEmpty || actions.exists {
      case info: CommitInfo => isOverwrite(info)
      case _                => false
    })
    // A skipped interval only needs its end snapshot when the old file inventory has expired: those rows are
    // deliberately not read. Schema, protocol, reset and commit continuity checks below remain mandatory.
    val skipBaseline =
      if (skip && end > start && start >= 0L && needsOldFiles && !needCoverage)
        Some(Try(StatementSnapshots.version(log, start)))
      else None
    val missingSkipBaseline =
      skipBaseline.exists(_.failed.toOption.exists(CdfChangeAvailability.isChangeDataUnavailable))
    if (missingSkipBaseline && !allowMissingSkipBaseline && (changesMetadata || needCoverage))
      throw new java.io.FileNotFoundException(
        s"The baseline snapshot at version $start of skip-listed Delta input ${log.dataPath} is unavailable; " +
          "use ALTER MATERIALIZED VIEW ... RESUME INPUTS FROM CURRENT SNAPSHOT to acknowledge the gap"
      )
    // An append with no intervening metadata change has exactly the end snapshot's schema and protocol.
    // The predecessor JSON may already have expired while the entire unconsumed interval is still present.
    val anchor =
      if (missingSkipBaseline && changesMetadata)
        commits
          .collectFirst {
            case (version, entries) if entries.exists { case _: Metadata | _: Protocol => true; case _ => false } =>
              version - 1L
          }
          .getOrElse(end)
      else if (missingSkipBaseline) end
      else if (changesMetadata || needsOldFiles || needCoverage) math.max(start, 0L)
      else end
    val base =
      if (anchor == start) skipBaseline.map(_.get).getOrElse(StatementSnapshots.version(log, anchor))
      else if (anchor == live.version) live
      else StatementSnapshots.version(log, anchor)
    require(base.version == anchor, s"Delta table $tableId at ${log.dataPath} no longer contains version $anchor")
    if (base.metadata.id != tableId) throw new RecreatedTable(log.dataPath.toString, anchor, tableId, base.metadata.id)
    require(
      !base.schema.fieldNames.exists(n => FeedColumns.contains(n.toLowerCase(Locale.ROOT))),
      "Source schema conflicts with Delta change columns"
    )
    require(
      !cdf || base.metadata.configuration.exists { case (key, value) =>
        key.equalsIgnoreCase("delta.enableChangeDataFeed") && value.equalsIgnoreCase("true")
      },
      s"Delta change data feed is disabled at ${base.version}"
    )

    var previous   = base.metadata
    var protocol   = base.protocol
    var equivalent = start
    commits.foreach { case (version, entries) =>
      validateActions(log, protocol, previous, version, entries, readColumns, replacements(version), cdf)
      // A later compaction must never move the before image past a real change.
      if (equivalent == version - 1L && preservesSnapshot(previous, entries, priorProtocol = Some(protocol)))
        equivalent = version
      entries.collectFirst { case m: Metadata => m }.foreach(m => previous = m)
      entries.collectFirst { case p: Protocol => p }.foreach(p => protocol = p)
    }
    require(
      live.metadata.id == previous.id,
      s"Delta table ${previous.id} at ${log.dataPath} was replaced after version $end"
    )
    require(
      !previous.schema.fieldNames.exists(n => FeedColumns.contains(n.toLowerCase(Locale.ROOT))),
      "Source schema conflicts with Delta change columns"
    )

    // Keep the old AddFile (including its exact DV and partition values), not the often sparse tombstone.
    // A pure append needs no snapshot file-listing job. For corrections only touched metadata comes to the driver.
    val active = mutable.HashMap.empty[String, AddFile]
    val readSnapshot = if (changesMetadata) {
      val target = if (end == live.version) live else StatementSnapshots.version(log, end)
      require(
        target.version == end && compatible(previous, target.metadata, readColumns) && target.protocol == protocol,
        s"Incompatible Delta snapshot at $end"
      )
      target
    } else base
    if (start >= 0 && needsOldFiles && !missingSkipBaseline) {
      val paths = actions.collect { case f: RemoveFile => f.path; case f: AddFile => f.path }.distinct
      filesAtPaths(base.allFiles, paths).collect().foreach { file =>
        require(active.put(file.path, file).isEmpty, s"Ambiguous active Delta file ${file.path}")
      }
    }
    // Only files present at the recorded cut can be required by a prior scan.
    // An intermediate compaction may itself have been compacted and vacuumed.
    val retired =
      if (skip) None
      else
        commits.collectFirst {
          case (version, entries) if entries.exists {
                case f: RemoveFile => !f.dataChange && active.contains(f.path)
                case _             => false
              } =>
            version
        }
    var fileCount      = if (needCoverage && start >= 0) base.numOfFiles else 0L
    val accepted       = Vector.newBuilder[Long]
    val skipped        = Vector.newBuilder[Long]
    var firstSkipped   = Option.empty[(Long, String)]
    val maintenance    = Vector.newBuilder[Long]
    val overwrites     = Vector.newBuilder[Overwrite]
    val changes        = Vector.newBuilder[Change]
    val skippedChanges = Vector.newBuilder[Change]
    val checks         = new FileChecks(log, cdf)
    val deferChecks    = skip && needCoverage
    var resetFiles     = Vector.empty[AddFile]
    var current        = base.metadata

    commits.foreach { case (version, entries) =>
      val before     = fileCount
      val tombstones = entries.collect { case f: RemoveFile => f }
      val files      = entries.collect { case f: AddFile => f }
      // A DV update can add and remove the same path, in either order in the commit.
      val removed = tombstones.flatMap { r =>
        val old = active.remove(r.path) match {
          case Some(file) if file.deletionVector == r.deletionVector => Some(file)
          case Some(_) =>
            throw new IllegalStateException(s"Unknown Delta file or deletion vector at $version: ${r.path}")
          case None if missingSkipBaseline => None
          case None =>
            throw new IllegalStateException(s"Unknown Delta file or deletion vector at $version: ${r.path}")
        }
        if (r.dataChange) old else None
      }
      files.foreach(f => require(active.put(f.path, f).isEmpty, s"Duplicate Delta file at $version: ${f.path}"))
      fileCount += files.size.toLong - tombstones.size
      val added  = files.filter(_.dataChange)
      val cdc    = entries.collect { case f: AddCDCFile => f }
      val info   = entries.collectFirst { case i: CommitInfo => i }
      val noRows = added.isEmpty && !tombstones.exists(_.dataChange)
      require(!noRows || cdc.isEmpty, s"Delta CDC without a data change at $version")
      def reset(operation: String, previousFiles: Long, replacement: Boolean = false): Unit = {
        overwrites += Overwrite(version, operation, previousFiles, removed.size.toLong, added.size.toLong, replacement)
        changes.clear()
        skippedChanges.clear()
        resetFiles = added
        if (verify && !deferChecks) checks.data(added)
      }
      if (replacements(version)) reset(info.fold("")(operationName), before, replacement = true)
      // A rewrite that changes no rows is maintenance under any operation name, as Fabric's V-Order rewrites are.
      else if (noRows && (files.nonEmpty || tombstones.nonEmpty || !info.exists(isOverwrite))) maintenance += version
      else {
        val commit    = info.getOrElse(throw new IllegalStateException(s"Missing Delta commit info at $version"))
        val operation = operationName(commit)
        val receipt = entries.collectFirst {
          case m: Metadata
              if operation == "WRITE" && publicationReceipt(log, m, version) &&
                readContractChanges(current, m, readColumns, ignoreOrder = true).isEmpty =>
            m.configuration
        }
        val publication = receipt.isDefined
        // A skipping reader restarts at a publication that replaced every row or what another writer left. An earlier
        // build's doesn't say so: only files it kept or masked rows of, or change files, prove that it wrote no more
        // than its changes, and a receipt that names the version before it as its original repaired another's write.
        def replacedAll = !noRows && (commit.userMetadata.map(DeltaCommitClassifier.marker) match {
          case Some(NetPublication)   => false
          case Some(WholePublication) => true
          case _ =>
            receipt.exists(_.get("openivm.publication.originalVersion").contains((version - 1L).toString)) ||
            tombstones.size >= before && cdc.isEmpty && tombstones.map(_.path).intersect(files.map(_.path)).isEmpty
        })
        // A reader that cannot compare the rows of two files, or that lacks an expired file to replay, restarts at a
        // publication that replaced them all.
        val exact = publication && (if (skip) !replacedAll
                                    else
                                      tombstones.isEmpty || tombstones.size < before ||
                                      ((cdf || SourceVersionDelta.supportsBagDiff(readSnapshot.schema)) &&
                                        checks.present(added, removed, cdc)))
        val overwrite = !managed && version > 0L && isOverwrite(commit) && !exact && ((skip && publication) ||
          files.size == added.size && tombstones.size == removed.size &&
          wholeSource(current, commit, skip, before, removed, added, reviewAmbiguous(version)))
        if (overwrite) reset(operation, before)
        else if (noRows) maintenance += version
        else
          (if (version == 0L) Some(true) else classify(commit, operation, added, removed, cdc)) match {
            case None if managed => throw new IllegalStateException(s"Cannot classify Delta operation '$operation'")
            // An exact input reads any commit as its files' rows. A skipping one cannot tell whether a commit it
            // cannot classify appends, so it restarts at the snapshot that commit leaves, as at a reset.
            case None if skip =>
              if (missingSkipBaseline)
                throw new IllegalStateException(
                  s"Cannot classify Delta operation '$operation' without expired baseline at $start"
                )
              reset(operation, if (needCoverage) before else StatementSnapshots.version(log, version - 1L).numOfFiles)
            case kind =>
              val append = kind.contains(true)
              if (skip && !managed && !append) {
                skipped += version
                if (firstSkipped.isEmpty) firstSkipped = Some(version -> operation)
                val timestamp =
                  commit.inCommitTimestamp.map(t => new Timestamp(t)).orElse(Option(commit.timestamp))
                skippedChanges += Change(version, timestamp.getOrElse(new Timestamp(0L)), added, removed, cdc, false)
              } else {
                val timestamp = commit.inCommitTimestamp
                  .map(t => new Timestamp(t))
                  .orElse(Option(commit.timestamp))
                  .getOrElse(new Timestamp(StatementSnapshots.version(log, version).timestamp))
                val change =
                  Change(version, timestamp, added, removed, cdc, append, InlineDeletionVectors.isRestore(operation))
                if (verify && !deferChecks) checks.verify(change)
                accepted += version
                changes += change
              }
          }
      }
      entries.collectFirst { case m: Metadata => m }.foreach(m => current = m)
    }
    // A skipping input replays only the last proven replacement and its accepted tail.
    // Keep the full interval above for coverage, classification and evidence.
    val replay = changes.result()
    if (verify && deferChecks) {
      checks.data(resetFiles)
      checks.verifyAll(replay)
    }
    val skippedVersions = skipped.result()
    new Plan(
      log,
      readSnapshot,
      end,
      cdf,
      replay,
      equivalent,
      retired,
      ranges(accepted.result()),
      ranges(skippedVersions),
      ranges(maintenance.result()),
      overwrites.result(),
      readColumns,
      base.metadata,
      commits.flatMap { case (version, entries) => entries.collectFirst { case m: Metadata => version -> m } },
      skippedVersions.size.toLong,
      firstSkipped,
      skippedChanges.result(),
      missingSkipBaseline,
      resetFiles
    )
  }

  private def checkIdentity(log: DeltaLog, tableId: String, end: Long): Snapshot = {
    val live = StatementSnapshots.latest(log)
    require(
      tableId.nonEmpty && live.metadata.id == tableId && live.version >= end,
      s"Delta table $tableId at ${log.dataPath} no longer contains version $end"
    )
    live
  }

  // A writer may repeat its protocol and update read-neutral or non-Delta table properties in the same
  // transaction as an append. Compare every intervening schema, including nested physical names and column IDs,
  // but not column comments. A reader of known columns compares only those columns, so it ignores
  // the column-mapping counter another column's ADD COLUMNS raises.
  private def compatible(left: Metadata, right: Metadata, readColumns: Option[Set[String]] = None): Boolean =
    readContractChanges(left, right, readColumns).isEmpty

  private val MaxColumnId = "delta.columnmapping.maxcolumnid"

  private def mappingIdentity(field: StructField): Option[(Long, String)] =
    if (DeltaColumnMapping.hasColumnId(field) && DeltaColumnMapping.hasPhysicalName(field))
      Some(DeltaColumnMapping.getColumnId(field).toLong -> DeltaColumnMapping.getPhysicalName(field))
    else None

  // dbt's persist_docs: ALTER TABLE ... CHANGE COLUMN ... COMMENT changes nothing else.
  private def commentsOnly(base: Metadata, next: Metadata): Boolean =
    next.copy(schemaString = base.schemaString) == base &&
      SourceColumns.withoutComments(next.schema) == SourceColumns.withoutComments(base.schema)

  // ALTER TABLE ... ADD, RENAME or DROP COLUMN of a column outside `read`, which changes no value of those columns.
  private def unreadColumnsOnly(base: Metadata, next: Metadata, read: Set[String]): Boolean = {
    def rest(m: Metadata) = m.copy(
      schemaString = "",
      configuration = m.configuration.filter { case (key, _) => key.toLowerCase(Locale.ROOT) != MaxColumnId }
    )
    rest(next) == rest(base) && compatible(base, next, Some(read))
  }

  private[spark] val AdaptiveFileSize = "delta.targetFileSize.adaptive"
  private[spark] val CheckpointPolicy = "delta.checkpointpolicy"

  /** What a publication's commit says it wrote: the net changes of its own last rows, or a table that no longer
    * follows from them. More can follow a `;`.
    */
  private[spark] val NetPublication   = "openivm.publication.net"
  private[spark] val WholePublication = "openivm.publication.whole"

  private val PublicationReceiptProperties =
    Set("generation", "version", "commit", "refreshId", "originalVersion", "reason")
      .map("openivm.publication." + _)

  private[spark] def isPublicationReceipt(key: String): Boolean = PublicationReceiptProperties(key)

  // A publication receipt records provenance, not a change to the source's reader contract.
  private[spark] def neutralPublicationMetadata(before: Metadata, after: Metadata): Boolean = {
    def contract(m: Metadata) = m.copy(configuration = m.configuration.filterNot { case (key, _) =>
      isPublicationReceipt(key)
    })
    contract(before) == contract(after)
  }

  // Each governs retention, checkpoint/statistics layout, future write behavior, or file layout. None changes the
  // values in a version; a file continues to decode under the same logical schema.
  private[spark] val ReadNeutralProperties: Set[String] = Set(
    "delta.logRetentionDuration",
    "delta.deletedFileRetentionDuration",
    "delta.checkpointRetentionDuration",
    "delta.setTransactionRetentionDuration",
    "delta.enableExpiredLogCleanup",
    "delta.checkpointInterval",
    "delta.checkpoint.writeStatsAsJson",
    "delta.checkpoint.writeStatsAsStruct",
    "delta.dataSkippingNumIndexedCols",
    "delta.dataSkippingStatsColumns",
    "delta.dataSkippingStringPrefixLength",
    // Fabric's extended statistics: collected as files are written, and given to the optimizer.
    "delta.stats.extended.collect",
    "delta.stats.extended.inject",
    "delta.autoOptimize",
    "delta.autoOptimize.autoCompact",
    "delta.autoOptimize.optimizeWrite",
    "delta.targetFileSize",
    "delta.tuneFileSizesForRewrites",
    AdaptiveFileSize,
    "delta.parquet.vorder.enabled",
    "delta.enableDeletionVectors"
  ).map(_.toLowerCase(Locale.ROOT))

  private val SourceOnlyNeutralProperties = Set(
    CheckpointPolicy,
    "delta.enableTypeWidening",
    "delta.enableRowTracking",
    "delta.columnMapping.mode"
  ).map(_.toLowerCase(Locale.ROOT))

  // These features change file/log representation or permit future writes; the row values read from each Delta
  // version remain unchanged. Unknown features stay fail-closed.
  private val WriteOnlyFeatures = Set("allowColumnDefaults", "checkConstraints")
  private val ReadNeutralFeatures = Set(
    "columnMapping",
    "clustering",
    "deletionVectors",
    "v2Checkpoint",
    "rowTracking",
    "domainMetadata",
    "timestampNtz",
    "typeWidening",
    "variantType",
    "collations"
  )

  private def readNeutral(key: String): Boolean = {
    val lower   = key.toLowerCase(Locale.ROOT)
    val feature = key.drop("delta.feature.".length)
    ReadNeutralProperties(lower) || SourceOnlyNeutralProperties(lower) ||
    (lower.startsWith("delta.feature.") && (ReadNeutralFeatures ++ WriteOnlyFeatures).exists(
      _.equalsIgnoreCase(feature)
    ))
  }

  /** Every difference that can change the rows read, in a stable order. Empty when only read-neutral or
    * non-Delta properties, CHECK constraints, which bind only the rows later writes add, or column comments differ.
    * A reader of only the `readColumns` columns compares just those columns and ignores the column-mapping counter.
    */
  private[spark] def readContractChanges(
      before: Metadata,
      after: Metadata,
      readColumns: Option[Set[String]] = None,
      ignoreOrder: Boolean = false
  ): Vector[String] = {
    val adoptingMapping =
      !SourceColumns.hasColumnMappingIdentity(before.schema) &&
        SourceColumns.hasColumnMappingIdentity(after.schema) &&
        SourceColumns.readOnly(SourceColumns.withoutFieldMetadata(before.schema), readColumns) ==
        SourceColumns.readOnly(SourceColumns.withoutFieldMetadata(after.schema), readColumns)
    def contract(m: Metadata) = m.configuration.filter { case (key, _) =>
      val lower = key.toLowerCase(Locale.ROOT)
      lower.startsWith("delta.") && !lower.startsWith("delta.constraints.") && !readNeutral(key) &&
      !((adoptingMapping || readColumns.nonEmpty) && lower == MaxColumnId)
    }
    def columns(m: Metadata) = {
      val schema =
        if (adoptingMapping) SourceColumns.withoutFieldMetadata(m.schema)
        else SourceColumns.withIdentityOnly(m.schema)
      SourceColumns.readOnly(schema, readColumns)
    }
    def quoted(names: Seq[String]) = names.map(name => s"`$name`").mkString(", ")
    val identity =
      if (before.id == after.id && before.format == after.format) Vector.empty
      else Vector("table identity or format")
    val (was, now) = (columns(before), columns(after))
    val schema =
      if (
        was == now || (ignoreOrder && readColumns.nonEmpty &&
          after.configuration.get("openivm.publication.reason").contains("replace_takeover") &&
          was.fields.sortBy(_.name).sameElements(now.fields.sortBy(_.name)))
      ) Vector.empty
      else {
        val old  = was.fields.map(f => f.name -> f).toMap
        val next = now.fields.map(f => f.name -> f).toMap
        // A read projection still names the old field. Look up its new name in the unpruned schema.
        val missing = was.fields.toVector.filterNot(f => next.contains(f.name))
        val renamed = missing.flatMap { field =>
          mappingIdentity(field).filter(_ => before.id == after.id).flatMap { id =>
            after.schema.fields.find(mappingIdentity(_).contains(id)).map(f => field.name -> f.name)
          }
        }
        val parts = renamed.map { case (from, to) => s"renamed `$from` -> `$to`" } ++ Vector(
          "added"   -> now.fieldNames.toSeq.filterNot(name => old.contains(name) || renamed.exists(_._2 == name)),
          "dropped" -> missing.map(_.name).filterNot(name => renamed.exists(_._1 == name)),
          "changed" -> now.fieldNames.toSeq.filter(name => old.get(name).exists(_ != next(name)))
        ).collect { case (kind, names) if names.nonEmpty => s"$kind ${quoted(names)}" }
        Vector("schema: " + (if (parts.isEmpty) "column order" else parts.mkString(", ")))
      }
    val partitions =
      if (before.partitionColumns == after.partitionColumns) Vector.empty
      else
        Vector(
          s"partition columns: [${before.partitionColumns.mkString(", ")}] -> [${after.partitionColumns.mkString(", ")}]"
        )
    val (old, next) = (contract(before), contract(after))
    val properties = (old.keySet ++ next.keySet).toVector.sorted.collect {
      case key if old.get(key) != next.get(key) =>
        s"$key: ${old.getOrElse(key, "unset")} -> ${next.getOrElse(key, "unset")}"
    }
    identity ++ schema ++ partitions ++ properties
  }

  private def supported(protocol: Protocol): Set[String] = protocol.implicitlyAndExplicitlySupportedFeatures.map(_.name)

  private[spark] def writeOnlyUpgrade(before: Protocol, after: Protocol): Boolean =
    before.minReaderVersion == after.minReaderVersion && before.readerFeatures == after.readerFeatures &&
      before.minWriterVersion <= after.minWriterVersion && supported(before).subsetOf(supported(after)) &&
      (supported(after) -- supported(before)).subsetOf(WriteOnlyFeatures)

  // V2 checkpoints change the log format, not the owned target's rows or data-file contract.
  private[spark] def targetMaintenanceUpgrade(before: Protocol, after: Protocol): Boolean =
    writeOnlyUpgrade(before, after) || {
      val was     = supported(before)
      val now     = supported(after)
      val added   = now -- was
      val readers = after.readerFeatures.getOrElse(Set.empty[String])
      before.minReaderVersion <= after.minReaderVersion &&
      after.minReaderVersion == 3 && before.minWriterVersion <= after.minWriterVersion &&
      before.readerFeatures.forall(_.subsetOf(readers)) &&
      (readers -- was) == Set("v2Checkpoint") &&
      was.subsetOf(now) && added.subsetOf(WriteOnlyFeatures + "v2Checkpoint")
    }

  /** Whether `after` reads every row as `before` does and adds only known read-neutral or write-only features.
    */
  private[spark] def readNeutralUpgrade(before: Protocol, after: Protocol): Boolean = {
    val added = supported(after) -- supported(before)
    // Legacy writer v5 implies v4 capabilities even if the table did not enable them.
    val legacyMapping =
      before.minReaderVersion == 1 && after.minReaderVersion == 2 && after.minWriterVersion == 5 &&
        added("columnMapping")
    val neutral = ReadNeutralFeatures ++ WriteOnlyFeatures
    before.minReaderVersion <= after.minReaderVersion && after.minReaderVersion <= 3 &&
    before.minWriterVersion <= after.minWriterVersion && supported(before).subsetOf(supported(after)) &&
    added.subsetOf(if (legacyMapping) neutral ++ Set("changeDataFeed", "generatedColumns") else neutral)
  }

  private def protocolChanges(before: Protocol, after: Protocol): Vector[String] = {
    def show(p: Protocol) =
      (Seq(p.minReaderVersion.toString, p.minWriterVersion.toString) ++
        p.readerFeatures.toSeq.map(_.toVector.sorted.mkString("reader=[", ",", "]")) ++
        p.writerFeatures.toSeq.map(_.toVector.sorted.mkString("writer=[", ",", "]")))
        .mkString("(", ",", ")")
    if (before == after || readNeutralUpgrade(before, after)) Vector.empty
    else Vector(s"protocol: ${show(before)} -> ${show(after)}")
  }

  /** Every difference in one commit's `actions`, against the `protocol` and metadata `previous` in effect before it,
    * that can change the rows a reader of the `readColumns` columns reads. Empty when the commit repeats them up to
    * read-neutral or non-Delta properties and column comments, as a `RESTORE` to a version with the same contract does.
    */
  private[spark] def contractChanges(
      log: DeltaLog,
      protocol: Protocol,
      previous: Metadata,
      actions: Seq[Action],
      readColumns: Option[Set[String]],
      version: Long
  ): Seq[String] = {
    val write = actions.exists { case i: CommitInfo => operationName(i) == "WRITE"; case _ => false }
    actions.flatMap {
      case m: Metadata =>
        readContractChanges(previous, m, readColumns, ignoreOrder = write && publicationReceipt(log, m, version))
      case p: Protocol => protocolChanges(protocol, p)
      case _           => Vector.empty[String]
    }
  }

  private val PublicationCommit   = "openivm.publication.commit"
  private val PublicationIdentity = Seq("generation", "version", "refreshId").map("openivm.publication." + _)

  private def hasPublicationIdentity(m: Metadata): Boolean =
    PublicationIdentity.forall(key => m.configuration.get(key).exists(_.nonEmpty))

  // A racing log-only maintenance commit does not conflict with a publisher that read the whole table.
  // The publication must be the first non-maintenance commit; never search past an intervening write.
  private[spark] def publicationAfterMaintenance(
      log: DeltaLog,
      expected: Long,
      end: Long
  ): Option[(Long, Metadata)] =
    if (expected <= 0L || expected >= end) None
    else
      try {
        val commits = log.getChanges(expected, failOnDataLoss = true)
        var next    = expected
        while (next <= end && commits.hasNext) {
          val (version, actions) = commits.next()
          if (version != next) return None
          actions.toVector match {
            case Vector(info: CommitInfo)
                if Set("VACUUM START", "VACUUM END").contains(operationName(info)) ||
                  DeltaCommitClassifier.isOptimize(operationName(info)) =>
            case entries =>
              if (version == expected) return None
              val writing = entries.collect { case i: CommitInfo => i } match {
                case Vector(info) => operationName(info) == "WRITE" && isOverwrite(info)
                case _            => false
              }
              return entries.collect { case m: Metadata => m } match {
                case Vector(m)
                    if writing && hasPublicationIdentity(m) &&
                      m.configuration.get(PublicationCommit).contains(expected.toString) =>
                  Some(version -> m)
                case _ => None
              }
          }
          next += 1L
        }
        None
      } catch { case NonFatal(missing) if CdfChangeAvailability.isChangeDataUnavailable(missing) => None }

  private def publicationReceipt(log: DeltaLog, m: Metadata, version: Long): Boolean =
    hasPublicationIdentity(m) && m.configuration.get(PublicationCommit).exists { expected =>
      expected == version.toString ||
      scala.util.Try(expected.toLong).toOption.exists { start =>
        publicationAfterMaintenance(log, start, version).contains(version -> m)
      }
    }

  private[common] def publicationTakeover(log: DeltaLog, m: Metadata, version: Long): Boolean =
    publicationReceipt(log, m, version) && m.configuration
      .get("openivm.publication.reason")
      .contains("replace_takeover")

  private val ChangeDataFeedProperty = "delta.enableChangeDataFeed"

  /** Whether the commit `actions` only turns the change data feed on or off, with any writer protocol upgrade Delta
    * makes for it. A log reader reads each commit's added and removed files, never change data, so such a commit
    * changes no row it reads.
    */
  private def feedToggleOnly(
      protocol: Protocol,
      previous: Metadata,
      actions: Seq[Action],
      readColumns: Option[Set[String]]
  ): Boolean = {
    def feed(m: Metadata) =
      m.configuration.collectFirst { case (k, v) if k.equalsIgnoreCase(ChangeDataFeedProperty) => v }
    def withoutFeed(m: Metadata) =
      m.copy(configuration = m.configuration.filterNot { case (k, _) => k.equalsIgnoreCase(ChangeDataFeedProperty) })
    actions.collectFirst { case m: Metadata => m }.exists { next =>
      feed(next) != feed(previous) && readContractChanges(withoutFeed(previous), withoutFeed(next), readColumns).isEmpty
    } && actions.forall {
      case p: Protocol => p.minReaderVersion == protocol.minReaderVersion && p.readerFeatures == protocol.readerFeatures
      case _           => true
    }
  }

  // A reader of the change data feed needs it in every commit, so only a log reader reads across a feed toggle.
  private def contractChangesFor(
      log: DeltaLog,
      cdf: Boolean,
      protocol: Protocol,
      previous: Metadata,
      actions: Seq[Action],
      readColumns: Option[Set[String]],
      version: Long
  ): Seq[String] =
    if (!cdf && feedToggleOnly(protocol, previous, actions, readColumns)) Nil
    else contractChanges(log, protocol, previous, actions, readColumns, version)

  /** Throws [[ReadContractChange]] at the first commit in (start, end] that can change the rows read by a reader of
    * the `readColumns` columns, or of every column when it is `None`. A whole-table replacement resets those rows
    * instead, and throws [[IncompatibleReplacement]] only when it changed a column the reader reads. A log reader
    * (`cdf` false) reads across a commit that only turns the change data feed on or off.
    */
  private[spark] def requireReadContract(
      log: DeltaLog,
      start: Long,
      end: Long,
      readColumns: Option[Set[String]] = None,
      cdf: Boolean = true
  ): Unit = {
    val base     = StatementSnapshots.version(log, start)
    var previous = base.metadata
    var protocol = base.protocol
    log.commits(start + 1L, failOnDataLoss = true).takeWhile(_._1 <= end).foreach { case (version, actions) =>
      if (replaces(previous.id, version, actions)) requireFits(log, previous, version, actions, readColumns)
      else {
        val changes = contractChangesFor(log, cdf, protocol, previous, actions, readColumns, version)
        if (changes.nonEmpty) throw new ReadContractChange(log.dataPath.toString, version, changes)
      }
      actions.collectFirst { case m: Metadata => m }.foreach(m => previous = m)
      actions.collectFirst { case p: Protocol => p }.foreach(p => protocol = p)
    }
  }

  // OPTIMIZE can record or repeat its write size alongside the rewritten files. Compare the full
  // metadata with the immediately preceding commit, not just the interval endpoints.
  private[spark] def neutralMetadata(before: Metadata, after: Metadata): Boolean = {
    def contract(m: Metadata) = m.copy(configuration = m.configuration.filterNot { case (key, _) => readNeutral(key) })
    contract(before) == contract(after)
  }

  /** [[neutralMetadata]] for a view's own table, whose contract keeps every source-only property, the checkpoint policy
    * included: the two differ only in read-neutral properties.
    */
  private[spark] def neutralTargetMetadata(before: Metadata, after: Metadata): Boolean =
    sameMetadataExcept(before, after, ReadNeutralProperties)

  private val AdaptiveWriteProperties = Set(AdaptiveFileSize.toLowerCase(Locale.ROOT))

  private[common] def adaptiveWriteMetadata(before: Metadata, after: Metadata): Boolean =
    sameMetadataExcept(before, after, AdaptiveWriteProperties)

  private def sameMetadataExcept(before: Metadata, after: Metadata, allowed: Set[String]): Boolean = {
    def contract(m: Metadata) = m.copy(configuration = m.configuration.filterNot { case (key, _) =>
      allowed(key.toLowerCase(Locale.ROOT))
    })
    contract(before) == contract(after)
  }

  private val ClusteringDomain = "delta.clustering"

  private[spark] def clusteringOnly(actions: Seq[Action]): Boolean =
    actions.size == 2 && actions.exists {
      case info: CommitInfo => info.operation == "CLUSTER BY"
      case _                => false
    } && actions.exists {
      case d: DomainMetadata => d.domain == ClusteringDomain && !d.removed
      case _                 => false
    }

  /** Whether one commit after metadata `base` keeps the same row bag: a `dataChange=false` OPTIMIZE
    * whose metadata differs only in read-neutral properties, a clustering-key update, VACUUM START or END, a
    * refresh's seal, or (with `allowProperties`) a property-only SET or UNSET TBLPROPERTIES that keeps the read
    * contract and the openivm bindings. A clock may use newer files for the same bag, never a different reader contract.
    * A reader of only the `read` columns also keeps its bag when another column is added, renamed or dropped.
    */
  private[spark] def preservesSnapshot(
      base: Metadata,
      actions: Seq[Action],
      allowProperties: Boolean = true,
      read: Option[Set[String]] = None,
      priorProtocol: Option[Protocol] = None
  ): Boolean = {
    def bindings(m: Metadata) = m.configuration.filter { case (key, _) =>
      key.startsWith("_ivm_") || key.startsWith("openivm.streaming.")
    }
    val seal = DeltaCommitClassifier.isRefreshSeal(actions)
    // The same rewrite as OPTIMIZE: every file action keeps its rows, and the live rows they hold stay equal.
    def rewrite: Boolean =
      DeltaCommitClassifier.keepsRowCount(actions) && actions.count(_.isInstanceOf[Metadata]) <= 1 &&
        actions.forall {
          case _: CommitInfo => true
          case f: AddFile    => !f.dataChange
          case f: RemoveFile => !f.dataChange
          case m: Metadata   => neutralMetadata(base, m)
          case _             => false
        }
    actions.collect { case info: CommitInfo => info.operation } match {
      case Seq("OPTIMIZE")   => rewrite
      case Seq("CLUSTER BY") => clusteringOnly(actions)
      // Fabric commits its V-Order compaction as OPTIMIZE_VORDER_FAST_REWRITE.
      case Seq(op) if DeltaCommitClassifier.isOptimize(op) && rewrite => true
      case Seq("VACUUM START" | "VACUUM END")                         => actions.size == 1
      case _ if seal                                                  => true
      case Seq("ADD CONSTRAINT" | "DROP CONSTRAINT") =>
        def withoutChecks(m: Metadata) =
          m.copy(configuration =
            m.configuration.filterNot(_._1.toLowerCase(Locale.ROOT).startsWith("delta.constraints."))
          )
        allowProperties && actions.count(_.isInstanceOf[Metadata]) == 1 &&
        actions.count(_.isInstanceOf[Protocol]) <= 1 && actions.forall {
          case _: CommitInfo => true
          case m: Metadata   => withoutChecks(base) == withoutChecks(m)
          case p: Protocol   => priorProtocol.exists(writeOnlyUpgrade(_, p))
          case _             => false
        }
      case Seq("SET TBLPROPERTIES" | "UNSET TBLPROPERTIES") =>
        allowProperties && actions.size == 2 && actions.exists {
          case m: Metadata => compatible(base, m) && bindings(base) == bindings(m)
          case _           => false
        }
      case Seq(operation) =>
        allowProperties && actions.size == 2 && actions.exists {
          case m: Metadata =>
            (operation == "WRITE" && neutralPublicationMetadata(base, m)) ||
            commentsOnly(base, m) || read.exists(unreadColumnsOnly(base, m, _))
          case _ => false
        }
      case _ => false
    }
  }

  /** Whether a commit after metadata `previous` adds no row to the changes of its table and leaves their reader
    * nothing to refuse: it adds and removes files only to rewrite them (`dataChange=false`), writes no change
    * data, keeps the protocol, and keeps the schema up to comments and every property that governs how rows are
    * read. A reader of the change data feed (`feed`) also needs the feed on. OPTIMIZE, REORG PURGE, VACUUM, a
    * refresh's seal and a property or comment update are such commits; a RESTORE, a schema change or turning the
    * feed off is not (#507).
    */
  private[spark] def addsNoChangeRows(previous: Metadata, actions: Seq[Action], feed: Boolean): Boolean =
    (!feed || previous.configuration.exists { case (key, value) =>
      key.equalsIgnoreCase(ChangeDataFeedProperty) && value.equalsIgnoreCase("true")
    }) && actions.forall {
      case _: CommitInfo | _: SetTransaction | _: DomainMetadata => true
      case file: AddFile                                         => !file.dataChange
      case file: RemoveFile                                      => !file.dataChange
      case m: Metadata                                           => readContractChanges(previous, m).isEmpty
      case _                                                     => false
    }

  /** Whether a commit can take a row out of its table's changes: it removes a file with its rows, or writes change data,
    * which holds the images of updated and deleted rows. A commit that only adds rows cannot (#544).
    */
  private[spark] def mayRetract(actions: Seq[Action]): Boolean = actions.exists {
    case file: RemoveFile => file.dataChange
    case _: AddCDCFile    => true
    case _                => false
  }

  private def validateActions(
      log: DeltaLog,
      protocol: Protocol,
      previous: Metadata,
      version: Long,
      actions: Seq[Action],
      readColumns: Option[Set[String]],
      replacement: Boolean,
      cdf: Boolean
  ): Unit = {
    require(
      actions.nonEmpty && actions.count(_.isInstanceOf[CommitInfo]) <= 1 &&
        actions.count(_.isInstanceOf[Metadata]) <= 1 && actions.count(_.isInstanceOf[Protocol]) <= 1,
      s"Ambiguous Delta commit $version"
    )
    if (actions.exists { case i: CommitInfo => i.operation == "OPTIMIZE"; case _ => false }) {
      require(preservesSnapshot(previous, actions), s"Unverified Delta OPTIMIZE at $version")
      return
    }
    if (clusteringOnly(actions)) return
    if (replacement) requireFits(log, previous, version, actions, readColumns)
    else {
      val changes = contractChangesFor(log, cdf, protocol, previous, actions, readColumns, version)
      if (changes.nonEmpty) throw new ReadContractChange(log.dataPath.toString, version, changes)
    }
    actions.foreach {
      case _: Metadata | _: Protocol | _: AddFile | _: RemoveFile | _: AddCDCFile | _: SetTransaction | _: CommitInfo =>
        ()
      case domain: DomainMetadata if domain.domain == RowId.RowTrackingMetadataDomain(0L).toDomainMetadata.domain =>
        ()
      case domain: DomainMetadata
          if domain.domain == ClusteringDomain && !domain.removed &&
            actions.exists { case info: CommitInfo => info.operation == "CLUSTER BY"; case _ => false } =>
        ()
      case _ => throw new IllegalStateException(s"Unsupported Delta log action at $version")
    }
  }

  private def operationName(info: CommitInfo): String = Option(info.operation).fold("")(_.trim.toUpperCase(Locale.ROOT))

  // CREATE OR REPLACE TABLE and REPLACE TABLE, with or without AS SELECT, as Spark and other writers spell them.
  private def replacesTable(info: CommitInfo): Boolean =
    operationName(info).replaceAll("[\\s_]", "").matches("(CREATEOR)?REPLACETABLE(ASSELECT)?")

  /** Whether the commit at `version` replaces the whole table whose ID was `id`, by its operation or by metadata that
    * gives the table another ID, as REPLACE TABLE does. Its rows are then the snapshot it leaves.
    */
  private def replaces(id: String, version: Long, actions: Seq[Action]): Boolean =
    version > 0L && actions.exists {
      case m: Metadata      => m.id != id
      case info: CommitInfo => replacesTable(info)
      case _                => false
    }

  private def replaced(tableId: String, commits: Seq[(Long, Seq[Action])]): Set[Long] =
    commits
      .foldLeft((tableId, Set.empty[Long])) { case ((id, found), (version, actions)) =>
        val next = actions.collectFirst { case m: Metadata => m.id }.getOrElse(id)
        (next, if (replaces(id, version, actions)) found + version else found)
      }
      ._2

  /** Whether a commit of `log` after `start` through `end` replaced the whole table by CREATE OR REPLACE TABLE or
    * REPLACE TABLE, keeping its ID `tableId` or restoring a snapshot with that ID.
    */
  private[spark] def replacedInPlace(log: DeltaLog, tableId: String, start: Long, end: Long): Boolean =
    start >= 0L && end > start && end - start <= Int.MaxValue && (try {
      val commits = log
        .commits(start + 1L, failOnDataLoss = true)
        .take((end - start).toInt)
        .map { case (version, actions) => version -> actions.toVector }
        .toVector
      def replacement(actions: Seq[Action]): Boolean =
        actions.exists { case info: CommitInfo => replacesTable(info); case _ => false }
      // A RESTORE returns the table to the ID it had at the version it restores, whichever table of this log that was.
      def restores(version: Long, actions: Seq[Action], id: String): Boolean =
        DeltaCommitClassifier.restoredVersion(actions).filter(v => v >= 0L && v < version).exists { v =>
          val restored = StatementSnapshots.at(log, v)
          restored.version == v && restored.metadata.id == id
        }
      if (commits.map(_._1) != (start + 1L to end) || !commits.exists(c => replacement(c._2))) false
      else if (commits.forall(_._2.forall { case m: Metadata => m.id == tableId; case _ => true })) true
      else {
        val base = StatementSnapshots.at(log, start)
        base.version == start && base.metadata.id == tableId &&
        commits
          .foldLeft(Option(tableId)) { case (prior, (version, actions)) =>
            prior.flatMap { id =>
              if (actions.count(_.isInstanceOf[CommitInfo]) > 1) None
              else
                actions.collect { case m: Metadata => m.id } match {
                  case Seq()                                                => Some(id)
                  case Seq(next) if next == id                              => Some(id)
                  case Seq(next) if restores(version, actions, next)        => Some(next)
                  case Seq(next) if next != tableId && replacement(actions) => Some(next)
                  case _                                                    => None
                }
            }
          }
          .contains(tableId)
      }
    } catch { case scala.util.control.NonFatal(_) => false })

  /** Whether the log of `end` still holds version `start` under the table ID `tableId`, and every commit after it
    * through `end`, whose table has another ID: a whole-table replacement that continued the log, as CREATE OR REPLACE
    * TABLE does when it gives the table a new ID, connects the two tables (#503). `false` when the log no longer
    * rebuilds `start`, that version belongs to another table, as after the table was dropped and created again, or a
    * commit in between is gone.
    */
  private[spark] def replacedFrom(tableId: String, start: Long, end: Snapshot): Boolean =
    start >= 0L && end.version > start && end.version - start <= Int.MaxValue && end.metadata.id != tableId && (try {
      val log   = end.deltaLog
      val prior = StatementSnapshots.at(log, start)
      prior.version == start && prior.metadata.id == tableId &&
      log
        .commits(start + 1L, failOnDataLoss = true)
        .take((end.version - start).toInt)
        .map(_._1)
        .toVector == (start + 1L to end.version)
    } catch { case scala.util.control.NonFatal(_) => false })

  // A replacement is read as the snapshot it leaves, so only the columns a reader reads must keep their names, types
  // and nullability. Its table ID, partitioning, protocol, properties and every other column may change.
  private def requireFits(
      log: DeltaLog,
      previous: Metadata,
      version: Long,
      actions: Seq[Action],
      readColumns: Option[Set[String]]
  ): Unit =
    actions.collectFirst { case m: Metadata => m }.foreach { next =>
      def columns(m: Metadata) =
        SourceColumns.readOnly(SourceColumns.withoutComments(m.schema), readColumns).fields.toVector
      def shape(field: StructField) = field.dataType.sql + (if (field.nullable) "" else " NOT NULL")
      val (was, now)                = (columns(previous), columns(next))
      val kept                      = now.map(field => field.name -> field).toMap
      val changed = was.flatMap { field =>
        kept.get(field.name) match {
          case None => Some(s"dropped `${field.name}`")
          case Some(replacing) if shape(replacing) != shape(field) =>
            Some(s"`${field.name}` changed from ${shape(field)} to ${shape(replacing)}")
          case _ => None
        }
      }
      // A reader of every column also reads one the replacement added.
      val added   = if (readColumns.nonEmpty) Vector.empty else now.filterNot(f => was.exists(_.name == f.name))
      val changes = changed ++ added.map(field => s"added `${field.name}`")
      if (changes.nonEmpty) {
        val operation = actions.collectFirst { case info: CommitInfo => Option(info.operation).fold("")(_.trim) }
        throw new IncompatibleReplacement(log.dataPath.toString, version, operation.getOrElse(""), changes)
      }
    }

  private[spark] def parameters(info: CommitInfo): Map[String, String] = {
    val parameters = Option(info.operationParameters).getOrElse(Map.empty[String, String])
    val values = parameters.map { case (key, value) =>
      val trimmed = value.trim
      val decoded = if (trimmed.startsWith("\"") || trimmed.endsWith("\"")) {
        val scalar = json.readTree(trimmed)
        require(scalar != null && scalar.isTextual, "Invalid quoted Delta operation parameter")
        scalar.asText()
      } else trimmed
      key.toLowerCase(Locale.ROOT) -> decoded.toLowerCase(Locale.ROOT)
    }
    require(values.size == parameters.size, "Conflicting Delta operation parameters")
    values
  }

  private def isOverwrite(info: CommitInfo): Boolean = operationName(info) match {
    case "TRUNCATE" => true
    case "WRITE"    => parameters(info).get("mode").contains("overwrite")
    case _          => false
  }

  private[spark] def isLayoutOverwrite(actions: Seq[Action]): Boolean =
    actions.collect { case info: CommitInfo => info } match {
      case Seq(info) if info.operation == "WRITE" =>
        val params = parameters(info)
        params.get("mode").contains("overwrite") && !scopedOverwrite(params)
      case _ => false
    }

  private def scopedOverwrite(params: Map[String, String]): Boolean = {
    require(
      params.get("isdynamicpartitionoverwrite").forall(Set("true", "false")) &&
        params.get("partitionoverwritemode").forall(Set("static", "dynamic")),
      "Unknown Delta overwrite scope"
    )
    val scoped =
      Seq("predicate", "partitionpredicate", "replacewhere", "replaceon", "replaceusing").exists(params.contains)
    val dynamic = params.get("isdynamicpartitionoverwrite").contains("true") ||
      params.get("partitionoverwritemode").contains("dynamic")
    scoped || dynamic
  }

  private def wholeSource(
      metadata: Metadata,
      info: CommitInfo,
      skip: Boolean,
      previous: Long,
      removed: Vector[AddFile],
      added: Vector[AddFile],
      reviewAmbiguous: => Unit
  ): Boolean = {
    val params   = parameters(info)
    val oldPaths = removed.iterator.map(_.path).toSet
    if (scopedOverwrite(params) || added.exists(f => f.deletionVector != null || oldPaths.contains(f.path))) false
    else if (removed.size.toLong != previous) {
      require(metadata.partitionColumns.nonEmpty, "Incomplete unscoped Delta overwrite")
      false
    } else if (!skip || metadata.partitionColumns.isEmpty || info.operation.equalsIgnoreCase("TRUNCATE")) true
    else {
      // Full file coverage proves the same snapshot for exact replay, not the writer's intent.
      // A skipping input must distinguish a reset from a dynamic write touching every partition.
      // Delta 4.2.0 tags dynamic WRITE operations in both WriteIntoDelta and CreateDeltaTableCommand.
      val tagsDynamic = info.operation == "WRITE" && params.contains("partitionby") &&
        info.engineInfo.exists(_.matches("""Apache-Spark/\d+\.\d+\.\d+ Delta-Lake/4\.2\.0"""))
      val output = added.iterator.map(_.partitionValues).toSet
      val proved = params.get("isdynamicpartitionoverwrite").contains("false") ||
        params.get("partitionoverwritemode").contains("static") || tagsDynamic ||
        removed.exists(f => !output.contains(f.partitionValues))
      // Only the reset preflight may inspect this candidate. It withholds the plan until the operator has
      // confirmed the writer's intent for these exact versions, even if a reset would remove no rows.
      if (!proved) reviewAmbiguous
      true
    }
  }

  // Whether a commit only appends rows, or None for an operation that does not say.
  private def classify(
      info: CommitInfo,
      operation: String,
      added: Vector[AddFile],
      removed: Vector[AddFile],
      cdc: Vector[AddCDCFile]
  ): Option[Boolean] = {
    val plainAdds = added.nonEmpty && removed.isEmpty && cdc.isEmpty
    operation match {
      case "MERGE" =>
        Some(
          plainAdds || DeltaCommitClassifier.classifyCommit(Seq(info)) == BatchVerdict.InsertOnly ||
            insertClausesOnly(info)
        )
      case "SET TBLPROPERTIES" if plainAdds => Some(true)
      // Spark's UPDATE always removes the files it rewrites. A writer that names a load an update only adds rows.
      case "UPDATE" if plainAdds                        => Some(true)
      case "DELETE" | "UPDATE" | "RESTORE" | "TRUNCATE" => Some(false)
      case "WRITE" if isOverwrite(info)                 => Some(plainAdds && added.forall(_.deletionVector == null))
      case "WRITE" if plainAdds && parameters(info).get("mode").forall(_ == "append") => Some(true)
      case "STREAMING UPDATE" => Some(plainAdds && parameters(info).get("outputmode").contains("append"))
      case _ if info.isBlindAppend.contains(true) && plainAdds => Some(true)
      case _                                                   => None
    }
  }

  private def insertClausesOnly(info: CommitInfo): Boolean = {
    val params = parameters(info)
    params.get("matchedpredicates").contains("[]") && params.get("notmatchedbysourcepredicates").contains("[]") &&
    info.operationParameters.get("notMatchedPredicates").exists { value =>
      val parsed  = json.readTree(value)
      val clauses = if (parsed.isTextual) json.readTree(parsed.asText()) else parsed
      clauses.isArray && clauses.size() > 0 && (0 until clauses.size()).forall { i =>
        clauses.get(i).path("actionType").asText().equalsIgnoreCase("insert")
      }
    }
  }

  private def readFiles(log: DeltaLog, snapshot: Snapshot, change: Change): DataFrame = {
    def scan(files: Vector[AddFile]): DataFrame =
      log.createDataFrame(snapshot, files.toList, isStreaming = false).select(dataColumns(snapshot): _*)
    def signed(rows: DataFrame, kind: String): DataFrame = stamp(rows, kind, change.timestamp, change.version)
    if (change.removed.isEmpty) signed(scan(change.added), "insert")
    else if (change.added.isEmpty) signed(scan(change.removed), "delete")
    else {
      require(
        SourceVersionDelta.supportsBagDiff(snapshot.schema),
        "Cannot compare rewritten Delta files containing maps or variants"
      )
      val before   = scan(change.removed)
      val after    = scan(change.added)
      val inserted = signed(FloatingPointBits.exceptAll(after, before), "insert")
      if (change.insertOnly) inserted else inserted.union(signed(FloatingPointBits.exceptAll(before, after), "delete"))
    }
  }

  private def dataColumns(snapshot: Snapshot) = snapshot.schema.fieldNames.toVector.map(dataColumn)

  private val FileColumn = "__openivm_change_file"

  // Delta's change-feed reader compares each file only with itself, so equal rows of two files never cancel.
  private def readEachFile(log: DeltaLog, snapshot: Snapshot, change: Change): DataFrame = {
    def scan(files: Seq[AddFile]): DataFrame =
      log.createDataFrame(snapshot, files.toList, isStreaming = false).select(dataColumns(snapshot): _*)
    def signed(rows: DataFrame, kind: String): DataFrame = stamp(rows, kind, change.timestamp, change.version)
    val again                  = change.removed.map(_.path).toSet.intersect(change.added.map(_.path).toSet)
    val (before, removedWhole) = change.removed.partition(file => again(file.path))
    val (after, addedWhole)    = change.added.partition(file => again(file.path))
    val parts                  = Vector.newBuilder[DataFrame]
    if (removedWhole.nonEmpty) parts += signed(scan(removedWhole), "delete")
    if (addedWhole.nonEmpty) parts += signed(scan(addedWhole), "insert")
    if (again.nonEmpty) {
      require(
        SourceVersionDelta.supportsBagDiff(snapshot.schema),
        "Cannot compare rewritten Delta files containing maps or variants"
      )
      // Each file's path goes in a column whose name no data column takes, in any case.
      val taken = snapshot.schema.fieldNames.map(_.toLowerCase(Locale.ROOT)).toSet
      val tag   = Iterator.iterate(FileColumn)(_ + "_").find(name => !taken(name)).get
      def tagged(files: Vector[AddFile]): DataFrame =
        files.map(file => scan(Seq(file)).withColumn(tag, lit(file.path))).reduce(_.unionByName(_))
      val old = tagged(before)
      val now = tagged(after)
      parts += signed(FloatingPointBits.exceptAll(old, now).drop(tag), "delete")
      parts += signed(FloatingPointBits.exceptAll(now, old).drop(tag), "insert")
    }
    parts.result().reduce(_.unionByName(_))
  }

  private def dataColumn(name: String): Column = col(s"`${name.replace("`", "``")}`")

  private def stamp(rows: DataFrame, kind: String, timestamp: Timestamp, version: Long): DataFrame =
    rows.withColumn(ChangeType, lit(kind)).withColumn(TimestampColumn, lit(timestamp)).withColumn(Version, lit(version))

  private def ranges(versions: Vector[Long]): Vector[(Long, Long)] =
    versions.foldLeft(Vector.empty[(Long, Long)]) { (result, version) =>
      result.lastOption match {
        case Some((first, last)) if last + 1L == version => result.updated(result.size - 1, first -> version)
        case _                                           => result :+ (version -> version)
      }
    }

  private[spark] def verifyFiles(log: DeltaLog, files: Seq[AddFile]): Unit =
    new FileChecks(log, cdf = false).data(files)

  private val FileCheckWidth = 64
  private lazy val fileCheckPool = Executors.newFixedThreadPool(
    FileCheckWidth,
    new ThreadFactory {
      private val ids = new AtomicInteger()
      override def newThread(runnable: Runnable): Thread = {
        val thread = new Thread(runnable, s"openivm-delta-file-check-${ids.incrementAndGet()}")
        thread.setDaemon(true)
        thread
      }
    }
  )

  private final class FileChecks(log: DeltaLog, cdf: Boolean) {
    private val conf      = log.newDeltaHadoopConf()
    private lazy val user = UserGroupInformation.getCurrentUser
    private val seen      = mutable.Set.empty[Path]
    private val pending   = mutable.LinkedHashMap.empty[Path, Future[Unit]]

    def verify(change: Change): Unit = batch(submit(change.added, change.removed, change.cdc))

    def verifyAll(changes: Seq[Change]): Unit = batch {
      changes.foreach(change => submit(change.added, change.removed, change.cdc))
    }

    def present(added: Seq[AddFile], removed: Seq[AddFile], cdc: Seq[AddCDCFile]): Boolean =
      try {
        batch(submit(added, removed, cdc))
        true
      } catch { case _: java.io.FileNotFoundException => false }

    private def submit(added: Seq[AddFile], removed: Seq[AddFile], cdc: Seq[AddCDCFile]): Unit =
      if (cdf && cdc.nonEmpty) cdc.foreach(f => check(absolute(f.path), Some(f.size)))
      else {
        added.foreach(dataFile)
        removed.foreach(dataFile)
      }

    def data(files: Seq[AddFile]): Unit = batch(files.foreach(dataFile))

    private def dataFile(file: AddFile): Unit = {
      check(absolute(file.path), Some(file.size))
      Option(file.deletionVector)
        .filter(_.storageType != DeletionVectorDescriptor.INLINE_DV_MARKER)
        .foreach(dv => check(dv.absolutePath(log.dataPath), None))
    }

    private def absolute(value: String): Path = {
      val path = new Path(new URI(value))
      if (path.isAbsolute) path else new Path(log.dataPath, path)
    }

    private def batch(submit: => Unit): Unit =
      try {
        submit
        awaitChecks()
      } finally {
        pending.values.foreach(_.cancel(true))
        pending.clear()
      }

    // Consume in replay order, not completion order. Only successful checks survive a failed skipped commit.
    private def awaitChecks(): Unit = {
      pending.foreach { case (path, future) =>
        try future.get()
        catch { case failure: ExecutionException => throw failure.getCause }
        seen += path
      }
      pending.clear()
    }

    private def check(resolve: => Path, size: Option[Long]): Unit = {
      if (Thread.interrupted()) throw new InterruptedException()
      val path =
        try resolve
        catch {
          case NonFatal(error) =>
            awaitChecks()
            throw error
        }
      if (!seen(path) && !pending.contains(path)) {
        val owner = user
        pending(path) = fileCheckPool.submit(new Callable[Unit] {
          override def call(): Unit = owner.doAs(new PrivilegedAction[Unit] {
            override def run(): Unit = {
              val status = path.getFileSystem(conf).getFileStatus(path)
              require(status.isFile && size.forall(_ == status.getLen), s"Invalid Delta replay file $path")
            }
          })
        })
        if (pending.size == FileCheckWidth) awaitChecks()
      }
    }
  }
}
