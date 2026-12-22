package org.openivm.spark.common

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.actions.{
  Action,
  AddCDCFile,
  AddFile,
  CommitInfo,
  DeletionVectorDescriptor,
  Metadata,
  Protocol,
  RemoveFile,
  SetTransaction
}
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.functions.{col, lit, raise_error, when}

import java.net.URI
import java.sql.Timestamp
import java.util.Locale
import scala.collection.mutable

/** A relation-local replay of an immutable (start, end] Delta interval. No watermark or session state is modified. */
object DeltaSourceChanges {
  final case class Overwrite(
      version: Long,
      operation: String,
      previousFiles: Long,
      removedFiles: Long,
      addedFiles: Long
  )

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
      insertOnly: Boolean
  )

  /** The three inclusive range lists and the separate overwrite versions partition the requested interval. */
  final class Plan private[DeltaSourceChanges] (
      log: DeltaLog,
      snapshot: Snapshot,
      end: Long,
      cdf: Boolean,
      changes: Vector[Change],
      private[spark] val beforeImageVersion: Long,
      private[spark] val retiresOriginalFiles: Boolean,
      val accepted: Vector[(Long, Long)],
      val skipped: Vector[(Long, Long)],
      val maintenance: Vector[(Long, Long)],
      val overwrites: Vector[Overwrite]
  ) {
    val insertOnly: Boolean = overwrites.isEmpty && changes.nonEmpty && changes.forall(_.insertOnly)

    /** The caller supplies the last overwrite snapshot. Replay only the accepted commits following that snapshot. */
    def read(spark: SparkSession): DataFrame = read(spark, byteExact = false)

    private[spark] def read(spark: SparkSession, byteExact: Boolean): DataFrame = {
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
        require(
          compatible(snapshot.metadata, live.metadata) && live.protocol == snapshot.protocol,
          "Delta CDF metadata changed"
        )
        val rows = ranges(changes.map(_.version))
          .map { case (first, last) =>
            // Ordinary subscriptions, retained appends and intercept stages must match earlier DeltaCDFRelation images.
            val frame =
              if (byteExact) CDCReader.changesToBatchDF(log, first, last, spark, readSchemaSnapshot = Some(snapshot))
              else
                spark.read
                  .format("delta")
                  .option("readChangeFeed", "true")
                  .option("startingVersion", first.toString)
                  .option("endingVersion", last.toString)
                  .option("ignoreMissingFiles", "false")
                  .option("ignoreCorruptFiles", "false")
                  .load(log.dataPath.toString)
            val valid = col(ChangeType).isin("insert", "delete", "update_preimage", "update_postimage") &&
              col(Version).between(first, last) && col(TimestampColumn).isNotNull
            frame
              .filter(when(valid, lit(true)).otherwise(raise_error(lit(s"Invalid Delta CDF row in [$first,$last]"))))
              .select((dataColumns(snapshot) ++ FeedColumns.map(col)): _*)
          }
          .reduce(_.union(_))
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
  }

  def plan(
      log: DeltaLog,
      tableId: String,
      start: Long,
      end: Long,
      mode: String,
      skip: Boolean,
      managed: Boolean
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
    val live = checkIdentity(log, tableId, end)
    val commits = log
      .getChanges(start + 1L, failOnDataLoss = true)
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
    val needCoverage = !managed && actions.exists { case info: CommitInfo => isOverwrite(info); case _ => false }
    // An append with no intervening metadata change has exactly the end snapshot's schema and protocol.
    // The predecessor JSON may already have expired while the entire unconsumed interval is still present.
    val anchor = if (changesMetadata || needsOldFiles || needCoverage) math.max(start, 0L) else end
    val base   = if (anchor == live.version) live else log.getSnapshotAt(anchor)
    require(base.version == anchor && base.metadata.id == tableId, s"Delta table identity changed at $anchor")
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
    var equivalent = start
    commits.foreach { case (version, entries) =>
      validateActions(base, previous, version, entries)
      // A later compaction must never move the before image past a real change.
      if (equivalent == version - 1L && preservesSnapshot(previous, entries)) equivalent = version
      entries.collectFirst { case m: Metadata => m }.foreach(m => previous = m)
    }

    // Keep the old AddFile (including its exact DV and partition values), not the often sparse tombstone.
    // A pure append needs no snapshot file-listing job. For corrections only touched metadata comes to the driver.
    val active = mutable.HashMap.empty[String, AddFile]
    val readSnapshot = if (changesMetadata) {
      val target = if (end == live.version) live else log.getSnapshotAt(end)
      require(
        target.version == end && compatible(previous, target.metadata) && target.protocol == base.protocol,
        s"Incompatible Delta snapshot at $end"
      )
      target
    } else base
    if (start >= 0 && needsOldFiles) {
      val paths = actions.collect { case f: RemoveFile => f.path; case f: AddFile => f.path }.distinct
      base.allFiles.filter(col("path").isin(paths: _*)).collect().foreach { file =>
        require(active.put(file.path, file).isEmpty, s"Ambiguous active Delta file ${file.path}")
      }
    }
    // Only files present at the recorded cut can be required by a prior scan.
    // An intermediate compaction may itself have been compacted and vacuumed.
    val retired = !skip && actions.exists {
      case f: RemoveFile => !f.dataChange && active.contains(f.path)
      case _             => false
    }
    var fileCount   = if (needCoverage && start >= 0) base.numOfFiles else 0L
    val accepted    = Vector.newBuilder[Long]
    val skipped     = Vector.newBuilder[Long]
    val maintenance = Vector.newBuilder[Long]
    val overwrites  = Vector.newBuilder[Overwrite]
    val changes     = Vector.newBuilder[Change]
    val checks      = new FileChecks(log, cdf)
    val deferChecks = skip && needCoverage
    var resetFiles  = Vector.empty[AddFile]

    commits.foreach { case (version, entries) =>
      val before     = fileCount
      val tombstones = entries.collect { case f: RemoveFile => f }
      val files      = entries.collect { case f: AddFile => f }
      // A DV update can add and remove the same path, in either order in the commit.
      val removed = tombstones.flatMap { r =>
        val old = active
          .remove(r.path)
          .filter(_.deletionVector == r.deletionVector)
          .getOrElse(throw new IllegalStateException(s"Unknown Delta file or deletion vector at $version: ${r.path}"))
        if (r.dataChange) Some(old) else None
      }
      files.foreach(f => require(active.put(f.path, f).isEmpty, s"Duplicate Delta file at $version: ${f.path}"))
      fileCount += files.size.toLong - tombstones.size
      val added  = files.filter(_.dataChange)
      val cdc    = entries.collect { case f: AddCDCFile => f }
      val info   = entries.collectFirst { case i: CommitInfo => i }
      val noRows = added.isEmpty && removed.isEmpty
      require(!noRows || cdc.isEmpty, s"Delta CDC without a data change at $version")
      if (noRows && (files.nonEmpty || tombstones.nonEmpty || !info.exists(isOverwrite))) maintenance += version
      else {
        val commit    = info.getOrElse(throw new IllegalStateException(s"Missing Delta commit info at $version"))
        val operation = commit.operation.trim.toUpperCase(Locale.ROOT)
        val reset = !managed && version > 0L && isOverwrite(commit) &&
          files.size == added.size && tombstones.size == removed.size &&
          wholeSource(base, commit, skip, before, removed, added)
        if (reset) {
          overwrites += Overwrite(version, operation, before, removed.size.toLong, added.size.toLong)
          changes.clear()
          if (deferChecks) resetFiles = added else added.foreach(checks.data)
        } else if (noRows) maintenance += version
        else {
          val append = version == 0L || insertOnly(commit, operation, added, removed, cdc)
          if (skip && !managed && !append) skipped += version
          else {
            val timestamp = commit.inCommitTimestamp
              .map(t => new Timestamp(t))
              .orElse(Option(commit.timestamp))
              .getOrElse(new Timestamp(log.getSnapshotAt(version).timestamp))
            val change = Change(version, timestamp, added, removed, cdc, append)
            if (!deferChecks) checks.verify(change)
            accepted += version
            changes += change
          }
        }
      }
    }
    // A skipping input replays only the last proven replacement and its accepted tail.
    // Keep the full interval above for coverage, classification and evidence.
    val replay = changes.result()
    if (deferChecks) {
      resetFiles.foreach(checks.data)
      replay.foreach(checks.verify)
    }
    new Plan(
      log,
      readSnapshot,
      end,
      cdf,
      replay,
      equivalent,
      retired,
      ranges(accepted.result()),
      ranges(skipped.result()),
      ranges(maintenance.result()),
      overwrites.result()
    )
  }

  private def checkIdentity(log: DeltaLog, tableId: String, end: Long): Snapshot = {
    val live = log.update()
    require(
      tableId.nonEmpty && live.metadata.id == tableId && live.version >= end,
      s"Delta table $tableId at ${log.dataPath} no longer contains version $end"
    )
    live
  }

  // A writer may repeat its protocol and update ordinary table properties in the same transaction
  // as an append. Compare every intervening schema, including nested physical names and column IDs.
  private def compatible(left: Metadata, right: Metadata): Boolean = {
    def deltaProperties(m: Metadata) = m.configuration.filter { case (key, _) =>
      key.toLowerCase(Locale.ROOT).startsWith("delta.")
    }
    left.id == right.id && left.format == right.format && left.schema == right.schema &&
    left.partitionColumns == right.partitionColumns && deltaProperties(left) == deltaProperties(right)
  }

  private[spark] val AdaptiveFileSize = "delta.targetFileSize.adaptive"

  // OPTIMIZE can record its new write size alongside the rewritten files. Compare the
  // full metadata with the immediately preceding commit, not just the interval endpoints.
  private[spark] def adaptiveSizeOnly(before: Metadata, after: Metadata): Boolean =
    before.configuration.get(AdaptiveFileSize) != after.configuration.get(AdaptiveFileSize) &&
      before.copy(configuration = before.configuration - AdaptiveFileSize) ==
      after.copy(configuration = after.configuration - AdaptiveFileSize)

  /** A clock may use newer files for the same row bag, never a new table or a changed reader contract. */
  private[spark] def preservesSnapshot(
      base: Metadata,
      actions: Seq[Action],
      allowProperties: Boolean = true
  ): Boolean = {
    def bindings(m: Metadata) = m.configuration.filter { case (key, _) =>
      key.startsWith("_ivm_") || key.startsWith("openivm.streaming.")
    }
    actions.collect { case info: CommitInfo => info.operation } match {
      case Seq("OPTIMIZE") =>
        actions.count(_.isInstanceOf[Metadata]) <= 1 && actions.forall {
          case _: CommitInfo => true
          case f: AddFile    => !f.dataChange
          case f: RemoveFile => !f.dataChange
          case m: Metadata   => adaptiveSizeOnly(base, m)
          case _             => false
        }
      case Seq("VACUUM START" | "VACUUM END") => actions.size == 1
      case Seq("SET TBLPROPERTIES" | "UNSET TBLPROPERTIES") =>
        allowProperties && actions.size == 2 && actions.exists {
          case m: Metadata => compatible(base, m) && bindings(base) == bindings(m)
          case _           => false
        }
      case _ => false
    }
  }

  private def validateActions(base: Snapshot, previous: Metadata, version: Long, actions: Seq[Action]): Unit = {
    require(
      actions.nonEmpty && actions.count(_.isInstanceOf[CommitInfo]) <= 1 &&
        actions.count(_.isInstanceOf[Metadata]) <= 1 && actions.count(_.isInstanceOf[Protocol]) <= 1,
      s"Ambiguous Delta commit $version"
    )
    if (actions.exists { case i: CommitInfo => i.operation == "OPTIMIZE"; case _ => false }) {
      require(preservesSnapshot(previous, actions), s"Unverified Delta OPTIMIZE at $version")
      return
    }
    actions.foreach {
      case m: Metadata => require(compatible(previous, m), s"Delta metadata changed at $version")
      case p: Protocol => require(p == base.protocol, s"Delta protocol changed at $version")
      case _: AddFile | _: RemoveFile | _: AddCDCFile | _: SetTransaction | _: CommitInfo => ()
      case _ => throw new IllegalStateException(s"Unsupported Delta log action at $version")
    }
  }

  private def parameters(info: CommitInfo): Map[String, String] = {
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

  private def isOverwrite(info: CommitInfo): Boolean =
    info.operation.equalsIgnoreCase("TRUNCATE") ||
      (info.operation.equalsIgnoreCase("WRITE") && parameters(info).get("mode").contains("overwrite"))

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
      base: Snapshot,
      info: CommitInfo,
      skip: Boolean,
      previous: Long,
      removed: Vector[AddFile],
      added: Vector[AddFile]
  ): Boolean = {
    val params   = parameters(info)
    val oldPaths = removed.iterator.map(_.path).toSet
    if (scopedOverwrite(params) || added.exists(f => f.deletionVector != null || oldPaths.contains(f.path))) false
    else if (removed.size.toLong != previous) {
      require(base.metadata.partitionColumns.nonEmpty, "Incomplete unscoped Delta overwrite")
      false
    } else if (!skip || base.metadata.partitionColumns.isEmpty || info.operation.equalsIgnoreCase("TRUNCATE")) true
    else {
      // Full file coverage proves the same snapshot for exact replay, not the writer's intent.
      // A skipping input must distinguish a reset from a dynamic write touching every partition.
      // Delta 4.2.0 tags dynamic WRITE operations in both WriteIntoDelta and CreateDeltaTableCommand.
      val tagsDynamic = info.operation == "WRITE" && params.contains("partitionby") &&
        info.engineInfo.exists(_.matches("""Apache-Spark/\d+\.\d+\.\d+ Delta-Lake/4\.2\.0"""))
      val output = added.iterator.map(_.partitionValues).toSet
      require(
        params.get("isdynamicpartitionoverwrite").contains("false") ||
          params.get("partitionoverwritemode").contains("static") || tagsDynamic ||
          removed.exists(f => !output.contains(f.partitionValues)),
        "Ambiguous partitioned Delta overwrite"
      )
      true
    }
  }

  private def insertOnly(
      info: CommitInfo,
      operation: String,
      added: Vector[AddFile],
      removed: Vector[AddFile],
      cdc: Vector[AddCDCFile]
  ): Boolean = {
    val plainAdds = added.nonEmpty && removed.isEmpty && cdc.isEmpty
    operation match {
      case "MERGE" =>
        plainAdds || DeltaCommitClassifier.classifyCommit(Seq(info)) == BatchVerdict.InsertOnly || insertClausesOnly(
          info
        )
      case "SET TBLPROPERTIES" if plainAdds                                           => true
      case "DELETE" | "UPDATE" | "RESTORE" | "TRUNCATE"                               => false
      case "WRITE" if isOverwrite(info)                                               => false
      case "WRITE" if plainAdds && parameters(info).get("mode").forall(_ == "append") => true
      case "STREAMING UPDATE" => plainAdds && parameters(info).get("outputmode").contains("append")
      case _ if info.isBlindAppend.contains(true) && plainAdds => true
      case _ => throw new IllegalStateException(s"Cannot classify Delta operation '$operation'")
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
        "Cannot compare rewritten Delta files containing maps"
      )
      val before   = scan(change.removed)
      val after    = scan(change.added)
      val inserted = signed(FloatingPointBits.exceptAll(after, before), "insert")
      if (change.insertOnly) inserted else inserted.union(signed(FloatingPointBits.exceptAll(before, after), "delete"))
    }
  }

  private def dataColumns(snapshot: Snapshot) =
    snapshot.schema.fieldNames.toVector.map(name => col(s"`${name.replace("`", "``")}`"))

  private def stamp(rows: DataFrame, kind: String, timestamp: Timestamp, version: Long): DataFrame =
    rows.withColumn(ChangeType, lit(kind)).withColumn(TimestampColumn, lit(timestamp)).withColumn(Version, lit(version))

  private def ranges(versions: Vector[Long]): Vector[(Long, Long)] =
    versions.foldLeft(Vector.empty[(Long, Long)]) { (result, version) =>
      result.lastOption match {
        case Some((first, last)) if last + 1L == version => result.updated(result.size - 1, first -> version)
        case _                                           => result :+ (version -> version)
      }
    }

  private[spark] def verifyFiles(log: DeltaLog, files: Seq[AddFile]): Unit = {
    val checks = new FileChecks(log, cdf = false)
    files.foreach(checks.data)
  }

  private final class FileChecks(log: DeltaLog, cdf: Boolean) {
    private val conf = log.newDeltaHadoopConf()
    private val seen = mutable.Set.empty[Path]

    def verify(change: Change): Unit =
      if (cdf && change.cdc.nonEmpty) change.cdc.foreach(f => check(absolute(f.path), Some(f.size)))
      else {
        change.added.foreach(data)
        change.removed.foreach(data)
      }

    def data(file: AddFile): Unit = {
      check(absolute(file.path), Some(file.size))
      Option(file.deletionVector)
        .filter(_.storageType != DeletionVectorDescriptor.INLINE_DV_MARKER)
        .foreach(dv => check(dv.absolutePath(log.dataPath), None))
    }

    private def absolute(value: String): Path = {
      val path = new Path(new URI(value))
      if (path.isAbsolute) path else new Path(log.dataPath, path)
    }

    private def check(path: Path, size: Option[Long]): Unit = if (seen.add(path)) {
      val status = path.getFileSystem(conf).getFileStatus(path)
      require(status.isFile && size.forall(_ == status.getLen), s"Invalid Delta replay file $path")
    }
  }
}
