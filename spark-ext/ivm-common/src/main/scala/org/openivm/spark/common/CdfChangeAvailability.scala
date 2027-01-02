package org.openivm.spark.common

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{
  Action,
  AddCDCFile,
  AddFile,
  CommitInfo,
  DeletionVectorDescriptor,
  Metadata,
  Protocol,
  RemoveFile
}
import org.openivm.spark.common.DeltaCommits._

import java.io.FileNotFoundException
import java.net.URI
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.{Callable, ExecutionException, ExecutorService, Executors, Future, ThreadFactory}
import scala.util.Try
import scala.util.control.NonFatal

/** Whether Delta can still serve a source's change rows for a version range.
  *
  * VACUUM deletes `_change_data` files, removed data files and superseded deletion vectors once
  * they pass retention, and log cleanup deletes old commits. A change-feed read over such a range
  * fails part-way through a refresh, so REFRESH checks the range before it applies anything and
  * recomputes the view instead. A range in which a column changed physical identity reads, yet has
  * no change rows for the values that column now holds, so it is reported the same way.
  */
object CdfChangeAvailability {

  private val ChangeDataFeedKey = "delta.enableChangeDataFeed"

  private val UnavailableCode = "cdf_change_data_unavailable"

  private val ProbeParallelism = 16

  /** Error classes and message fragments Spark and Delta (3.x and 4.x) raise when change rows or
    * the commits describing them are gone.
    */
  private val UnavailableMarkers: Seq[String] = Seq(
    "DELTA_CHANGE_DATA_FILE_NOT_FOUND",
    "DELTA_FILE_NOT_FOUND",
    "DELTA_FILE_OR_DIR_NOT_FOUND",
    "DELTA_LOG_FILE_NOT_FOUND",
    "DELTA_MISSING_CHANGE_DATA",
    "DELTA_TRUNCATED_TRANSACTION_LOG",
    "DELTA_VERSIONS_NOT_CONTIGUOUS",
    "DELTA_VERSION_NOT_FOUND",
    "DELTA_EMPTY_DIRECTORY",
    "DELTA_TIMESTAMP_EARLIER_THAN_COMMIT_RETENTION",
    RetentionRefusal,
    "FAILED_READ_FILE.FILE_NOT_EXIST",
    "earliest available version",
    "Available versions:"
  )

  /** Whether the complete source interval consists only of row-preserving OPTIMIZE commits.
    *
    * Used only to omit the ordinary change-file availability probe for a no-op refresh. It requires
    * a readable, contiguous log range, an unchanged table identity, CDF enabled at the baseline,
    * and commits containing only OPTIMIZE metadata plus dataChange=false files without deletion
    * vectors. Delta's dataChange flag is the trust boundary: a writer that mislabels a row-changing
    * rewrite cannot be distinguished without reading the data.
    */
  private[spark] final class Candidate private[CdfChangeAvailability] (
      val log: DeltaLog,
      val batch: CdfChangeBatch,
      val commits: Vector[(Long, Vector[Action])]
  ) {
    def maintenanceOnly(tracked: String => Boolean): Boolean = {
      val start = batch.startVersionExclusive
      val end   = batch.endVersionInclusive
      safeMaintenanceNoopCommits(start, end, commits) && {
        // No version in (start, end] contains Metadata. Hence the end's CDF setting and table ID
        // also hold at start. Check that ID against the recorded source, or replay a legacy baseline.
        val after = StatementSnapshots.at(log, end)
        val id    = after.metadata.id
        val verified = after.version == end && changeDataFeedEnabled(after.metadata) &&
          (tracked(id) || StatementSnapshots.at(log, start).metadata.id == id)
        if (verified) DeltaCommitSummaries.rememberChecked(log, id, commits)
        verified
      }
    }
  }

  private[spark] def readCandidate(log: DeltaLog, batch: CdfChangeBatch): Candidate = {
    val commits = log
      .commits(batch.startVersionExclusive + 1L, failOnDataLoss = true)
      .takeWhile(_._1 <= batch.endVersionInclusive)
      .map { case (version, actions) => version -> actions.toVector }
      .toVector
    new Candidate(log, batch, commits)
  }

  private[spark] def safeMaintenanceNoopCommits(
      startVersionExclusive: Long,
      endVersionInclusive: Long,
      commits: Seq[(Long, Seq[Action])]
  ): Boolean = {
    if (startVersionExclusive < 0L || endVersionInclusive <= startVersionExclusive) return false
    val first = startVersionExclusive + 1L
    commits.size.toLong == endVersionInclusive - startVersionExclusive &&
    commits.zipWithIndex.forall { case ((version, actions), offset) =>
      version == first + offset.toLong && maintenanceNoopCommit(actions)
    }
  }

  private def maintenanceNoopCommit(actions: Seq[Action]): Boolean = {
    val operations = actions.collect { case info: CommitInfo => info.operation }
    operations match {
      case Seq(operation)
          if Option(operation).exists(op => DeltaCommitClassifier.isOptimize(op.toUpperCase(java.util.Locale.ROOT))) =>
        actions.forall {
          case _: CommitInfo    => true
          case file: AddFile    => !file.dataChange && file.deletionVector == null
          case file: RemoveFile => !file.dataChange && file.deletionVector == null
          case _                => false
        } && DeltaCommitClassifier.classifyCommit(actions) == BatchVerdict.Noop
      case _ => false
    }
  }

  private lazy val probePool: ExecutorService =
    Executors.newFixedThreadPool(
      ProbeParallelism,
      new ThreadFactory {
        private val count = new AtomicInteger()
        override def newThread(runnable: Runnable): Thread = {
          val thread = new Thread(runnable, s"openivm-cdf-availability-${count.incrementAndGet()}")
          thread.setDaemon(true)
          thread
        }
      }
    )

  /** Why the change rows of `(startVersionExclusive, endVersionInclusive]` can no longer be read,
    * or `None` when they can.
    *
    * Mirrors Delta's batch change-feed reader: every commit in the range must still be in the log,
    * the change feed must be enabled from the start of the range, and every file the reader opens
    * must exist — a commit's `_change_data` files when it wrote any, otherwise its data-changing
    * added and removed files and their deletion vectors. Age by itself is not data loss: refresh
    * materializes the collected rows of an aged range before applying it.
    *
    * @param spark                 active session
    * @param tableNameOrPath       source table name or Delta path
    * @param startVersionExclusive last consumed version
    * @param endVersionInclusive   last version to consume
    */
  def unavailableReason(
      spark: SparkSession,
      tableNameOrPath: String,
      startVersionExclusive: Long,
      endVersionInclusive: Long
  ): Option[String] =
    prepareCheck(
      spark,
      tableNameOrPath,
      startVersionExclusive,
      endVersionInclusive,
      overlap = false,
      proveAppend = false
    )().left.toOption.map(_.detail)

  private[spark] final case class ProvenAppend(dataPath: String, tableId: String)
  private[spark] final case class PresenceCheck(dataPath: String, tableId: String, hasRows: () => Option[Boolean])
  private[spark] final case class Checked(
      reasons: Map[String, String],
      appends: Map[String, ProvenAppend],
      presence: Map[CdfChangeBatch, PresenceCheck] = Map.empty
  )
  private final case class Proofs(append: Option[ProvenAppend], presence: Option[PresenceCheck])

  /** Why a range's change rows cannot be applied to rows read at its start. */
  private final case class Gap(code: String, detail: String) {
    def reason: String = s"$code ($detail)"
  }

  /** Check independent source ranges before any refresh statement is applied.
    *
    * @param columns lower-case names of the columns of a source the caller reads, or `None` for all of them
    */
  def unavailableReasons(
      spark: SparkSession,
      batches: Seq[CdfChangeBatch],
      columns: String => Option[Set[String]] = _ => None
  ): Map[String, String] =
    check(spark, batches, proveAppend = false, columns = columns).reasons

  /** @param columns lower-case names of the columns of a source the caller reads, or `None` for all of them
    * @param prior   whether the caller reads a source's rows at the start of its range; log and diffed inputs need
    *                that snapshot, while a CDF input can use the fully checked change range
    * @param diffed  whether the caller reads a source's range as the difference of its rows at both ends, not its
    *                change feed, so only the files of the range must still exist (#503)
    */
  private[spark] def check(
      spark: SparkSession,
      batches: Seq[CdfChangeBatch],
      proveAppend: Boolean,
      resolved: Map[String, DeltaLog] = Map.empty,
      columns: String => Option[Set[String]] = _ => None,
      prior: String => Boolean = _ => false,
      diffed: String => Boolean = _ => false,
      candidate: Option[Candidate] = None
  ): Checked = {
    val reasons  = Map.newBuilder[String, String]
    val appends  = Map.newBuilder[String, ProvenAppend]
    val presence = Map.newBuilder[CdfChangeBatch, PresenceCheck]
    batches.groupBy(_.baseTable).toSeq.grouped(ProbeParallelism).foreach { group =>
      val checks = group.map { case (source, sourceBatches) =>
        val result =
          if (!sourceBatches.forall(_.hasBaseline)) () => Left("cdf_watermark_missing")
          else {
            val check = prepareCheck(
              spark,
              source,
              sourceBatches.map(_.startVersionExclusive).min,
              sourceBatches.map(_.endVersionInclusive).max,
              overlap = group.size > 1,
              proveAppend = proveAppend && sourceBatches.size == 1,
              resolved = resolved.get(source),
              columns = () => columns(source),
              prior = prior(source),
              diffed = diffed(source),
              candidate = candidate.filter(_.batch.baseTable == source)
            )
            () => check().left.map(_.reason)
          }
        (source, sourceBatches, result)
      }
      checks.foreach { case (source, sourceBatches, result) =>
        result() match {
          case Left(reason) => reasons += source -> reason
          case Right(proofs) =>
            proofs.append.foreach(proof => appends += source -> proof)
            if (sourceBatches.size == 1)
              proofs.presence.foreach(proof => presence += sourceBatches.head -> proof)
        }
      }
    }
    Checked(reasons.result(), appends.result(), presence.result())
  }

  private def prepareCheck(
      spark: SparkSession,
      table: String,
      startVersionExclusive: Long,
      endVersionInclusive: Long,
      overlap: Boolean,
      proveAppend: Boolean,
      resolved: Option[DeltaLog] = None,
      columns: () => Option[Set[String]] = () => None,
      prior: Boolean = false,
      diffed: Boolean = false,
      candidate: Option[Candidate] = None
  ): () => Either[Gap, Proofs] = {
    def unreadable[A](body: => A): Either[Gap, A] =
      try Right(body)
      catch {
        case NonFatal(failure) if isChangeDataUnavailable(failure) =>
          Left(Gap(UnavailableCode, s"change feed unreadable: ${describe(failure)}"))
      }
    if (endVersionInclusive <= startVersionExclusive) () => Right(Proofs(None, None))
    else {
      val check = unreadable(
        inspect(
          resolved.getOrElse(DeltaTableVersion.deltaLogFor(spark, table)),
          startVersionExclusive,
          endVersionInclusive,
          overlap,
          proveAppend,
          columns,
          prior,
          diffed,
          candidate
        )
      )
      () => check.flatMap(finish => unreadable(finish()).flatMap(identity))
    }
  }

  // Post-commit proofs must not mistake a nested I/O failure or cancellation message for retired history.
  private[spark] def isMissingDeltaHistory(condition: String): Boolean =
    condition.startsWith("DELTA_") && UnavailableMarkers.contains(condition)

  /** Whether `failure`, or any of its causes, reports change rows or commits that no longer exist.
    *
    * @param failure exception raised while reading a Delta change feed or its log
    */
  def isChangeDataUnavailable(failure: Throwable): Boolean =
    causes(failure).exists { cause =>
      cause.isInstanceOf[FileNotFoundException] ||
      cause.getClass.getName.contains("VersionNotFound") ||
      Option(cause.getMessage).exists(message => UnavailableMarkers.exists(message.contains))
    }

  /** The rebaseline reason of a view whose rows at the input versions its last refresh recorded can no longer be read,
    * because VACUUM removed their files (#413).
    *
    * @param failure exception raised while reading those rows
    */
  def unreadableCut(failure: Throwable): String =
    s"$UnavailableCode (the rows at the input versions the last refresh recorded are unreadable: ${describe(failure)})"

  private final val RetentionRefusal = "DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION"

  /** Whether `reason` is Delta 4.1+'s refusal to start a change-feed read at a commit older than the table's
    * `delta.deletedFileRetentionDuration`. Every commit and file of such a range can still exist.
    *
    * @param reason a reason reported by [[unavailableReasons]]
    */
  private[spark] def isRetentionRefusal(reason: String): Boolean = reason.contains(RetentionRefusal)

  private def inspect(
      deltaLog: DeltaLog,
      startVersionExclusive: Long,
      endVersionInclusive: Long,
      overlap: Boolean,
      proveAppend: Boolean,
      columns: () => Option[Set[String]],
      prior: Boolean,
      diffed: Boolean,
      candidate: Option[Candidate]
  ): () => Either[Gap, Proofs] = {
    val first    = startVersionExclusive + 1L
    val snapshot = StatementSnapshots.latest(deltaLog)
    val logRead  = LogInputs.isLogInput(deltaLog)
    if (prior && (logRead || diffed) && startVersionExclusive >= 0L)
      try StatementSnapshots.at(deltaLog, startVersionExclusive)
      catch {
        case NonFatal(failure) if isChangeDataUnavailable(failure) =>
          return () =>
            Left(
              Gap(
                UnavailableCode,
                s"the Delta log no longer rebuilds version $startVersionExclusive, whose rows the view reads " +
                  s"as its prior input before processing the range: ${describe(failure)}"
              )
            )
      }
    val commits = candidate
      .filter { observed =>
        (observed.log eq deltaLog) && observed.batch.startVersionExclusive == startVersionExclusive &&
        observed.batch.endVersionInclusive == endVersionInclusive && snapshot.version == endVersionInclusive
      }
      .map(_.commits)
      .getOrElse {
        InlineDeletionVectors
          .commits(deltaLog, startVersionExclusive, math.max(snapshot.version, endVersionInclusive))
          .map { case (version, actions) => version -> actions.toVector }
          .toVector
      }
    val range = commits.takeWhile(_._1 <= endVersionInclusive)
    if (range.size.toLong != endVersionInclusive - startVersionExclusive || range.headOption.forall(_._1 != first)) {
      val found = range.headOption.fold("none")(_._1.toString)
      return () =>
        Left(
          Gap(
            UnavailableCode,
            s"commits $first..$endVersionInclusive are no longer all in the Delta log (first found: $found)"
          )
        )
    }

    val metadataChanges = commits.flatMap { case (version, actions) =>
      actions.collect { case metadata: Metadata => version -> metadata }
    }
    val startMetadata =
      if (metadataChanges.isEmpty) snapshot.metadata else StatementSnapshots.at(deltaLog, first).metadata
    // Log inputs read data files and deletion vectors, not a change feed. Diffed ranges also need no feed or stable
    // column identities.
    val disabledAt =
      if (logRead || diffed) None
      else if (!changeDataFeedEnabled(startMetadata)) Some(first)
      else
        metadataChanges.collectFirst {
          case (version, metadata) if version <= endVersionInclusive && !changeDataFeedEnabled(metadata) => version
        }
    // Only the columns the caller reads matter, at every schema the range passes through. A range without a schema
    // change keeps every identity.
    lazy val remapped: Seq[String] = metadataChanges.filter(_._1 <= endVersionInclusive) match {
      case Seq()       => Nil
      case _ if diffed => Nil
      case changes if startVersionExclusive >= 0L =>
        val before =
          if (changes.head._1 > first) startMetadata
          else StatementSnapshots.at(deltaLog, startVersionExclusive).metadata
        SourceColumnIdentity
          .unstable(before.schema +: changes.map(_._2.schema), changes.last._2.schema, columns())
          .toSeq
          .sorted
      case _ => Nil
    }
    disabledAt match {
      case Some(version) => () => Left(Gap(UnavailableCode, s"the change data feed is not enabled at version $version"))
      case None if remapped.nonEmpty =>
        val detail =
          s"columns ${remapped.mkString(", ")} changed physical identity between versions $startVersionExclusive " +
            s"and $endVersionInclusive, as when a column is dropped and added again, two columns swap names or a " +
            "column is renamed away and back, so the change feed cannot be applied to rows read before it"
        () => Left(Gap(SourceColumnIdentity.Reason, detail))
      case None =>
        val files = range.flatMap { case (_, actions) => filesRead(actions, deltaLog.dataPath, logRead) }.distinct
        val conf  = deltaLog.newDeltaHadoopConf()
        // Let small file checks run while the caller opens the next source log.
        // Large ranges still submit their file work one source at a time.
        val checkFiles =
          if (overlap && files.size <= ProbeParallelism) {
            val pending = submitFileChecks(files, conf)
            () => collectMissing(pending)
          } else () => missingFiles(files, conf)
        () => {
          val missing = checkFiles()
          if (missing.isEmpty) {
            val tableId = snapshot.metadata.id
            DeltaCommitSummaries.rememberChecked(deltaLog, tableId, range)
            if (!logRead && snapshot.version == endVersionInclusive && metadataChanges.isEmpty)
              StatementSnapshots.rememberCdfMetadata(snapshot, first)
            val proof =
              if (
                proveAppend && snapshot.version == endVersionInclusive && metadataChanges.isEmpty &&
                !range.exists(_._2.exists(_.isInstanceOf[Protocol])) &&
                DeltaCommitSummaries.verifiedAppend(deltaLog, tableId, first, endVersionInclusive)
              )
                Some(ProvenAppend(deltaLog.dataPath.toString, tableId))
              else None
            val presence =
              if (logRead || diffed || snapshot.version != endVersionInclusive || metadataChanges.nonEmpty) None
              else
                Some(
                  PresenceCheck(deltaLog.dataPath.toString, tableId, () => signedRowPresence(deltaLog, tableId, range))
                )
            Right(Proofs(proof, presence))
          } else
            Left(
              Gap(
                UnavailableCode,
                s"${missing.size} of ${files.size} change data files no longer exist, e.g. ${missing.head}"
              )
            )
        }
    }
  }

  private def signedRowPresence(
      log: DeltaLog,
      tableId: String,
      commits: Vector[(Long, Vector[Action])]
  ): Option[Boolean] = {
    var balance = 0L
    var changed = false
    val missing = Vector.newBuilder[String]
    for ((_, actions) <- commits) {
      val info  = actions.collect { case i: CommitInfo => i }
      val write = info.map(_.operation) == Seq("WRITE")
      val overwrite = commits.size == 1 && write && info.head.operationParameters.get("mode").exists { mode =>
        mode.stripPrefix("\"").stripSuffix("\"").equalsIgnoreCase("Overwrite")
      }
      for (action <- actions) {
        val rows = action match {
          case _: CommitInfo => Some(0L)
          case file: AddFile if file.deletionVector == null =>
            if (!file.dataChange) Some(0L)
            else if (write) {
              changed = true
              DeltaCommitClassifier.numRecords(file.stats).filter(_ >= 0L)
            } else None
          case file: RemoveFile if file.deletionVector == null =>
            if (!file.dataChange) Some(0L)
            else if (write) {
              changed = true
              val count = DeltaCommitClassifier.numRecords(file.stats).filter(_ >= 0L)
              count.map(-_).orElse {
                if (!overwrite) None
                else {
                  missing += file.path
                  Some(0L)
                }
              }
            } else None
          case _ => None
        }
        rows.flatMap(n => Try(Math.addExact(balance, n)).toOption) match {
          case Some(sum) => balance = sum
          case None      => return None
        }
      }
    }
    // Equal counts can still change values; a nonzero signed total survives image cancellation.
    if (!changed) Some(false)
    else {
      val paths = missing.result()
      val net =
        if (paths.isEmpty) Some(balance) else overwriteBalance(log, tableId, commits.head._1 - 1L, paths, balance)
      net.filter(_ != 0L).map(_ => true)
    }
  }

  private def overwriteBalance(
      log: DeltaLog,
      tableId: String,
      version: Long,
      paths: Vector[String],
      balance: Long
  ): Option[Long] = {
    val wanted = paths.toSet
    if (wanted.size != paths.size) return None
    try {
      val before = StatementSnapshots.at(log, version)
      if (before.version != version || before.metadata.id != tableId) return None
      // Delta's overwrite writer may drop stats from tombstones; the active AddFiles still carry them.
      val files = before.allFiles.rdd.filter(file => wanted(file.path)).collect()
      if (files.length != wanted.size || files.iterator.map(_.path).toSet != wanted) return None
      files.foldLeft(Option(balance)) { (total, file) =>
        for {
          sum <- total
          if file.deletionVector == null
          n      <- DeltaCommitClassifier.numRecords(file.stats).filter(_ >= 0L)
          result <- Try(Math.subtractExact(sum, n)).toOption
        } yield result
      }
    } catch {
      case NonFatal(error) if isChangeDataUnavailable(error) => None
    }
  }

  /** Files Delta's change-feed reader opens for one commit, or the log reader of a log input when `logRead`. */
  private def filesRead(actions: Seq[Action], dataPath: Path, logRead: Boolean): Seq[Path] = {
    val changeFiles = if (logRead) Nil else actions.collect { case change: AddCDCFile => change.path }
    if (changeFiles.nonEmpty) changeFiles.map(absolute(dataPath, _))
    else if (!logRead && actions.exists { case info: CommitInfo => isMergeWithoutChangedRows(info); case _ => false })
      Nil
    else
      actions.flatMap {
        case add: AddFile if add.dataChange =>
          absolute(dataPath, add.path) +: onDiskVector(dataPath, add.deletionVector)
        case remove: RemoveFile if remove.dataChange =>
          absolute(dataPath, remove.path) +: onDiskVector(dataPath, remove.deletionVector)
        case _ => Nil
      }
  }

  private def isMergeWithoutChangedRows(info: CommitInfo): Boolean = {
    val metrics = info.operationMetrics.getOrElse(Map.empty[String, String])
    info.operation == "MERGE" &&
    Seq("numTargetRowsInserted", "numTargetRowsUpdated", "numTargetRowsDeleted").forall(metrics.get(_).contains("0"))
  }

  private def onDiskVector(dataPath: Path, vector: DeletionVectorDescriptor): Seq[Path] =
    Option(vector)
      .filter(_.storageType != DeletionVectorDescriptor.INLINE_DV_MARKER)
      .map(_.absolutePath(dataPath))
      .toSeq

  private def absolute(dataPath: Path, path: String): Path = {
    val parsed = new Path(new URI(path))
    if (parsed.isAbsolute) parsed else new Path(dataPath, parsed)
  }

  private def changeDataFeedEnabled(metadata: Metadata): Boolean =
    metadata.configuration.exists { case (key, value) =>
      key.equalsIgnoreCase(ChangeDataFeedKey) && value.trim.equalsIgnoreCase("true")
    }

  private[spark] def missingFiles(paths: Seq[Path], conf: Configuration): Seq[Path] = {
    if (paths.size <= 1) paths.filter(path => !path.getFileSystem(conf).exists(path))
    else collectMissing(submitFileChecks(paths, conf))
  }

  private def submitFileChecks(paths: Seq[Path], conf: Configuration): Seq[(Path, Future[Boolean])] =
    paths.map { path =>
      path -> probePool.submit(new Callable[Boolean] {
        override def call(): Boolean = !path.getFileSystem(conf).exists(path)
      })
    }

  private def collectMissing(probes: Seq[(Path, Future[Boolean])]): Seq[Path] =
    probes.collect { case (path, probe) if awaitProbe(probe) => path }

  private def awaitProbe(probe: Future[Boolean]): Boolean =
    try probe.get()
    catch { case failure: ExecutionException if failure.getCause != null => throw failure.getCause }

  private def causes(failure: Throwable): Seq[Throwable] =
    Iterator.iterate(failure)(_.getCause).takeWhile(_ != null).take(32).toSeq

  private def describe(failure: Throwable): String = {
    val cause = causes(failure).reverse.find(isChangeDataUnavailable).getOrElse(failure)
    s"${cause.getClass.getSimpleName}: ${Option(cause.getMessage).getOrElse("").split('\n').headOption.getOrElse("")}"
  }
}
