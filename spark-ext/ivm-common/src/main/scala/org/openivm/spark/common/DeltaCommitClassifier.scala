package org.openivm.spark.common

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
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
import org.apache.spark.sql.delta.util.JsonUtils
import org.openivm.spark.common.DeltaCommits._

import scala.util.control.NonFatal

sealed trait BatchVerdict
object BatchVerdict {
  case object Noop       extends BatchVerdict
  case object InsertOnly extends BatchVerdict
  case object Mutating   extends BatchVerdict
  case object Replace    extends BatchVerdict
}

sealed trait DeltaShape {
  def compileFactValue: String
}
object DeltaShape {
  case object InsertOnly extends DeltaShape {
    override val compileFactValue: String = "INSERT_ONLY"
  }
  case object Unchanged extends DeltaShape {
    override val compileFactValue: String = "UNCHANGED"
  }
  case object General extends DeltaShape {
    override val compileFactValue: String = "GENERAL"
  }
}

object DeltaCommitClassifier {

  import BatchVerdict._

  private[spark] val CommitUserMetadataKey = "spark.databricks.delta.commitInfo.userMetadata"
  private[spark] val WindowCdfCommit       = "openivm.window.refresh.cdf.v1"

  private[spark] val FullRecomputeCdfCommit = "openivm.policy.full.cdf.v1"

  /** Default commit tag of every Delta write a materialized-view refresh makes. */
  private[spark] val RefreshCommit = "openivm.refresh.v2"

  /** Session key of the evidence a refresh appends to each OpenIVM commit tag it writes. */
  private[spark] val RefreshEvidenceKey = "spark.openivm.refresh.commitEvidence"

  /** `tag` followed by the session's refresh evidence. */
  private[spark] def tagged(spark: SparkSession, tag: String): String =
    tag + spark.conf.getOption(RefreshEvidenceKey).getOrElse("")

  /** A commit tag without its refresh evidence. */
  private[spark] def marker(tag: String): String = tag.takeWhile(_ != ';')

  /** Whether a commit tag marks a write of an OpenIVM refresh. */
  private[spark] def refreshTagged(tag: String): Boolean = {
    val written = marker(tag)
    written == RefreshCommit || written == WindowCdfCommit || written == FullRecomputeCdfCommit
  }

  /** The refresh id field of refresh evidence for `refreshId`, which may contain the tag's separators. */
  private[spark] def refreshIdField(refreshId: String): String =
    java.net.URLEncoder.encode(refreshId, java.nio.charset.StandardCharsets.UTF_8.name())

  private[spark] def refreshIdOf(field: String): Option[String] =
    scala.util.Try(java.net.URLDecoder.decode(field, java.nio.charset.StandardCharsets.UTF_8.name())).toOption

  /** The evidence fields that follow an OpenIVM refresh tag's marker, or `None` for another tag or a repeated field.
    */
  private[spark] def refreshEvidence(tag: String): Option[Map[String, String]] = {
    val parts    = tag.split(";", -1)
    val evidence = parts.drop(1).map(part => part.takeWhile(_ != '=') -> part.dropWhile(_ != '=').drop(1))
    val fields   = evidence.toMap
    if (refreshTagged(parts.head) && fields.size == evidence.length) Some(fields) else None
  }

  /** Evidence field of a refresh's final commit to its view's table: none of that refresh's writes to the table
    * follows it, so a refresh that stopped after it had written every row it would publish.
    */
  private[spark] val FinalCommitField = "f"

  /** Evidence field of a final commit: the fencing token of the writer lease that the refreshing application held on
    * its state-sync root when it wrote the commit, absent when no writer lease applied.
    */
  private[spark] val WriterTokenField = "s"

  private def commitEvidence(actions: Seq[Action]): Option[Map[String, String]] =
    actions.collectFirst { case info: CommitInfo => info }.flatMap(_.userMetadata).flatMap(refreshEvidence)

  // Only the evidence reader can discard a metadata action, and only against its exact predecessor.
  private[spark] def evidenceActions(log: DeltaLog, version: Long, actions: Vector[Action]): Vector[Action] = {
    def optimize(operation: String): Boolean = operation == "OPTIMIZE" || operation.startsWith("OPTIMIZE_")
    val metadata                             = actions.collect { case m: Metadata => m }
    if (metadata.size != 1 || version <= 0L) return actions
    def neutral(same: (Metadata, Metadata) => Boolean): Boolean = scala.util
      .Try(StatementSnapshots.version(log, version - 1L).metadata)
      .toOption
      .exists(same(_, metadata.head))
    actions.collect { case info: CommitInfo => info } match {
      case Vector(info) if optimize(info.operation) && actions.forall {
            case _: CommitInfo | _: Metadata => true
            case f: AddFile                  => !f.dataChange
            case f: RemoveFile               => !f.dataChange
            case _                           => false
          } =>
        if (keepsRowCount(actions) && neutral(DeltaSourceChanges.neutralMetadata)) Vector(info) else actions
      // A commit of the metadata alone that changes only read-neutral properties of a view's own table, as Fabric's
      // separate V-Order setting does (#726).
      case Vector(info) if actions.size == 2 =>
        if (neutral(DeltaSourceChanges.neutralTargetMetadata)) Vector(info) else actions
      case _ => actions
    }
  }

  private def changesTable(actions: Seq[Action]): Boolean =
    actions.exists {
      case _: Metadata | _: Protocol => true
      case _                         => false
    }

  /** How one refresh's commits to a table carry the final mark (see [[finalMarked]]).
    *
    * @param changed   how many of them change rows, metadata or protocol
    * @param marked    whether the last of those, or a later commit, carries the mark
    * @param premature whether an earlier one that a changing commit follows carries it too
    */
  private[spark] final case class OwnWrites(changed: Int, marked: Boolean, premature: Boolean)

  /** How the commits after `version` that the transactions `own` made carry the final mark; `None` when none of them
    * changes rows, metadata or protocol.
    *
    * @param deltaLog target log
    * @param version  version before the first of those commits
    * @param own      ids of the Delta transactions a refresh started
    */
  private[spark] def ownWrites(deltaLog: DeltaLog, version: Long, own: Set[String]): Option[OwnWrites] = {
    val latest = StatementSnapshots.latest(deltaLog).version
    val commits = InlineDeletionVectors
      .commits(deltaLog, version, latest, failOnDataLoss = true)
      .map { case (v, actions) => evidenceActions(deltaLog, v, actions.toVector) }
      .filter(_.exists {
        case info: CommitInfo => info.txnId.exists(own.contains)
        case _                => false
      })
      .toVector
    val last = commits.lastIndexWhere(changes)
    if (last < 0) None
    else {
      def marked(actions: Seq[Action]) = commitEvidence(actions).exists(_.contains(FinalCommitField))
      Some(OwnWrites(commits.count(changes), finalMarked(commits), commits.take(last).exists(marked)))
    }
  }

  /** Whether one refresh's `commits`, in order, carry the final mark (see [[FinalCommitField]]) on the last of them
    * that changes rows, metadata or protocol, or on a later one of them, or anywhere when none of them changes any.
    */
  private[spark] def finalMarked(commits: Seq[Seq[Action]]): Boolean =
    commits
      .drop(math.max(commits.lastIndexWhere(changes), 0))
      .exists(commitEvidence(_).exists(_.contains(FinalCommitField)))

  private def changes(actions: Seq[Action]): Boolean = classifyCommit(actions) != Noop || changesTable(actions)

  /** Whether a commit keeps the table's rows, metadata and protocol, as OPTIMIZE and VACUUM do. */
  private[spark] def maintains(actions: Seq[Action]): Boolean = !changes(actions)

  /** Whether a commit is a refresh's seal (see `RefreshCommitEvidence.seal`): nothing but its commit information,
    * carrying the refresh's final mark. It keeps the table's rows and contract.
    */
  private[spark] def isRefreshSeal(actions: Seq[Action]): Boolean =
    actions match {
      case Seq(info: CommitInfo) =>
        info.operation == "Manual Update" &&
        info.userMetadata.flatMap(refreshEvidence).exists(_.contains(FinalCommitField))
      case _ => false
    }

  def latestVersion(spark: SparkSession, tableNameOrPath: String): Long = {
    val version = DeltaTableVersion.latest(spark, tableNameOrPath)
    require(version >= 0L, s"$tableNameOrPath is not a Delta table")
    version
  }

  def classify(spark: SparkSession, tableNameOrPath: String, lastConsumedVersion: Long): BatchVerdict =
    classify(deltaLogFor(spark, tableNameOrPath), lastConsumedVersion)

  private[spark] def classify(deltaLog: DeltaLog, lastConsumedVersion: Long): BatchVerdict =
    classify(StatementSnapshots.latest(deltaLog), lastConsumedVersion)

  private[spark] def classify(snapshot: Snapshot, lastConsumedVersion: Long): BatchVerdict = {
    val latest = snapshot.version
    if (lastConsumedVersion >= latest) Noop
    else
      DeltaCommitSummaries
        .range(snapshot.deltaLog, snapshot.metadata.id, lastConsumedVersion + 1L, latest)
        .map(_._2.verdict)
        .foldLeft(Noop: BatchVerdict)(combine)
  }

  def classifyShape(spark: SparkSession, tableNameOrPath: String, lastConsumedVersion: Long): DeltaShape =
    shapeOf(classify(spark, tableNameOrPath, lastConsumedVersion))

  /** A published source cut covers a later physical read only if every intervening commit is present and
    * contains nothing but commit information or dataChange=false file actions. Unlike a RESTORE proof, this
    * cannot skip a data-changing commit: a consumer can read its change feed as well as its final rows.
    */
  private[spark] def maintenanceCovers(log: DeltaLog, published: Long, readVersion: Long): Boolean = {
    if (published < 0L || readVersion <= published) return false
    val commits = log.commits(published + 1L, failOnDataLoss = true)
    var checked = published
    while (checked < readVersion && commits.hasNext) {
      val (version, batch) = commits.next()
      val actions          = batch.toVector
      if (
        version != checked + 1L || actions.isEmpty || !actions.forall {
          case _: CommitInfo    => true
          case file: AddFile    => !file.dataChange
          case file: RemoveFile => !file.dataChange
          case _                => false
        } || !keepsRowCount(actions)
      ) return false
      checked = version
    }
    checked == readVersion
  }

  /** Whether the table's rows at its latest version equal its rows at `version`: every later
    * commit changes no rows, counting from the last RESTORE back to `version`, or to a later version
    * proven to hold its rows, when there is one. Unreadable history answers `false`.
    *
    * @param spark           active session
    * @param tableNameOrPath table name or Delta path
    * @param version         committed version the rows are compared with
    */
  def rowsUnchangedSince(spark: SparkSession, tableNameOrPath: String, version: Long): Boolean = {
    val deltaLog = deltaLogFor(spark, tableNameOrPath)
    unchangedSuffixStart(deltaLog, version, StatementSnapshots.head(deltaLog).version).isDefined
  }

  // The suffix starts at the recorded version or the last RESTORE back to its rows.
  private[spark] def unchangedSuffixStart(deltaLog: DeltaLog, version: Long, latest: Long): Option[Long] =
    unchangedSuffixStart(deltaLog, version, latest, (_: Seq[Action]) => false)

  /** Whether the commits after `start` through `end` delete rows and append rows and change rows in no other way, as an
    * in-place reload that deletes a table's rows and inserts them again does: each is a DELETE, a proven append or a
    * commit that changes no rows, and there are both. Unreadable or incomplete history answers `false`.
    *
    * @param deltaLog table log
    * @param start    last version already read
    * @param end      newest version of the range
    */
  private[spark] def reloadShaped(deltaLog: DeltaLog, start: Long, end: Long): Boolean =
    end > start && (try {
      val commits = deltaLog
        .commits(start + 1L, failOnDataLoss = false)
        .takeWhile(_._1 <= end)
        .map { case (version, actions) => version -> actions.toVector }
        .toVector
      val kinds = commits.map { case (_, actions) =>
        val operation = actions.collectFirst { case info: CommitInfo => info.operation.trim.toUpperCase }
        classifyCommit(actions) match {
          case Noop                                     => Some(Noop)
          case InsertOnly                               => Some(InsertOnly)
          case Mutating if operation.contains("DELETE") => Some(Mutating)
          case _                                        => None
        }
      }
      commits.map(_._1) == (start + 1L to end) && kinds.forall(_.nonEmpty) &&
      kinds.contains(Some(Mutating)) && kinds.contains(Some(InsertOnly))
    } catch { case NonFatal(_) => false })

  /** Whether log cleanup removed the commits right after `version` while every commit that remains through `latest`
    * changes no rows. A removed commit cannot be told apart from maintenance; only a remaining one shows a row change.
    *
    * @param deltaLog table log
    * @param version  committed version the rows are compared with
    * @param latest   newest version to inspect
    */
  private[spark] def cleanedHistoryUnchanged(deltaLog: DeltaLog, version: Long, latest: Long): Boolean = {
    val commits = deltaLog
      .commits(version + 1L, failOnDataLoss = false)
      .takeWhile(_._1 <= latest)
      .map { case (commitVersion, actions) => commitVersion -> actions.toVector }
      .toVector
    commits.headOption.exists(first => first._1 > version + 1L && commits.map(_._1) == (first._1 to latest)) && commits
      .forall { case (_, actions) => classifyCommit(actions) == Noop }
  }

  private val CommitFile = java.util.regex.Pattern.compile("\\d{20}\\.json")

  private def changesState(actions: Seq[Action]): Boolean =
    actions.exists {
      case _: Metadata | _: Protocol | _: DomainMetadata => true
      case _                                             => false
    }

  /** A snapshot with the metadata, protocol and domain metadata (such as the row-ID high-water mark) that `version`
    * had: its own snapshot or, once log cleanup removed the commits that rebuild it, the newest snapshot before the
    * first later commit that changes them (#315). `None` when log cleanup also removed a commit after `version`, or
    * that snapshot.
    *
    * @param deltaLog table log
    * @param version  committed version
    * @param head     snapshot at or after `version`
    */
  private[spark] def stateAt(deltaLog: DeltaLog, version: Long, head: Snapshot): Option[Snapshot] =
    if (version == head.version) Some(head)
    else
      try Some(StatementSnapshots.version(deltaLog, version))
      catch {
        case NonFatal(missing) if CdfChangeAvailability.isChangeDataUnavailable(missing) =>
          try {
            val anchor = deltaLog
              .commits(version + 1L, failOnDataLoss = true)
              .takeWhile(_._1 <= head.version)
              .collectFirst { case (changed, actions) if changesState(actions) => changed - 1L }
              .getOrElse(head.version)
            if (anchor <= version) None
            else if (anchor == head.version) Some(head)
            else Some(StatementSnapshots.version(deltaLog, anchor))
          } catch {
            case NonFatal(gone) if CdfChangeAvailability.isChangeDataUnavailable(gone) => None
          }
      }

  /** Whether log cleanup removed the commit file of `version`, so Delta can no longer rebuild its snapshot.
    *
    * @param deltaLog table log
    * @param version  committed version
    */
  private[spark] def commitRemoved(deltaLog: DeltaLog, version: Long): Boolean =
    version >= 0L && !deltaLog.unsafeVolatileSnapshot.logSegment.deltas
      .exists(_.getPath.getName.startsWith(f"$version%020d.")) && !deltaLog.store
      .listFrom(new Path(deltaLog.logPath, f"$version%020d.json"), deltaLog.newDeltaHadoopConf())
      .map(_.getPath.getName)
      .collectFirst { case name if CommitFile.matcher(name).matches() => name.take(20).toLong }
      .contains(version)

  /** The newest readable version before `latest` with the rows, metadata and protocol of `version`, once log cleanup
    * removed the commit of `version` but kept every later one: no commit in between changes rows, metadata or
    * protocol (#315). `None` when no such version is readable.
    *
    * @param deltaLog table log
    * @param version  committed version whose rows are read
    * @param latest   newest version the reader consumes
    */
  private[spark] def cleanedEquivalent(deltaLog: DeltaLog, version: Long, latest: Long): Option[Long] =
    try {
      val quiet = deltaLog
        .commits(version + 1L, failOnDataLoss = true)
        .takeWhile { case (commitVersion, actions) =>
          commitVersion < latest && classifyCommit(actions) == Noop && !actions.exists {
            case _: Metadata | _: Protocol => true
            case _                         => false
          }
        }
        .map(_._1)
        .toVector
      quiet.lastOption.filter { equivalent =>
        StatementSnapshots.version(deltaLog, equivalent)
        true
      }
    } catch { case NonFatal(missing) if CdfChangeAvailability.isChangeDataUnavailable(missing) => None }

  /** [[unchangedSuffixStart]] that also passes the commits `ignored` accepts, such as a stream's own batch commit. */
  private[spark] def unchangedSuffixStart(
      deltaLog: DeltaLog,
      version: Long,
      latest: Long,
      ignored: Seq[Action] => Boolean
  ): Option[Long] = {
    if (latest < version) return None
    if (latest == version) return Some(version)
    val commits = deltaLog
      .commits(version + 1L, failOnDataLoss = false)
      .takeWhile(_._1 <= latest)
      .map { case (commitVersion, actions) => commitVersion -> actions.toVector }
      .toVector
    if (commits.map(_._1) != (version + 1L to latest)) return None
    // Versions proven to hold `version`'s rows. A RESTORE to any of them returns to those rows: a refresh refused for a
    // repeated unique key restores the version it started from, which can itself follow such a RESTORE or proven
    // maintenance (#462). A commit `ignored` accepts keeps the suffix but proves no version.
    val same  = scala.collection.mutable.Set(version)
    var start = Option(version)
    var exact = true
    commits.foreach { case (commitVersion, actions) =>
      if (restoredVersion(actions).exists(same.contains)) {
        start = Some(commitVersion)
        exact = true
      } else if (start.nonEmpty && classifyCommit(actions) != Noop) {
        if (ignored(actions)) exact = false else start = None
      }
      if (start.nonEmpty && exact) same += commitVersion
    }
    start
  }

  private final case class AttributedCommit(
      version: Long,
      own: Boolean,
      rows: Boolean,
      table: Boolean,
      id: Option[String]
  )

  private def attributeRefreshCommits(
      deltaLog: DeltaLog,
      targetTableId: String,
      version: Long,
      latest: Long,
      binding: Option[String]
  ): Option[Seq[AttributedCommit]] = {
    if (latest <= version) return Some(Seq.empty)
    val commits = deltaLog
      .commits(version + 1L, failOnDataLoss = false)
      .takeWhile(_._1 <= latest)
      .map { case (commitVersion, actions) => commitVersion -> actions.toVector }
      .toVector
    if (commits.map(_._1) != (version + 1L to latest)) return None
    Some(commits.map { case (commitVersion, actions) =>
      val evidence = commitEvidence(actions)
      val own =
        evidence.exists(fields => fields.get("mv").contains(targetTableId) && binding.forall(fields.get("b").contains))
      val table = changesTable(actions)
      val id    = evidence.flatMap(_.get("id")).filter(_.nonEmpty).flatMap(refreshIdOf)
      AttributedCommit(commitVersion, own, classifyCommit(actions) != Noop, table, id)
    })
  }

  /** Commits after `version` through `latest` that a refresh of the target with Delta id `targetTableId` wrote and
    * that change its rows, metadata or protocol. A refresh's commits carry the target id in their refresh evidence;
    * with `binding`, each must also carry that refresh binding. `None` when the history is not contiguous or any other
    * commit changed rows, metadata or protocol.
    *
    * @param deltaLog      target log
    * @param targetTableId the target's Delta table id
    * @param version       recorded version
    * @param latest        newest version to attribute
    * @param binding       binding every attributed commit must carry
    */
  private[spark] def unpublishedRefreshCommits(
      deltaLog: DeltaLog,
      targetTableId: String,
      version: Long,
      latest: Long,
      binding: Option[String] = None
  ): Option[Seq[Long]] =
    attributeRefreshCommits(deltaLog, targetTableId, version, latest, binding).flatMap { commits =>
      if (commits.exists(commit => (commit.rows || commit.table) && !commit.own)) None
      else Some(commits.collect { case commit if commit.rows || commit.table => commit.version })
    }

  /** Refreshes that wrote the commits [[unpublishedRefreshCommits]] returns.
    *
    * @param ids          refresh ids stamped on those commits
    * @param unattributed whether one of them names no refresh
    */
  private[spark] final case class UnpublishedRefreshes(ids: Set[String], unattributed: Boolean)

  /** The refreshes behind [[unpublishedRefreshCommits]]; `None` when that answers `None`.
    *
    * @param deltaLog      target log
    * @param targetTableId the target's Delta table id
    * @param version       recorded version
    * @param latest        newest version to attribute
    * @param binding       binding every attributed commit must carry
    */
  private[spark] def unpublishedRefreshIds(
      deltaLog: DeltaLog,
      targetTableId: String,
      version: Long,
      latest: Long,
      binding: Option[String] = None
  ): Option[UnpublishedRefreshes] =
    attributeRefreshCommits(deltaLog, targetTableId, version, latest, binding).flatMap { commits =>
      val changed = commits.filter(commit => commit.rows || commit.table)
      if (changed.exists(!_.own)) None
      else Some(UnpublishedRefreshes(changed.flatMap(_.id).toSet, changed.exists(_.id.isEmpty)))
    }

  /** Commits after `version` through `latest` whose rows a refresh of the target with Delta id `targetTableId`
    * changed, whatever other writers did in between. `None` when the history is not contiguous.
    *
    * @param deltaLog      target log
    * @param targetTableId the target's Delta table id
    * @param version       recorded version
    * @param latest        newest version to attribute
    */
  private[spark] def refreshRowCommits(
      deltaLog: DeltaLog,
      targetTableId: String,
      version: Long,
      latest: Long
  ): Option[Seq[Long]] =
    attributeRefreshCommits(deltaLog, targetTableId, version, latest, None)
      .map(_.collect { case commit if commit.own && commit.rows => commit.version })

  /** The refreshes of the target with Delta id `targetTableId` that changed its rows, metadata or protocol after
    * `version` through `latest`, whatever other writers did in between. `None` when the history is not contiguous.
    *
    * @param deltaLog      target log
    * @param targetTableId the target's Delta table id
    * @param version       recorded version
    * @param latest        newest version to attribute
    */
  private[spark] def refreshesAfter(
      deltaLog: DeltaLog,
      targetTableId: String,
      version: Long,
      latest: Long
  ): Option[UnpublishedRefreshes] =
    attributeRefreshCommits(deltaLog, targetTableId, version, latest, None).map { commits =>
      val own = commits.filter(commit => commit.own && (commit.rows || commit.table))
      UnpublishedRefreshes(own.flatMap(_.id).toSet, own.exists(_.id.isEmpty))
    }

  // The version a RESTORE commit returned the table to.
  private[common] def restoredVersion(actions: Seq[Action]): Option[Long] =
    actions
      .collectFirst { case info: CommitInfo => info }
      .filter(_.operation.trim.equalsIgnoreCase("RESTORE"))
      .flatMap { info =>
        info.operationParameters
          .get("version")
          .map(normalizeParameter)
          .flatMap(value => scala.util.Try(value.toLong).toOption)
      }

  def shapeOf(verdict: BatchVerdict): DeltaShape =
    verdict match {
      case Noop       => DeltaShape.Unchanged
      case InsertOnly => DeltaShape.InsertOnly
      case Mutating   => DeltaShape.General
      case Replace    => DeltaShape.General
    }

  private def deltaLogFor(spark: SparkSession, tableNameOrPath: String): DeltaLog =
    DeltaTableVersion.deltaLogFor(spark, tableNameOrPath)

  private def combine(left: BatchVerdict, right: BatchVerdict): BatchVerdict =
    if (rank(left) >= rank(right)) left else right

  private def rank(verdict: BatchVerdict): Int = verdict match {
    case Noop       => 0
    case InsertOnly => 1
    case Mutating   => 2
    case Replace    => 3
  }

  private[common] def classifyCommit(actions: Seq[Action]): BatchVerdict = classifyCommit(actions, None)

  private[common] def classifyCommit(actions: Seq[Action], previous: => Option[Metadata]): BatchVerdict = {
    val commitInfo = actions.collectFirst { case info: CommitInfo => info }
    val operation  = commitInfo.map(_.operation).getOrElse("").trim.toUpperCase
    val parameters = commitInfo.map(_.operationParameters).getOrElse(Map.empty[String, String])

    if (isReplace(operation, parameters)) {
      // A recompute can be stored as a plain WRITE Overwrite even when
      // Delta carries the row changes. Fabric may also set the adaptive file size in this write.
      // Prove that action against its predecessor; the consumer separately checks CDF availability.
      def adaptiveWrite: Boolean =
        parameters.get("mode").exists(m => normalizeParameter(m).equalsIgnoreCase("Overwrite")) &&
          actions.count(_.isInstanceOf[CommitInfo]) == 1 &&
          actions.forall {
            case _: CommitInfo | _: Metadata | _: AddFile | _: RemoveFile | _: AddCDCFile | _: SetTransaction => true
            case _                                                                                            => false
          } && (!hasNoDataChange(actions) || actions.exists(_.isInstanceOf[AddCDCFile])) && (actions.collect {
            case m: Metadata => m
          } match {
            case Seq(m) => previous.exists(DeltaSourceChanges.adaptiveWriteMetadata(_, m))
            case _      => false
          })

      val signedRefreshWrite =
        operation == "WRITE" &&
          commitInfo
            .flatMap(_.userMetadata)
            .map(marker)
            .exists(tag => tag == WindowCdfCommit || tag == FullRecomputeCdfCommit) &&
          (!changesTable(actions) || adaptiveWrite)
      if (!signedRefreshWrite) Replace
      else if (hasNoDataChange(actions) && !actions.exists(_.isInstanceOf[AddCDCFile])) Noop
      else Mutating
    } else if (isProvenInsertOnlyMerge(commitInfo, operation)) {
      // Delta MERGE rewrites can remove and re-add target files even when the
      // logical row effect is insert-only. Commit metrics capture that stronger
      // fact without scanning the change feed.
      InsertOnly
    } else if (hasDataChangeRemove(actions) || hasDeletionVectorAdd(actions) || isMutatingOperation(operation)) {
      // Any row removal or deletion-vector rewrite must take the mutating path.
      Mutating
    } else if (isNoDataChangeOnly(actions, operation) || (operation == "REORG" && isPurge(actions))) {
      // Metadata-only and dataChange=false maintenance commits leave rows unchanged.
      Noop
    } else if (isProvenAppend(actions, commitInfo, operation, parameters)) {
      // Append-only is emitted only for WRITE append / blind-append commits.
      InsertOnly
    } else {
      // Unknown data-changing operations are conservatively mutating.
      Mutating
    }
  }

  /** An insert-only verdict alone can include MERGE rewrites. A file append cannot. */
  private[spark] def onlyAppendedFiles(actions: Seq[Action]): Boolean =
    actions.forall {
      case file: AddFile => file.dataChange && file.deletionVector == null
      case _: CommitInfo | _: org.apache.spark.sql.delta.actions.SetTransaction => true
      case _                                                                    => false
    } && actions.exists(_.isInstanceOf[AddFile]) && classifyCommit(actions) == InsertOnly

  /** After CDF preflight, allow ordinary overwrites and publisher receipts, not DDL or storage changes. */
  private[spark] def checkedOverwrite(snapshot: Snapshot, start: Long): BatchVerdict = {
    val log = snapshot.deltaLog
    def contract(m: Metadata) = m.copy(configuration = m.configuration.filterNot { case (key, _) =>
      DeltaSourceChanges.isPublicationReceipt(key) || DeltaSourceChanges.ReadNeutralProperties(
        key.toLowerCase(java.util.Locale.ROOT)
      )
    })
    if (LogInputs.isLogInput(log)) return Replace
    var before = contract(StatementSnapshots.at(log, start).metadata)
    def ordinaryWrite(actions: Seq[Action]) = actions.collect { case i: CommitInfo => i } match {
      case Seq(i) if i.operation == "WRITE" =>
        i.operationParameters.get("mode").exists(m => normalizeParameter(m).equalsIgnoreCase("Overwrite"))
      case _ => false
    }
    val commits               = log.commits(start + 1L, failOnDataLoss = true)
    var verdict: BatchVerdict = Noop
    var version               = start
    while (version < snapshot.version && verdict != Replace) {
      if (!commits.hasNext) return Replace
      val (v, actions) = commits.next()
      version += 1
      if (v != version || actions.exists(_.isInstanceOf[Protocol])) return Replace
      actions.collect { case m: Metadata => m } match {
        case Seq(m) =>
          val next = contract(m)
          if (next != before) {
            val old   = before.schema.fieldNames.toSet
            val maxId = "delta.columnMapping.maxColumnId"
            val schemaOnly =
              next.copy(schemaString = before.schemaString, configuration = next.configuration - maxId) ==
                before.copy(configuration = before.configuration - maxId)
            if (
              !(schemaOnly && next.schema != before.schema && ordinaryWrite(actions) &&
                DeltaSourceChanges.publicationTakeover(log, m, v) &&
                before.schema.forall(f => next.schema.find(_.name == f.name).contains(f)) &&
                next.schema.forall(f => old(f.name) || f.nullable) &&
                (!hasDataChangeRemove(actions) || actions.exists(_.isInstanceOf[AddCDCFile])))
            ) return Replace
          }
          before = next
        case Seq() => ()
        case _     => return Replace
      }
      val current = classifyCommit(actions) match {
        case Replace if ordinaryWrite(actions) =>
          if (DeltaSourceChanges.mayRetract(actions) || hasDeletionVectorAdd(actions)) Mutating
          else if (hasNoFileActions(actions)) Noop
          else if (hasNoDataChange(actions)) Replace
          else InsertOnly
        case other => other
      }
      verdict = combine(verdict, current)
    }
    if (before == contract(snapshot.metadata)) verdict else Replace
  }

  private[common] def isPredicateScopedOverwrite(parameters: Map[String, String]): Boolean = {
    val predicate = parameters
      .get("predicate")
      .orElse(parameters.get("replaceWhere"))
      .orElse(parameters.get("partitionPredicate"))
      .map(normalizeParameter)
    predicate.exists(p => p.nonEmpty && p != "[]" && !p.equalsIgnoreCase("true"))
  }

  private def isReplace(operation: String, parameters: Map[String, String]): Boolean = {
    val mode = parameters.get("mode").orElse(parameters.get("Mode")).map(normalizeParameter).map(_.toUpperCase)
    val overwrite =
      operation.contains("REPLACE") ||
        operation.contains("OVERWRITE") ||
        operation == "TRUNCATE" ||
        mode.exists(mode => mode == "OVERWRITE" || mode == "REPLACE")
    overwrite && !isPredicateScopedOverwrite(parameters)
  }

  private def normalizeParameter(value: String): String = {
    val trimmed = value.trim
    if (trimmed.length >= 2 && trimmed.head == '"' && trimmed.last == '"')
      trimmed.substring(1, trimmed.length - 1)
    else trimmed
  }

  private def isMutatingOperation(operation: String): Boolean =
    operation == "DELETE" || operation == "UPDATE" || operation == "MERGE"

  private def isProvenInsertOnlyMerge(commitInfo: Option[CommitInfo], operation: String): Boolean = {
    def metric(name: String): Option[Long] =
      commitInfo
        .flatMap(_.operationMetrics)
        .flatMap(_.get(name))
        .flatMap(value => scala.util.Try(value.toLong).toOption)

    operation == "MERGE" &&
    metric("numTargetRowsInserted").exists(_ > 0L) &&
    metric("numTargetRowsUpdated").contains(0L) &&
    metric("numTargetRowsDeleted").contains(0L)
  }

  private def hasDataChangeRemove(actions: Seq[Action]): Boolean =
    actions.exists { case remove: RemoveFile => remove.dataChange; case _ => false }

  private def hasDeletionVectorAdd(actions: Seq[Action]): Boolean =
    actions.exists { case add: AddFile => add.dataChange && add.deletionVector != null; case _ => false }

  private def isNoDataChangeOnly(actions: Seq[Action], operation: String): Boolean =
    hasNoDataChange(actions) && (isKnownNoopOperation(operation) || hasNoFileActions(actions)) && keepsRowCount(actions)

  private[spark] def isPurge(actions: Seq[Action]): Boolean =
    actions.collect { case info: CommitInfo => info } match {
      case Seq(info) if info.operation == "REORG" && info.operationParameters.get("applyPurge").contains("true") =>
        hasNoDataChange(actions) && !actions.exists(_.isInstanceOf[AddCDCFile])
      case _ => false
    }

  private def hasNoDataChange(actions: Seq[Action]): Boolean =
    actions.forall {
      case add: AddFile       => !add.dataChange
      case remove: RemoveFile => !remove.dataChange
      case _                  => true
    }

  private def hasNoFileActions(actions: Seq[Action]): Boolean =
    actions.forall {
      case _: AddFile    => false
      case _: RemoveFile => false
      case _             => true
    }

  private def isKnownNoopOperation(operation: String): Boolean =
    isOptimize(operation) || operation == "VACUUM START" || operation == "VACUUM END" || operation.contains(
      "TBLPROPERTIES"
    )

  /** Whether `operation` is Delta's OPTIMIZE or a variant Fabric commits the same compaction under, such as
    * OPTIMIZE_VORDER_FAST_REWRITE for its V-Order rewrite. Only the commit's actions show that it keeps every row.
    */
  private[spark] def isOptimize(operation: String): Boolean =
    operation == "OPTIMIZE" || operation.startsWith("OPTIMIZE_")

  /** Whether a commit keeps the number of live rows: the rows its removed files held equal the rows its added files
    * hold, each less the rows its deletion vector deletes. A file without a row count leaves the number unknown, which
    * this check does not refuse.
    */
  private[spark] def keepsRowCount(actions: Seq[Action]): Boolean = {
    def live(stats: String, dv: DeletionVectorDescriptor): Option[Long] =
      numRecords(stats).map(_ - Option(dv).map(_.cardinality).getOrElse(0L))
    val removed = actions.collect { case file: RemoveFile => live(file.stats, file.deletionVector) }
    val added   = actions.collect { case file: AddFile => live(file.stats, file.deletionVector) }
    (removed ++ added).exists(_.isEmpty) || removed.flatten.sum == added.flatten.sum
  }

  private[spark] def numRecords(stats: String): Option[Long] =
    Option(stats).filter(_.nonEmpty).flatMap { json =>
      scala.util
        .Try(Option(JsonUtils.mapper.readTree(json).get("numRecords")))
        .toOption
        .flatten
        .filter(n => n.isIntegralNumber && n.canConvertToLong)
        .map(_.asLong)
    }

  private def isProvenAppend(
      actions: Seq[Action],
      commitInfo: Option[CommitInfo],
      operation: String,
      parameters: Map[String, String]
  ): Boolean = {
    val hasDataChangeAdd = actions.exists { case add: AddFile => add.dataChange; case _ => false }
    val mode        = parameters.get("mode").orElse(parameters.get("Mode")).map(normalizeParameter).map(_.toUpperCase)
    val writeAppend = operation == "WRITE" && mode.forall(_ == "APPEND")
    val blindAppend = commitInfo.exists(_.isBlindAppend.contains(true))

    hasDataChangeAdd && !hasDataChangeRemove(actions) && (blindAppend || writeAppend)
  }
}
