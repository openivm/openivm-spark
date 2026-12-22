package org.openivm.spark.common

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.actions.{Action, AddCDCFile, AddFile, CommitInfo, Metadata, Protocol, RemoveFile}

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

  def latestVersion(spark: SparkSession, tableNameOrPath: String): Long = {
    val version = DeltaTableVersion.latest(spark, tableNameOrPath)
    require(version >= 0L, s"$tableNameOrPath is not a Delta table")
    version
  }

  def classify(spark: SparkSession, tableNameOrPath: String, lastConsumedVersion: Long): BatchVerdict =
    classify(deltaLogFor(spark, tableNameOrPath), lastConsumedVersion)

  private[spark] def classify(deltaLog: DeltaLog, lastConsumedVersion: Long): BatchVerdict =
    classify(deltaLog.update(), lastConsumedVersion)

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

  /** Whether the table's rows at its latest version equal its rows at `version`: every later
    * commit changes no rows, counting from the last RESTORE back to `version` when there is one.
    * Unreadable history answers `false`.
    *
    * @param spark           active session
    * @param tableNameOrPath table name or Delta path
    * @param version         committed version the rows are compared with
    */
  def rowsUnchangedSince(spark: SparkSession, tableNameOrPath: String, version: Long): Boolean = {
    val deltaLog = deltaLogFor(spark, tableNameOrPath)
    unchangedSuffixStart(deltaLog, version, deltaLog.update().version).isDefined
  }

  // The suffix starts at the recorded version or the last RESTORE back to it.
  private[spark] def unchangedSuffixStart(deltaLog: DeltaLog, version: Long, latest: Long): Option[Long] = {
    if (latest < version) return None
    if (latest == version) return Some(version)
    val commits = deltaLog
      .getChanges(version + 1L, failOnDataLoss = false)
      .takeWhile(_._1 <= latest)
      .map { case (commitVersion, actions) => commitVersion -> actions.toVector }
      .toVector
    if (commits.map(_._1) != (version + 1L to latest)) return None
    val restored = commits.lastIndexWhere { case (_, actions) => restoresTo(actions, version) }
    if (commits.drop(restored + 1).forall { case (_, actions) => classifyCommit(actions) == Noop })
      Some(if (restored < 0) version else commits(restored)._1)
    else None
  }

  private def restoresTo(actions: Seq[Action], version: Long): Boolean =
    actions.collectFirst { case info: CommitInfo => info }.exists { info =>
      info.operation.trim.equalsIgnoreCase("RESTORE") &&
      info.operationParameters
        .get("version")
        .map(normalizeParameter)
        .flatMap(value => scala.util.Try(value.toLong).toOption)
        .contains(version)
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

  private[common] def classifyCommit(actions: Seq[Action]): BatchVerdict = {
    val commitInfo = actions.collectFirst { case info: CommitInfo => info }
    val operation  = commitInfo.map(_.operation).getOrElse("").trim.toUpperCase
    val parameters = commitInfo.map(_.operationParameters).getOrElse(Map.empty[String, String])

    if (isReplace(operation, parameters)) {
      // A recompute can be stored as a plain WRITE Overwrite even when
      // Delta carries the row changes. Only admit our CDF writer's data-only
      // transactions; the consumer separately checks CDF file availability.
      val signedRefreshWrite =
        operation == "WRITE" &&
          commitInfo.flatMap(_.userMetadata).exists(tag => tag == WindowCdfCommit || tag == FullRecomputeCdfCommit) &&
          !actions.exists {
            case _: Metadata | _: Protocol => true
            case _                         => false
          }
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
    hasNoDataChange(actions) && (isKnownNoopOperation(operation) || hasNoFileActions(actions))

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
    operation == "OPTIMIZE" || operation == "VACUUM START" || operation == "VACUUM END" || operation.contains(
      "TBLPROPERTIES"
    )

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
