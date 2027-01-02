package org.openivm.spark.common

import java.net.URI
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.regex.{Matcher, Pattern}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.delta.{DeltaConfigs, DeltaLog, Snapshot}
import org.apache.spark.sql.delta.actions.{AddFile, DeletionVectorDescriptor, RemoveFile}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.DeltaCommits._

import scala.collection.mutable
import scala.util.control.NonFatal

/** A version a refresh recorded as the latest of a table before writing it, which the refresh can no longer read. */
private[spark] final class RefreshStartUnavailableException(
    val view: String,
    val location: String,
    val version: Long,
    detail: String,
    cause: Throwable
) extends IllegalStateException(
      s"Cannot finish refreshing $view: $location at version $version, its latest version when this refresh " +
        s"started, cannot be read ($detail). Refresh the view again under REFRESH POLICY AUTO, which rebuilds it " +
        "from its sources if this refresh already wrote it; INCREMENTAL STRICT refuses that rebuild.",
      cause
    )

/** Latest snapshots of the tables a refresh writes, recorded before it writes them.
  *
  * A refresh reads the rows it started from after it has written newer versions: the old side of a signed
  * cascade delta, or a pre-refresh pin in its own program. Once a version is not the latest, Delta 4.2 refuses
  * `VERSION AS OF` and `versionAsOf` reads of it when its commit is older than
  * `delta.deletedFileRetentionDuration`, with or without maintenance in between. A recorded version was the
  * latest during this refresh, so its files were live then, and VACUUM keeps a file a later commit retires for
  * that retention. Reads of a recorded version bind its snapshot directly, after checking that every file later
  * commits retired still exists. A checkpoint of this refresh's own commit lets log cleanup delete the log files a
  * snapshot is read from once they are older than `delta.logRetentionDuration`, so such a snapshot's files are listed
  * before the refresh writes. Any other version keeps Delta's time travel and its checks.
  */
private[spark] final class RefreshStartHeads(spark: SparkSession, view: String) {
  private val heads    = mutable.LinkedHashMap.empty[(String, Long), Snapshot]
  private val views    = mutable.Map.empty[(String, Long), String]
  private val verified = mutable.Map.empty[(String, Long), Long]
  private val listed   = mutable.Map.empty[(String, Long), Seq[AddFile]]

  /** The latest snapshot of `location`, recorded for reads after this refresh writes `location`. */
  def head(location: String): Snapshot = synchronized {
    val latest = DeltaTableVersion.requireSnapshot(spark, location)
    heads.getOrElseUpdate(
      location -> latest.version, {
        if (RefreshStartHeads.expiring(latest)) listed(location -> latest.version) = latest.allFiles.collect().toSeq
        latest
      }
    )
  }

  def latest(location: String): Long = head(location).version

  /** The rows of `location` at `version`, when this refresh recorded that version as the latest. */
  def rows(location: String, version: Long): Option[DataFrame] = synchronized {
    heads
      .get(location -> version)
      .map(snapshot =>
        readable(location, snapshot)(RefreshStartHeads.frame(spark, snapshot, listed.get(location -> version)))
      )
  }

  /** `sql` with each recorded `delta.`location` VERSION AS OF version` relation read from its snapshot. */
  def bind(sql: String): String = synchronized {
    heads.foldLeft(sql) { case (text, (key @ (location, version), snapshot)) =>
      val relation = RefreshStartHeads.relation(location, version).matcher(text)
      if (!relation.find()) text
      else {
        val name = readable(location, snapshot) {
          views.getOrElseUpdate(
            key, {
              val created = s"openivm_refresh_start_${UUID.randomUUID().toString.replace("-", "")}"
              RefreshStartHeads.frame(spark, snapshot, listed.get(key)).createOrReplaceTempView(created)
              created
            }
          )
        }
        relation.replaceAll(Matcher.quoteReplacement(s"`$name`"))
      }
    }
  }

  def release(): Unit = synchronized {
    views.values.foreach { name =>
      try TempViewSql.dropPrivateView(spark, name)
      catch { case NonFatal(_) => () }
    }
    views.clear()
  }

  private def readable[A](location: String, snapshot: Snapshot)(read: => A): A =
    try {
      verify(location, snapshot)
      read
    } catch {
      case refused: RefreshStartUnavailableException => throw refused
      case NonFatal(error) =>
        val detail = Option(error.getMessage).getOrElse("").split('\n').headOption.getOrElse("")
        throw new RefreshStartUnavailableException(
          view,
          location,
          snapshot.version,
          s"${error.getClass.getSimpleName}: $detail",
          error
        )
    }

  // A shorter VACUUM retention, with its safety check disabled, can delete retired files sooner.
  private def verify(location: String, snapshot: Snapshot): Unit = {
    val log    = snapshot.deltaLog
    val latest = log.update()
    if (!verified.get(location -> snapshot.version).contains(latest.version)) {
      if (latest.metadata.id != snapshot.metadata.id)
        throw new RefreshStartUnavailableException(view, location, snapshot.version, "the table was replaced", null)
      val (missing, retired) = RefreshStartHeads.missingRetired(log, snapshot.version, latest.version)
      if (missing.nonEmpty)
        throw new RefreshStartUnavailableException(
          view,
          location,
          snapshot.version,
          s"${missing.size} of the $retired files later commits retired no longer exist, e.g. ${missing.head}",
          null
        )
      verified(location -> snapshot.version) = latest.version
    }
  }
}

private[spark] object RefreshStartHeads {

  private def relation(location: String, version: Long): Pattern =
    Pattern.compile(
      "(?i:delta)\\.`" + Pattern.quote(location.replace("`", "``")) + "`(?i:\\s+VERSION\\s+AS\\s+OF\\s+)" +
        version + "(?![0-9])"
    )

  // The relation Delta's time travel builds for `snapshot`, without its deleted-file retention check, or one over its
  // files as listed before the refresh wrote.
  private def frame(spark: SparkSession, snapshot: Snapshot, files: Option[Seq[AddFile]]): DataFrame =
    files.fold(
      StreamingDatasetAccess.ofRows(
        spark,
        LogicalRelation(snapshot.deltaLog.createRelation(Nil, Some(snapshot), None, true))
      )
    )(snapshot.deltaLog.createDataFrame(snapshot, _))

  /** The rows of `snapshot`, read without Delta's deleted-file retention check. */
  private[spark] def read(spark: SparkSession, snapshot: Snapshot): DataFrame = frame(spark, snapshot, None)

  /** The files of `version` that commits up to `latest` retired and that no longer exist, and how many they retired. */
  private[spark] def missingRetired(log: DeltaLog, version: Long, latest: Long): (Seq[Path], Int) = {
    val commits =
      if (latest <= version) Vector.empty
      else log.commits(version + 1L, failOnDataLoss = true).takeWhile(_._1 <= latest).map(_._2).toVector
    val added = commits.flatMap(_.collect { case add: AddFile => add.path }).toSet
    val retired = commits
      .flatMap(_.collect { case remove: RemoveFile => remove })
      .flatMap { remove =>
        val data = if (added.contains(remove.path)) Nil else Seq(absolute(log.dataPath, remove.path))
        data ++ Option(remove.deletionVector)
          .filter(_.storageType != DeletionVectorDescriptor.INLINE_DV_MARKER)
          .map(_.absolutePath(log.dataPath))
      }
      .distinct
    (CdfChangeAvailability.missingFiles(retired, log.newDeltaHadoopConf()), retired.size)
  }

  private def absolute(dataPath: Path, path: String): Path = {
    val parsed = new Path(new URI(path))
    if (parsed.isAbsolute) parsed else new Path(dataPath, parsed)
  }

  /** Whether log cleanup can delete a log file `snapshot` is read from while a refresh writes its table: whether one
    * is older than the table's `delta.logRetentionDuration`, give or take a day.
    */
  private[spark] def expiring(snapshot: Snapshot): Boolean = {
    val metadata = snapshot.metadata
    DeltaConfigs.ENABLE_EXPIRED_LOG_CLEANUP.fromMetaData(metadata) && {
      val segment   = snapshot.logSegment
      val written   = (segment.deltas ++ segment.checkpointProvider.topLevelFiles).map(_.getModificationTime)
      val retention = DeltaConfigs.getMilliSeconds(DeltaConfigs.LOG_RETENTION.fromMetaData(metadata))
      written.nonEmpty && written.min < System.currentTimeMillis() - retention + TimeUnit.DAYS.toMillis(1)
    }
  }
}
