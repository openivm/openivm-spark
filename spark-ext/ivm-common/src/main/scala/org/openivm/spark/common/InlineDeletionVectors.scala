package org.openivm.spark.common

import java.sql.Timestamp

import org.apache.spark.internal.Logging
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{
  Action,
  AddCDCFile,
  AddFile,
  CommitInfo,
  DeletionVectorDescriptor,
  RemoveFile
}
import org.apache.spark.sql.delta.util.FileNames
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.types.TimestampType

/** Delta's change-feed reader passes the rows by which a commit changed a file's stored deletion vector as an inline
  * deletion vector, encoded with Java's `writeUTF`, which holds at most 65,535 bytes. A commit that changes one file's
  * vector by more than that can't be read (delta-io/delta#5662). A commit whose inline vector could reach the limit is
  * replayed from its files instead: the rows of each file it removed against those of each file it added, both under
  * their stored deletion vectors, an exact bag of deletes and inserts, stamped with the commit timestamp Delta's reader
  * gives the commit.
  */
object InlineDeletionVectors extends Logging {

  /** The largest inline deletion vector, in encoded bytes, that a change-feed read may ask Delta to write. */
  val LimitKey: String = "spark.openivm.cdf.inlineDeletionVectorBytes"

  // Below 65,535 by the room the bitmap's headers can take, and above what a file of six containers can reach.
  private val DefaultLimit = 62000L

  private val ContainerRows  = 65536L
  private val ContainerBytes = 8192L

  def limit(spark: SparkSession): Long =
    spark.conf.getOption(LimitKey).map(_.trim.toLong).filter(_ > 0L).getOrElse(DefaultLimit)

  /** At most the encoded bytes of the inline deletion vector Delta's change-feed reader writes for a file re-added as
    * `added` after the commit removed it with the vector `removed`. Only a change from one stored vector to another is
    * passed inline. A file's vector only grows, and a restore returns it to an earlier state, so of two of its vectors
    * one holds the other and the inline vector marks as many rows as their cardinalities differ by. Each 65,536-row
    * container takes two bytes a row up to 8 KB, plus its header, and Z85 encodes four bytes as five. Without row
    * statistics every row may be in its own container.
    */
  private[spark] def inlineBytes(removed: DeletionVectorDescriptor, added: AddFile): Long =
    if (removed == null || added.deletionVector == null) 0L
    else {
      val changed = math.abs(added.deletionVector.cardinality - removed.cardinality)
      val containers =
        added.numPhysicalRecords.fold(changed)(rows => math.min(changed, (rows + ContainerRows - 1L) / ContainerRows))
      if (changed == 0L) 0L
      else (math.min(2L * changed, ContainerBytes * containers) + 8L * containers + 64L) * 5L / 4L
    }

  /** Whether Delta's change-feed reader would write an inline deletion vector over `limit` bytes for a commit without
    * change files that removed the files at the paths of `removed`, with their deletion vectors, and added `added`.
    */
  private[spark] def atRisk(
      removed: Seq[(String, DeletionVectorDescriptor)],
      added: Seq[AddFile],
      limit: Long
  ): Boolean = {
    val before = removed.toMap
    added.exists(file => before.get(file.path).exists(inlineBytes(_, file) > limit))
  }

  private def atRisk(actions: Seq[Action], limit: Long): Boolean =
    !actions.exists(_.isInstanceOf[AddCDCFile]) &&
      atRisk(
        actions.collect { case file: RemoveFile if file.dataChange => file.path -> file.deletionVector },
        actions.collect { case file: AddFile if file.dataChange => file },
        limit
      )

  /** The versions in (`startExclusive`, `endInclusive`] of `log` that Delta's change-feed reader can't read. */
  def versions(log: DeltaLog, startExclusive: Long, endInclusive: Long, limit: Long): Vector[Long] =
    if (endInclusive <= startExclusive) Vector.empty
    else
      commits(log, startExclusive, endInclusive).collect {
        case (version, actions) if atRisk(actions, limit) => version
      }.toVector

  /** The actions of each commit of `log` in (`startExclusive`, `endInclusive`], read from the commit files of the
    * snapshot `log` last loaded when it holds them all, so checking a range neither lists nor updates the log. A range
    * that snapshot doesn't hold, such as one before its checkpoint, is read from the log.
    */
  private def commits(log: DeltaLog, startExclusive: Long, endInclusive: Long): Iterator[(Long, Seq[Action])] = {
    val files = log.unsafeVolatileSnapshot.logSegment.deltas
      .map(_.getPath)
      .filter(FileNames.isDeltaFile)
      .map(path => FileNames.deltaVersion(path) -> path)
      .filter { case (version, _) => version > startExclusive && version <= endInclusive }
      .sortBy(_._1)
    if (files.map(_._1) == (startExclusive + 1L to endInclusive)) {
      val conf = log.newDeltaHadoopConf()
      files.iterator.map { case (version, path) => version -> log.store.read(path, conf).map(Action.fromJson) }
    } else log.getChanges(startExclusive + 1L, failOnDataLoss = false).takeWhile(_._1 <= endInclusive)
  }

  /** The rows by which `version` of `log` changed, read from its files: each file it removed under its stored deletion
    * vector against each file it added under its own. A commit with a changed file is never a whole-table overwrite.
    */
  private def replay(spark: SparkSession, log: DeltaLog, version: Long): DataFrame = {
    val tableId = StatementSnapshots.at(log, version - 1L).metadata.id
    val plan    = DeltaSourceChanges.plan(log, tableId, version - 1L, version, "log", skip = false, managed = false)
    require(plan.overwrites.isEmpty, s"Version $version of ${log.dataPath} overwrites the whole table")
    plan.read(spark)
  }

  /** `rows`, the replay of `version` of `log`, stamped with the commit timestamp Delta's change-feed reader gives it. */
  private[spark] def stamped(spark: SparkSession, log: DeltaLog, version: Long, rows: DataFrame): DataFrame = {
    val inCommit = commits(log, version - 1L, version).take(1).toList match {
      case (`version`, actions) :: Nil =>
        actions.collectFirst { case info: CommitInfo => info.inCommitTimestamp }.flatten
      case _ => None
    }
    val timestamp: Timestamp = DeltaHistoryCompat.changeFeedTimestamp(spark, log, version, inCommit)
    rows.withColumn("_commit_timestamp", lit(timestamp).cast(TimestampType))
  }

  /** The change feed of `log` in (`startExclusive`, `endInclusive`], read by `feed` over inclusive version ranges, but
    * each commit Delta's reader can't read replayed from its files, with the columns `feed` reads.
    */
  def read(spark: SparkSession, log: DeltaLog, startExclusive: Long, endInclusive: Long)(
      feed: (Long, Long) => DataFrame
  ): DataFrame = {
    val replayed = versions(log, startExclusive, endInclusive, limit(spark))
    if (replayed.isEmpty) feed(startExclusive + 1L, endInclusive)
    else {
      logInfo(
        s"[openivm] change feed of ${log.dataPath} replays versions ${replayed.mkString(",")} from their files: their " +
          "deletion vectors outgrow what Delta's change-feed reader can pass inline (delta-io/delta#5662)"
      )
      val parts = Vector.newBuilder[Either[DataFrame, DataFrame]]
      var next  = startExclusive + 1L
      replayed.foreach { version =>
        if (version > next) parts += Left(feed(next, version - 1L))
        parts += Right(stamped(spark, log, version, replay(spark, log, version)))
        next = version + 1L
      }
      if (next <= endInclusive) parts += Left(feed(next, endInclusive))
      val all     = parts.result()
      val columns = all.collectFirst { case Left(fed) => fed.columns.toSeq }
      all
        .map {
          case Left(fed) => fed
          case Right(replay) =>
            columns.fold(replay)(names => replay.select(names.map(n => col(s"`${n.replace("`", "``")}`")): _*))
        }
        .reduce(_.unionByName(_))
    }
  }

  /** [[read]] of the change-feed range that the read `options` name on `log`, ending at `end` when they leave it open. */
  def read(spark: SparkSession, log: DeltaLog, options: Map[String, String], end: => Long)(
      feed: Map[String, String] => DataFrame
  ): DataFrame = {
    def number(key: String) = options.get(key).flatMap(value => scala.util.Try(value.trim.toLong).toOption)
    number("startingVersion") match {
      case Some(first) =>
        val last = number("endingVersion").getOrElse(end)
        read(spark, log, first - 1L, last)((from, to) =>
          feed(options + ("startingVersion" -> from.toString) + ("endingVersion" -> to.toString))
        )
      case None => feed(options)
    }
  }
}
