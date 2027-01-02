package org.openivm.spark.common

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.FileStatus
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.Action

import java.io.IOException

import scala.collection.mutable
import scala.util.{Failure, Success, Try}

/** The commits of Delta logs, each read once per driver in a statement that uses the [[LookupCache]].
  *
  * A finished commit never changes, but every step of a refresh that looks at a range of commits reads their files
  * again, one after the other: on object storage two round trips per commit and step, for hundreds of commits a day.
  */
private[spark] object DeltaCommits {

  // How many commits past the one asked for are read at the same time.
  private def Ahead: Int = FeatureGate.LookupCacheThreads

  implicit final class Commits(private val log: DeltaLog) extends AnyVal {

    /** `log.getChanges(start, failOnDataLoss)`, over the commit files that [[StatementSnapshots.commitFiles]] lists. */
    def commits(start: Long, failOnDataLoss: Boolean = false): Iterator[(Long, Seq[Action])] =
      if (StatementSnapshots.remembers) read(log, StatementSnapshots.commitFiles(log, start, failOnDataLoss))
      else log.getChanges(start, failOnDataLoss = failOnDataLoss)

    /** [[commits]] through version `end`. A range that the listing does not hold whole is left to Delta. */
    def commits(start: Long, end: Long): Iterator[(Long, Seq[Action])] =
      listed(start, end).getOrElse(log.getChanges(start, failOnDataLoss = false).takeWhile(_._1 <= end))

    /** The commits from `start` through `end` with the [[LookupCache]], or None without it and unless the log lists each
      * of them.
      */
    def listed(start: Long, end: Long): Option[Iterator[(Long, Seq[Action])]] =
      if (!StatementSnapshots.remembers) None
      else {
        val files = StatementSnapshots.commitFiles(log, start, failOnDataLoss = false).takeWhile(_._1 <= end).toVector
        if (files.map(_._1) == (start to end)) Some(read(log, files.iterator)) else None
      }

    /** The commits in `files`, which a snapshot of the log lists, each as [[commits]] reads it. */
    def contents(files: Seq[(Long, FileStatus)]): Iterator[Seq[Action]] =
      if (StatementSnapshots.remembers) read(log, files.iterator).map(_._2)
      else {
        val conf = log.newDeltaHadoopConf()
        files.iterator.map { case (_, file) => log.store.read(file, conf).map(Action.fromJson) }
      }
  }

  // Parsed, a commit takes about twice the bytes of its file. Without an ETag its content counts for its listing only.
  private def start(log: DeltaLog, file: FileStatus, conf: => Configuration): LookupCache.Lookup[Vector[Action]] = {
    val (commit, kept) = LookupCache.key(file) match {
      case Some(key) => LookupCache.once(key, 2L * file.getLen + 1024L)(content(log, file, key, conf))
      case None =>
        StatementSnapshots.listedOnce(file) {
          LookupCache.start(SparkSession.active)(log.store.read(file, conf).map(Action.fromJson).toVector)
        }
    }
    StatementSnapshots.count(if (kept) "commits_kept" else "commits_read")
    commit
  }

  // An ETag names one content and is never used again, so what was read while the path had `key`'s is that content.
  private def content(
      log: DeltaLog,
      file: FileStatus,
      key: LookupCache.FileKey,
      conf: Configuration
  ): Vector[Action] = {
    val actions = log.store.read(file, conf).map(Action.fromJson).toVector
    val now     = file.getPath.getFileSystem(conf).getFileStatus(file.getPath)
    if (!LookupCache.key(now).exists(read => read.etag == key.etag && read.length == key.length))
      throw new IOException(s"${file.getPath} changed while it was read")
    actions
  }

  /** Reads `files` with up to [[Ahead]] reads at a time. A failure of the listing or of a read surfaces at the commit
    * it concerns, as it does when each commit is read when it is asked for.
    */
  private def read(log: DeltaLog, files: Iterator[(Long, FileStatus)]): Iterator[(Long, Seq[Action])] =
    new Iterator[(Long, Seq[Action])] {
      private lazy val conf = log.newDeltaHadoopConf()
      private val pending   = mutable.Queue.empty[Try[(Long, FileStatus, LookupCache.Lookup[Vector[Action]])]]
      private var ended     = false

      private def fill(): Unit =
        while (!ended && pending.size < Ahead)
          Try(if (files.hasNext) Some(files.next()) else None) match {
            case Success(Some((version, file))) => pending += Success((version, file, start(log, file, conf)))
            case Success(None)                  => ended = true
            case Failure(failure) =>
              ended = true
              pending += Failure(failure)
          }

      override def hasNext: Boolean = {
        fill()
        pending.nonEmpty
      }

      override def next(): (Long, Seq[Action]) = {
        fill()
        if (pending.isEmpty) throw new NoSuchElementException("next on empty iterator")
        val (version, file, actions) = pending.dequeue().get
        // What failed ahead of its use is read again, and fails, here.
        version -> actions.answer().getOrElse(log.store.read(file, conf).map(Action.fromJson))
      }
    }
}
