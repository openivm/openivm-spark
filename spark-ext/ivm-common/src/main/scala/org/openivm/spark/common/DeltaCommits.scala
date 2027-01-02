package org.openivm.spark.common

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.FileStatus
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.Action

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

    /** [[commits]] through version `end`. */
    def commits(start: Long, end: Long): Iterator[(Long, Seq[Action])] =
      if (StatementSnapshots.remembers)
        read(
          log,
          StatementSnapshots.commitFiles(log, start, failOnDataLoss = false, Some(end)).takeWhile(_._1 <= end)
        )
      else log.getChanges(start, failOnDataLoss = false).takeWhile(_._1 <= end)
  }

  /** The actions of each of `files`, commits of `log` as a listing names them, in order. */
  def actions(log: DeltaLog, files: Iterator[(Long, FileStatus)], conf: Configuration): Iterator[(Long, Seq[Action])] =
    if (StatementSnapshots.remembers) read(log, files)
    else files.map { case (version, file) => version -> log.store.read(file.getPath, conf).map(Action.fromJson) }

  // Parsed, a commit takes about twice the bytes of its file.
  private def start(log: DeltaLog, file: FileStatus, conf: => Configuration): LookupCache.Lookup[Vector[Action]] = {
    val (commit, kept) = LookupCache.once(LookupCache.key(file), 2L * file.getLen + 1024L) {
      log.store.read(file, conf).map(Action.fromJson).toVector
    }
    StatementSnapshots.count(if (kept) "commits_kept" else "commits_read")
    commit
  }

  /** Reads `files` with up to [[Ahead]] reads at a time. A failure of the listing or of a read surfaces at the commit
    * it concerns, as it does when each commit is read when it is asked for.
    */
  private def read(log: DeltaLog, files: Iterator[(Long, FileStatus)]): Iterator[(Long, Seq[Action])] =
    new Iterator[(Long, Seq[Action])] {
      private lazy val conf = log.newDeltaHadoopConf()
      private val pending   = mutable.Queue.empty[Try[(Long, FileStatus, LookupCache.Lookup[Vector[Action]])]]
      private var listed    = false

      private def fill(): Unit =
        while (!listed && pending.size < Ahead)
          Try(if (files.hasNext) Some(files.next()) else None) match {
            case Success(Some((version, file))) => pending += Success((version, file, start(log, file, conf)))
            case Success(None)                  => listed = true
            case Failure(failure) =>
              listed = true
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
