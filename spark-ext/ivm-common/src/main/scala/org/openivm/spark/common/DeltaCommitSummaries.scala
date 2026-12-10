package org.openivm.spark.common

import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{Action, AddCDCFile, AddFile, RemoveFile}

import java.util.concurrent.atomic.AtomicLong

/** What refresh planning needs from each commit of a source's Delta log: the commit's
  * [[BatchVerdict]] and the bytes a change feed reads for it.
  *
  * Commit classification and change-feed sizing read the same version range. A committed
  * version never changes, so each summary is kept per table id and version (at most 65536), and
  * the log is read only for a range with a version not seen before.
  */
private[spark] object DeltaCommitSummaries {

  /** @param changeFeedBytes bytes a change feed reads for the commit; None when a removed file has no size */
  final case class Summary(verdict: BatchVerdict, changeFeedBytes: Option[Long])

  private val MaxEntries = 65536

  private val summaries =
    new java.util.LinkedHashMap[(String, Long), Summary](1024, 0.75f, true) {
      override def removeEldestEntry(eldest: java.util.Map.Entry[(String, Long), Summary]): Boolean =
        size() > MaxEntries
    }

  private val reads = new AtomicLong

  /** Number of times a commit range was read from a Delta log. */
  def logReads: Long = reads.get()

  /** Bytes a change feed reads for a commit: its change-data files when it wrote any, else the data
    * files it added and removed.
    */
  private[common] def changeFeedBytes(actions: Seq[Action]): Option[Long] = {
    val cdc = actions.collect { case f: AddCDCFile => f.size }
    if (cdc.nonEmpty) Some(cdc.sum)
    else {
      val added   = actions.collect { case f: AddFile if f.dataChange => f.size }.sum
      val removed = actions.collect { case f: RemoveFile if f.dataChange => f.size }
      if (removed.forall(_.isDefined)) Some(added + removed.flatten.sum) else None
    }
  }

  /** Summaries of the commits of `log` from `start` to `end`, both inclusive, in version order.
    * Versions missing from the log are missing from the result.
    *
    * @param tableId the table's metadata id; a table recreated at the same path gets a new one
    */
  def range(log: DeltaLog, tableId: String, start: Long, end: Long): Vector[(Long, Summary)] = {
    val known = summaries.synchronized {
      (start to end).iterator.map(version => version -> summaries.get((tableId, version))).toVector
    }
    if (known.forall(_._2 != null)) known
    else {
      reads.incrementAndGet()
      summarizeAndRemember(tableId, log.getChanges(start, failOnDataLoss = false).takeWhile(_._1 <= end))
    }
  }

  /** Reuse a log walk already performed by change-feed availability checks. */
  private[common] def summarizeAndRemember(
      tableId: String,
      commits: Iterator[(Long, Seq[Action])]
  ): Vector[(Long, Summary)] = {
    val read = commits.map { case (version, actions) =>
      version -> Summary(DeltaCommitClassifier.classifyCommit(actions), changeFeedBytes(actions))
    }.toVector
    summaries.synchronized(read.foreach { case (version, summary) => summaries.put((tableId, version), summary) })
    read
  }
}
