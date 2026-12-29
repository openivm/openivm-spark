package org.openivm.spark.common

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}

import scala.collection.mutable

/** One look for new commits of each Delta table per statement.
  *
  * Reading a table's latest snapshot lists its `_delta_log`, a remote round trip on object storage. A statement reads
  * each input many times: to classify the definition, measure its clock window, bind its reads and check identities.
  * While a statement runs on this thread, [[latest]] lists a table's log only when no snapshot of it has been loaded
  * since the statement began or last took a lock, whether by an earlier read, an analysis or a commit, and otherwise
  * returns that snapshot. A lock serializes the statement with the writers it excludes, so a snapshot loaded before
  * the lock never stands in for one after it. Outside a statement every read lists.
  */
object StatementSnapshots {
  private final class Scope(var since: Long, val scansLatest: Boolean) {
    val plans           = mutable.ArrayBuffer.empty[(SparkSession, String, LogicalPlan)]
    val versions        = mutable.Map.empty[(String, Long), Snapshot]
    val cdfMetadataFrom = mutable.Map.empty[Snapshot, Long]
  }

  private val scope = new ThreadLocal[Scope]

  /** Runs `body` as one statement, or as part of the statement this thread is already running. */
  def apply[T](body: => T): T = statement(scansLatest = false)(body)

  /** Runs `body` as one statement that plans a scan of each input's latest snapshot, as a CREATE does to write its
    * view, or as part of the statement this thread is already running. Spark's statistics of such a scan are Delta's
    * size of the snapshot, which aggregates the snapshot's state when no checksum records it.
    */
  def scanningLatest[T](body: => T): T = statement(scansLatest = true)(body)

  /** Whether the statement running on this thread plans a scan of each input's latest snapshot. */
  def scansLatest: Boolean = Option(scope.get).exists(_.scansLatest)

  private def statement[T](scansLatest: Boolean)(body: => T): T =
    if (scope.get != null) body
    else {
      scope.set(new Scope(System.currentTimeMillis(), scansLatest))
      try body
      finally scope.remove()
    }

  /** Marks a lock just taken: the reads that follow look for commits again, even one that a read in the same
    * millisecond, before the lock, missed.
    */
  def locked(): Unit = Option(scope.get).foreach { current =>
    current.since = System.currentTimeMillis() + 1L
    current.plans.clear()
    current.cdfMetadataFrom.clear()
  }

  /** The checked CDF interval through `head` contained no metadata change. Delta's CDF reader needs only the
    * starting metadata, never the starting rows. This witness must not be used by ordinary time travel.
    */
  private[common] def rememberCdfMetadata(head: Snapshot, first: Long): Unit =
    Option(scope.get).foreach { current =>
      current.cdfMetadataFrom.update(head, math.min(first, current.cdfMetadataFrom.getOrElse(head, first)))
    }

  private[common] def hasCdfMetadata(head: Snapshot, start: Long): Boolean =
    start <= head.version && Option(scope.get).flatMap(_.cdfMetadataFrom.get(head)).exists(_ <= start)

  /** `log`'s latest snapshot, as the running statement sees it. */
  def latest(log: DeltaLog): Snapshot = {
    val snapshot =
      Option(scope.get).fold(log.update())(current => log.update(checkIfUpdatedSinceTs = Some(current.since)))
    afterReadForTesting(log)
    snapshot
  }

  /** `log`'s snapshot at `version`, loaded once per statement. A committed version never changes, so every step of a
    * statement that reads it, before or after a lock, shares one snapshot and one replay of its log. Without Delta
    * checksums each replay is a Spark job. Outside a statement every read loads the version again.
    */
  def at(log: DeltaLog, version: Long): Snapshot =
    Option(scope.get).fold(log.getSnapshotAt(version)) { current =>
      val loaded = log.unsafeVolatileSnapshot
      if (loaded.version == version) loaded
      else current.versions.getOrElseUpdate((log.dataPath.toString, version), log.getSnapshotAt(version))
    }

  /** Called with each log [[latest]] read, after the read. Tests stage a concurrent writer there, at the point where a
    * statement has looked at a table whether or not that look listed its log.
    */
  @volatile private[spark] var afterReadForTesting: DeltaLog => Unit = (_: DeltaLog) => ()

  /** `sql` as `spark` analyzes it. Each analysis resolves every Delta input again, which lists its log, so a statement
    * analyzes one text once in a session until it takes a lock.
    */
  def analyzed(spark: SparkSession, sql: String): LogicalPlan =
    Option(scope.get).fold(spark.sql(sql).queryExecution.analyzed) { current =>
      current.plans.collectFirst { case (session, text, plan) if (session eq spark) && text == sql => plan }.getOrElse {
        val plan = spark.sql(sql).queryExecution.analyzed
        current.plans += ((spark, sql, plan))
        plan
      }
    }
}
