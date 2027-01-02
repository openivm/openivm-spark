package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, Snapshot}
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.openivm.spark.analyzer.DeltaWriteTransactions
import org.openivm.spark.common.{
  ChangeFeedMode,
  DeltaSourceChanges,
  DeltaSourcePolicy,
  MvCatalog,
  MvMetadata,
  StatementSnapshots
}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync

import java.util.ConcurrentModificationException
import scala.util.Try

/** Keeps a driver whose writer lease another driver took over from changing a view behind the new holder (#844).
  *
  * The lease refuses such a driver's next command and publication, but not the commit of a Delta transaction it already
  * opened. That commit could still land after the new holder found nothing to do for the view. So a takeover reaches
  * the table too: the new holder's first refresh of the view commits it as a table property before it reads the view's
  * state. Delta fails every open transaction on a table whose properties changed, in any release of OpenIVM, and a
  * transaction opened later finds the lease gone ([[guarded]]).
  */
private[commands] object WriterTakeover {
  private val MaxAttempts = 10

  /** Runs a command whose write transactions each confirm the writer lease once they have read their table. */
  def guarded[A](spark: SparkSession)(body: => A): A = OpenIvmStateSync.writingTables {
    try
      DeltaWriteTransactions.preparing { txn =>
        OpenIvmStateSync.beforeTableWrite(spark)
        txn
      }(body)
    catch {
      case conflict: ConcurrentModificationException =>
        OpenIvmStateSync.checkWriterAfterWriteFailure(spark)
        throw conflict
    }
  }

  /** Fences the table of `meta` (see [[fenceTable]]), before a refresh of the view reads its state.
    *
    * @return `meta`, recorded at the fencing commit when that directly follows the version `meta` records
    */
  def fence(spark: SparkSession, meta: MvMetadata): MvMetadata =
    fenceTable(spark, meta.location, meta.properties.get(MvMetadata.TargetDeltaTableIdKey))
      .filter(_ == meta.lastVersion + 1L && ChangeFeedMode.fromSession(spark) == ChangeFeedMode.Cdf)
      .fold(meta)(recordedAt(spark, meta, _))

  /** Commits the newest takeover of the writer lease to the Delta table at `location`, unless the table already carries
    * it, was created after it or has another ID than `tableId`.
    *
    * @return the version of that commit
    */
  def fenceTable(spark: SparkSession, location: String, tableId: Option[String]): Option[Long] =
    OpenIvmStateSync.writerTakeover(spark).flatMap { takeover =>
      val log = DeltaLog.forTable(spark, new Path(location))
      val at  = takeover.takeWhile(_ != '-').toLong
      def open(head: Snapshot): Boolean =
        head.version >= 0L && tableId.forall(_ == head.metadata.id) &&
          !head.metadata.configuration.get(DeltaSourceChanges.WriterTakeover).contains(takeover) &&
          !head.metadata.createdTime.exists(_ > at)
      var head     = StatementSnapshots.latest(log)
      var attempts = 0
      var fenced   = Option.empty[Long]
      while (fenced.isEmpty && open(head))
        try fenced = Some(commit(spark, head, takeover))
        catch {
          // Another writer changed the table's properties meanwhile, as Fabric's own V-Order setting does.
          case _: ConcurrentModificationException if attempts < MaxAttempts =>
            attempts += 1
            head = log.update()
        }
      fenced
    }

  private def commit(spark: SparkSession, head: Snapshot, takeover: String): Long = {
    val property = Map(DeltaSourceChanges.WriterTakeover -> takeover)
    SparkSessionAccess.withActiveSession(spark) {
      head.deltaLog.withNewTransaction(None, Some(head)) { txn =>
        txn.updateMetadata(head.metadata.copy(configuration = head.metadata.configuration ++ property))
        txn.commit(Nil, DeltaOperations.SetTableProperties(property))
      }
    }
  }
  // The commit keeps the view's rows, so what OpenIVM recorded for the version before it holds for it too.
  private def recordedAt(spark: SparkSession, meta: MvMetadata, version: Long): MvMetadata = {
    val snapshots = Seq(FullSourceSnapshot.Key, RollingSetAppend.Property, StatementClockProjection.Property)
      .flatMap(key => meta.properties.get(key).map(key -> _))
      .flatMap { case (key, stored) => Try(key -> FullSourceSnapshot.decode(stored)).toOption }
      .collect { case (key, (meta.lastVersion, sources)) => key -> FullSourceSnapshot.encode(version, sources) }
    val history =
      if (meta.properties.contains(DeltaSourcePolicy.Property)) Map.empty[String, String]
      else SourceHistory.recordTarget(spark, meta, version)
    MvCatalog.advanceStoredWithCdfWatermarks(spark, meta.name, version, Map.empty, history ++ snapshots)
    meta.copy(lastVersion = version, properties = meta.properties ++ history ++ snapshots)
  }
}
