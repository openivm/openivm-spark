package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations, Snapshot}
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.openivm.spark.analyzer.DeltaWriteTransactions
import org.openivm.spark.common.{ChangeFeedMode, DeltaSourceChanges, DeltaSourcePolicy, MvCatalog, MvMetadata}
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
private[commands] object WriterTakeover extends Logging {
  private val MaxAttempts = 10

  /** Runs a command whose write transactions each confirm the writer lease once they have read their table. */
  def guarded[A](spark: SparkSession)(body: => A): A = OpenIvmStateSync.writingTables {
    try DeltaWriteTransactions.watching(_ => OpenIvmStateSync.beforeTableWrite(spark))(body)
    catch {
      case conflict: ConcurrentModificationException =>
        OpenIvmStateSync.checkWriterAfterWriteFailure(spark)
        throw conflict
    }
  }

  /** Fences the table of `view` (see [[fenceTable]]) before a refresh that holds the view's locks reads its state, which
    * then records the fencing commit as the view's version if that directly follows the recorded one.
    */
  def fence(spark: SparkSession, view: MvMetadata): Unit =
    for {
      version <- fenceTable(spark, view.location, view.properties.get(MvMetadata.TargetDeltaTableIdKey))
      if ChangeFeedMode.fromSession(spark) == ChangeFeedMode.Cdf
      meta <- MvCatalog.lookupStored(spark, view.name)
      if version == meta.lastVersion + 1L
    } record(spark, meta, version)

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
      var attempts = 0
      var fenced   = Option.empty[Long]
      // A snapshot this driver already holds can show that there is nothing to do, not that there is.
      while (fenced.isEmpty && open(log.unsafeVolatileSnapshot) && open(log.update()))
        try fenced = Some(commit(spark, log.unsafeVolatileSnapshot, takeover))
        catch {
          // Another writer changed the table's properties meanwhile, as Fabric's own V-Order setting does.
          case _: ConcurrentModificationException if attempts < MaxAttempts => attempts += 1
        }
      fenced.foreach(version => logInfo(s"[openivm-mv] fenced table='$location' version=$version takeover='$takeover'"))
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
  private def record(spark: SparkSession, meta: MvMetadata, version: Long): Unit = {
    val snapshots = Seq(FullSourceSnapshot.Key, RollingSetAppend.Property, StatementClockProjection.Property)
      .flatMap(key => meta.properties.get(key).map(key -> _))
      .flatMap { case (key, stored) => Try(key -> FullSourceSnapshot.decode(stored)).toOption }
      .collect { case (key, (meta.lastVersion, sources)) => key -> FullSourceSnapshot.encode(version, sources) }
    val day = meta.properties.get(AppendOnlyProjection.DateSnapshotKey).collect {
      case stored if stored.startsWith(s"${meta.lastVersion}:") =>
        AppendOnlyProjection.DateSnapshotKey -> (version.toString + stored.dropWhile(_ != ':'))
    }
    val history =
      if (meta.properties.contains(DeltaSourcePolicy.Property)) Map.empty[String, String]
      else SourceHistory.recordTarget(spark, meta, version)
    MvCatalog.advanceStoredWithCdfWatermarks(spark, meta.name, version, Map.empty, history ++ snapshots ++ day)
  }
}
