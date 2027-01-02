package org.openivm.spark.commands

import java.lang.reflect.{InvocationTargetException, Method}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, Dataset, SparkSession}
import org.apache.spark.sql.delta.{DeltaLog, DeltaOptions, OptimisticTransaction}
import org.apache.spark.sql.delta.actions.FileAction
import org.apache.spark.sql.delta.constraints.Constraint
import org.apache.spark.sql.delta.hooks.{AutoCompact, PostCommitHook}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.openivm.spark.analyzer.DeltaWriteTransactions
import org.openivm.spark.common.{DeltaSourcePolicy, MvMetadata, StatementSnapshots}

/** A write of a view's own table that orders its rows by the view's cluster keys, refuses an empty text partition key
  * (see [[EmptyTextPartitions]]), or both.
  */
private[spark] trait BackingWrite extends OptimisticTransaction {
  private val keys    = BackingWrite.keys(this)
  private val refuses = BackingWrite.refuses(this)

  abstract override def registerPostCommitHook(hook: PostCommitHook): Unit =
    if (keys.isEmpty || (hook ne AutoCompact)) super.registerPostCommitHook(hook)

  // Fabric 4.1 MERGE calls this overload directly. It copies fast only the rows it leaves unchanged. Those come from the
  // table, so they need no check, but a fast copy bypasses ordering.
  def writeFiles(data: Dataset[_], fastCopy: Boolean): Seq[FileAction] =
    (if (fastCopy && keys.isEmpty) BackingWrite.copied(this, data) else None).getOrElse(writeFiles(data))

  // Non-OPTIMIZE writes share this entry point. Fabric moves the four-argument implementation
  // to another trait, so an OSS super call to that overload cannot link there.
  abstract override def writeFiles(
      inputData: Dataset[_],
      writeOptions: Option[DeltaOptions],
      additionalConstraints: Seq[Constraint]
  ): Seq[FileAction] = {
    val input = inputData.toDF()
    val rows = refuses.fold(input) { view =>
      EmptyTextPartitions.refusing(input, EmptyTextPartitions.columns(metadata.partitionSchema), view)
    }
    EmptyTextPartitions.explained {
      if (keys.isEmpty) super.writeFiles(rows, writeOptions, additionalConstraints)
      else
        // Sampling the MERGE output for range bounds would re-evaluate its row counters and nondeterminism checks.
        MvCommandHelper.withSessionConf(rows.sparkSession, BackingWrite.settings) {
          val sorted = rows.sortWithinPartitions(BackingWrite.order(rows, keys): _*)
          super.writeFiles(sorted, writeOptions, additionalConstraints)
        }
    }
  }
}

private[spark] object BackingWrite {
  // `refuses` names the view whose writes must hold no empty text partition key.
  private final class Layout(target: => Path, val columns: Seq[String], refusing: => Option[String]) {
    lazy val path: Path              = target
    lazy val refuses: Option[String] = refusing
  }
  private val active = new ThreadLocal[Layout]

  private def layout(txn: OptimisticTransaction): Option[Layout] =
    Option(active.get()).filter(_.path == txn.deltaLog.dataPath)

  def keys(txn: OptimisticTransaction): Seq[String] = layout(txn).fold(Seq.empty[String])(_.columns)

  def refuses(txn: OptimisticTransaction): Option[String] =
    layout(txn)
      .filter(_ => EmptyTextPartitions.columns(txn.snapshot.metadata.partitionSchema).nonEmpty)
      .flatMap(_.refuses)

  private lazy val copy: Option[Method] =
    try
      Some(
        classOf[OptimisticTransaction].getMethod(
          "writeFiles",
          classOf[Dataset[_]],
          classOf[Option[_]],
          java.lang.Boolean.TYPE,
          classOf[Seq[_]],
          java.lang.Boolean.TYPE
        )
      )
    catch { case _: NoSuchMethodException => None }

  // None, with nothing written, where this Delta has no such overload, as OSS Delta, or doesn't let it be called.
  private def copied(txn: OptimisticTransaction, rows: Dataset[_]): Option[Seq[FileAction]] =
    copy.flatMap { method =>
      try Some(method.invoke(txn, rows, None, Boolean.box(false), Nil, Boolean.box(true)).asInstanceOf[Seq[FileAction]])
      catch {
        case _: IllegalAccessException        => None
        case error: InvocationTargetException => throw error.getCause
      }
    }

  def applies(txn: OptimisticTransaction): Boolean = keys(txn).nonEmpty || refuses(txn).nonEmpty

  val settings: Map[String, String] = Map(
    WriteSizing.OptimizedWrite                  -> "false",
    DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED.key -> "false"
  )

  private def order(rows: DataFrame, keys: Seq[String]) =
    keys.map(key => rows.col(DistinctPresence.quote(key)))

  // Range sampling would execute the CREATE query before the writer executes it again.
  def load(rows: DataFrame, keys: Seq[String]): DataFrame =
    rows.sortWithinPartitions(order(rows, keys): _*)

  def refresh[A](spark: SparkSession, view: Option[MvMetadata])(body: => A): A = {
    view.fold(body) { meta =>
      val previous = active.get()
      def repaired = EmptyTextPartitions.repaired(
        spark,
        StatementSnapshots.frame(spark, meta.querySql).queryExecution.analyzed,
        meta.refreshType,
        clocked = meta.properties.contains(ClockedCdf.Property),
        subscribed = meta.properties.contains(DeltaSourcePolicy.Property),
        keys = EmptyTextPartitions.columns(
          DeltaLog.forTable(spark, new Path(meta.location)).unsafeVolatileSnapshot.metadata.partitionSchema
        )
      )
      active.set(
        new Layout(
          DeltaLog.forTable(spark, new Path(meta.location)).dataPath,
          if (PublishedTable.orderedBacking(meta)) PublishedTable.backingClusterKeys(meta) else Nil,
          if (repaired) None else Some(MvCommandHelper.sqlIdent(meta.name))
        )
      )
      try
        DeltaWriteTransactions.preparing { txn =>
          // Fences mix the layout into their own transaction; never replace their read set.
          if (!applies(txn) || txn.isInstanceOf[BackingWrite]) txn
          else {
            require(txn.getClass == classOf[OptimisticTransaction], "Unexpected backing transaction")
            new OptimisticTransaction(txn.deltaLog, txn.catalogTable, txn.snapshot) with BackingWrite
          }
        }(body)
      finally if (previous == null) active.remove() else active.set(previous)
    }
  }
}
