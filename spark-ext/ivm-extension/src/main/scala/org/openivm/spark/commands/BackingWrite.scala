package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, Dataset, SparkSession}
import org.apache.spark.sql.delta.{DeltaLog, DeltaOptions, OptimisticTransaction}
import org.apache.spark.sql.delta.actions.FileAction
import org.apache.spark.sql.delta.constraints.Constraint
import org.apache.spark.sql.delta.hooks.{AutoCompact, PostCommitHook}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.functions.monotonically_increasing_id
import org.openivm.spark.analyzer.DeltaWriteTransactions
import org.openivm.spark.common.MvMetadata

private[spark] trait BackingWrite extends OptimisticTransaction {
  private val keys = BackingWrite.keys(this)

  abstract override def registerPostCommitHook(hook: PostCommitHook): Unit =
    if (hook ne AutoCompact) super.registerPostCommitHook(hook)

  // Fabric 4.1 MERGE calls this overload directly. Its fast copy bypasses ordering.
  def writeFiles(data: Dataset[_], fastCopy: Boolean): Seq[FileAction] = writeFiles(data)

  abstract override def writeFiles(
      inputData: Dataset[_],
      writeOptions: Option[DeltaOptions],
      isOptimize: Boolean,
      additionalConstraints: Seq[Constraint]
  ): Seq[FileAction] =
    if (isOptimize) super.writeFiles(inputData, writeOptions, isOptimize, additionalConstraints)
    else {
      // Sort the rows Delta actually emits, not the source of the MERGE. Sampling that join again
      // for range bounds would also re-evaluate its row counters and nondeterminism checks.
      val rows = inputData.toDF()
      MvCommandHelper.withSessionConf(rows.sparkSession, BackingWrite.settings) {
        super.writeFiles(
          rows.sortWithinPartitions(BackingWrite.order(rows, keys): _*),
          writeOptions,
          isOptimize,
          additionalConstraints
        )
      }
    }
}

private[spark] object BackingWrite {
  private case class Layout(path: Path, columns: Seq[String])
  private val active = new ThreadLocal[Layout]

  def keys(txn: OptimisticTransaction): Seq[String] =
    Option(active.get()).filter(_.path == txn.deltaLog.dataPath).fold(Seq.empty[String])(_.columns)

  val settings: Map[String, String] = Map(
    WriteSizing.OptimizedWrite                  -> "false",
    DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED.key -> "false"
  )

  private def order(rows: DataFrame, keys: Seq[String]) =
    keys.map(key => rows.col(DistinctPresence.quote(key)))

  def load(rows: DataFrame, keys: Seq[String]): DataFrame = {
    val columns = order(rows, keys)
    // A single day can exceed one writer's capacity. Split ties without adding a stored column.
    rows.repartitionByRange((columns :+ monotonically_increasing_id()): _*).sortWithinPartitions(columns: _*)
  }

  def refresh[A](spark: SparkSession, view: Option[MvMetadata])(body: => A): A = {
    view.filter(PublishedTable.orderedBacking).fold(body) { meta =>
      val target   = DeltaLog.forTable(spark, new Path(meta.location)).dataPath
      val previous = active.get()
      active.set(Layout(target, PublishedTable.backingClusterKeys(meta)))
      try
        DeltaWriteTransactions.preparing { txn =>
          // Fences mix the layout into their own transaction; never replace their read set.
          if (txn.deltaLog.dataPath != target || txn.isInstanceOf[BackingWrite]) txn
          else {
            require(txn.getClass == classOf[OptimisticTransaction], "Unexpected backing transaction")
            new OptimisticTransaction(txn.deltaLog, txn.catalogTable, txn.snapshot) with BackingWrite
          }
        }(body)
      finally if (previous == null) active.remove() else active.set(previous)
    }
  }
}
