package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, Dataset, SparkSession}
import org.apache.spark.sql.delta.{DeltaLog, DeltaOptions, OptimisticTransaction}
import org.apache.spark.sql.delta.actions.FileAction
import org.apache.spark.sql.delta.constraints.Constraint
import org.apache.spark.sql.delta.hooks.{AutoCompact, PostCommitHook}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.functions.xxhash64
import org.apache.spark.sql.types.{
  BinaryType,
  BooleanType,
  DateType,
  NumericType,
  StringType,
  TimestampNTZType,
  TimestampType
}
import org.openivm.spark.analyzer.DeltaWriteTransactions
import org.openivm.spark.common.MvMetadata

private[spark] trait BackingWrite extends OptimisticTransaction {
  private val keys = BackingWrite.keys(this)

  abstract override def registerPostCommitHook(hook: PostCommitHook): Unit =
    if (hook ne AutoCompact) super.registerPostCommitHook(hook)

  // Fabric 4.1 MERGE calls this overload directly. Its fast copy bypasses ordering.
  def writeFiles(data: Dataset[_], fastCopy: Boolean): Seq[FileAction] = writeFiles(data)

  // Non-OPTIMIZE writes share this entry point. Fabric moves the four-argument implementation
  // to another trait, so an OSS super call to that overload cannot link there.
  abstract override def writeFiles(
      inputData: Dataset[_],
      writeOptions: Option[DeltaOptions],
      additionalConstraints: Seq[Constraint]
  ): Seq[FileAction] = {
    // Sampling the MERGE output for range bounds would re-evaluate its row counters and nondeterminism checks.
    val rows = inputData.toDF()
    MvCommandHelper.withSessionConf(rows.sparkSession, BackingWrite.settings) {
      val sorted = rows.sortWithinPartitions(BackingWrite.order(rows, keys): _*)
      super.writeFiles(sorted, writeOptions, additionalConstraints)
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
    // A retried shuffle map can see the same rows in a different order. Split large ties by
    // content, never by position. Complex columns may contain maps, which Spark cannot hash.
    val scalar = rows.schema.fields.toSeq.filter { field =>
      field.dataType match {
        case _: NumericType | DateType | TimestampType | TimestampNTZType | StringType | BooleanType | BinaryType =>
          true
        case _ => false
      }
    }
    val range = if (scalar.isEmpty) columns else columns :+ xxhash64(order(rows, scalar.map(_.name)): _*)
    rows.repartitionByRange(range: _*).sortWithinPartitions(columns: _*)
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
