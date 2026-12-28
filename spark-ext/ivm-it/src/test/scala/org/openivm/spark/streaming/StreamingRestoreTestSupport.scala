package org.openivm.spark.streaming

import org.apache.hadoop.fs.{FileUtil, Path}
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.Suite

import java.nio.charset.StandardCharsets
import scala.io.Source

/** Saves a streaming target and its checkpoint separately, so tests can restore them from different points. */
private[streaming] trait StreamingRestoreTestSupport extends StreamingCheckpointParityTestSupport { self: Suite =>

  protected final class Saved(val data: String, val checkpoint: String)

  protected final class Branches(
      val status: SqlStreamingStatus,
      val data: String,
      val checkpoint: String,
      val short: Saved,
      val long: Saved
  )

  protected def restoreDdl(source: String, target: String, options: String = ""): String =
    s"CREATE STREAMING TABLE $target OPTIONS ('trigger' = 'availableNow'$options) AS SELECT * FROM STREAM $source"

  protected def copy(from: String, to: String): Unit = {
    val conf = spark.sessionState.newHadoopConf()
    val fs   = new Path(from).getFileSystem(conf)
    if (fs.exists(new Path(to))) assert(fs.delete(new Path(to), true))
    assert(FileUtil.copy(fs, new Path(from), fs, new Path(to), false, conf))
    DeltaLog.clearCache()
  }

  protected def save(data: String, checkpoint: String, slug: String): Saved = {
    val saved = new Saved(scratchPath(s"$slug-data"), scratchPath(s"$slug-checkpoint"))
    copy(data, saved.data)
    copy(checkpoint, saved.checkpoint)
    saved
  }

  protected def restore(data: String, checkpoint: String, table: Saved, progress: Saved): Unit = {
    copy(table.data, data)
    copy(progress.checkpoint, checkpoint)
  }

  protected def dropCommit(checkpoint: String, batch: Long): Unit = {
    val commit = new Path(checkpoint, s"commits/$batch")
    assert(commit.getFileSystem(spark.sessionState.newHadoopConf()).delete(commit, false))
  }

  /** Batch 1 reads (2) on the short branch and (2), (3) on the long branch, from one shared batch 0.
    * `afterShort` runs against the live short branch before it is saved.
    */
  protected def branches(
      source: String,
      target: String,
      slug: String,
      options: String = "",
      afterShort: () => Unit = () => ()
  ): Branches = {
    createDeltaSource(source, "id INT")
    insertRows(source, "(1)")
    val first      = createStreamingSqlToCompletion(restoreDdl(source, target, options)).status
    val data       = targetPath(target)
    val checkpoint = first.checkpointLocation
    val shared     = save(data, checkpoint, s"$slug-shared")
    insertRows(source, "(2)")
    createStreamingSqlToCompletion(restoreDdl(source, target, options))
    afterShort()
    val short = save(data, checkpoint, s"$slug-short")
    restore(data, checkpoint, shared, shared)
    insertRows(source, "(3)")
    createStreamingSqlToCompletion(restoreDdl(source, target, options))
    new Branches(first, data, checkpoint, short, save(data, checkpoint, s"$slug-long"))
  }

  protected def withConf[T](key: String, value: String)(body: => T): T = {
    val previous = spark.conf.getOption(key)
    spark.conf.set(key, value)
    try body
    finally previous.fold(spark.conf.unset(key))(spark.conf.set(key, _))
  }

  protected val ReceiptDirectory = "openivm-sink"

  protected def receiptExists(checkpoint: String, epoch: Long): Boolean = {
    val file = new Path(checkpoint, s"$ReceiptDirectory/$epoch")
    file.getFileSystem(spark.sessionState.newHadoopConf()).exists(file)
  }

  /** Emulates a pair written before range proofs: untagged Delta commits and no checkpoint receipts. */
  protected def stripProofs(saved: Saved): Unit = {
    val conf     = spark.sessionState.newHadoopConf()
    val log      = new Path(saved.data, "_delta_log")
    val fs       = log.getFileSystem(conf)
    var stripped = 0
    fs.listStatus(log).map(_.getPath).filter(_.getName.endsWith(".json")).foreach { path =>
      val input = fs.open(path)
      val text =
        try Source.fromInputStream(input, StandardCharsets.UTF_8.name).mkString
        finally input.close()
      val untagged = text.replaceAll(",\"userMetadata\":\"openivm\\.stream\\.v1[^\"]*\"", "")
      if (untagged != text) {
        val output = fs.create(path, true)
        try output.write(untagged.getBytes(StandardCharsets.UTF_8))
        finally output.close()
        stripped += 1
      }
    }
    assert(stripped > 0)
    val receipts = new Path(saved.checkpoint, ReceiptDirectory)
    if (fs.exists(receipts)) assert(fs.delete(receipts, true))
    DeltaLog.clearCache()
  }
}
