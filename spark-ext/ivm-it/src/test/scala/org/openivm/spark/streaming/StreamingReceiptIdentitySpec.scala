package org.openivm.spark.streaming

import io.delta.tables.DeltaTable
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.scalatest.funspec.AnyFunSpec

import java.nio.charset.StandardCharsets
import scala.io.Source

class StreamingReceiptIdentitySpec extends AnyFunSpec with StreamingRestoreTestSupport {

  private def refused(source: String, target: String, checkpoint: String, expected: String, rows: String): Unit = {
    val before = checkpointSnapshot(checkpoint)
    intercept[AnalysisException](createStreamingSql(restoreDdl(source, target))).getMessage should include(expected)
    checkpointSnapshot(checkpoint) shouldBe before
    assertBagEqual(target, s"SELECT * FROM VALUES $rows")
  }

  /** Delta log cleanup: only a checkpoint newer than every commit written so far remains. */
  private def cleanUp(target: String): Unit = {
    val log     = DeltaLog.forTable(spark, new Path(targetPath(target)))
    val written = log.update().version
    log.startTransaction(None, None).commit(Nil, DeltaOperations.ManualUpdate)
    log.checkpoint(log.update())
    truncateDeltaHistoryBeforeLatestCheckpoint(target, requiredVersion = written)
  }

  describe("resume of an epoch whose writer commit Delta log cleanup removed") {
    it("proves the commit while the target still holds the files it added") {
      val source = "strid_clean_src"
      val target = "strid_clean_dst"
      val run    = branches(source, target, "clean", afterShort = () => cleanUp(target))

      restore(run.data, run.checkpoint, run.short, run.long)
      refused(source, target, run.checkpoint, "is not the commit this checkpoint recorded", "(1), (2)")

      restore(run.data, run.checkpoint, run.short, run.short)
      createStreamingSqlToCompletion(restoreDdl(source, target)).status.queryId shouldBe run.status.queryId
      assertFramesBagEqual(spark.table(target), spark.table(source))
      insertRows(source, "(4)")
      createStreamingSqlToCompletion(restoreDdl(source, target))
      assertFramesBagEqual(spark.table(target), spark.table(source))
    }

    it("refuses once compaction removed the files that commit added") {
      val source = "strid_compact_src"
      val target = "strid_compact_dst"
      createDeltaSource(source, "id INT")
      insertRows(source, "(1)")
      val checkpoint = createStreamingSqlToCompletion(restoreDdl(source, target)).status.checkpointLocation
      insertRows(source, "(2)")
      createStreamingSqlToCompletion(restoreDdl(source, target))
      receiptExists(checkpoint, 1L) shouldBe true
      cleanUp(target)
      createStreamingSqlToCompletion(restoreDdl(source, target))
      assertFramesBagEqual(spark.table(target), spark.table(source))

      DeltaTable.forPath(spark, targetPath(target)).optimize().executeCompaction()
      DeltaLog.forTable(spark, new Path(targetPath(target))).update().numOfFiles shouldBe 1L
      cleanUp(target)
      refused(source, target, checkpoint, "no longer holds 1 of the 1 data files", "(1), (2)")
    }

    it("does not confuse another branch's writer commit with the same transaction time") {
      val source       = "strid_same_src"
      val target       = "strid_same_dst"
      val run          = branches(source, target, "same", afterShort = () => cleanUp(target))
      val transactions = DeltaLog.forTable(spark, new Path(run.short.data)).update().setTransactions
      transactions.size shouldBe 1
      val updated = transactions.head.lastUpdated.get

      // The long branch's receipt keeps its own commit and gains the short branch's millisecond.
      val receipt = new Path(run.long.checkpoint, s"$ReceiptDirectory/1")
      val fs      = receipt.getFileSystem(spark.sessionState.newHadoopConf())
      val input   = fs.open(receipt)
      val text =
        try Source.fromInputStream(input, StandardCharsets.UTF_8.name).mkString
        finally input.close()
      val forged = text.replaceAll("(?m)^updated=\\d+$", s"updated=$updated")
      forged should include(s"\nupdated=$updated\n")
      val output = fs.create(receipt, true)
      try output.write(forged.getBytes(StandardCharsets.UTF_8))
      finally output.close()

      restore(run.data, run.checkpoint, run.short, run.long)
      refused(source, target, run.checkpoint, "cannot prove that Delta query epoch 1", "(1), (2)")
    }
  }
}
