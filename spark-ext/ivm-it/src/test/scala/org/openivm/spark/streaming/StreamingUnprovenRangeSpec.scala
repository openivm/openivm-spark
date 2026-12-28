package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.SetTransaction
import org.scalatest.funspec.AnyFunSpec

class StreamingUnprovenRangeSpec extends AnyFunSpec with StreamingRestoreTestSupport {

  private def refused(source: String, target: String, checkpoint: String, expected: String, rows: String): Unit = {
    val before = checkpointSnapshot(checkpoint)
    intercept[AnalysisException](createStreamingSql(restoreDdl(source, target))).getMessage should include(expected)
    checkpointSnapshot(checkpoint) shouldBe before
    assertBagEqual(target, s"SELECT * FROM VALUES $rows")
  }

  describe("resume of an epoch whose Delta commit carries no range tag") {
    it("refuses commits written before range proofs, even with the removed opt-in set") {
      val source = "stunp_legacy_src"
      val target = "stunp_legacy_dst"
      val run    = branches(source, target, "legacy")
      stripProofs(run.short)
      stripProofs(run.long)

      withConf("spark.openivm.streaming.resume.acceptUnprovenSourceRange", "true") {
        restore(run.data, run.checkpoint, run.short, run.long)
        refused(source, target, run.checkpoint, "cannot prove that Delta query epoch 1", "(1), (2)")
        restore(run.data, run.checkpoint, run.long, run.long)
        refused(source, target, run.checkpoint, "DROP STREAMING TABLE and CREATE it again", "(1), (2), (3)")
      }
      receiptExists(run.checkpoint, 1L) shouldBe false

      spark.sql(s"DROP STREAMING TABLE $target").collect()
      createStreamingSqlToCompletion(restoreDdl(source, target))
      insertRows(source, "(4)")
      createStreamingSqlToCompletion(restoreDdl(source, target))
      assertFramesBagEqual(spark.table(target), spark.table(source))
    }
  }

  describe("a pristine first CREATE") {
    it("starts before its source has data and resumes once it has") {
      val source = "stunp_empty_src"
      val target = "stunp_empty_dst"
      createDeltaSource(source, "id INT")
      createStreamingSqlToCompletion(restoreDdl(source, target))
      insertRows(source, "(1), (2)")
      createStreamingSqlToCompletion(restoreDdl(source, target))
      assertFramesBagEqual(spark.table(target), spark.table(source))
    }

    it("replays a first batch interrupted before its sink commit") {
      val source = "stunp_first_src"
      val target = "stunp_first_dst"
      createDeltaSource(source, "id INT")
      insertRows(source, "(1)")
      val checkpoint = createStreamingSqlToCompletion(restoreDdl(source, target)).status.checkpointLocation

      // Spark persisted the end of batch 0, but the sink never committed it.
      val log = DeltaLog.forTable(spark, new Path(targetPath(target)))
      val written = log
        .getChanges(0L)
        .collectFirst { case (version, actions) if actions.exists(_.isInstanceOf[SetTransaction]) => version }
        .get
      val fs = log.logPath.getFileSystem(spark.sessionState.newHadoopConf())
      fs.listStatus(log.logPath).map(_.getPath).foreach { path =>
        val digits = path.getName.stripPrefix(".").takeWhile(_.isDigit)
        if (digits.nonEmpty && digits.toLong >= written) assert(fs.delete(path, false))
      }
      dropCommit(checkpoint, 0L)
      val receipts = new Path(checkpoint, ReceiptDirectory)
      if (fs.exists(receipts)) assert(fs.delete(receipts, true))
      DeltaLog.clearCache()
      DeltaLog.forTable(spark, new Path(targetPath(target))).update().numOfFiles shouldBe 0L

      createStreamingSqlToCompletion(restoreDdl(source, target))
      assertFramesBagEqual(spark.table(target), spark.table(source))
      insertRows(source, "(2)")
      createStreamingSqlToCompletion(restoreDdl(source, target))
      assertFramesBagEqual(spark.table(target), spark.table(source))
    }
  }
}
