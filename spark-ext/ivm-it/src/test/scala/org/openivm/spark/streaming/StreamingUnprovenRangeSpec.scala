package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.delta.actions.SetTransaction
import org.openivm.spark.common.FeatureGate
import org.scalatest.funspec.AnyFunSpec

class StreamingUnprovenRangeSpec extends AnyFunSpec with StreamingRestoreTestSupport {

  private val Adopt = FeatureGate.StreamingAdoptLegacyCheckpointsKey

  private def refused(source: String, target: String, checkpoint: String, expected: String, rows: String): Unit = {
    val before = checkpointSnapshot(checkpoint)
    intercept[AnalysisException](createStreamingSql(restoreDdl(source, target))).getMessage should include(expected)
    checkpointSnapshot(checkpoint) shouldBe before
    assertBagEqual(target, s"SELECT * FROM VALUES $rows")
  }

  /** Delta log cleanup that removes the writer commit and the commit after it. */
  private def cleanUp(target: String): Unit = {
    val log     = DeltaLog.forTable(spark, new Path(targetPath(target)))
    val written = log.update().version
    (1 to 2).foreach(_ => log.startTransaction(None, None).commit(Nil, DeltaOperations.ManualUpdate))
    log.checkpoint(log.update())
    truncateDeltaHistoryBeforeLatestCheckpoint(target, requiredVersion = written + 1L)
  }

  /** Batch 0 reads (1) and batch 1 reads (2), as a release before range proofs wrote them. */
  private def legacyStream(source: String, target: String): String = {
    createDeltaSource(source, "id INT")
    insertRows(source, "(1)")
    val checkpoint = createStreamingSqlToCompletion(restoreDdl(source, target)).status.checkpointLocation
    insertRows(source, "(2)")
    createStreamingSqlToCompletion(restoreDdl(source, target))
    stripProofs(new Saved(targetPath(target), checkpoint))
    checkpoint
  }

  /** Plans the batch after `batch` now, with its source positions, as a release that stopped before running it. */
  private def planNext(checkpoint: String, batch: Long): Unit = {
    val offsets = new Path(checkpoint, "offsets")
    val fs      = offsets.getFileSystem(spark.sessionState.newHadoopConf())
    val in      = fs.open(new Path(offsets, batch.toString))
    val text =
      try scala.io.Source.fromInputStream(in, "UTF-8").mkString
      finally in.close()
    val planned =
      """"batchTimestampMs":\d+""".r.replaceFirstIn(text, s""""batchTimestampMs":${System.currentTimeMillis()}""")
    val out = fs.create(new Path(offsets, (batch + 1L).toString), false)
    try out.write(planned.getBytes("UTF-8"))
    finally out.close()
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

    it("adopts a pair from one copy once under the operator's attestation, never a pair from two runs") {
      val source = "stunp_adopt_src"
      val target = "stunp_adopt_dst"
      val run    = branches(source, target, "adopt")
      stripProofs(run.short)
      stripProofs(run.long)

      withConf(Adopt, "true") {
        restore(run.data, run.checkpoint, run.short, run.long)
        refused(source, target, run.checkpoint, "planned that batch after the Delta commit that wrote it", "(1), (2)")
      }
      restore(run.data, run.checkpoint, run.long, run.long)
      refused(source, target, run.checkpoint, s"set $Adopt=true", "(1), (2), (3)")

      withConf(Adopt, "true")(createStreamingSqlToCompletion(restoreDdl(source, target))).status.queryId shouldBe
        run.status.queryId
      receiptExists(run.checkpoint, 1L) shouldBe true
      createStreamingSqlToCompletion(restoreDdl(source, target))
      insertRows(source, "(4)")
      createStreamingSqlToCompletion(restoreDdl(source, target))
      assertFramesBagEqual(spark.table(target), spark.table(source))
    }

    it("adopts an epoch whose writer commit Delta log cleanup removed") {
      val source = "stunp_cleaned_src"
      val target = "stunp_cleaned_dst"
      createDeltaSource(source, "id INT")
      insertRows(source, "(1)")
      val checkpoint = createStreamingSqlToCompletion(restoreDdl(source, target)).status.checkpointLocation
      insertRows(source, "(2)")
      createStreamingSqlToCompletion(restoreDdl(source, target))
      stripProofs(new Saved(targetPath(target), checkpoint))
      cleanUp(target)

      refused(source, target, checkpoint, s"set $Adopt=true", "(1), (2)")
      withConf(Adopt, "true")(createStreamingSqlToCompletion(restoreDdl(source, target)))
      insertRows(source, "(3)")
      createStreamingSqlToCompletion(restoreDdl(source, target))
      assertFramesBagEqual(spark.table(target), spark.table(source))
    }

    it("adopts a stateful stream only while every state store can load its next batch") {
      val source = "stunp_state_src"
      val target = "stunp_state_dst"
      val ddl =
        s"""CREATE STREAMING TABLE $target OPTIONS ('trigger' = 'availableNow', 'outputMode' = 'complete')
           |AS SELECT id % 2 AS parity, COUNT(*) AS events FROM STREAM $source GROUP BY id % 2""".stripMargin
      createDeltaSource(source, "id INT")
      insertRows(source, "(1), (2)")
      val checkpoint = createStreamingSqlToCompletion(ddl).status.checkpointLocation
      insertRows(source, "(3)")
      createStreamingSqlToCompletion(ddl)
      stripProofs(new Saved(targetPath(target), checkpoint))

      // Committed batch 1 left state version 2 in every store, which the next batch loads.
      val fs     = new Path(checkpoint).getFileSystem(spark.sessionState.newHadoopConf())
      val stored = fs.globStatus(new Path(checkpoint, "state/*/*/2.*")).map(_.getPath).toSeq
      stored should not be empty
      val store  = stored.filter(_.getParent == stored.head.getParent)
      val hidden = store.map(path => path -> new Path(path.getParent, s"_${path.getName}"))
      hidden.foreach { case (path, moved) => assert(fs.rename(path, moved)) }
      withConf(Adopt, "true") {
        val before = checkpointSnapshot(checkpoint)
        intercept[AnalysisException](createStreamingSql(ddl)).getMessage should include("which the next batch loads")
        checkpointSnapshot(checkpoint) shouldBe before
      }
      hidden.foreach { case (path, moved) => assert(fs.rename(moved, path)) }

      withConf(Adopt, "true")(createStreamingSqlToCompletion(ddl))
      insertRows(source, "(4), (5)")
      createStreamingSqlToCompletion(ddl)
      assertFramesBagEqual(
        spark.table(target),
        spark.sql(s"SELECT id % 2 AS parity, COUNT(*) AS events FROM $source GROUP BY id % 2")
      )
    }
  }

  describe("adoption of an epoch behind a committed-batch replay repair") {
    it("adopts and repairs, in one run, a stream that sat idle past its source's log retention") {
      val source     = "stunp_idle_src"
      val target     = "stunp_idle_dst"
      val checkpoint = legacyStream(source, target)
      insertRows(source, "(3)")
      expireBefore(source, 3L)

      refused(source, target, checkpoint, s"set $Adopt=true", "(1), (2)")
      withConf(Adopt, "true")(createStreamingSqlToCompletion(restoreDdl(source, target)))
      val offsets = new StreamingReplayCheckpointLog.Offsets(spark, new Path(checkpoint, "offsets").toString)
      offsets.get(2L) shouldBe offsets.get(1L)
      receiptExists(checkpoint, 1L) shouldBe true
      assertFramesBagEqual(spark.table(target), spark.table(source))
      insertRows(source, "(4)")
      createStreamingSqlToCompletion(restoreDdl(source, target))
      assertFramesBagEqual(spark.table(target), spark.table(source))
    }

    it("adopts the empty replay copy that an earlier release committed after the writer epoch") {
      val source     = "stunp_copy_src"
      val target     = "stunp_copy_dst"
      val checkpoint = legacyStream(source, target)
      StreamingReplayCheckpointLog.latestCommitted(spark, checkpoint).get.advance()

      refused(source, target, checkpoint, s"set $Adopt=true", "(1), (2)")
      (1 to 2).foreach { _ =>
        withConf(Adopt, "true")(createStreamingSqlToCompletion(restoreDdl(source, target))).inputRows shouldBe 0L
      }
      insertRows(source, "(3)")
      createStreamingSqlToCompletion(restoreDdl(source, target))
      assertFramesBagEqual(spark.table(target), spark.table(source))
    }

    it("adopts an epoch whose earlier release stopped between the two writes of its replay copy") {
      val source     = "stunp_halfcopy_src"
      val target     = "stunp_halfcopy_dst"
      val checkpoint = legacyStream(source, target)
      val committed  = StreamingReplayCheckpointLog.latestCommitted(spark, checkpoint).get
      committed.advance()
      dropCommit(checkpoint, committed.batchId + 1L)

      withConf(Adopt, "true")(createStreamingSqlToCompletion(restoreDdl(source, target)))
      insertRows(source, "(3)")
      createStreamingSqlToCompletion(restoreDdl(source, target))
      assertFramesBagEqual(spark.table(target), spark.table(source))
    }

    it("adopts the replay copy that an earlier release planned past while the batches it copied remain") {
      val source     = "stunp_planned_src"
      val target     = "stunp_planned_dst"
      val checkpoint = legacyStream(source, target)
      StreamingReplayCheckpointLog.latestCommitted(spark, checkpoint).get.advance()
      // That release then planned the next batch, with no new data, and stopped before running it.
      planNext(checkpoint, 2L)

      refused(source, target, checkpoint, s"set $Adopt=true", "(1), (2)")
      withConf(Adopt, "true")(createStreamingSqlToCompletion(restoreDdl(source, target)))
      insertRows(source, "(3)")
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
