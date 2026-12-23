package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.delta.actions.{AddFile, CommitInfo, RemoveFile}
import org.scalatest.funspec.AnyFunSpec

class StreamingTargetContinuitySpec extends AnyFunSpec with StreamingRestoreTestSupport {
  private final class Stream(slug: String) {
    val source = s"stcont_${slug}_src"
    val target = s"stcont_${slug}_dst"
    val ddl    = restoreDdl(source, target)
    createDeltaSource(source, "id INT")
    insertRows(source, "(1)")
    val first   = createStreamingSqlToCompletion(ddl).status
    val path    = targetPath(target)
    val initial = deltaTableVersion(target)
    Seq("(2)", "(3)").foreach { rows =>
      insertRows(source, rows)
      createStreamingSqlToCompletion(ddl).status.queryId shouldBe first.queryId
    }
    val written = log.update()
    written.transactions(first.queryId) shouldBe 2L
    val receipt = StreamingSinkProof.Receipt
      .decode(StreamingSinkProof.readReceipt(spark, new Path(first.checkpointLocation), 2L).get)
      .get
    receipt.version shouldBe written.version
    assertBagEqual(target, "SELECT * FROM VALUES (1),(2),(3)")

    def log: DeltaLog = DeltaLog.forTable(spark, new Path(path))

    def refuse(expectedRows: String): Unit = {
      val snapshot = log.update()
      val before   = checkpointSnapshot(first.checkpointLocation)
      snapshot.transactions(first.queryId) shouldBe 2L
      assertBagEqual(target, expectedRows)
      insertRows(source, "(4)")
      val error = intercept[AnalysisException](createStreamingSqlToCompletion(ddl))
      error.getMessage should include("cannot prove target continuity")
      checkpointSnapshot(first.checkpointLocation) shouldBe before
      log.update().version shouldBe snapshot.version
      log.update().transactions shouldBe snapshot.transactions
      assertBagEqual(target, expectedRows)
    }

    def continue(): Unit = {
      insertRows(source, "(4),(4)")
      val run = createStreamingSqlToCompletion(ddl)
      run.status.queryId shouldBe first.queryId
      run.inputRows shouldBe 2L
      log.update().transactions(first.queryId) shouldBe 3L
      assertBagEqual(target, "SELECT * FROM VALUES (1),(2),(3),(4),(4)")
      val after = log.update().version
      createStreamingSqlToCompletion(ddl).inputRows shouldBe 0L
      log.update().version shouldBe after
      assertFramesBagEqual(spark.table(target), spark.table(source))
    }
  }

  Seq("name", "path").foreach { kind =>
    val restorePoint = if (kind == "name") "before the writer" else "back to the writer"
    it(s"refuses a target-only RESTORE by $kind $restorePoint despite an exact epoch receipt") {
      val stream       = new Stream(kind)
      val table        = if (kind == "name") stream.target else s"delta.`${stream.path}`"
      val restoreTo    = if (kind == "name") stream.initial else stream.written.version
      val expectedRows = if (kind == "name") "SELECT 1 AS id" else "SELECT * FROM VALUES (1),(2),(3)"
      if (kind == "path") stream.log.startTransaction(None, None).commit(Nil, DeltaOperations.ManualUpdate)
      spark.sql(s"RESTORE TABLE $table TO VERSION AS OF $restoreTo").collect()
      val restored = stream.log.update()
      restored.version shouldBe stream.written.version + (if (kind == "name") 1L else 2L)
      val writer = StreamingSinkProof.latestOwned(stream.log, stream.first.queryId, restored.version).get
      writer.epoch shouldBe 2L
      writer.tag.get.range shouldBe stream.receipt.range
      StreamingSinkProof.recorded(stream.receipt, writer) shouldBe true
      stream.refuse(expectedRows)
    }
  }

  it("resumes the same writer through OPTIMIZE and normal-retention VACUUM") {
    val stream = new Stream("maintenance")
    val log    = stream.log
    spark.sql(s"OPTIMIZE ${stream.target}").collect()
    val compacted = log.update()
    compacted.numOfFiles should be < stream.written.numOfFiles
    val rewrite = log.getChanges(compacted.version, failOnDataLoss = true).next()._2
    rewrite.collect { case a: AddFile => a.dataChange }.toSet shouldBe Set(false)
    rewrite.collect { case r: RemoveFile => r.dataChange }.toSet shouldBe Set(false)
    spark.sql(s"VACUUM ${stream.target} RETAIN 168 HOURS").collect()
    val operations = log
      .getChanges(compacted.version + 1L, failOnDataLoss = true)
      .flatMap(_._2.collect { case info: CommitInfo => info.operation })
      .toVector
    operations shouldBe Vector("VACUUM START", "VACUUM END")
    stream.continue()
  }

  it("refuses an intervening foreign append even when the last commit is neutral") {
    val stream = new Stream("foreign")
    spark.newSession().sql("SELECT 7 AS id").write.format("delta").mode("append").save(stream.path)
    stream.log.startTransaction(None, None).commit(Nil, DeltaOperations.ManualUpdate)
    stream.refuse("SELECT * FROM VALUES (1),(2),(3),(7)")
  }

  it("refuses a gap after the writer even when cleanup leaves its receipt and files intact") {
    val stream = new Stream("gap")
    val log    = stream.log
    log.startTransaction(None, None).commit(Nil, DeltaOperations.ManualUpdate)
    log.startTransaction(None, None).commit(Nil, DeltaOperations.ManualUpdate)
    log.checkpoint(log.update())
    truncateDeltaHistoryBeforeLatestCheckpoint(stream.target, stream.written.version + 1L)
    StreamingSinkProof.missingFiles(stream.log.update(), stream.receipt) shouldBe empty
    stream.refuse("SELECT * FROM VALUES (1),(2),(3)")
  }

  Seq("union", "log").foreach { shape =>
    it(s"refuses a target-only RESTORE of a $shape stream without mutation") {
      val target = s"stcont_${shape}_dst"
      val (inputs, query) =
        if (shape == "union") {
          val (a, b) = ("stcont_union_a", "stcont_union_b")
          (Seq(a, b), s"SELECT id FROM STREAM $a UNION ALL SELECT id FROM STREAM $b")
        } else {
          val source = "stcont_log_src"
          (Seq(source), s"SELECT s.id FROM STREAM $source WITH ('changeFeedMode'='log') AS s")
        }
      val ddl = s"CREATE STREAMING TABLE $target OPTIONS ('trigger' = 'availableNow') AS $query"
      inputs.foreach(createDeltaSource(_, "id INT"))
      inputs.foreach(insertRows(_, "(1)"))
      val first   = createStreamingSqlToCompletion(ddl).status
      val initial = deltaTableVersion(target)
      inputs.foreach(insertRows(_, "(2)"))
      createStreamingSqlToCompletion(ddl).status.queryId shouldBe first.queryId
      spark.sql(s"RESTORE TABLE $target TO VERSION AS OF $initial").collect()
      val log      = DeltaLog.forTable(spark, new Path(targetPath(target)))
      val restored = log.update()
      val before   = checkpointSnapshot(first.checkpointLocation)
      val rows     = spark.table(target).collect().map(_.getInt(0)).sorted.toSeq
      inputs.foreach(insertRows(_, "(3)"))
      val error = intercept[AnalysisException](createStreamingSqlToCompletion(ddl))
      error.getMessage should include("cannot prove target continuity")
      error.getMessage should include("storage-level copy")
      checkpointSnapshot(first.checkpointLocation) shouldBe before
      log.update().version shouldBe restored.version
      log.update().transactions shouldBe restored.transactions
      spark.table(target).collect().map(_.getInt(0)).sorted.toSeq shouldBe rows
    }
  }

  it("refuses a target-only RESTORE to a timestamp before the writer") {
    val stream = new Stream("time")
    val at = spark
      .sql(s"DESCRIBE HISTORY ${stream.target}")
      .where(s"version = ${stream.initial}")
      .selectExpr("CAST(timestamp AS STRING)")
      .head()
      .getString(0)
    spark.sql(s"RESTORE TABLE ${stream.target} TO TIMESTAMP AS OF '$at'").collect()
    stream.log.update().version shouldBe stream.written.version + 1L
    stream.refuse("SELECT 1 AS id")
  }

  it("refuses a target-only RESTORE after Delta expires the writer transaction") {
    val source = "stcont_expired_src"
    val target = "stcont_expired_dst"
    val ddl =
      s"""CREATE STREAMING TABLE $target
         |TBLPROPERTIES ('delta.setTransactionRetentionDuration' = 'interval 1 seconds')
         |OPTIONS ('trigger' = 'availableNow')
         |AS SELECT * FROM STREAM $source""".stripMargin
    createDeltaSource(source, "id INT")
    insertRows(source, "(1)")
    val first   = createStreamingSqlToCompletion(ddl).status
    val initial = deltaTableVersion(target)
    insertRows(source, "(2)")
    createStreamingSqlToCompletion(ddl).status.queryId shouldBe first.queryId
    Thread.sleep(1500L)
    DeltaLog.clearCache()
    val log = DeltaLog.forTable(spark, new Path(targetPath(target)))
    log.update().transactions shouldBe empty
    spark.sql(s"RESTORE TABLE $target TO VERSION AS OF $initial").collect()
    val restored = log.update()
    val before   = checkpointSnapshot(first.checkpointLocation)
    insertRows(source, "(3)")
    val error = intercept[AnalysisException](createStreamingSqlToCompletion(ddl))
    error.getMessage should include("cannot prove target continuity")
    checkpointSnapshot(first.checkpointLocation) shouldBe before
    log.update().version shouldBe restored.version
    assertBagEqual(target, "SELECT 1 AS id")
  }

  it("refuses a checkpoint copy with RESTORE TABLE and resumes exactly from a storage copy of the target") {
    val stream = new Stream("pair")
    val saved  = scratchPath("stcont-pair-target")
    copy(stream.path, saved)
    stream.continue()
    copy(new Path(saved, "_openivm-checkpoint").toString, stream.first.checkpointLocation)
    spark.sql(s"RESTORE TABLE ${stream.target} TO VERSION AS OF ${stream.written.version}").collect()
    val restored = stream.log.update()
    val before   = checkpointSnapshot(stream.first.checkpointLocation)
    val error    = intercept[AnalysisException](createStreamingSqlToCompletion(stream.ddl))
    error.getMessage should include("disagrees with Delta query epoch")
    error.getMessage should include("RESTORE TABLE does not restore the checkpoint")
    checkpointSnapshot(stream.first.checkpointLocation) shouldBe before
    stream.log.update().version shouldBe restored.version
    stream.log.update().transactions shouldBe restored.transactions

    copy(saved, stream.path)
    stream.log.update().version shouldBe stream.written.version
    val run = createStreamingSqlToCompletion(stream.ddl)
    run.status.queryId shouldBe stream.first.queryId
    run.inputRows shouldBe 2L
    stream.log.update().transactions(stream.first.queryId) shouldBe 3L
    assertFramesBagEqual(spark.table(stream.target), spark.table(stream.source))
    val after = stream.log.update().version
    createStreamingSqlToCompletion(stream.ddl).inputRows shouldBe 0L
    stream.log.update().version shouldBe after
  }
}
