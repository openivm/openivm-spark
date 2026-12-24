package org.openivm.spark.streaming

import org.apache.hadoop.fs.{FileUtil, Path}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.streaming.Trigger
import org.scalatest.funspec.AnyFunSpec

import java.nio.charset.StandardCharsets.UTF_8
import java.util.UUID

private[streaming] final case class ParityFixture(
    directSource: String,
    managedSource: String,
    directTarget: String,
    managedTarget: String,
    directCheckpoint: String,
    managedDeclaration: String
)

class StreamingCheckpointParitySpec extends AnyFunSpec with StreamingCheckpointParityTestSupport {

  describe("native Structured Streaming checkpoint parity") {
    it("matches direct Spark offset and commit semantics across an unchanged restart") {
      val fixture = createParityFixture("resume")

      val directInitial  = runDirect(fixture)
      val managedInitial = runManaged(fixture)
      assertSucceeded(directInitial)
      assertSucceeded(managedInitial)

      val directInitialCheckpoint  = checkpointSnapshot(fixture.directCheckpoint)
      val managedInitialCheckpoint = checkpointSnapshot(managedInitial.status.checkpointLocation)
      directInitialCheckpoint.semantics shouldBe managedInitialCheckpoint.semantics
      directInitialCheckpoint.semantics.offsetBatches shouldBe Vector(0L)
      directInitialCheckpoint.semantics.commitBatches shouldBe Vector(0L)
      val directTargetVersion  = deltaTableVersion(fixture.directTarget)
      val managedTargetVersion = deltaTableVersion(fixture.managedTarget)

      val directResumed  = runDirect(fixture)
      val managedResumed = runManaged(fixture)
      assertSucceeded(directResumed)
      assertSucceeded(managedResumed)

      directResumed.status.queryId shouldBe directInitial.status.queryId
      directResumed.status.runId should not be directInitial.status.runId
      managedResumed.status.queryId shouldBe managedInitial.status.queryId
      managedResumed.status.runId should not be managedInitial.status.runId
      managedResumed.status.definitionHash shouldBe managedInitial.status.definitionHash
      val directResumedCheckpoint  = checkpointSnapshot(fixture.directCheckpoint)
      val managedResumedCheckpoint = checkpointSnapshot(managedResumed.status.checkpointLocation)
      directResumedCheckpoint shouldBe directInitialCheckpoint
      managedResumedCheckpoint shouldBe managedInitialCheckpoint
      directResumedCheckpoint.semantics shouldBe managedResumedCheckpoint.semantics
      deltaTableVersion(fixture.directTarget) shouldBe directTargetVersion
      deltaTableVersion(fixture.managedTarget) shouldBe managedTargetVersion
      assertFramesBagEqual(spark.table(fixture.directTarget), spark.table(fixture.managedTarget))
    }

    it("fails closed where direct Spark fails, without mutating managed state, when required history is truncated") {
      val fixture = createParityFixture("truncated")

      val directInitial  = runDirect(fixture)
      val managedInitial = runManaged(fixture)
      assertSucceeded(directInitial)
      assertSucceeded(managedInitial)

      val directCheckpointBefore  = checkpointSnapshot(fixture.directCheckpoint)
      val managedCheckpointBefore = checkpointSnapshot(managedInitial.status.checkpointLocation)
      directCheckpointBefore.semantics shouldBe managedCheckpointBefore.semantics
      directCheckpointBefore.semantics.offsetBatches shouldBe Vector(0L)
      directCheckpointBefore.semantics.commitBatches shouldBe Vector(0L)
      val directRequiredVersion  = requiredHistoricalSnapshot(directCheckpointBefore)
      val managedRequiredVersion = requiredHistoricalSnapshot(managedCheckpointBefore)
      directRequiredVersion shouldBe managedRequiredVersion

      val directTargetId      = deltaTableId(fixture.directTarget)
      val directTargetVersion = deltaTableVersion(fixture.directTarget)
      val managedTarget = StreamingTableMetadata.resolveDeltaTarget(
        spark,
        Seq(fixture.managedTarget),
        requireTableIdMarker = true
      )
      val managedTargetVersion = deltaTableVersion(fixture.managedTarget)
      val managedArchives      = archivedCheckpoints(managedTarget)
      val managedCatalog       = catalogEntry(fixture.managedTarget)
      StreamingTableMetadata.pendingResetIntent(spark, managedTarget) shouldBe None

      advanceSource(fixture.directSource)
      advanceSource(fixture.managedSource)
      val directLatest = truncateDeltaHistoryBeforeLatestCheckpoint(
        fixture.directSource,
        directRequiredVersion
      )
      val managedLatest = truncateDeltaHistoryBeforeLatestCheckpoint(
        fixture.managedSource,
        managedRequiredVersion
      )
      directLatest shouldBe managedLatest
      spark.table(fixture.directSource).count() shouldBe 4L
      spark.table(fixture.managedSource).count() shouldBe 4L

      val directFailure = runDirect(fixture)
      directFailure.exception should not be empty
      deltaErrorClasses(directFailure).exists(isTruncatedHistoryError) shouldBe true
      // The next batch needs source versions that cleanup removed. As for any committed batch whose END offset
      // expired, OpenIVM refuses before starting the query and names the rebuild.
      val managedFailure = intercept[AnalysisException](runManaged(fixture))
      managedFailure.getMessage should include("committed END offset is outside Delta log retention")
      managedFailure.getMessage should include("full refresh")

      checkpointSnapshot(fixture.directCheckpoint) shouldBe directCheckpointBefore
      checkpointSnapshot(managedInitial.status.checkpointLocation) shouldBe managedCheckpointBefore
      deltaTableId(fixture.directTarget) shouldBe directTargetId
      deltaTableVersion(fixture.directTarget) shouldBe directTargetVersion
      val managedTargetAfter = StreamingTableMetadata.resolveDeltaTarget(
        spark,
        Seq(fixture.managedTarget),
        requireTableIdMarker = true
      )
      managedTargetAfter.deltaTableId shouldBe managedTarget.deltaTableId
      managedTargetAfter.dataPath shouldBe managedTarget.dataPath
      deltaTableVersion(fixture.managedTarget) shouldBe managedTargetVersion
      archivedCheckpoints(managedTargetAfter) shouldBe managedArchives
      StreamingTableMetadata.pendingResetIntent(spark, managedTargetAfter) shouldBe None
      spark.catalog.tableExists(fixture.managedTarget) shouldBe true
      catalogEntry(fixture.managedTarget) shouldBe managedCatalog

      spark.sql(s"DROP STREAMING TABLE ${quoteIdentifier(fixture.managedTarget)}").collect()
      assertSucceeded(runManaged(fixture))
      assertFramesBagEqual(spark.table(fixture.managedTarget), spark.table(fixture.managedSource))
    }
  }

  describe("streaming checkpoint and Delta transaction recovery") {
    Seq("native" -> "", "raw" -> "WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')").foreach {
      case (kind, reader) =>
        it(s"refuses a rewound $kind checkpoint but replays the persisted batch after a sink commit") {
          val source = s"strcp_${kind}_source"
          val target = s"strcp_${kind}_target"
          createDeltaSource(source, "id INT")
          insertRows(source, "(1), (1)")
          val ddl =
            s"CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow') AS SELECT * FROM STREAM($source) $reader"
          val first = createStreamingSqlToCompletion(ddl).status
          insertRows(source, "(2)")
          createStreamingSqlToCompletion(ddl)
          val log     = DeltaLog.forTable(spark, new Path(targetPath(target)))
          val written = log.update()
          written.transactions(first.queryId) shouldBe 1L
          spark.sql(s"OPTIMIZE $target").collect()
          log.update().version should be > written.version
          insertRows(source, "(3), (3)")

          val expected = "SELECT * FROM VALUES (1), (1), (2)"
          val end      = new Path(first.checkpointLocation, "offsets/1")
          val saved    = new Path(scratchPath("saved-end"))
          val fs       = end.getFileSystem(spark.sessionState.newHadoopConf())
          assert(fs.rename(end, saved))
          assertRefused(ddl, first, target, expected)
          assert(fs.delete(new Path(first.checkpointLocation, "commits/1"), false))
          assertRefused(ddl, first, target, expected)

          assert(fs.rename(saved, end))
          val resumed = createStreamingSqlToCompletion(ddl)
          resumed.status.queryId shouldBe first.queryId
          resumed.inputRows shouldBe 2L
          log.update().transactions(first.queryId) shouldBe 2L
          insertRows(source, "(4)")
          createStreamingSqlToCompletion(ddl)
          assertFramesBagEqual(spark.table(target), spark.table(source))
        }
    }

    it("refuses a rewound sink but completes a pending batch that has not reached Delta") {
      val source = "strcp_sink_source"
      val target = "strcp_sink_target"
      createDeltaSource(source, "id INT")
      insertRows(source, "(1), (1)")
      val ddl   = s"CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow') AS SELECT * FROM STREAM $source"
      val first = createStreamingSqlToCompletion(ddl).status
      insertRows(source, "(2)")
      createStreamingSqlToCompletion(ddl)
      val conf    = spark.sessionState.newHadoopConf()
      val path    = new Path(targetPath(target))
      val history = new Path(path, "_delta_log")
      val fs      = history.getFileSystem(conf)
      val saved   = new Path(scratchPath("sink-history"))
      assert(FileUtil.copy(fs, history, fs, saved, false, conf))
      insertRows(source, "(3), (3)")
      createStreamingSqlToCompletion(ddl)
      insertRows(source, "(4)")
      assert(fs.rename(history, new Path(scratchPath("later-history"))))
      assert(fs.rename(saved, history))
      DeltaLog.clearCache()
      val log = DeltaLog.forTable(spark, path)
      log.update().transactions(first.queryId) shouldBe 1L
      assertRefused(ddl, first, target, "SELECT * FROM VALUES (1), (1), (2)")

      assert(fs.delete(new Path(first.checkpointLocation, "commits/2"), false))
      createStreamingSqlToCompletion(ddl).inputRows shouldBe 3L
      log.update().transactions(first.queryId) shouldBe 3L
      assertFramesBagEqual(spark.table(target), spark.table(source))
    }

    it("resumes an empty stream but requires the original writer after a filtered batch") {
      val source = "strcp_id_source"
      val target = "strcp_id_target"
      createDeltaSource(source, "id INT")
      val ddl =
        s"CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow') AS SELECT * FROM STREAM $source WHERE id > 0"
      val first = createStreamingSqlToCompletion(ddl).status
      insertRows(source, "(0)")
      createStreamingSqlToCompletion(ddl).status.queryId shouldBe first.queryId
      val batch = checkpointSnapshot(first.checkpointLocation).semantics.offsetBatches.last
      val id    = new Path(first.checkpointLocation, "metadata")
      val fs    = id.getFileSystem(spark.sessionState.newHadoopConf())
      val saved = new Path(scratchPath("saved-id"))
      assert(fs.delete(new Path(first.checkpointLocation, s"commits/$batch"), false))
      assert(fs.rename(id, saved))
      insertRows(source, "(1), (1)")
      assertRefused(ddl, first, target, "SELECT 0 WHERE false")
      Seq("invalid", UUID.randomUUID().toString).foreach { writer =>
        StreamingTableMetadata.writeNewAtomically(fs, id, s"""{"id":"$writer"}""".getBytes(UTF_8))
        assertRefused(ddl, first, target, "SELECT 0 WHERE false")
        assert(fs.delete(id, false))
      }
      assert(fs.rename(saved, id))
      createStreamingSqlToCompletion(ddl).status.queryId shouldBe first.queryId
      assertBagEqual(target, "SELECT * FROM VALUES (1), (1)")
    }
  }

  private def assertRefused(ddl: String, first: SqlStreamingStatus, target: String, expected: String): Unit = {
    val before = checkpointSnapshot(first.checkpointLocation)
    val log    = DeltaLog.forTable(spark, new Path(targetPath(target)))
    val sink   = log.update()
    intercept[AnalysisException](createStreamingSql(ddl)).getMessage should include(
      "storage-level copy"
    )
    checkpointSnapshot(first.checkpointLocation) shouldBe before
    val after = log.update()
    after.version shouldBe sink.version
    after.transactions shouldBe sink.transactions
    assertBagEqual(target, expected)
  }

  private def createParityFixture(suffix: String): ParityFixture = {
    val directSource     = s"strsql_checkpoint_${suffix}_direct_source"
    val managedSource    = s"strsql_checkpoint_${suffix}_managed_source"
    val directTarget     = s"strsql_checkpoint_${suffix}_direct_target"
    val managedTarget    = s"strsql_checkpoint_${suffix}_managed_target"
    val directCheckpoint = scratchPath(s"checkpoint-$suffix-direct")
    createCheckpointedSource(directSource)
    createCheckpointedSource(managedSource)
    spark.sql(s"CREATE TABLE ${quoteIdentifier(directTarget)} (id INT, value STRING) USING DELTA").collect()
    val declaration =
      s"""CREATE STREAMING TABLE ${quoteIdentifier(managedTarget)}
         |USING DELTA
         |OPTIONS ('trigger' = 'availableNow')
         |AS SELECT id, value
         |FROM STREAM ${quoteIdentifier(managedSource)}
         |WITH ('maxFilesPerTrigger' = '1000')""".stripMargin
    ParityFixture(
      directSource,
      managedSource,
      directTarget,
      managedTarget,
      directCheckpoint,
      declaration
    )
  }

  private def createCheckpointedSource(name: String): Unit = {
    spark
      .sql(
        s"""CREATE TABLE ${quoteIdentifier(name)} (id INT, value STRING)
           |USING DELTA
           |TBLPROPERTIES ('delta.checkpointInterval' = '1')""".stripMargin
      )
      .collect()
    insertRows(name, "(1, 'initial')")
  }

  private def advanceSource(name: String): Unit =
    (2 to 4).foreach(id => insertRows(name, s"($id, 'later-$id')"))

  private def runDirect(fixture: ParityFixture): SqlCompletedRun =
    awaitStreamingRun {
      val query = track(
        spark.readStream
          .format("delta")
          .option("maxFilesPerTrigger", "1000")
          .table(fixture.directSource)
          .select("id", "value")
          .writeStream
          .format("delta")
          .outputMode("append")
          .option("checkpointLocation", fixture.directCheckpoint)
          .trigger(Trigger.AvailableNow())
          .toTable(fixture.directTarget)
      )
      SqlStreamingStatus(
        tableName = fixture.directTarget,
        queryId = query.id.toString,
        runId = query.runId.toString,
        status = "direct",
        checkpointLocation = fixture.directCheckpoint,
        definitionHash = "direct"
      )
    }

  private def runManaged(fixture: ParityFixture): SqlCompletedRun =
    awaitStreamingRun(createStreamingSql(fixture.managedDeclaration))

  private def assertSucceeded(run: SqlCompletedRun): Unit =
    run.exception shouldBe None

  private def catalogEntry(table: String) = {
    val entry = spark.sessionState.catalog.getTableMetadata(TableIdentifier(table))
    (entry.tableType, entry.provider, entry.storage.locationUri, entry.schema, entry.properties)
  }

  private def requiredHistoricalSnapshot(snapshot: StreamingCheckpointSnapshot): Long = {
    snapshot.semantics.sourceOffsets should have size 1
    val offset = snapshot.semantics.sourceOffsets.head
    offset.index shouldBe -1L
    offset.reservoirVersion - 1L
  }

  private def isTruncatedHistoryError(errorClass: String): Boolean =
    errorClass.contains("TRUNCATED_TRANSACTION_LOG") ||
      errorClass.contains("LOG_FILE_NOT_FOUND_FOR_STREAMING_SOURCE") ||
      errorClass.contains("MISSING_FILES")
}
