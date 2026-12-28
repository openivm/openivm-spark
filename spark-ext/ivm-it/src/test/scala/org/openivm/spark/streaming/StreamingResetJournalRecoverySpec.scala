package org.openivm.spark.streaming

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.StreamingDependencyCatalog
import org.scalatest.funspec.AnyFunSpec

import java.nio.charset.StandardCharsets
import java.util.UUID

class StreamingResetJournalRecoverySpec extends AnyFunSpec with StreamingSqlTestSupport {

  private val IndexDirectory = s"/${StreamingTableMetadata.ResetIndexDirectory}/"

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    StreamingPathFault.install(spark)
  }

  it("refuses a published v1 replacement without proof of both generations") {
    import StreamingTableMetadata._
    val table = "srjr_v1_proof"
    seed(table)
    val old     = resolveDeltaTarget(spark, Seq(table), requireTableIdMarker = true)
    val rebuild = declare(table, "id + 10", rebuild = true)
    StreamingPathFault.failNextDelete(_.contains(IndexDirectory))
    intercept[Exception](run(rebuild)).getMessage should include("Injected failure")
    asLegacyJournal(resetIndexPath(spark, old.identity))
    val intent      = pendingReset(table).get
    val replacement = readOwnedManifest(spark, Seq(table)).target
    val record      = StreamingDependencyCatalog.lookup(spark, old.identity).get
    def refuse(drop: String): Unit = {
      intercept[AnalysisException](run(rebuild)).getMessage should include("legacy rebuild")
      intercept[AnalysisException](spark.sql(s"DROP STREAMING TABLE $table").collect()).getMessage should include(
        drop
      )
      StreamingDropRecovery.requireNoPendingDrop(spark, old.identity)
      pendingReset(table) shouldBe Some(intent)
      readOwnedManifest(spark, Seq(table)).target shouldBe replacement
    }
    stampArchive(old, " ")
    refuse("legacy rebuild")
    stampArchive(old, intent.operationId)
    val conflicting = record.copy(tableId = UUID.randomUUID().toString)
    StreamingDependencyCatalog.publish(spark, conflicting)
    refuse("does not match its owned target generation")
    StreamingDependencyCatalog.lookup(spark, old.identity) shouldBe Some(conflicting)
  }

  override protected def afterEach(): Unit =
    try StreamingPathFault.disarm()
    finally super.afterEach()

  private def declare(table: String, projection: String, rebuild: Boolean): String = {
    val options = if (rebuild) " OPTIONS ('onQueryChange'='rebuild')" else ""
    s"CREATE STREAMING TABLE $table$options AS SELECT $projection AS id FROM STREAM ${table}_src"
  }

  private def run(statement: String): Unit = process(createStreamingSql(statement))

  private def seed(table: String): Unit = {
    createDeltaSource(s"${table}_src", "id INT")
    insertRows(s"${table}_src", "(1)")
    run(declare(table, "id", rebuild = false))
  }

  private def pendingReset(table: String): Option[StreamingTableResetIntent] =
    StreamingTableMetadata.pendingResetIntent(spark, StreamingTableMetadata.canonicalIdentity(spark, Seq(table)))

  private def asLegacyJournal(path: Path): Unit = {
    import StreamingTableMetadata._
    val fs = path.getFileSystem(spark.sessionState.newHadoopConf())
    val v1 = new ObjectMapper().readValue(readText(fs, path), classOf[ObjectNode])
    v1.remove("oldTableId")
    v1.remove("replacementTableId")
    writeReplacingAtomically(spark, path, v1.toString.getBytes(StandardCharsets.UTF_8))
  }

  // A pre-upgrade retry of a pending reset stamped its own operation on the root archive.
  private def stampArchive(old: StreamingTableTarget, operation: String): Unit = {
    import StreamingTableMetadata._
    val dirs = archivedCheckpoints(old)
    dirs should have size 1
    val event = new Path(dirs.head, ArchiveEventFile)
    val fs    = event.getFileSystem(spark.sessionState.newHadoopConf())
    val json  = new ObjectMapper().readValue(readText(fs, event), classOf[ObjectNode])
    json.path("operationId").asText() should not be operation
    json.put("operationId", operation)
    writeReplacingAtomically(spark, event, json.toString.getBytes(StandardCharsets.UTF_8))
  }

  private def stopWriter(target: StreamingTableTarget): Unit =
    spark.streams.active.filter(q => Option(q.name).exists(target.matchesQueryName)).foreach(_.stop())

  private def interrupt(table: String): StreamingTableTarget = {
    seed(table)
    val old = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(table), requireTableIdMarker = true)
    spark.sql(s"CREATE MATERIALIZED VIEW ${table}_mv AS SELECT id FROM $table").collect()
    StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => throw new IllegalStateException("Injected failure"))
    try
      intercept[IllegalStateException](run(declare(table, "id + 10", rebuild = true))).getMessage should include(
        "Injected failure"
      )
    finally StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => ())
    old
  }

  describe("streaming rebuild reset journal") {
    Seq("create", "drop").foreach { command =>
      it(s"recognizes a published v1 replacement archived by a resumed retry on $command") {
        import StreamingTableMetadata._
        val table = s"srjr_v1_$command"
        seed(table)
        val old     = resolveDeltaTarget(spark, Seq(table), requireTableIdMarker = true)
        val rebuild = declare(table, "id + 10", rebuild = true)
        StreamingPathFault.failNextDelete(_.contains(IndexDirectory))
        intercept[Exception](run(rebuild)).getMessage should include("Injected failure")
        val replacement = readOwnedManifest(spark, Seq(table)).target
        replacement.deltaTableId should not be old.deltaTableId
        asLegacyJournal(resetIndexPath(spark, old.identity))
        val legacy = pendingReset(table).get
        legacy.upstreamDropped shouldBe true
        legacy.replacementTableId shouldBe None
        stampArchive(old, "resumed-retry")
        if (command == "drop") {
          spark.sql(s"DROP STREAMING TABLE $table").collect()
          spark.catalog.tableExists(table) shouldBe false
        } else {
          intercept[AnalysisException](run(declare(table, "id + 20", rebuild = true)))
          pendingReset(table) shouldBe Some(legacy)
          run(rebuild)
          readOwnedManifest(spark, Seq(table)).target shouldBe replacement
          assertBagEqual(table, "SELECT 11 AS id")
        }
        pendingReset(table) shouldBe None
      }
    }

    it("keeps a v1 replacement reserved across a second interruption before manifest publication") {
      import StreamingTableMetadata._
      val table = "srjr_v1_retry"
      seed(table)
      val old     = resolveDeltaTarget(spark, Seq(table), requireTableIdMarker = true)
      val rebuild = declare(table, "id + 10", rebuild = true)
      StreamingPathFault.failNextRename(_.contains(IndexDirectory))
      intercept[Exception](run(rebuild)).getMessage should include("Injected failure")
      asLegacyJournal(resetIntentPath(spark, old))
      setAfterTargetCreatedHookForTesting(_ => throw new IllegalStateException("second interruption"))
      try intercept[IllegalStateException](run(rebuild)).getMessage should include("second interruption")
      finally setAfterTargetCreatedHookForTesting(_ => ())
      val next = interruptedCreation(spark, Seq(table)).get
      next.deltaTableId should not be old.deltaTableId
      stampArchive(old, "resumed-retry")
      run(rebuild)
      resolveDeltaTarget(spark, Seq(table), requireTableIdMarker = true) shouldBe next
      pendingReset(table) shouldBe None
      assertBagEqual(table, "SELECT 11 AS id")
    }

    Seq("missing", "retired").foreach { state =>
      it(s"publishes a pre-upgrade v1 replacement with a $state dependency record before clearing its journal") {
        import StreamingTableMetadata._
        val table = s"srjr_v1_base_$state"
        seed(table)
        val old     = resolveDeltaTarget(spark, Seq(table), requireTableIdMarker = true)
        val retired = StreamingDependencyCatalog.lookup(spark, old.identity).get
        val rebuild = declare(table, "id + 10", rebuild = true)
        StreamingPathFault.failNextDelete(_.contains(IndexDirectory))
        intercept[Exception](run(rebuild)).getMessage should include("Injected failure")
        val replacement = resolveDeltaTarget(spark, Seq(table), requireTableIdMarker = true)
        stopWriter(replacement)
        asLegacyJournal(resetIndexPath(spark, old.identity))
        val legacy = pendingReset(table).get
        legacy.reservedReplacementId should not be replacement.tableId
        if (state == "missing") StreamingDependencyCatalog.removeTargetRecordForTesting(spark, old.identity)
        else StreamingDependencyCatalog.publish(spark, retired)
        StreamingPathFault.failNextDelete(_.contains(IndexDirectory))
        intercept[Exception](run(rebuild)).getMessage should include("Injected failure")
        pendingReset(table) shouldBe Some(legacy)
        val published = StreamingDependencyCatalog.lookup(spark, old.identity).get
        (published.deltaTableId, published.tableId, published.definitionHash) shouldBe
          ((replacement.deltaTableId, replacement.tableId, legacy.replacementDefinitionHash))
        stopWriter(replacement)
        run(rebuild)
        pendingReset(table) shouldBe None
        resolveDeltaTarget(spark, Seq(table), requireTableIdMarker = true) shouldBe replacement
        StreamingDependencyCatalog.lookup(spark, old.identity) shouldBe Some(published)
        assertBagEqual(table, "SELECT 11 AS id")
      }
    }

    it("retries a rebuild whose reset index publication failed") {
      seed("srjr_publish")
      StreamingPathFault.failNextRename(_.contains(IndexDirectory))
      intercept[Exception](
        createStreamingSql(declare("srjr_publish", "id + 10", rebuild = true))
      ).getMessage should include("Injected failure")
      val old   = StreamingTableMetadata.readOwnedManifest(spark, Seq("srjr_publish")).target
      val index = StreamingTableMetadata.resetIndexPath(spark, old.identity)
      pathExists(index.toString) shouldBe false
      intercept[AnalysisException] {
        spark.sql("CREATE MATERIALIZED VIEW srjr_escape AS SELECT id FROM srjr_publish").collect()
      }.getMessage should include("has a pending rebuild")
      pathExists(index.toString) shouldBe false
      insertRows("srjr_publish_src", "(2)")
      run(declare("srjr_publish", "id + 10", rebuild = true))
      assertBagEqual("srjr_publish", "SELECT id + 10 AS id FROM srjr_publish_src")
      pendingReset("srjr_publish") shouldBe None
    }

    it("rebuilds again after the reset index deletion failed at completion") {
      seed("srjr_clear")
      StreamingPathFault.failNextDelete(_.contains(IndexDirectory))
      intercept[Exception](
        createStreamingSql(declare("srjr_clear", "id + 10", rebuild = true))
      ).getMessage should include("Injected failure")
      val live = StreamingTableMetadata.readOwnedManifest(spark, Seq("srjr_clear")).target
      pendingReset("srjr_clear").flatMap(_.replacementTableId) shouldBe Some(live.tableId)
      run(declare("srjr_clear", "id + 10", rebuild = true))
      StreamingTableMetadata.readOwnedManifest(spark, Seq("srjr_clear")).target shouldBe live
      pendingReset("srjr_clear") shouldBe None
      insertRows("srjr_clear_src", "(2)")
      run(declare("srjr_clear", "id + 20", rebuild = true))
      assertBagEqual("srjr_clear", "SELECT id + 20 AS id FROM srjr_clear_src")
      pendingReset("srjr_clear") shouldBe None
    }

    it("keeps disagreeing copies intact and recovers an index-only unfinished operation") {
      import StreamingTableMetadata._
      val table       = "srjr_conflict"
      val old         = interrupt(table)
      val sibling     = resetIntentPath(spark, old)
      val index       = resetIndexPath(spark, old.identity)
      val fs          = index.getFileSystem(spark.sessionState.newHadoopConf())
      val original    = readText(fs, index)
      val conflicting = original.replace(pendingReset(table).get.operationId, "other-operation")
      writeReplacingAtomically(spark, index, conflicting.getBytes(StandardCharsets.UTF_8))
      val rebuild = declare(table, "id + 10", rebuild = true)
      Seq(rebuild, s"DROP STREAMING TABLE $table").foreach { command =>
        intercept[AnalysisException](spark.sql(command).collect()).getMessage should include("disagree")
        readText(fs, sibling) shouldBe original
        readText(fs, index) shouldBe conflicting
      }
      writeReplacingAtomically(spark, index, original.getBytes(StandardCharsets.UTF_8))
      fs.delete(sibling, false) shouldBe true
      intercept[AnalysisException](run(declare(table, "id + 20", rebuild = true)))
      fs.exists(sibling) shouldBe false
      assertBagEqual(s"${table}_mv", "SELECT 1 AS id")
      run(rebuild)
      assertBagEqual(table, "SELECT 11 AS id")
      pendingReset(table) shouldBe None
    }

    it("retains DROP and its exact dependency record until both reset copies are retired") {
      import StreamingTableMetadata._
      val table  = "srjr_handback"
      val old    = interrupt(table)
      val record = StreamingDependencyCatalog.lookup(spark, old.identity).get
      val intent = pendingReset(table).get
      val index  = resetIndexPath(spark, old.identity)
      val fs     = index.getFileSystem(spark.sessionState.newHadoopConf())
      val drop   = s"DROP STREAMING TABLE IF EXISTS $table"
      StreamingPathFault.failNextDelete(_.contains(IndexDirectory))
      intercept[Exception](spark.sql(drop).collect()).getMessage should include("Injected failure")
      spark.catalog.tableExists(table) shouldBe false
      fs.exists(resetIntentPath(spark, old)) shouldBe false
      pendingReset(table) shouldBe Some(intent)
      StreamingDependencyCatalog.lookup(spark, old.identity) shouldBe Some(record)
      val fresh = declare(table, "id + 30", rebuild = false)
      intercept[AnalysisException](run(fresh)).getMessage should include("retry DROP")

      val original = readText(fs, index)
      val other    = original.replace(intent.operationId, "another-reset")
      writeReplacingAtomically(spark, index, other.getBytes(StandardCharsets.UTF_8))
      intercept[AnalysisException](spark.sql(drop).collect()).getMessage should include("changed during DROP")
      readText(fs, index) shouldBe other
      writeReplacingAtomically(spark, index, original.getBytes(StandardCharsets.UTF_8))
      spark.sql(drop).head().getAs[String]("status") shouldBe "dropped"
      archivedCheckpoints(old) should have size 1
      pendingReset(table) shouldBe None
      StreamingDependencyCatalog.lookup(spark, old.identity) shouldBe None
      run(fresh)
      assertBagEqual(table, "SELECT 31 AS id")
    }

    it("does not carry an interrupted reset journal across DROP and CREATE") {
      seed("srjr_drop")
      StreamingPathFault.failNextRename(_.contains(IndexDirectory))
      intercept[Exception](run(declare("srjr_drop", "id + 10", rebuild = true))).getMessage should include(
        "Injected failure"
      )
      val old     = StreamingTableMetadata.readOwnedManifest(spark, Seq("srjr_drop")).target
      val sibling = StreamingTableMetadata.resetIntentPath(spark, old)
      StreamingPathFault.failNextDelete(_ == sibling.toUri.getPath)
      intercept[Exception](spark.sql("DROP STREAMING TABLE srjr_drop").collect()).getMessage should include(
        "Injected failure"
      )
      pathExists(sibling.toString) shouldBe true
      spark.sql("DROP STREAMING TABLE srjr_drop").collect()
      pathExists(sibling.toString) shouldBe false
      run(declare("srjr_drop", "id", rebuild = false))
      run(declare("srjr_drop", "id + 30", rebuild = true))
      assertBagEqual("srjr_drop", "SELECT id + 30 AS id FROM srjr_drop_src")
      pendingReset("srjr_drop") shouldBe None
    }
  }
}
