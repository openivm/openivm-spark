package org.openivm.spark.streaming

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.commands.CreateStreamingTableCommand
import org.openivm.spark.common.{FeatureGate, StreamingDependencyCatalog}
import org.scalatest.Assertions._
import org.scalatest.funspec.AnyFunSpec

import java.nio.charset.StandardCharsets
import java.util.UUID

private[streaming] object LegacyRebuildFixture {
  import StreamingTableMetadata._

  def asLegacy(spark: SparkSession, original: StreamingTableTarget): StreamingTableResetIntent = {
    val copies = Seq(resetIntentPath(spark, original), resetIndexPath(spark, original.identity))
    val fs     = copies.head.getFileSystem(spark.sessionState.newHadoopConf())
    copies.filter(fs.exists).foreach { path =>
      val v1 = new ObjectMapper().readValue(readText(fs, path), classOf[ObjectNode])
      v1.remove("oldTableId")
      v1.remove("replacementTableId")
      writeReplacingAtomically(spark, path, v1.toString.getBytes(StandardCharsets.UTF_8))
    }
    pendingResetIntent(spark, original).get
  }

  private def parsed(spark: SparkSession, sql: String) =
    spark.sessionState.sqlParser.parsePlan(sql).asInstanceOf[CreateStreamingTableCommand].spec

  def begin(
      spark: SparkSession,
      original: StreamingTableTarget,
      statement: String
  ): (StreamingTableSpec, StreamingTableDefinition, StreamingTableResetIntent) = {
    val spec  = parsed(spark, statement)
    val frame = StreamingDatasetAccess.ofRows(spark, StreamingViewResolver.expand(spark, spec.query))
    val definition = StreamingTableDefinition
      .build(
        spark,
        spec,
        frame.queryExecution.analyzed,
        original.identity,
        StreamingRuntimeOptions.parse(spec.options)
      )
      .copy(inputScopeDigest = StreamingTableManager.inputPlan(spark, spec).map(_.digest))
    val old = readManifest(spark, original)
    val decision =
      StreamingTableDefinition.rebuildDecision(old.definitionHash, old.semanticJson, old.diagnosticJson, definition)
    writeOrVerifyResetIntent(spark, original, definition.fingerprint, old.sourcePaths, decision)
    (spec, definition, asLegacy(spark, original))
  }

  // The old manager retired the original, then called createOwnedTarget without a reset reservation.
  def register(
      spark: SparkSession,
      original: StreamingTableTarget,
      statement: String,
      bound: Boolean,
      physical: Option[String] = None,
      persistProgress: Boolean = true
  ): StreamingTableTarget = {
    val (spec, definition, intent) = begin(spark, original, statement)
    dropOwnedCatalogAndData(
      spark,
      original,
      intent.sourcePaths,
      StreamingArchiveContext(
        "rebuild",
        intent.operationId,
        original.identity,
        rebuildDecision = intent.rebuildDecision
      )
    )
    StreamingTableRegistry.forget(spark, StreamingTableRegistry.targetKey(original))
    StreamingDependencyWitness.retire(spark, original.identity, original.deltaTableId)
    if (persistProgress) updateResetIntent(spark, intent, intent.copy(upstreamDropped = true))
    else deleteResetOwnedPath(spark, original, intent, intent.sourcePaths)

    val actual = physical.map(parsed(spark, _)).getOrElse(spec)
    val schema = StreamingDatasetAccess.ofRows(spark, StreamingViewResolver.expand(spark, actual.query)).schema
    val hook: Seq[String] => Unit = _ => throw new IllegalStateException("base interruption")
    if (bound) setAfterTargetBoundHookForTesting(hook) else setAfterTargetCreatedHookForTesting(hook)
    try {
      val error = intercept[IllegalStateException](createOwnedTarget(spark, actual, schema, definition))
      assert(error.getMessage == "base interruption")
    } finally {
      setAfterTargetCreatedHookForTesting(_ => ())
      setAfterTargetBoundHookForTesting(_ => ())
    }
    interruptedCreation(spark, spec.name).get
  }
}

class StreamingLegacyRebuildRecoverySpec extends AnyFunSpec with StreamingSqlTestSupport {
  import StreamingTableMetadata._

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    StreamingPathFault.install(spark)
  }

  override protected def afterEach(): Unit =
    try StreamingPathFault.disarm()
    finally super.afterEach()

  private def run(statement: String): Unit = process(createStreamingSql(statement))

  private def rebuild(table: String): String =
    s"CREATE STREAMING TABLE $table OPTIONS ('onQueryChange'='rebuild') " +
      s"AS SELECT id + 10 AS id FROM STREAM ${table}_src"

  private def seed(table: String): StreamingTableTarget = {
    createDeltaSource(s"${table}_src", "id INT")
    insertRows(s"${table}_src", "(1)")
    run(s"CREATE STREAMING TABLE $table AS SELECT id FROM STREAM ${table}_src")
    target(table)
  }

  private def target(table: String): StreamingTableTarget =
    resolveDeltaTarget(spark, Seq(table), requireTableIdMarker = true)

  private def rewrite(path: Path)(edit: ObjectNode => Unit): Unit = {
    val json = new ObjectMapper()
      .readValue(readText(path.getFileSystem(spark.sessionState.newHadoopConf()), path), classOf[ObjectNode])
    edit(json)
    writeReplacingAtomically(spark, path, json.toString.getBytes(StandardCharsets.UTF_8))
  }

  describe("pre-upgrade rebuild recovery") {
    for {
      child   <- Seq(false, true)
      command <- Seq("create", "drop")
    } {
      val which = if (child) "child" else "root"
      it(s"accepts a base retry's own operation on the live $which event on $command") {
        val root     = s"slrr_${command}_$which"
        val name     = if (child) s"${root}_child" else root
        val original = seed(root)
        if (child) run(s"CREATE STREAMING TABLE $name AS SELECT id FROM STREAM $root")
        val old  = target(name)
        val dest = archivePath(spark, old, spark.conf.get(FeatureGate.StreamingCheckpointArchiveUriKey))
        StreamingPathFault.failNextRename(_.startsWith(s"${dest.toUri.getPath}/$CheckpointDirectory-"))
        intercept[Exception](run(rebuild(root))).getMessage should include("Injected failure")
        val legacy = LegacyRebuildFixture.asLegacy(spark, original)
        val event  = new Path(old.checkpointLocation, ArchiveEventFile)
        def retry(): Unit =
          if (command == "drop") spark.sql(s"DROP STREAMING TABLE $root").collect() else run(rebuild(root))
        rewrite(event)(_.put("operationId", " "))
        intercept[AnalysisException](retry())
        StreamingDropRecovery.requireNoPendingDrop(spark, original.identity)
        pendingResetIntent(spark, original.identity) shouldBe Some(legacy)
        target(name) shouldBe old
        rewrite(event)(_.put("operationId", "base-retry"))
        retry()
        if (command == "create") assertBagEqual(root, "SELECT 11 AS id")
        else spark.catalog.tableExists(root) shouldBe false
        if (child) spark.catalog.tableExists(name) shouldBe false
        pendingResetIntent(spark, original.identity) shouldBe None
        checkpointArchiveEvent(archivedCheckpoints(old).head).path("operationId").asText() shouldBe "base-retry"
      }
    }

    Seq(false, true).foreach { bound =>
      it(s"keeps a base replacement registered ${if (bound) "after" else "before"} binding without a manifest") {
        val table    = s"slrr_base_${if (bound) "bound" else "new"}"
        val original = seed(table)
        stopStreamingSql(table)
        val next   = LegacyRebuildFixture.register(spark, original, rebuild(table), bound)
        val legacy = pendingResetIntent(spark, original).get
        legacy.reservedReplacementId should not be next.tableId
        if (bound) {
          intercept[AnalysisException](spark.sql(s"DROP STREAMING TABLE $table").collect())
          interruptedCreation(spark, Seq(table)) shouldBe Some(next)
        }
        setAfterTargetBoundHookForTesting(_ => throw new IllegalStateException("retry interruption"))
        try intercept[IllegalStateException](run(rebuild(table))).getMessage should include("retry interruption")
        finally setAfterTargetBoundHookForTesting(_ => ())
        DeltaLog.forTable(spark, new Path(next.dataPath)).update().version shouldBe 1L
        interruptedCreation(spark, Seq(table)) shouldBe Some(next)
        pendingResetIntent(spark, original) shouldBe Some(legacy)
        run(rebuild(table))
        target(table) shouldBe next
        pendingResetIntent(spark, original.identity) shouldBe None
        StreamingDependencyCatalog.lookup(spark, next.identity).map(r => (r.deltaTableId, r.tableId)) shouldBe
          Some((next.deltaTableId, next.tableId))
        assertBagEqual(table, "SELECT 11 AS id")
      }
    }

    Seq("schema", "partitioning", "property").foreach { mismatch =>
      it(s"refuses pristine legacy $mismatch drift before binding or repairing the journal") {
        val table    = s"slrr_drift_$mismatch"
        val original = seed(table)
        stopStreamingSql(table)
        val requested = s"CREATE STREAMING TABLE $table OPTIONS ('onQueryChange'='rebuild') " +
          s"TBLPROPERTIES ('slrr.mode'='requested') AS SELECT id + 10 AS id, id AS part FROM STREAM ${table}_src"
        val physical = mismatch match {
          case "schema"       => requested.replace("id + 10", "CAST(id + 10 AS BIGINT)")
          case "partitioning" => requested.replace(" OPTIONS", " PARTITIONED BY (part) OPTIONS")
          case "property"     => requested.replace("'requested'", "'different'")
        }
        val next   = LegacyRebuildFixture.register(spark, original, requested, bound = false, physical = Some(physical))
        val log    = DeltaLog.forTable(spark, new Path(next.dataPath))
        val before = log.update()
        before.version shouldBe 0L
        val record  = StreamingDependencyCatalog.lookup(spark, next.identity)
        val index   = resetIndexPath(spark, next.identity)
        val journal = resetIntentPath(spark, original)
        val fs      = journal.getFileSystem(spark.sessionState.newHadoopConf())
        val bytes   = readText(fs, journal)
        fs.delete(index, false) shouldBe true
        val error = intercept[AnalysisException](run(requested))
        log.update().version shouldBe before.version
        log.update().metadata shouldBe before.metadata
        val reason = if (mismatch == "property") "stored table property 'slrr.mode'" else s"$mismatch drifted"
        error.getMessage should include(reason)
        interruptedCreation(spark, Seq(table)) shouldBe Some(next)
        StreamingDependencyCatalog.lookup(spark, next.identity) shouldBe record
        StreamingDependencyWitness.witnessed(spark, next.dataPath) shouldBe false
        fs.exists(definitionPath(next)) shouldBe false
        fs.exists(index) shouldBe false
        readText(fs, journal) shouldBe bytes
      }
    }

    it("refuses a base replacement whose generations are not proven") {
      val table    = "slrr_base_refused"
      val original = seed(table)
      val record   = StreamingDependencyCatalog.lookup(spark, original.identity).get
      stopStreamingSql(table)
      val next   = LegacyRebuildFixture.register(spark, original, rebuild(table), bound = false)
      val legacy = pendingResetIntent(spark, original).get
      val log    = DeltaLog.forTable(spark, new Path(next.dataPath))
      def refuse(change: => Unit): Unit = {
        change
        val version = log.update().version
        intercept[AnalysisException](run(rebuild(table))).getMessage should include("legacy rebuild")
        log.update().version shouldBe version
        interruptedCreation(spark, Seq(table)) shouldBe Some(next)
        pendingResetIntent(spark, original.identity) shouldBe Some(legacy)
      }
      val archived = new Path(archivedCheckpoints(original).head, ArchiveEventFile)
      refuse(rewrite(archived)(_.put("operationId", "")))
      rewrite(archived)(_.put("operationId", legacy.operationId))
      refuse(StreamingDependencyCatalog.publish(spark, record.copy(tableId = UUID.randomUUID().toString)))
      StreamingDependencyCatalog.removeTargetRecordForTesting(spark, original.identity)
      val pending = new Path(next.dataPath, "_openivm-pending-definition-v1.json")
      val fs      = pending.getFileSystem(spark.sessionState.newHadoopConf())
      refuse(writeNewAtomically(fs, pending, "{}".getBytes(StandardCharsets.UTF_8)))
      readText(fs, pending) shouldBe "{}"
      fs.delete(pending, false) shouldBe true
      refuse(spark.sql(s"ALTER TABLE $table SET TBLPROPERTIES ('slrr.touched'='true')").collect())
    }
  }
}
