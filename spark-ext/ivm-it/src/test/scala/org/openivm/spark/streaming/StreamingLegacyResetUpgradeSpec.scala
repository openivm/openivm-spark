package org.openivm.spark.streaming

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.{FeatureGate, StreamingDependencyCatalog}
import org.scalatest.funspec.AnyFunSpec

import java.nio.charset.StandardCharsets

private[streaming] abstract class LegacyResetUpgradeCases extends AnyFunSpec with StreamingSqlTestSupport {
  import StreamingTableMetadata._

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    StreamingPathFault.install(spark)
    spark.conf.set(ManifestReadRetryTimeoutMsKey, "500")
  }

  override protected def afterEach(): Unit =
    try StreamingPathFault.disarm()
    finally super.afterEach()

  protected def seed(name: String, location: String = ""): StreamingTableTarget = {
    createDeltaSource(s"${name}_src", "id INT")
    insertRows(s"${name}_src", "(1)")
    start(name, s"${name}_src", location)
  }

  protected def start(name: String, source: String, location: String): StreamingTableTarget = {
    process(createStreamingSql(s"CREATE STREAMING TABLE $name $location AS SELECT id FROM STREAM $source"))
    stopStreamingSql(name)
    registeredTarget(spark, Seq(name))
  }

  protected def rebuild(name: String, source: String, location: String = ""): String =
    s"CREATE STREAMING TABLE $name OPTIONS ('onQueryChange'='rebuild') $location AS SELECT id + 10 AS id FROM STREAM $source"

  protected def drop(name: String): Unit =
    spark.sql(s"DROP STREAMING TABLE $name").head().getAs[String]("status") shouldBe "dropped"

  protected def delayedMove(old: StreamingTableTarget, context: StreamingArchiveContext): Path = {
    val live = new Path(old.checkpointLocation, ArchiveEventFile)
    val fs   = live.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(live)) {
      StreamingPathFault.failNextRename(_.contains(s"/$CheckpointDirectory-"))
      intercept[Exception](archiveCheckpoint(spark, old, context)).getMessage should include("Injected failure")
    }
    val saved = readText(fs, live)
    val first = checkpointArchiveEvent(new Path(old.checkpointLocation)).path("archivedAtUtcEpochMillis").asLong()
    if (System.currentTimeMillis() == first) Thread.sleep(2L)
    // The pre-upgrade archive retry chose a fresh directory but retained the failed attempt's event.
    val moved = new Path(archiveCheckpoint(spark, old, context.copy(operationId = "second-attempt")).get)
    readText(fs, new Path(moved, ArchiveEventFile)) shouldBe saved
    moved.getName.stripPrefix(s"$CheckpointDirectory-").toLong should be > first
    fs.makeQualified(moved)
  }

  protected def resumeBase(
      old: StreamingTableTarget,
      stage: String,
      delayed: Boolean,
      progress: Boolean
  ): Option[StreamingTableTarget] = {
    val name                       = old.name.last
    val record                     = StreamingDependencyCatalog.lookup(spark, old.identity).get
    val (spec, definition, intent) = LegacyRebuildFixture.begin(spark, old, rebuild(name, s"${name}_src"))
    val context =
      StreamingArchiveContext("rebuild", intent.operationId, old.identity, rebuildDecision = intent.rebuildDecision)
    if (delayed) delayedMove(old, context) else archiveCheckpoint(spark, old, context)
    unlink(spark, old)
    StreamingTableRegistry.forget(spark, StreamingTableRegistry.targetKey(old))
    StreamingDependencyWitness.retire(spark, old.identity, old.deltaTableId)
    if (progress) updateResetIntent(spark, intent, intent.copy(upstreamDropped = true))
    else pathExists(old.dataPath) shouldBe false
    if (stage == "empty") None
    else {
      val schema = StreamingDatasetAccess.ofRows(spark, StreamingViewResolver.expand(spark, spec.query)).schema
      val next   = createOwnedTarget(spark, spec, schema, definition)
      if (stage != "bound") writeManifest(spark, next, definition)
      if (stage == "published")
        StreamingDependencyCatalog.publish(
          spark,
          record.copy(tableId = next.tableId, deltaTableId = next.deltaTableId, definitionHash = definition.fingerprint)
        )
      Some(next)
    }
  }
}

class StreamingLegacyResetUpgradeSpec extends LegacyResetUpgradeCases {
  import StreamingTableMetadata._

  Seq(
    ("empty", true, true),
    ("bound", true, true),
    ("manifest", false, false),
    ("published", true, false)
  ).foreach { case (stage, delayed, progress) =>
    it(s"resumes the exact base retry at $stage without deleting its new generation") {
      val name   = s"slru_$stage"
      val old    = seed(name)
      val next   = resumeBase(old, stage, delayed, progress)
      val intent = pendingResetIntent(spark, old).get
      intent.upstreamDropped shouldBe progress
      val archive   = archivedCheckpoints(old).head
      val saved     = checkpointArchiveEvent(archive)
      val requested = rebuild(name, s"${name}_src")
      intercept[AnalysisException](createStreamingSql(requested.replace("+ 10", "+ 20")))
      pendingResetIntent(spark, old) shouldBe Some(intent)
      process(createStreamingSql(requested))
      val current = registeredTarget(spark, Seq(name))
      current.deltaTableId should not be old.deltaTableId
      next.foreach(t => current shouldBe t)
      StreamingDependencyCatalog.lookup(spark, old.identity).map(_.tableId) shouldBe Some(current.tableId)
      pendingResetIntent(spark, old) shouldBe None
      archivedCheckpoints(old) shouldBe Seq(archive)
      checkpointArchiveEvent(archive) shouldBe saved
      assertBagEqual(name, "SELECT 11 AS id")
    }
  }

  it("refuses an ambiguous or earlier archive before repairing lagging progress or binding") {
    val name      = "slru_ambiguous"
    val old       = seed(name)
    val requested = rebuild(name, s"${name}_src")
    val next      = LegacyRebuildFixture.register(spark, old, requested, bound = false, persistProgress = false)
    val dir       = archivedCheckpoints(old).head
    val event     = new Path(dir, ArchiveEventFile)
    val fs        = dir.getFileSystem(spark.sessionState.newHadoopConf())
    val proof     = readText(fs, event)
    val time      = checkpointArchiveEvent(dir).path("archivedAtUtcEpochMillis").asLong()
    val index     = resetIndexPath(spark, old.identity)
    val sibling   = resetIntentPath(spark, old)
    val bytes     = readText(fs, sibling)
    fs.delete(index, false) shouldBe true
    def refuse(): Unit = {
      intercept[AnalysisException](createStreamingSql(requested))
      fs.exists(index) shouldBe false
      readText(fs, sibling) shouldBe bytes
      interruptedCreation(spark, Seq(name)) shouldBe Some(next)
      DeltaLog.forTable(spark, new Path(next.dataPath)).update().version shouldBe 0L
      StreamingDependencyCatalog.lookup(spark, old.identity) shouldBe None
    }
    val other = new Path(dir.getParent, s"$CheckpointDirectory-${time + 1}")
    writeNewAtomically(fs, new Path(other, ArchiveEventFile), proof.getBytes(StandardCharsets.UTF_8))
    refuse()
    val earlier = new Path(dir.getParent, s"$CheckpointDirectory-${time - 1}")
    fs.rename(other, other.suffix(".held")) shouldBe true
    fs.rename(dir, earlier) shouldBe true
    refuse()
    fs.rename(earlier, dir) shouldBe true
    process(createStreamingSql(requested))
    registeredTarget(spark, Seq(name)) shouldBe next
    assertBagEqual(name, "SELECT 11 AS id")
  }

  for {
    which  <- Seq("root", "child")
    action <- Seq("create", "drop")
  } {
    it(s"retains a later base rename for a still-registered $which on $action") {
      val name = s"slru_moved_${which}_$action"
      val root = seed(name)
      val old  = if (which == "child") start(s"${name}_child", name, "") else root
      StreamingPathFault.failNextRename(_.contains(s"/$CheckpointDirectory-"))
      intercept[Exception](createStreamingSql(rebuild(name, s"${name}_src"))).getMessage should include(
        "Injected failure"
      )
      val intent = pendingResetIntent(spark, root).get
      val context =
        if (which == "child")
          StreamingArchiveContext(
            "cascade",
            intent.operationId,
            root.identity,
            Some(root.identity),
            intent.rebuildDecision
          )
        else
          StreamingArchiveContext(
            "rebuild",
            intent.operationId,
            root.identity,
            rebuildDecision = intent.rebuildDecision
          )
      val moved = delayedMove(old, context)
      val proof = checkpointArchiveEvent(moved)
      def retry(): Unit =
        if (action == "drop") drop(name) else process(createStreamingSql(rebuild(name, s"${name}_src")))
      intercept[AnalysisException](retry())
      StreamingDropRecovery.requireNoPendingDrop(spark, old.identity)
      registeredTarget(spark, old.name) shouldBe old
      pendingResetIntent(spark, root) shouldBe Some(intent)
      LegacyRebuildFixture.asLegacy(spark, root)
      if (action == "drop") {
        StreamingPathFault.failNextDelete(_.contains("/_openivm-streaming-drops-v1/"))
        intercept[Exception](retry()).getMessage should include("Injected failure")
      }
      retry()
      pendingResetIntent(spark, root) shouldBe None
      if (action == "create") assertBagEqual(name, "SELECT 11 AS id")
      if (action == "drop" || which == "child") spark.catalog.tableExists(old.sqlIdentifier) shouldBe false
      archivedCheckpoints(old) shouldBe Seq(moved)
      checkpointArchiveEvent(moved) shouldBe proof
    }
  }
}

class StreamingLegacyDropUpgradeSpec extends LegacyResetUpgradeCases {
  import StreamingTableMetadata._
  import StreamingTableDefinition.sha256

  Seq("ticket", "live", "archived", "unlinked", "parked", "retiring", "child", "published").foreach { cut =>
    it(s"retains the original pre-upgrade DROP binding at $cut") {
      val root     = s"sldu_$cut"
      val name     = if (cut == "child") s"${root}_child" else root
      val location = if (cut == "published") "" else s"LOCATION '${scratchPath(name)}'"
      val target =
        if (cut == "published") resumeBase(seed(name), cut, delayed = true, progress = false).get
        else {
          val original = if (cut == "child") { seed(root); start(name, root, location) }
          else seed(name, location)
          LegacyRebuildFixture.begin(
            spark,
            original,
            rebuild(name, if (cut == "child") root else s"${name}_src", location)
          )
          original
        }
      val record  = StreamingDependencyCatalog.lookup(spark, target.identity).get
      val ticket  = new Path(StreamingDropRecovery.directory(spark), s"${sha256(target.identity)}.json")
      val fs      = ticket.getFileSystem(spark.sessionState.newHadoopConf())
      val json    = new ObjectMapper()
      val receipt = json.createObjectNode()
      receipt.put("format", "openivm-streaming-drop-v1")
      receipt.put("retiring", false)
      receipt.put("archiveRoot", normalizePath(spark, spark.conf.get(FeatureGate.StreamingCheckpointArchiveUriKey)))
      receipt.set[JsonNode]("dependency", json.readTree(StreamingDependencyCatalog.targetJson(record)))
      val binding = sha256(receipt.toString)
      val data    = new Path(target.dataPath)
      val parked  = new Path(data.getParent, s"_openivm-streaming-retire-$binding")
      writeNewAtomically(fs, ticket, receipt.toString.getBytes(StandardCharsets.UTF_8))
      val context = if (cut == "child") {
        val parent = registeredTarget(spark, Seq(root))
        StreamingArchiveContext("cascade", "old-drop", parent.identity, Some(parent.identity))
      } else StreamingArchiveContext("drop", "old-drop", target.identity)
      def move(): Unit = { archiveCheckpoint(spark, target, context, Some(binding)); () }
      if (cut == "live") {
        StreamingPathFault.failNextRename(_.contains(s"/$CheckpointDirectory-"))
        intercept[Exception](move()).getMessage should include("Injected failure")
      } else if (cut != "ticket") move()
      if (Set("unlinked", "parked", "retiring", "child")(cut)) unlink(spark, target)
      if (Set("parked", "retiring", "child")(cut)) fs.rename(data, parked) shouldBe true
      if (cut == "retiring") {
        receipt.put("retiring", true)
        writeReplacingAtomically(spark, ticket, receipt.toString.getBytes(StandardCharsets.UTF_8))
      }
      val index   = resetIndexPath(spark, target.identity)
      val sibling = resetIntentPath(spark, target)
      val intent  = pendingResetIntent(spark, target).get
      if (cut == "archived") {
        StreamingPathFault.failNextDelete(_ == ticket.toUri.getPath)
        intercept[Exception](drop(root)).getMessage should include("Injected failure")
        pendingResetIntent(spark, target) shouldBe None
        fs.exists(ticket) shouldBe true
        StreamingDependencyCatalog.lookup(spark, target.identity) shouldBe Some(record)
      }
      if (cut == "ticket") {
        val original = readText(fs, sibling)
        val reserved = json.readValue(original, classOf[ObjectNode])
        reserved.put("oldTableId", target.tableId)
        reserved.put("replacementTableId", "reserved")
        Seq(index, sibling).foreach(p =>
          writeReplacingAtomically(spark, p, reserved.toString.getBytes(StandardCharsets.UTF_8))
        )
        intercept[AnalysisException](drop(root))
        readText(fs, ticket) shouldBe receipt.toString
        registeredTarget(spark, Seq(name)) shouldBe target
        archivedCheckpoints(target) shouldBe empty
        Seq(index, sibling).foreach { p =>
          readText(fs, p) shouldBe reserved.toString
          writeReplacingAtomically(spark, p, original.getBytes(StandardCharsets.UTF_8))
        }
      }
      if (cut == "parked") {
        val event    = new Path(archivedCheckpoints(target).head, ArchiveEventFile)
        val saved    = readText(fs, event)
        val conflict = saved.replace(binding, sha256("another DROP"))
        writeReplacingAtomically(spark, event, conflict.getBytes(StandardCharsets.UTF_8))
        intercept[AnalysisException](drop(root))
        readText(fs, event) shouldBe conflict
        readText(fs, ticket) shouldBe receipt.toString
        pendingResetIntent(spark, target) shouldBe Some(intent)
        fs.exists(parked) shouldBe true
        writeReplacingAtomically(spark, event, saved.getBytes(StandardCharsets.UTF_8))
      }
      if (cut == "child" || cut == "retiring") {
        StreamingPathFault.failNextDelete(_ == index.toUri.getPath)
        intercept[Exception](drop(root)).getMessage should include("Injected failure")
        fs.exists(sibling) shouldBe false
        StreamingDependencyCatalog.lookup(spark, target.identity) shouldBe Some(record)
        val saved    = readText(fs, index)
        val changed  = saved.replace(intent.operationId, "different-operation")
        val retained = readText(fs, ticket)
        writeReplacingAtomically(spark, index, changed.getBytes(StandardCharsets.UTF_8))
        intercept[AnalysisException](drop(root))
        readText(fs, index) shouldBe changed
        readText(fs, ticket) shouldBe retained
        StreamingDependencyCatalog.lookup(spark, target.identity) shouldBe Some(record)
        writeReplacingAtomically(spark, index, saved.getBytes(StandardCharsets.UTF_8))
      }
      drop(root)
      Seq(ticket, data, parked, index, sibling).foreach(p => fs.exists(p) shouldBe false)
      StreamingDependencyCatalog.lookup(spark, target.identity) shouldBe None
      val archives = archivedCheckpoints(target).map(checkpointArchiveEvent)
      archives.filter(_.path("dropReceipt").asText() == binding) should have size 1
      spark.catalog.tableExists(root) shouldBe false
    }
  }
}
