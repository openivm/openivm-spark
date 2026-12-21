package org.openivm.spark.streaming

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, StreamingDependencyCatalog}
import org.scalatest.funspec.AnyFunSpec

import java.nio.charset.StandardCharsets
import java.util.UUID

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

  // Pre-upgrade journals carried neither the original nor a reserved replacement ID.
  private def asLegacy(original: StreamingTableTarget): StreamingTableResetIntent = {
    val copies = Seq(resetIntentPath(spark, original), resetIndexPath(spark, original.identity))
    val fs     = copies.head.getFileSystem(spark.sessionState.newHadoopConf())
    copies
      .filter(fs.exists)
      .foreach(rewrite(_) { v1 =>
        v1.remove("oldTableId")
        v1.remove("replacementTableId")
      })
    val legacy = pendingResetIntent(spark, original.identity).get
    legacy.replacementTableId shouldBe None
    legacy
  }

  private def interruptCreate(table: String, bound: Boolean): StreamingTableTarget = {
    val hook: Seq[String] => Unit = _ => throw new IllegalStateException("base interruption")
    if (bound) setAfterTargetBoundHookForTesting(hook) else setAfterTargetCreatedHookForTesting(hook)
    try intercept[IllegalStateException](run(rebuild(table))).getMessage should include("base interruption")
    finally {
      setAfterTargetCreatedHookForTesting(_ => ())
      setAfterTargetBoundHookForTesting(_ => ())
    }
    interruptedCreation(spark, Seq(table)).get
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
        val legacy = asLegacy(original)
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
        val next     = interruptCreate(table, bound)
        asLegacy(original).reservedReplacementId should not be next.tableId
        if (!bound) interruptCreate(table, bound = true) shouldBe next
        else {
          intercept[AnalysisException](spark.sql(s"DROP STREAMING TABLE $table").collect())
          interruptedCreation(spark, Seq(table)) shouldBe Some(next)
        }
        run(rebuild(table))
        target(table) shouldBe next
        pendingResetIntent(spark, original.identity) shouldBe None
        StreamingDependencyCatalog.lookup(spark, next.identity).map(r => (r.deltaTableId, r.tableId)) shouldBe
          Some((next.deltaTableId, next.tableId))
        assertBagEqual(table, "SELECT 11 AS id")
      }
    }

    it("refuses a base replacement whose generations are not proven") {
      val table    = "slrr_base_refused"
      val original = seed(table)
      val record   = StreamingDependencyCatalog.lookup(spark, original.identity).get
      val next     = interruptCreate(table, bound = false)
      val legacy   = asLegacy(original)
      val log      = DeltaLog.forTable(spark, new Path(next.dataPath))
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
      refuse(spark.sql(s"ALTER TABLE $table SET TBLPROPERTIES ('slrr.touched'='true')").collect())
    }
  }
}
