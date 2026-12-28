package org.openivm.spark.streaming

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, StreamingDependencyCatalog}
import org.scalatest.funspec.AnyFunSpec

import java.nio.charset.StandardCharsets

class StreamingRebuildArchiveRecoverySpec extends AnyFunSpec with StreamingSqlTestSupport {
  import StreamingTableMetadata._

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    StreamingPathFault.install(spark)
    spark.conf.set(ManifestReadRetryTimeoutMsKey, "500")
  }

  override protected def afterEach(): Unit =
    try StreamingPathFault.disarm()
    finally super.afterEach()

  for {
    child   <- Seq(false, true)
    moved   <- Seq(false, true)
    abandon <- Seq(false, true)
  } {
    val which  = if (child) "child" else "root"
    val phase  = if (moved) "after" else "before"
    val action = if (abandon) "drop" else "retry"
    it(s"allows $action of the exact rebuild interrupted $phase the $which checkpoint rename") {
      val root = s"srarch_${action}_${phase}_$which"
      val name = if (child) s"${root}_child" else root
      createDeltaSource(s"${root}_src", "id INT")
      insertRows(s"${root}_src", "(1)")
      process(createStreamingSql(s"CREATE STREAMING TABLE $root AS SELECT id FROM STREAM ${root}_src"))
      if (child) process(createStreamingSql(s"CREATE STREAMING TABLE $name AS SELECT id FROM STREAM $root"))
      def target(table: String) = resolveDeltaTarget(spark, Seq(table), requireTableIdMarker = true)
      val original              = target(root)
      val old                   = target(name)
      val dest                  = archivePath(spark, old, spark.conf.get(FeatureGate.StreamingCheckpointArchiveUriKey))
      def matches(path: String): Boolean = path.startsWith(s"${dest.toUri.getPath}/$CheckpointDirectory-")
      if (moved) StreamingPathFault.failAfterRename(matches) else StreamingPathFault.failNextRename(matches)
      val rebuild = s"CREATE STREAMING TABLE $root OPTIONS ('onQueryChange'='rebuild') " +
        s"AS SELECT id + 10 AS id FROM STREAM ${root}_src"
      intercept[Exception](createStreamingSql(rebuild)).getMessage should include("Injected failure")
      target(name) shouldBe old
      val intent = pendingResetIntent(spark, original).get
      val dirs   = archivedCheckpoints(old)
      dirs.size shouldBe (if (moved) 1 else 0)
      val event = new Path(if (moved) dirs.head else new Path(old.checkpointLocation), ArchiveEventFile)
      val fs    = event.getFileSystem(spark.sessionState.newHadoopConf())
      val proof = readText(fs, event)
      val drop  = s"DROP STREAMING TABLE $root"
      if (abandon) {
        val foreign = proof.replace(intent.operationId, "unrelated-rebuild")
        foreign should not be proof
        writeReplacingAtomically(spark, event, foreign.getBytes(StandardCharsets.UTF_8))
        intercept[AnalysisException](spark.sql(drop).collect())
        intercept[AnalysisException](createStreamingSql(rebuild))
        StreamingDropRecovery.requireNoPendingDrop(spark, old.identity)
        StreamingDropRecovery.requireNoPendingDrop(spark, original.identity)
        pendingResetIntent(spark, original) shouldBe Some(intent)
        target(name) shouldBe old
        readText(fs, event) shouldBe foreign
        assertBagEqual(name, "SELECT 1 AS id")
        val incomplete = new ObjectMapper().readValue(proof, classOf[ObjectNode])
        incomplete.remove("decision")
        writeReplacingAtomically(spark, event, incomplete.toString.getBytes(StandardCharsets.UTF_8))
        intercept[AnalysisException](spark.sql(drop).collect())
        StreamingDropRecovery.requireNoPendingDrop(spark, old.identity)
        StreamingDropRecovery.requireNoPendingDrop(spark, original.identity)
        pendingResetIntent(spark, original) shouldBe Some(intent)
        target(name) shouldBe old
        writeReplacingAtomically(spark, event, proof.getBytes(StandardCharsets.UTF_8))
        StreamingPathFault.failNextDelete(_.contains("/_openivm-streaming-drops-v1/"))
        intercept[Exception](spark.sql(drop).collect()).getMessage should include("Injected failure")
        spark.sql(drop).head().getAs[String]("status") shouldBe "dropped"
        spark.catalog.tableExists(root) shouldBe false
        StreamingDependencyCatalog.lookup(spark, original.identity) shouldBe None
      } else {
        process(createStreamingSql(rebuild))
        target(root).tableId shouldBe intent.replacementTableId.get
        target(root).deltaTableId should not be original.deltaTableId
        assertBagEqual(root, "SELECT 11 AS id")
      }
      if (child) spark.catalog.tableExists(name) shouldBe false
      pendingResetIntent(spark, original) shouldBe None
      StreamingDropRecovery.requireNoPendingDrop(spark, old.identity)
      archivedCheckpoints(old) should have size 1
      val archived = archivedCheckpoints(old).head
      val saved    = checkpointArchiveEvent(archived)
      saved.path("operationId").asText() shouldBe intent.operationId
      saved.path("target").path("deltaTableId").asText() shouldBe old.deltaTableId
      archived.getName shouldBe s"$CheckpointDirectory-${saved.path("archivedAtUtcEpochMillis").asLong()}"
    }
  }
}
