package org.openivm.spark.streaming

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.execution.streaming.FileContextBasedCheckpointFileManager
import org.scalatest.funspec.AnyFunSpec

import java.util.concurrent.atomic.AtomicInteger

// Spark 3.5 has no per-query session available to the startup listener. A manager
// selected by the caller must remain in charge for both the first run and a restart.
class LocalCheckpointFileManagerSpec extends AnyFunSpec with StreamingTableTestFixture {
  it("uses the caller's manager through a native stream restart") {
    val source  = "checkpoint_source"
    val target  = "checkpoint_stream"
    val key     = "spark.sql.streaming.checkpointFileManagerClass"
    val manager = classOf[TrackingCheckpointManager].getName
    createSource(source)
    val query    = readStream(source)
    val previous = spark.conf.getOption(key)
    spark.conf.set(key, manager)
    try {
      val first = createStreaming(target, query, s"SELECT * FROM STREAM $source")
      appendRows(source, "(1, 'first', 'p')")
      process(first)
      StreamingTableManager.stop(spark, Seq(target))
      val writes = TrackingCheckpointManager.writes.get()
      writes should be > 0
      appendRows(source, "(2, 'second', 'p')")
      val next = createStreaming(target, query, s"SELECT * FROM STREAM $source")
      process(next)
      first.queryId shouldBe next.queryId
      TrackingCheckpointManager.writes.get() should be > writes
      spark.conf.get(key) shouldBe manager
      assertBagEqual(target, s"SELECT * FROM $source")
    } finally previous.fold(spark.conf.unset(key))(spark.conf.set(key, _))
  }
}

private[streaming] object TrackingCheckpointManager {
  val writes = new AtomicInteger()
}

private[streaming] final class TrackingCheckpointManager(root: Path, conf: Configuration)
    extends FileContextBasedCheckpointFileManager(root, conf) {
  override def createAtomic(
      path: Path,
      overwriteIfPossible: Boolean
  ): StreamingCheckpointFileManager.CancellableOutputStream = {
    TrackingCheckpointManager.writes.incrementAndGet()
    super.createAtomic(path, overwriteIfPossible)
  }
}
