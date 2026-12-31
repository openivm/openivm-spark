package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.scalatest.funspec.AnyFunSpec

class StreamLogReplaySpec extends AnyFunSpec with StreamingRestoreTestSupport {
  it("combines only a small local sink log and preserves the committed files and writer epoch across a restart") {
    val partitions = "spark.databricks.delta.snapshotPartitions"
    withConf(partitions, "8") {
      val source = "slr_events"
      val target = "slr_sink"
      createDeltaSource(source, "id INT")
      insertRows(source, "(1), (1)")
      val ddl   = restoreDdl(source, target)
      val first = createStreamingSqlToCompletion(ddl).status
      insertRows(source, "(2)")
      createStreamingSqlToCompletion(ddl).status.queryId shouldBe first.queryId
      assertBagEqual(target, "SELECT * FROM VALUES (1), (1), (2)")

      val path = new Path(deltaTableLocation(target))
      def replay(): (Int, Set[String]) = {
        DeltaLog.clearCache()
        val snapshot = DeltaLog.forTable(spark, path).update()
        val active   = snapshot.allFiles
        snapshot.transactions(first.queryId) shouldBe 1L
        (active.rdd.getNumPartitions, active.collect().map(_.path).toSet)
      }
      val (original, files) = replay()
      original shouldBe 8
      StreamLogReplay.duringAppend(path) {
        replay() shouldBe (1, files)
        StreamLogReplay.duringAppend(new Path(deltaTableLocation(source))) {
          replay() shouldBe (original, files)
        }
        withConf("spark.sql.files.openCostInBytes", "1") {
          replay() shouldBe (original, files)
        }
      }
      replay() shouldBe (original, files)
      spark.conf.get(partitions) shouldBe "8"
    }
  }
}
