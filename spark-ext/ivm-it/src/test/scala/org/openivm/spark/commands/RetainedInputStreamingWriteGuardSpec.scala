package org.openivm.spark.commands

import java.io.File
import org.apache.spark.sql.streaming.Trigger
import org.openivm.spark.analyzer.RetainedInputWriteGuard
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, OpenIvmRetainedInputWriteException}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class RetainedInputStreamingWriteGuardSpec extends IvmParitySpecBase("retained-input-stream-write-guard") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.DeltaAutoCompactKey      -> "false"
  )

  for (mode <- Seq("complete", "append")) {
    it(s"guards the native $mode sink without changing accepted rows") {
      val target = s"riswg_$mode"
      sql(s"CREATE TABLE ${target}_feed (k INT, v BIGINT) USING DELTA")
      sql(s"INSERT INTO ${target}_feed VALUES (2, 20), (3, 30)")
      sql(s"CREATE TABLE $target (k INT, v BIGINT) USING DELTA")
      sql(s"INSERT INTO $target VALUES (1, 10)")
      sql(
        s"CREATE MATERIALIZED VIEW ${target}_mv AS SELECT * FROM $target " +
          "WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')"
      )
      val before = DeltaTableVersion.requireLatest(spark, target)
      val feed   = spark.readStream.format("delta").table(s"${target}_feed")
      val data   = if (mode == "complete") feed.groupBy("k").count().withColumnRenamed("count", "v") else feed
      MvCommandHelper.withSessionConf(spark, Map(RetainedInputWriteGuard.EnabledSetting -> "true")) {
        def write(): Unit = {
          val query = data.writeStream
            .format("delta")
            .outputMode(mode)
            .option("checkpointLocation", new File(warehouseDir, s"checkpoint-$mode").toString)
            .trigger(Trigger.AvailableNow())
            .start(DeltaTableVersion.requireSnapshot(spark, target).deltaLog.dataPath.toString)
          try query.awaitTermination(90000L) shouldBe true
          finally query.stop()
        }
        if (mode == "complete") {
          val failure = intercept[Exception](write())
          Iterator
            .iterate[Throwable](failure)(_.getCause)
            .takeWhile(_ != null)
            .exists(_.isInstanceOf[OpenIvmRetainedInputWriteException]) shouldBe true
          DeltaTableVersion.requireLatest(spark, target) shouldBe before
        } else write()
        refreshMv(s"${target}_mv")
        val rows = if (mode == "complete") "(1, 10)" else "(1, 10), (2, 20), (3, 30)"
        assertMvCorrect(s"${target}_mv", s"SELECT k, CAST(v AS BIGINT) AS v FROM VALUES $rows AS expected(k, v)")
      }
    }
  }
}
