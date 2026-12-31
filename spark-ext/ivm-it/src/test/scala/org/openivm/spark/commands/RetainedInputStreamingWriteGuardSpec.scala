package org.openivm.spark.commands

import java.nio.file.Files
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.streaming.Trigger
import org.openivm.spark.analyzer.RetainedInputWriteGuard
import org.openivm.spark.common.{FeatureGate, OpenIvmRetainedInputWriteException}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class RetainedInputStreamingWriteGuardSpec extends IvmParitySpecBase("retained-input-stream-write-guard") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.DeltaAutoCompactKey      -> "false"
  )

  private def location(name: String): String =
    spark.sessionState.catalog
      .getTableMetadata(spark.sessionState.sqlParser.parseTableIdentifier(name))
      .location
      .toString

  private def write(data: DataFrame, target: String, mode: String): Unit = {
    val checkpoint = Files.createTempDirectory("riswg-checkpoint").toString
    val query = data.writeStream
      .format("delta")
      .outputMode(mode)
      .option("checkpointLocation", checkpoint)
      .trigger(Trigger.AvailableNow())
      .start(location(target))
    try {
      query.awaitTermination(90000L) shouldBe true
    } finally query.stop()
  }

  it("guards a native Delta complete-mode sink before its first destructive commit") {
    sql("CREATE TABLE riswg_feed (k INT) USING DELTA")
    sql("INSERT INTO riswg_feed VALUES (1), (1)")
    sql("CREATE TABLE riswg_complete (k INT, count BIGINT) USING DELTA")
    sql("INSERT INTO riswg_complete VALUES (9, 9)")
    sql(
      "CREATE MATERIALIZED VIEW riswg_complete_mv AS SELECT k, count FROM riswg_complete " +
        "WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')"
    )
    val log    = DeltaLog.forTable(spark, new Path(location("riswg_complete")))
    val before = log.update().version
    spark.conf.set(RetainedInputWriteGuard.EnabledSetting, "true")
    try {
      val stream  = spark.readStream.format("delta").load(location("riswg_feed")).groupBy("k").count()
      val failure = intercept[Exception](write(stream, "riswg_complete", "complete"))
      Iterator
        .iterate[Throwable](failure)(_.getCause)
        .takeWhile(_ != null)
        .exists(_.isInstanceOf[OpenIvmRetainedInputWriteException]) shouldBe true
      log.update().version shouldBe before
      assertMvCorrect("riswg_complete_mv", "SELECT k, count FROM riswg_complete")
    } finally spark.conf.unset(RetainedInputWriteGuard.EnabledSetting)
  }

  it("allows a native append sink and keeps the accepted rows exact") {
    sql("CREATE TABLE riswg_append_feed (k INT) USING DELTA")
    sql("INSERT INTO riswg_append_feed VALUES (2), (3)")
    sql("CREATE TABLE riswg_append (k INT) USING DELTA")
    sql("INSERT INTO riswg_append VALUES (1)")
    sql(
      "CREATE MATERIALIZED VIEW riswg_append_mv AS SELECT k FROM riswg_append " +
        "WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')"
    )
    spark.conf.set(RetainedInputWriteGuard.EnabledSetting, "true")
    try {
      write(spark.readStream.format("delta").load(location("riswg_append_feed")), "riswg_append", "append")
      refreshMv("riswg_append_mv")
      assertMvCorrect("riswg_append_mv", "SELECT * FROM VALUES (1), (2), (3) AS expected(k)")
    } finally spark.conf.unset(RetainedInputWriteGuard.EnabledSetting)
  }
}
