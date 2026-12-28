package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.streaming.StreamingQueryListener
import org.scalatest.funspec.AnyFunSpec

import java.nio.charset.StandardCharsets
import scala.io.Source

class StreamingResetLogCleanupSpec extends AnyFunSpec with StreamingRestoreTestSupport {

  private def raw(name: String, cdf: Boolean = false): Unit =
    spark
      .sql(
        s"""CREATE TABLE $name (id INT, value STRING) USING DELTA
              |TBLPROPERTIES ('delta.enableChangeDataFeed'='$cdf', 'delta.enableDeletionVectors'='false')""".stripMargin
      )
      .collect()

  private def statement(target: String, source: String, mode: String = "log"): String =
    s"""CREATE STREAMING TABLE $target TBLPROPERTIES ('delta.checkpointInterval'='2')
       |OPTIONS ('trigger'='availableNow')
       |AS SELECT * FROM STREAM($source) WITH ('changeFeedMode'='$mode', 'skipChangeCommits'='true')""".stripMargin

  private def batches(sql: String, source: String, rows: Seq[String]): Unit =
    rows.foreach { row =>
      insertRows(source, row)
      createStreamingSqlToCompletion(sql)
    }

  private def overwrite(sql: String, source: String): Exception = {
    spark.sql(s"INSERT OVERWRITE TABLE $source VALUES (9, 'reset')").collect()
    insertRows(source, "(10, 'after')")
    intercept[Exception](createStreamingSqlToCompletion(sql))
  }

  /** Emulates a target written before ownership cuts: its range tags and the checkpoint receipts stay intact. */
  private def stripCuts(data: String): Unit = {
    val log = new Path(data, "_delta_log")
    val fs  = log.getFileSystem(spark.sessionState.newHadoopConf())
    fs.listStatus(log).map(_.getPath).filter(_.getName.endsWith(".json")).foreach { path =>
      val input = fs.open(path)
      val text =
        try Source.fromInputStream(input, StandardCharsets.UTF_8.name).mkString
        finally input.close()
      val uncut = text.replaceAll(";cut=[^;\"]*", "")
      if (uncut != text) {
        val output = fs.create(path, true)
        try output.write(uncut.getBytes(StandardCharsets.UTF_8))
        finally output.close()
      }
    }
    DeltaLog.clearCache()
  }

  private def replacesAfterCleanup(mode: String): Unit = {
    val source = s"strlc_${mode}_src"
    val target = s"strlc_${mode}_dst"
    raw(source, cdf = mode == "cdf")
    val sql   = statement(target, source, mode)
    val first = createStreamingSqlToCompletion(sql).status
    batches(sql, source, Seq("(1, 'a')", "(2, 'b')", "(3, 'c')", "(4, 'd')"))
    truncateDeltaHistoryBeforeLatestCheckpoint(target, requiredVersion = 0L)
    batches(sql, source, Seq("(5, 'e')"))
    spark.sql(s"INSERT OVERWRITE TABLE $source VALUES (9, 'reset')").collect()
    insertRows(source, "(10, 'after')")
    createStreamingSqlToCompletion(sql).status.queryId shouldBe first.queryId
    assertBagEqual(target, "SELECT * FROM VALUES (9, 'reset'), (10, 'after')")
  }

  describe("source overwrite after Delta cleaned up the target's early log") {
    it("replaces a log-mode target from its verified ownership cut") {
      replacesAfterCleanup("log")
    }

    it("replaces a cdf-mode target from its verified ownership cut") {
      replacesAfterCleanup("cdf")
    }

    it("refuses an unowned append hidden by the cleanup and keeps the target rows") {
      val source = "strlc_foreign_src"
      val target = "strlc_foreign_dst"
      raw(source)
      val sql = statement(target, source)
      batches(sql, source, Seq("(1, 'a')", "(2, 'b')"))
      // A restart and a running batch now both refuse a foreign append. Race the admitted writer as a
      // build from before running streams checked their target, so its next ownership cut still has to
      // remember the append after Delta cleans up the log.
      val path = targetPath(target)
      val append = new StreamingQueryListener {
        override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent): Unit =
          spark.newSession().sql("SELECT 7 AS id, 'foreign' AS value").write.format("delta").mode("append").save(path)
        override def onQueryProgress(event: StreamingQueryListener.QueryProgressEvent): Unit     = ()
        override def onQueryTerminated(event: StreamingQueryListener.QueryTerminatedEvent): Unit = ()
      }
      spark.streams.addListener(append)
      try StreamingDeltaReset.withTargetCheckDisabledForTesting(batches(sql, source, Seq("(3, 'c')")))
      finally spark.streams.removeListener(append)
      batches(sql, source, Seq("(4, 'd')"))
      truncateDeltaHistoryBeforeLatestCheckpoint(target, requiredVersion = deltaTableVersion(target) - 2L)
      overwrite(sql, source).getMessage should include("not owned by this query")
      assertBagEqual(target, "SELECT * FROM VALUES (1, 'a'), (2, 'b'), (7, 'foreign'), (3, 'c'), (4, 'd')")
    }

    it("names the target and DROP recovery when cleanup preceded any recorded cut") {
      val source = "strlc_untagged_src"
      val target = "strlc_untagged_dst"
      raw(source)
      val sql = statement(target, source)
      createStreamingSqlToCompletion(sql)
      batches(sql, source, Seq("(1, 'a')", "(2, 'b')", "(3, 'c')", "(4, 'd')"))
      stripCuts(targetPath(target))
      truncateDeltaHistoryBeforeLatestCheckpoint(target, requiredVersion = 0L)
      val message = overwrite(sql, source).getMessage
      message should include(s"Cannot reset streaming table `spark_catalog`.`default`.`$target`")
      message should include("cleaned up the target's early log")
      message should include(s"DROP STREAMING TABLE `spark_catalog`.`default`.`$target`")
      assertBagEqual(target, "SELECT * FROM VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd')")
    }
  }
}
