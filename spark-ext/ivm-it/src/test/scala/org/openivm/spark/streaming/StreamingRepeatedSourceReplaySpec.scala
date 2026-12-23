package org.openivm.spark.streaming

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLogCleanupClock
import org.openivm.spark.common.DeltaTableVersion
import org.scalatest.funspec.AnyFunSpec

import scala.concurrent.duration._

class StreamingRepeatedSourceReplaySpec extends AnyFunSpec with StreamingSqlTestSupport {
  it("resumes both UNION positions of the same DataFrame after only the replay start expires") {
    val source = "strpos_source"
    val target = "strpos_twice"
    seed(source, 3)
    val input = readStream(source)
    input.union(input).createOrReplaceTempView("strpos_union")
    val once  = declaration("strpos_once", s"STREAM $source")
    val twice = declaration(target, "strpos_union")
    createStreamingSqlToCompletion(once)
    createStreamingSqlToCompletion(twice)
    insertRows(source, "(2)")
    val single = createStreamingSqlToCompletion(once).status
    val pair   = createStreamingSqlToCompletion(twice).status
    val one    = committed(single)
    val two    = committed(pair)
    two.previous shouldBe one.previous ++ one.previous
    two.current shouldBe one.current ++ one.current

    insertRows(source, "(3)")
    expire(source, 3L)
    val control = createStreamingSqlToCompletion(once)
    control.status.queryId shouldBe single.queryId
    control.inputRows shouldBe 1L
    val rows = spark.table(source)
    assertFramesBagEqual(spark.table("strpos_once"), rows)

    val resumed = createStreamingSqlToCompletion(twice)
    resumed.status.queryId shouldBe pair.queryId
    resumed.status.runId should not be pair.runId
    resumed.inputRows shouldBe 2L
    val after = committed(resumed.status)
    after.batchId shouldBe two.batchId + 2L
    after.previous shouldBe two.current
    val controlEnd = committed(control.status).current
    after.current shouldBe controlEnd ++ controlEnd
    assertFramesBagEqual(spark.table(target), rows.union(rows))

    val version = sourceVersion(target)
    val quiet   = createStreamingSqlToCompletion(twice)
    quiet.status.queryId shouldBe pair.queryId
    quiet.inputRows shouldBe 0L
    committed(quiet.status).batchId shouldBe after.batchId
    sourceVersion(target) shouldBe version
  }

  it("keeps one checkpoint position for two UNION references to the same CTE") {
    val source = "strpos_cte_source"
    val target = "strpos_cte_target"
    seed(source, 3)
    val ddl = s"""CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow') AS
                 |WITH events AS (SELECT id FROM STREAM $source)
                 |SELECT id FROM events UNION ALL SELECT id FROM events""".stripMargin
    createStreamingSqlToCompletion(ddl)
    insertRows(source, "(2)")
    val before = createStreamingSqlToCompletion(ddl).status
    committed(before).current.size shouldBe 1

    insertRows(source, "(3)")
    expire(source, 3L)
    val resumed = createStreamingSqlToCompletion(ddl)
    resumed.status.queryId shouldBe before.queryId
    val rows = spark.table(source)
    assertFramesBagEqual(spark.table(target), rows.union(rows))
  }

  it("does not advance reordered positions or skip an expired end beside a repeated input") {
    val source = "strpos_reused"
    val other  = "strpos_other"
    val target = "strpos_mixed"
    seed(source, 3)
    seed(other, 4)
    val a = readStream(source)
    val b = readStream(other)
    a.union(a).union(b).createOrReplaceTempView("strpos_inputs")
    val ddl = declaration(target, "strpos_inputs")
    createStreamingSqlToCompletion(ddl)
    insertRows(source, "(2)")
    insertRows(other, "(2)")
    val status = createStreamingSqlToCompletion(ddl).status
    val before = committed(status)
    insertRows(source, "(3)")
    expire(source, 3L)

    val resolved = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(target), requireTableIdMarker = true)
    StreamingCommittedReplayRepair.beforeStart(spark, a.union(a), resolved)
    StreamingCommittedReplayRepair.beforeStart(spark, b.union(a).union(a), resolved)
    committed(status).batchId shouldBe before.batchId

    insertRows(other, "(3)")
    insertRows(other, "(4)")
    expire(other, 4L)
    val error = intercept[AnalysisException] { createStreamingSql(ddl) }
    error.getMessage should include("committed END offset")
    committed(status).batchId shouldBe before.batchId
    assertBagEqual(target, "SELECT * FROM VALUES (1), (1), (1), (2), (2), (2) AS t(id)")
  }

  private def seed(name: String, interval: Int): Unit = {
    spark
      .sql(s"""CREATE TABLE $name (id INT) USING DELTA
                 |TBLPROPERTIES ('delta.checkpointInterval'='$interval',
                 |               'delta.logRetentionDuration'='interval 7 days')""".stripMargin)
      .collect()
    insertRows(name, "(1)")
  }

  private def expire(source: String, floor: Long): Unit = {
    val path = DeltaTableVersion.deltaLogOption(spark, source).get.dataPath
    DeltaLogCleanupClock.expire(spark, path, 9.days) shouldBe floor
  }

  private def declaration(target: String, input: String): String =
    s"CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow') AS SELECT id FROM $input"

  private def committed(status: SqlStreamingStatus): CommittedReplayBatch =
    StreamingReplayCheckpointLog.latestCommitted(spark, status.checkpointLocation).get
}
