package org.openivm.spark.streaming

import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent}
import org.apache.spark.sql.execution.ui.{SparkListenerSQLExecutionEnd, SparkListenerSQLExecutionStart}
import org.openivm.spark.common.DeltaTableVersion
import org.scalatest.funspec.AnyFunSpec

import java.util.UUID
import java.util.concurrent.{ConcurrentLinkedQueue, CountDownLatch, TimeUnit}
import java.util.concurrent.atomic.AtomicLong
import scala.jdk.CollectionConverters._

/** A CREATE probes names that do not exist yet. Spark 4 starts and fails a SQL execution for every Dataset whose
  * analysis fails, and listeners that read that execution's plan log the analysis error again, once per CREATE.
  */
class MissingNameProbeSpec extends AnyFunSpec with StreamingSqlTestSupport {

  /** Error messages of the SQL executions that failed while `body` ran. */
  private def failedExecutions(body: => Unit): Seq[String] = {
    val marker   = s"mnp-marker-${UUID.randomUUID()}"
    val markerId = new AtomicLong(-1L)
    val drained  = new CountDownLatch(1)
    val failures = new ConcurrentLinkedQueue[String]()
    val listener = new SparkListener {
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case start: SparkListenerSQLExecutionStart if start.description == marker => markerId.set(start.executionId)
        case end: SparkListenerSQLExecutionEnd if end.executionId == markerId.get => drained.countDown()
        case end: SparkListenerSQLExecutionEnd => end.errorMessage.filter(_.nonEmpty).foreach(failures.add)
        case _                                 =>
      }
    }
    spark.sparkContext.addSparkListener(listener)
    try {
      body
      // Listener events arrive in order: once this later execution has ended, every earlier one has been seen.
      spark.sparkContext.setJobDescription(marker)
      try spark.sql("SELECT 1").collect()
      finally spark.sparkContext.setJobDescription(null)
      drained.await(60L, TimeUnit.SECONDS) shouldBe true
      failures.asScala.toVector
    } finally spark.sparkContext.removeSparkListener(listener)
  }

  describe("a CREATE probing names that do not exist yet") {
    it("creates a streaming table without a failed SQL execution") {
      spark.sql("CREATE TABLE mnp_st_source (id INT) USING DELTA").collect()
      spark.sql("INSERT INTO mnp_st_source VALUES (1)").collect()
      val ddl =
        "CREATE STREAMING TABLE mnp_st OPTIONS ('trigger' = 'availableNow') AS SELECT id FROM STREAM mnp_st_source"
      failedExecutions(createStreamingSqlToCompletion(ddl)) shouldBe empty
      assertBagEqual("mnp_st", "SELECT * FROM VALUES (1)")
    }

    it("creates a materialized view whose name another schema uses without a failed SQL execution") {
      Seq("mnp_a", "mnp_b").foreach(schema => spark.sql(s"CREATE DATABASE $schema").collect())
      spark.sql("CREATE TABLE mnp_a.mnp_shared_source (id INT) USING DELTA").collect()
      spark.sql("INSERT INTO mnp_a.mnp_shared_source VALUES (1), (2)").collect()
      val query = "SELECT id FROM mnp_a.mnp_shared_source"
      spark.sql(s"CREATE MATERIALIZED VIEW mnp_a.mnp_shared AS $query").collect()
      failedExecutions(spark.sql(s"CREATE MATERIALIZED VIEW mnp_b.mnp_shared AS $query").collect()) shouldBe empty
      assertBagEqual("mnp_b.mnp_shared", query)
    }

    it("resolves a missing registration without a failed SQL execution") {
      // A managed lakehouse refuses the session-catalog probe, so a CREATE resolves its own name this way.
      failedExecutions {
        DeltaTableVersion.registeredDeltaLogOption(spark, "default.mnp_missing") shouldBe empty
        DeltaTableVersion.deltaLogOption(spark, "default.mnp_missing") shouldBe empty
      } shouldBe empty
    }
  }
}
