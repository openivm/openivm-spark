package org.openivm.spark.parity

import java.nio.file.Files
import java.util.concurrent.{Callable, CyclicBarrier, Executors, TimeUnit}

import com.fasterxml.jackson.databind.ObjectMapper
import org.openivm.spark.insights.{OpenIvmInsightsBroker, OpenIvmInsightsContract}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.jdk.CollectionConverters._

class DetachedInsightsRequestSpec extends IvmParitySpecBase("detached-insights-request") with CdfMode {
  it("preserves legacy request IDs supplied as Spark local properties") {
    val sc       = spark.sparkContext
    val previous = sc.getLocalProperty(OpenIvmInsightsContract.RequestIdProperty)
    try {
      sc.setLocalProperty(OpenIvmInsightsContract.RequestIdProperty, "legacy-unpinned-request")
      OpenIvmInsightsBroker.currentRequestId(spark) shouldBe Some("legacy-unpinned-request")
    } finally sc.setLocalProperty(OpenIvmInsightsContract.RequestIdProperty, previous)
  }

  it("attributes overlapping refresh spans and terminal events by statement, not by gateway thread") {
    val ids = 1 to 4
    val sc  = spark.sparkContext
    val keys = Seq(
      OpenIvmInsightsContract.RequestIdProperty,
      OpenIvmInsightsContract.RunIdProperty,
      OpenIvmInsightsContract.DbtNodeIdProperty
    )
    def props           = keys.map(sc.getLocalProperty)
    def view(i: Int)    = s"dir_mv_$i"
    def request(i: Int) = s"dir-r$i"
    def node(i: Int)    = s"model.dir.v$i"
    sql("CREATE TABLE dir_src (k INT) USING DELTA")
    sql("INSERT INTO dir_src VALUES (1), (1), (3)")
    val initial = props
    ids.foreach { i =>
      sql(
        s"CREATE MATERIALIZED VIEW ${view(i)} REFRESH POLICY INCREMENTAL STRICT AS SELECT k FROM dir_src WHERE k >= $i"
      ).collect()
      sql(s"OPENIVM INSIGHTS BEGIN REQUEST '${request(i)}' RUN 'dir-run' NODE '${node(i)}' DETACHED").collect()
      props shouldBe initial
    }
    sql("INSERT INTO dir_src VALUES (4), (4)")
    val exportDir = Files.createDirectories(java.nio.file.Paths.get(warehouseDir).resolve("insight-export"))
    spark.conf.set("spark.openivm.telemetry.uri", exportDir.toUri.toString)
    spark.conf.set("spark.openivm.telemetry.campaignId", "dir")
    spark.conf.set("spark.openivm.telemetry.phase", "refresh")
    val pool    = Executors.newFixedThreadPool(ids.size)
    val barrier = new CyclicBarrier(ids.size)
    try {
      val results = ids.map { i =>
        pool.submit(new Callable[Unit] {
          override def call(): Unit = {
            val previous = props
            try {
              keys.zip(Seq(s"other-$i", "other-run", "other-node")).foreach { case (k, v) => sc.setLocalProperty(k, v) }
              val ambient = props
              barrier.await(30, TimeUnit.SECONDS)
              sql(s"OPENIVM INSIGHTS FOR REQUEST '${request(i)}' REFRESH MATERIALIZED VIEW ${view(i)}").collect()
              props shouldBe ambient
              intercept[Exception] {
                sql(s"OPENIVM INSIGHTS FOR REQUEST '${request(i)}' REFRESH MATERIALIZED VIEW dir_missing_$i").collect()
              }
              props shouldBe ambient
            } finally keys.zip(previous).foreach { case (k, v) => sc.setLocalProperty(k, v) }
          }
        })
      }
      results.foreach(_.get(180, TimeUnit.SECONDS))
      val files  = Files.list(exportDir.resolve("completed/v1"))
      val mapper = new ObjectMapper
      val spans =
        try files.iterator().asScala.filter(_.toString.endsWith(".json")).map(p => mapper.readTree(p.toFile)).toVector
        finally files.close()
      ids.foreach { i =>
        val matches = spans.filter(_.path("materialized_view").asText().split("\\.").last == view(i))
        matches.map(n => n.path("request_id").asText() -> n.path("dbt_node_id").asText()) shouldBe Vector(
          request(i) -> node(i)
        )
        sql(s"OPENIVM INSIGHTS END REQUEST '${request(i)}' STATUS SUCCEEDED").collect()
        props shouldBe initial
        val events = sql(s"SHOW OPENIVM INSIGHTS FOR REQUEST '${request(i)}' AFTER 0 LIMIT 1000").collect()
        val completed =
          events.filter(_.getAs[String]("event_type") == OpenIvmInsightsContract.EventType.OperationCompleted)
        completed.map(_.getAs[String]("materialized_view").split("\\.").last).toList shouldBe List(view(i))
        intercept[Exception](
          sql(s"OPENIVM INSIGHTS FOR REQUEST '${request(i)}' DROP MATERIALIZED VIEW ${view(i)}").collect()
        )
        assertMvCorrect(view(i), s"SELECT k FROM dir_src WHERE k >= $i")
        sql(s"OPENIVM INSIGHTS RELEASE REQUEST '${request(i)}'").collect()
      }
      OpenIvmInsightsBroker.currentRequestId(spark) shouldBe None
    } finally {
      pool.shutdownNow()
      spark.conf.unset("spark.openivm.telemetry.uri")
    }
  }
}
