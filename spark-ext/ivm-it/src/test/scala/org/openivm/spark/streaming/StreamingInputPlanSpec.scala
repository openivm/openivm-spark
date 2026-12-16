package org.openivm.spark.streaming

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.streaming.StreamingQuery
import org.openivm.spark.commands.DeltaInputPlan
import org.scalatest.funspec.AnyFunSpec

import scala.jdk.CollectionConverters._

class StreamingInputPlanSpec extends AnyFunSpec with StreamingSqlTestSupport {
  private val json = new ObjectMapper()

  override protected def beforeAll(): Unit = {
    super.beforeAll()
    spark.conf.set("spark.openivm.retention.requireScope", "true")
  }

  private def declaration(events: String, labels: String, target: String): String =
    s"""CREATE STREAMING TABLE $target AS
       |SELECT e.id, d.label FROM STREAM($events) WITH ('changeFeedMode'='log') e
       |JOIN (SELECT id, label FROM $labels WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')
       |      WHERE id > 0) d ON e.id = d.id""".stripMargin

  private def explain(sql: String): JsonNode = json.readTree(DeltaInputPlan.explain(spark, sql))

  private def execute(sql: String, plan: JsonNode): StreamingQuery = {
    val ticket = DeltaInputPlan.approve(spark, sql, plan.get("approval_sha256").asText())
    val status =
      try spark.sql(sql).collect().head
      finally DeltaInputPlan.release(spark, ticket)
    track(spark.streams.get(status.getAs[String]("query_id")))
  }

  private def exists(location: String): Boolean = {
    val path = new Path(location)
    path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path)
  }

  describe("streaming input scope") {
    it("requires approval before writing state and clips both the lookup snapshot and later appends") {
      val events = "strscope_project_events"
      val labels = "strscope_project_labels"
      val target = "strscope_project_output"
      createDeltaSource(events, "id INT")
      createDeltaSource(labels, "id INT, label STRING, not_required STRING")
      val sql     = declaration(events, labels, target)
      val plan    = explain(sql)
      val sources = plan.get("sources").elements().asScala.toVector
      sources.map(_.get("role").asText()).sorted shouldBe Seq("lookup", "stream")
      val lookup = sources.find(_.get("role").asText() == "lookup").get
      lookup.get("retained_columns").elements().asScala.map(_.asText()).toSet shouldBe Set("id", "label")
      lookup.get("static_filter_sql").asText().toLowerCase should include("id")
      lookup.get("static_filter_sha256").asText() should fullyMatch regex "[0-9a-f]{64}"
      intercept[Exception](spark.sql(sql).collect())
      spark.catalog.tableExists(target) shouldBe false
      exists(plan.get("checkpoint_root").asText()) shouldBe false
      exists(lookup.get("state_path").asText()) shouldBe false

      insertRows(labels, "(0, 'outside', 'unused'), (1, 'first', 'unused')")
      insertRows(events, "(0), (1)")
      explain(sql).get("scope_sha256") shouldBe plan.get("scope_sha256")
      val query = execute(sql, plan)
      process(query)
      assertBagEqual(target, "SELECT 1, 'first'")
      insertRows(labels, "(-1, 'outside', 'unused'), (2, 'next', 'unused')")
      insertRows(events, "(-1), (2)")
      process(query)
      stopStreamingSql(target)
      val fresh = explain(sql)
      fresh.get("scope_sha256") shouldBe plan.get("scope_sha256")
      val resumed = execute(sql, fresh)
      resumed.id shouldBe query.id
      process(resumed)
      assertBagEqual(target, "SELECT * FROM VALUES (1, 'first'), (2, 'next')")
    }

    it("rejects stale source, policy and checkpoint approvals without creating a target") {
      val events = "strscope_drift_events"
      val labels = "strscope_drift_labels"
      val target = "strscope_drift_output"
      createDeltaSource(events, "id INT")
      createDeltaSource(labels, "id INT, label STRING")
      val sql      = declaration(events, labels, target)
      val location = scratchPath("unapproved-checkpoint")
      intercept[Exception](execute(sql.replace("'true'", "'false'"), explain(sql)))
      intercept[Exception](execute(sql.replace(s"$target AS", s"$target LOCATION '$location' AS"), explain(sql)))
      val approved = explain(sql)
      spark.sql(s"DROP TABLE $labels").collect()
      createDeltaSource(labels, "id INT, label STRING")
      explain(sql).get("scope_sha256") should not be approved.get("scope_sha256")
      intercept[Exception](execute(sql, approved))
      spark.catalog.tableExists(target) shouldBe false
      exists(location) shouldBe false
      exists(approved.get("checkpoint_root").asText()) shouldBe false
    }
  }
}
