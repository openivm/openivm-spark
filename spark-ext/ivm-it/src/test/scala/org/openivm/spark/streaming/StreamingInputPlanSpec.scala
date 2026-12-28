package org.openivm.spark.streaming

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.streaming.StreamingQuery
import org.openivm.spark.commands.DeltaInputPlan
import org.scalatest.funspec.AnyFunSpec

import java.util.concurrent.{Callable, Executors, TimeUnit}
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

  private def execute(sql: String, plan: JsonNode): StreamingQuery = executeIn(spark, sql, plan)

  private def executeIn(session: SparkSession, sql: String, plan: JsonNode): StreamingQuery = {
    val ticket = DeltaInputPlan.approve(session, sql, plan.get("approval_sha256").asText())
    val status =
      try session.sql(sql).collect().head
      finally DeltaInputPlan.release(session, ticket)
    track(session.streams.get(status.getAs[String]("query_id")))
  }

  /** The admission clock starts after ticket validation and before lock acquisition. Dispatch in
    * another session so the intervening writer has its own approval, not the pending ticket.
    */
  private def duringAdmission(sql: String)(change: => Unit): Exception = {
    val caller = spark.newSession()
    caller.conf.set(DeltaInputPlan.RequireScope, "true")
    val plan    = json.readTree(DeltaInputPlan.explain(caller, sql))
    var changed = false
    StreamingTableManager.setAdmissionNanoTimeForTesting { () =>
      StreamingTableManager.setAdmissionNanoTimeForTesting(() => System.nanoTime())
      change
      changed = true
      System.nanoTime()
    }
    try {
      val error = intercept[Exception](executeIn(caller, sql, plan))
      if (!changed) throw error
      error
    } finally StreamingTableManager.setAdmissionNanoTimeForTesting(() => System.nanoTime())
  }

  private def exists(location: String): Boolean = {
    val path = new Path(location)
    path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path)
  }

  describe("streaming input scope") {
    it("uses the submitting session for casts on workers and still rejects real ANSI drift") {
      val source = "strscope_worker_input"
      val target = "strscope_worker_result"
      createDeltaSource(source, "v STRING, zone STRING")
      insertRows(source, "('7','east')")
      val sql = s"""CREATE STREAMING TABLE $target PARTITIONED BY (zone) OPTIONS ('trigger'='availableNow')
                   |AS SELECT CAST(v AS INT) AS id, zone FROM STREAM($source)
                   |WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')""".stripMargin
      val ansi    = "spark.sql.ansi.enabled"
      val saved   = spark.conf.get(ansi)
      val other   = spark.newSession()
      val default = SparkSession.getDefaultSession
      val pool    = Executors.newSingleThreadExecutor()
      other.conf.set(ansi, "true")

      def dispatch(ambient: Option[SparkSession]): SqlStreamingStatus = {
        val (status, digest) = pool
          .submit(new Callable[(SqlStreamingStatus, String)] {
            override def call(): (SqlStreamingStatus, String) = {
              ambient.fold(SparkSession.clearActiveSession())(SparkSession.setActiveSession)
              intercept[ParseException](explain("SELECT ("))
              SparkSession.getActiveSession shouldBe ambient
              SparkSession.getDefaultSession shouldBe default
              val plan = explain(sql)
              SparkSession.getActiveSession shouldBe ambient
              SparkSession.getDefaultSession shouldBe default
              val ticket = DeltaInputPlan.approve(spark, sql, plan.get("approval_sha256").asText())
              try createStreamingSqlToCompletion(sql).status -> plan.get("scope_sha256").asText()
              finally DeltaInputPlan.release(spark, ticket)
            }
          })
          .get(180, TimeUnit.SECONDS)
        StreamingTableMetadata.readOwnedManifest(spark, Seq(target)).inputScopeDigest shouldBe Some(digest)
        status
      }

      try {
        spark.conf.set(ansi, "false")
        val first = dispatch(Some(other))
        insertRows(source, "('bad','west')")
        val approved = explain(sql)
        spark.conf.set(ansi, "true")
        intercept[Exception](execute(sql, approved)).getMessage should include("Delta input scope changed")
        assertBagEqual(target, "SELECT 7, 'east'")
        spark.conf.set(ansi, "false")
        val resumed = dispatch(None)
        resumed.queryId shouldBe first.queryId
        resumed.checkpointLocation shouldBe first.checkpointLocation
        dispatch(Some(other)).queryId shouldBe first.queryId
        assertBagEqual(target, "SELECT * FROM VALUES (7, 'east'), (NULL, 'west')")
      } finally {
        spark.conf.set(ansi, saved)
        pool.shutdownNow()
      }
    }

    it("rejects an annotated CTE lookup before resolving a same-named catalog table") {
      val events = "strscope_cte_events"
      val labels = "strscope_cte_labels"
      val other  = "strscope_cte_other"
      val target = "strscope_cte_out"
      createDeltaSource(events, "id INT")
      createDeltaSource(labels, "id INT, label STRING")
      createDeltaSource(other, "id INT, label STRING")
      insertRows(events, "(1)")
      insertRows(labels, "(1,'catalog')")
      insertRows(other, "(1,'cte')")
      val prefix  = s"CREATE STREAMING TABLE $target AS WITH $labels AS (SELECT * FROM "
      val join    = s") SELECT e.id, l.label FROM STREAM($events) e JOIN $labels"
      val option  = " WITH ('changeFeedMode'='log')"
      val invalid = s"$prefix$other$join$option l ON e.id=l.id"
      intercept[ParseException](explain(invalid)).getMessage should include("CTE reference")
      intercept[ParseException](spark.sql(invalid))
      spark.catalog.tableExists(target) shouldBe false
      val valid = s"$prefix$other$option$join l ON e.id=l.id"
      process(execute(valid, explain(valid)))
      assertBagEqual(target, "SELECT 1, 'cte'")
    }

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

    it("pins both presence and generation while waiting to admit the same streaming declaration") {
      val source = "strscope_epoch_src"
      val target = "strscope_epoch_out"
      createDeltaSource(source, "id INT")
      insertRows(source, "(1)")
      val sql = s"CREATE STREAMING TABLE $target AS SELECT * FROM STREAM($source) WITH ('changeFeedMode'='log')"

      def establish(): StreamingTableManifest = {
        process(execute(sql, explain(sql)))
        stopStreamingSql(target)
        StreamingTableMetadata.readOwnedManifest(spark, Seq(target))
      }
      val original = establish()
      val replaced = duringAdmission(sql) {
        spark.sql(s"DROP STREAMING TABLE $target").collect()
        val replacement = establish()
        replacement.target.dataPath shouldBe original.target.dataPath
        replacement.definitionHash shouldBe original.definitionHash
        replacement.target.deltaTableId should not be original.target.deltaTableId
      }
      replaced.getMessage should include("target generation changed")
      assertBagEqual(target, "SELECT 1")
      val removed = duringAdmission(sql) {
        spark.sql(s"DROP STREAMING TABLE $target").collect()
      }
      removed.getMessage should include("target generation changed")
      spark.catalog.tableExists(target) shouldBe false
      exists(original.target.checkpointLocation) shouldBe false
      val appeared = duringAdmission(sql) {
        establish()
        ()
      }
      appeared.getMessage should include("target generation changed")
      assertBagEqual(target, "SELECT 1")
    }

    it("rejects resets and corrections in the lock wait even when the reader skips mutations") {
      val source = "strscope_interval_src"
      val target = "strscope_interval_out"
      createDeltaSource(source, "id INT")
      insertRows(source, "(1)")
      val sql =
        s"""CREATE STREAMING TABLE $target AS SELECT * FROM STREAM($source)
           |WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')""".stripMargin
      Seq(s"INSERT OVERWRITE TABLE $source VALUES (2)", s"UPDATE $source SET id = 3 WHERE id = 2").foreach { dml =>
        val error = duringAdmission(sql) {
          spark.sql(dml).collect()
          insertRows(source, "(4)")
        }
        error.getMessage should include("Only proved appends or maintenance")
        spark.catalog.tableExists(target) shouldBe false
      }
      val drift = duringAdmission(sql) {
        spark.sql(s"ALTER TABLE $source ADD COLUMNS (extra STRING)").collect()
        ()
      }
      drift.getMessage should include("schema or ownership changed")
      spark.catalog.tableExists(target) shouldBe false
    }

    it("rechecks the approved interval after binding a target and before publishing its checkpoint") {
      val source = "strscope_bound_src"
      val target = "strscope_bound_out"
      createDeltaSource(source, "id INT")
      insertRows(source, "(1)")
      val sql  = s"CREATE STREAMING TABLE $target AS SELECT * FROM STREAM($source) WITH ('changeFeedMode'='log')"
      val plan = explain(sql)
      StreamingTableMetadata.setAfterTargetBoundHookForTesting { _ =>
        spark.sql(s"INSERT OVERWRITE TABLE $source VALUES (2)").collect()
        ()
      }
      val error =
        try intercept[Exception](execute(sql, plan))
        finally StreamingTableMetadata.setAfterTargetBoundHookForTesting(_ => ())
      error.getMessage should include("Only proved appends or maintenance")
      exists(plan.get("checkpoint_root").asText()) shouldBe false
      spark.streams.active shouldBe empty
      assertBagEqual(target, "SELECT 1 WHERE false")

      val retry = explain(sql)
      StreamingTableMetadata.setAfterTargetBoundHookForTesting(_ => insertRows(source, "(3)"))
      val query =
        try execute(sql, retry)
        finally StreamingTableMetadata.setAfterTargetBoundHookForTesting(_ => ())
      process(query)
      assertBagEqual(target, "SELECT * FROM VALUES (2), (3)")
    }

    it("admits a stream across source columns it does not read, but not a read one") {
      val events = "strscope_reads_events"
      val target = "strscope_reads_output"
      createDeltaSource(events, "id INT, note STRING")
      spark
        .sql(
          s"ALTER TABLE $events SET TBLPROPERTIES " +
            "('delta.columnMapping.mode'='name', 'delta.minReaderVersion'='2', 'delta.minWriterVersion'='5')"
        )
        .collect()
      insertRows(events, "(1, 'a')")
      val sql   = s"CREATE STREAMING TABLE $target AS SELECT e.id FROM STREAM($events) WITH ('changeFeedMode'='log') e"
      val query = execute(sql, explain(sql))
      process(query)
      assertBagEqual(target, "SELECT 1")
      stopStreamingSql(target)
      Seq(
        s"ALTER TABLE $events ADD COLUMNS (extra INT)",
        s"ALTER TABLE $events RENAME COLUMN note TO note_renamed",
        s"ALTER TABLE $events CHANGE COLUMN id COMMENT 'documented by persist_docs'"
      ).foreach(statement => spark.sql(statement).collect())
      insertRows(events, "(2, 'b', 7)")
      val resumed = execute(sql, explain(sql))
      resumed.id shouldBe query.id
      process(resumed)
      assertBagEqual(target, "SELECT * FROM VALUES (1), (2)")
      stopStreamingSql(target)
      Seq(s"ALTER TABLE $events DROP COLUMN id", s"ALTER TABLE $events ADD COLUMNS (id INT)")
        .foreach(statement => spark.sql(statement).collect())
      intercept[Exception](execute(sql, explain(sql))).getMessage should include(
        "Guarded streaming input scope changed"
      )
      assertBagEqual(target, "SELECT * FROM VALUES (1), (2)")
    }

    it("reports native skipChangeCommits precisely without invalidating a retained lookup checkpoint") {
      val events = "strscope_tuning_events"
      val labels = "strscope_tuning_labels"
      val target = "strscope_tuning_out"
      createDeltaSource(events, "id INT")
      createDeltaSource(labels, "id INT, label STRING")
      insertRows(events, "(1)")
      insertRows(labels, "(1, 'old'), (2, 'next')")
      val sql      = declaration(events, labels, target).replace(" WITH ('changeFeedMode'='log') e", " e")
      val original = explain(sql)
      val first    = execute(sql, original)
      process(first)
      stopStreamingSql(target)
      val before = StreamingTableMetadata.readOwnedManifest(spark, Seq(target))
      spark.sql(s"UPDATE $events SET id = 2 WHERE id = 1").collect()
      spark.sql(s"UPDATE $labels SET label = 'skipped' WHERE id = 2").collect()
      insertRows(events, "(2)")
      val tuned = sql.replace(s"STREAM($events) e", s"STREAM($events) WITH ('skipChangeCommits'='true') e")
      val plan  = explain(tuned)
      def driverSkip(report: JsonNode): Boolean =
        report
          .get("sources")
          .elements()
          .asScala
          .find(_.get("role").asText() == "stream")
          .get
          .get("skip_change_commits")
          .asBoolean()
      driverSkip(original) shouldBe false
      driverSkip(plan) shouldBe true
      plan.get("scope_sha256") shouldBe original.get("scope_sha256")
      val resumed = execute(tuned, plan)
      resumed.id shouldBe first.id
      process(resumed)
      val after = StreamingTableMetadata.readOwnedManifest(spark, Seq(target))
      after.target.tableId shouldBe before.target.tableId
      after.definitionHash shouldBe before.definitionHash
      after.operationalHash should not be before.operationalHash
      assertBagEqual(target, "SELECT * FROM VALUES (1, 'old'), (2, 'next')")
    }

    it(
      "requires approval of an undeclared stream's Delta source, which it then reads as it would without the setting"
    ) {
      val source = "strscope_plain_src"
      val target = "strscope_plain_out"
      createDeltaSource(source, "id INT")
      insertRows(source, "(1)")
      val sql  = s"CREATE STREAMING TABLE $target AS SELECT id FROM STREAM($source)"
      val plan = explain(sql)
      plan.get("requires_scope").asBoolean() shouldBe true
      val inputs = plan.get("sources").elements().asScala.toVector
      inputs.map(input => input.get("role").asText() -> input.get("change_feed_mode").asText()) shouldBe
        Seq("stream" -> "log")
      intercept[Exception](spark.sql(sql).collect()).getMessage should include("Missing Delta input scope approval")
      spark.catalog.tableExists(target) shouldBe false
      exists(plan.get("checkpoint_root").asText()) shouldBe false
      process(execute(sql, plan))
      assertBagEqual(target, "SELECT 1")
      StreamingTableMetadata.readOwnedManifest(spark, Seq(target)).inputScopeDigest shouldBe None
    }
  }
}
