package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.openivm.spark.common.{DeltaCommitClassifier, FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ScdSliceWriteCdfSpec extends IvmParitySpecBase("scd-slice-write") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey        -> "true",
    "spark.sql.extensions" ->
      ("io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions," +
        classOf[ScdSlicePlanningProbe].getName)
  )

  it("refreshes changed history intervals without propagating constraints through the slice write") {
    val key  = "spark.sql.constraintPropagation.enabled"
    val view = "scds_history"
    val hash = "0123456789abcdef0123456789abcdef"
    sql("CREATE TABLE scds_events (k INT, t BIGINT, arrived BIGINT, state STRING, flag BOOLEAN) USING DELTA")
    sql("CREATE TABLE scds_entities (k INT, label STRING) USING DELTA")
    sql("INSERT INTO scds_entities VALUES (1,'one'), (2,'two')")
    def append(t: Int): Unit =
      sql(s"INSERT INTO scds_events VALUES (1,$t,$t,'a$t',true),(2,$t,$t,'b$t',false)").collect()
    append(1)
    val body =
      """WITH ranked AS (
        | SELECT *, SHA2(TO_JSON(STRUCT(state,flag)),256) AS h,
        | ROW_NUMBER() OVER (PARTITION BY k,t ORDER BY arrived DESC, STRUCT(*)) AS rn FROM scds_events
        |), bounds AS (
        | SELECT *, MIN(t) OVER w AS first_t, MAX(t) OVER w AS last_t,
        | LAG(h) OVER (PARTITION BY k ORDER BY t,STRUCT(*)) AS prior_h FROM ranked WHERE rn=1
        | WINDOW w AS (PARTITION BY k ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)
        |), spans AS (
        | SELECT *, LEAD(t) OVER (PARTITION BY k ORDER BY t,STRUCT(*)) AS end_t FROM bounds
        | WHERE prior_h IS NULL OR prior_h <> h
        |)
        |SELECT s.k, s.t, s.state, s.first_t, s.last_t, s.end_t, d.label, s.h AS scds_history_hash
        |FROM spans s LEFT JOIN scds_entities d ON s.k=d.k""".stripMargin
    val create = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES " +
      s"('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT AS $body"
    sql(create).collect()
    val mapper = new ObjectMapper()
    def digest(id: String): String =
      mapper.readTree(RefreshEvidence.evidence(spark, view, id)).get("settings_digest").asText()
    val before = digest(RefreshEvidence.createRefreshId(spark, view))
    for (t <- 2 to 3) {
      append(t)
      sql(create).collect()
      ScdSlicePlanningProbe.sawBoundedPlan = false
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      receipt.getAs[String]("outcome") shouldBe "incremental_executed"
      val id = receipt.getAs[String]("refresh_id")
      RefreshProfileCatalog
        .scanAll(spark)
        .exists(r => r.refreshId == id && r.stepName == "clocked_slice_replace") shouldBe true
      ScdSlicePlanningProbe.sawBoundedPlan shouldBe true
      digest(id) shouldBe before
      spark.conf.get(key) shouldBe "true"
      sql("SELECT k FROM scds_events WHERE k=1").queryExecution.analyzed.constraints.nonEmpty shouldBe true
      assertMvCorrect(view, body)
    }
  }

  Seq("TIMESTAMP", "STRING").foreach { stampType =>
    it(s"propagates an upstream $stampType calendar write through a STRICT cascade without a source append") {
      val start      = java.time.Instant.parse("2026-03-10T10:30:00Z")
      val end        = start.plusSeconds(86400)
      val prefix     = s"scds_roll_${stampType.toLowerCase(java.util.Locale.ROOT)}"
      val src        = s"${prefix}_events"
      val upstream   = s"${prefix}_interval"
      val downstream = s"${prefix}_visible"
      sql(s"CREATE TABLE $src (id INT, stamp TIMESTAMP) USING DELTA")
      sql(s"""INSERT INTO $src VALUES (1,TIMESTAMP '2026-03-09 08:00:00'),
                 |(2,TIMESTAMP '2026-03-10 08:00:00'),(3,TIMESTAMP '2026-03-11 08:00:00')""".stripMargin)
      val projection = if (stampType == "TIMESTAMP") "stamp" else "CAST(stamp AS STRING) AS stamp"
      val query = s"SELECT id, $projection FROM $src " +
        "WHERE CAST(stamp AS DATE) >= date_sub(current_date(), 1) AND CAST(stamp AS DATE) <= current_date()"
      val downstreamQuery = s"SELECT id, stamp FROM $upstream WHERE id <> 2"
      EvaluationClock.withFixedClock(start) {
        sql(s"CREATE MATERIALIZED VIEW $upstream REFRESH POLICY INCREMENTAL STRICT AS $query")
        sql(s"CREATE MATERIALIZED VIEW $downstream REFRESH POLICY INCREMENTAL STRICT AS $downstreamQuery")
      }
      val sourceVersion = DeltaCommitClassifier.latestVersion(spark, src)
      ScdSlicePlanningProbe.sawBoundedMerge = false
      EvaluationClock.withFixedClock(end) {
        refreshMv(upstream)
        if (stampType == "TIMESTAMP") {
          val commit = sql(s"DESCRIBE HISTORY delta.`${mvDataLocation(upstream)}` LIMIT 1").head()
          commit.getAs[String]("operation") shouldBe "WRITE"
          val parameters = commit.getAs[Map[String, String]]("operationParameters")
          parameters("mode") shouldBe "Overwrite"
          parameters.get("predicate").exists(_.nonEmpty) shouldBe true
          DeltaCommitClassifier.marker(commit.getAs[String]("userMetadata")) shouldBe
            DeltaCommitClassifier.WindowCdfCommit
        } else ScdSlicePlanningProbe.sawBoundedMerge shouldBe true
        refreshMv(downstream)
      }
      val expected = query.replace("current_date()", "DATE '2026-03-11'")
      assertMvCorrect(upstream, expected)
      assertMvCorrect(downstream, s"SELECT * FROM ($expected) moved WHERE id <> 2")
      DeltaCommitClassifier.latestVersion(spark, src) shouldBe sourceVersion
      spark.conf.get("spark.sql.constraintPropagation.enabled") shouldBe "true"
    }
  }
}

private object ScdSlicePlanningProbe {
  @volatile var sawBoundedPlan  = false
  @volatile var sawBoundedMerge = false
}

class ScdSlicePlanningProbe extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit =
    extensions.injectOptimizerRule(s =>
      new Rule[LogicalPlan] {
        override def apply(plan: LogicalPlan): LogicalPlan = {
          if (!s.sessionState.conf.constraintPropagationEnabled && plan.output.exists(_.name == "scds_history_hash"))
            ScdSlicePlanningProbe.sawBoundedPlan = true
          if (
            !s.sessionState.conf.constraintPropagationEnabled && plan.output.exists(_.name == "openivm_replace_delete")
          )
            ScdSlicePlanningProbe.sawBoundedMerge = true
          plan
        }
      }
    )
}
