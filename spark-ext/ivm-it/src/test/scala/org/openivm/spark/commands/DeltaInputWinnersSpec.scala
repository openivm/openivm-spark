package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerTaskEnd}
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.execution.SparkPlanInfo
import org.apache.spark.sql.execution.ui.{SparkListenerSQLAdaptiveExecutionUpdate, SparkListenerSQLExecutionStart}
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable

class DeltaInputWinnersSpec extends IvmParitySpecBase("delta-input-winners") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false", FeatureGate.ProfileRefreshKey -> "true")

  private val options = "WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')"
  private val exact   = "WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"
  private val hash    = "0123456789abcdef0123456789abcdef"
  private def create(mv: String, query: String): Unit = {
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()
  }
  private def guarded(mv: String) =
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def incremental(mv: String) = {
    val receipt = guarded(mv)
    receipt.getAs[String]("outcome") shouldBe "incremental_executed"
    receipt
  }

  it("ranks appended business tombstones against retained live rows through typed UNION branches") {
    val live = "diw_live"
    val tomb = "diw_tombstones"
    val mv   = "diw_current"
    Seq(live, tomb).foreach(s =>
      sql(s"CREATE TABLE $s (id STRING, zone STRING, seq STRING, payload STRING) USING DELTA")
    )
    sql(s"INSERT INTO $live VALUES (' A ','west','7','first'),('B','east','3','kept')")
    def query(l: String, t: String): String =
      s"""WITH changes AS (
         | SELECT lower(trim(id)) AS k, try_cast(seq AS DECIMAL(38,0)) AS ordinal, seq, payload, false AS removed
         | FROM $l e WHERE zone IN ('west','east') AND true
         | UNION ALL
         | SELECT lower(trim(id)), try_cast(seq AS DECIMAL(38,0)), seq, CAST(NULL AS STRING), true
         | FROM $t d WHERE zone IN ('west','east') AND true AND lower(cast(payload AS STRING))='delete'
         |), keyed AS (
         | SELECT *, sha2(to_json(named_struct('k', k), map('timeZone','UTC','ignoreNullFields','false')),256) AS key_id
         | FROM changes
         |), winners AS (
         | SELECT *, row_number() OVER(PARTITION BY key_id ORDER BY seq DESC NULLS LAST,ordinal DESC NULLS LAST,
         | removed DESC,payload DESC NULLS LAST,k) AS rn FROM keyed
         |) SELECT key_id,k,ordinal,payload,removed FROM winners WHERE rn=1""".stripMargin
    create(mv, query(s"$live $options", s"$tomb $options"))
    sql(s"DELETE FROM $live WHERE id='B'")
    sql(s"INSERT INTO $tomb VALUES ('a','west','8','DELETE'),('b','east','1','delete')")
    incremental(mv)
    assertMvCorrect(mv, query(s"$live VERSION AS OF 1", tomb))
    sql(s"INSERT INTO $live VALUES ('a','west','9','returned')")
    incremental(mv)
    assertMvCorrect(
      mv,
      query(s"(SELECT * FROM $live VERSION AS OF 1 UNION ALL SELECT * FROM $live WHERE seq='9')", tomb)
    )
  }

  // Even when Spark pushes a final semi join down the preserved side, optional groups can still read every owner.
  private def winnerWork(
      mv: String,
      changed: Int,
      selected: Int,
      stackInputs: Seq[Long] = Nil
  ): (Seq[Long], Seq[Long], Seq[Long]) = {
    val inputs  = mutable.Set.empty[Long]
    val outputs = mutable.Set.empty[Long]
    val joins   = mutable.Set.empty[Long]
    val stacks  = mutable.Set.empty[Long]
    val rows    = mutable.Map.empty[Long, Long].withDefaultValue(0L)
    // Delta's own MERGE writes run as executions described "Delta: Writing …". They are not the view's work, and with
    // the deletion vectors a keyed replace keeps (#559) they add left outer joins of their own.
    val writes = mutable.Set.empty[Long]
    val listener = new SparkListener {
      def output(p: SparkPlanInfo): Option[Long] =
        p.metrics.find(_.name == "number of output rows").map(_.accumulatorId)
      def producer(p: SparkPlanInfo): Option[Long] =
        output(p).orElse(if (p.children.size == 1) producer(p.children.head) else None)
      def visit(p: SparkPlanInfo): Unit = {
        val text = p.simpleString.toLowerCase(java.util.Locale.ROOT)
        if (p.nodeName.endsWith("Aggregate") && text.contains("max_by(")) {
          if (text.contains("partial_max_by(")) inputs ++= p.children.flatMap(producer)
          else outputs ++= output(p)
        }
        // A keyed replace that keeps deletion vectors joins too: its MERGE, and Delta's lookup of the
        // touched files. Count the view's own joins.
        val merge = text.contains("openivm_replace_") || text.contains("[filepath#")
        if (p.nodeName.endsWith("Join") && text.contains("leftouter") && !merge) joins ++= output(p)
        if (p.nodeName == "Generate" && text.contains("stack(")) stacks ++= p.children.flatMap(producer)
        p.children.foreach(visit)
      }
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case s: SparkListenerSQLExecutionStart if s.description.startsWith("Delta: Writing") => writes += s.executionId
        case s: SparkListenerSQLExecutionStart                                               => visit(s.sparkPlanInfo)
        case s: SparkListenerSQLAdaptiveExecutionUpdate if !writes(s.executionId)            => visit(s.sparkPlanInfo)
        case _                                                                               => ()
      }
      override def onTaskEnd(e: SparkListenerTaskEnd): Unit =
        if (e.taskInfo.successful)
          e.taskInfo.accumulables.foreach { a =>
            if (a.name.contains("number of output rows")) a.update.foreach(n => rows(a.id) += n.toString.toLong)
          }
    }
    val sc = spark.sparkContext
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    val receipt =
      try {
        val row = incremental(mv)
        OpenIvmCostCountBus.drain(sc)
        row
      } finally sc.removeSparkListener(listener)
    receipt.getAs[String]("reason") shouldBe "group_recompute_keys"
    val scope = RefreshProfileCatalog
      .scanAll(spark)
      .filter(s => s.refreshId == receipt.getAs[String]("refresh_id") && s.stepName == "group_execution_scope")
    scope.map(_.detail) shouldBe Seq(s"scope=affected_groups;changed_keys=$changed;selected_rows=$selected")
    def counts(ids: mutable.Set[Long]) = ids.toVector.flatMap(rows.get).sorted
    counts(stacks) shouldBe stackInputs
    (counts(inputs), counts(outputs), counts(joins))
  }

  private def checkReplacement(mv: String, before: Long, expected: String, signed: String): Unit = {
    assertMvCorrect(mv, expected)
    spark.table(mv).dtypes.toSeq shouldBe sql(expected).dtypes.toSeq
    mvDataVersion(mv) shouldBe before + 1
    val feed = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", before + 1)
      .load(mvDataLocation(mv))
      .select("_change_type", spark.table(mv).columns.toSeq: _*)
    val changes = sql(signed)
    feed.exceptAll(changes).count() shouldBe 0L
    changes.exceptAll(feed).count() shouldBe 0L
  }

  it("preserves byte-sensitive filters on both CDF images before deriving integer owners") {
    val raw = "diw_bytes"
    val mv  = "diw_filtered"
    sql(s"CREATE TABLE $raw (k INT, s STRING) USING DELTA")
    sql(s"INSERT INTO $raw VALUES (1,CAST(X'80' AS STRING)),(2,CAST(X'80' AS STRING)),(9,CAST(X'EFBFBD' AS STRING))")
    def query(source: String) = s"""WITH src AS (SELECT k FROM $source WHERE CAST(s AS BINARY)=X'80'),
      |a AS (SELECT k,count(*) n FROM src GROUP BY k), p AS (SELECT k,count(*) n FROM src GROUP BY k)
      |SELECT a.k,a.n,p.n AS pos FROM a LEFT JOIN p ON a.k=p.k""".stripMargin
    create(mv, query(s"$raw $exact"))
    val before = mvDataVersion(mv)
    sql(s"UPDATE $raw SET s=NULL WHERE k=1")
    sql(s"DELETE FROM $raw WHERE k=2")
    sql(s"INSERT INTO $raw VALUES (7,CAST(X'80' AS STRING))")
    incremental(mv)
    checkReplacement(
      mv,
      before,
      query(raw),
      "SELECT * FROM VALUES ('delete',1,1L,1L),('delete',2,1L,1L),('insert',7,1L,1L) AS t(op,k,n,pos)"
    )
    guarded(mv).getAs[String]("outcome") shouldBe "no_pending_deltas"
  }

  private def checkLookup(name: String, body: String): Unit = {
    val raw = s"diw_rows_$name"
    val mv  = s"diw_lookup_$name"
    sql(s"CREATE TABLE $raw (k INT, region STRING, x INT) USING DELTA")
    sql(s"INSERT INTO $raw VALUES (1,'first',1),(2,'other',1),(9,'stable',5)")
    def query(source: String) = s"WITH src AS (SELECT * FROM $source), $body"
    create(mv, query(s"$raw $exact"))
    sql(s"INSERT INTO $raw VALUES (1,'next',3),(1,'last',-1)")
    incremental(mv)
    assertMvCorrect(mv, query(raw))
  }

  private val totals   = "a AS (SELECT k,count(*) n FROM src GROUP BY k)"
  private val positive = "p AS (SELECT k,count(*) n FROM src WHERE x>0 GROUP BY k)"
  private val lookup   = "FROM a LEFT JOIN p ON a.k=p.k"

  it("applies count equalities after aggregation when a match disappears") {
    checkLookup("counts", s"$totals, $positive SELECT a.k,a.n,p.n AS pos $lookup AND a.n=p.n")
  }

  it("refreshes every finer group sharing a changed average") {
    checkLookup(
      "regions",
      s"""a AS (SELECT k,region,count(*) n FROM src GROUP BY k,region),
      |p AS (SELECT k,avg(x) AS mean FROM src WHERE x>0 GROUP BY k)
      |SELECT a.k,a.region,a.n,p.mean $lookup""".stripMargin
    )
  }

  it("traces generated lookup keys to other existing owners") {
    checkLookup(
      "generated",
      s"""$totals, e AS (SELECT explode(array(k,k+1)) AS id FROM src),
      |p AS (SELECT id,count(*) n FROM e GROUP BY id)
      |SELECT a.k,a.n,p.n AS hits FROM a LEFT JOIN p ON a.k=p.id""".stripMargin
    )
  }

  it("replaces nested payloads without requiring scalar comparison") {
    checkLookup("nested", s"$totals, $positive SELECT a.k,array(a.n,p.n) AS payload $lookup")
  }

  // Counts the rows each operator of a copy's plan reads.
  private def copied[A](body: => A): A =
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.RetainedCopyEnabledKey -> "true"))(body)

  it("retains each repeated input once and bounds every filtered MAX_BY before two left joins")(copied {
    val raw = "diw_repeated"
    val mv  = "diw_summary"
    sql(
      s"CREATE TABLE $raw (id STRING, zone STRING, reading BIGINT, version DECIMAL(38,0), link STRING, spare STRING) USING DELTA"
    )
    sql(s"INSERT INTO $raw SELECT IF(id=0,' A ',concat('idle',id)),'east',4,1,'x','unused' FROM range(9)")
    def query(table: String): String =
      s"""WITH events AS (SELECT lower(trim(id)) AS k, reading, version,
         | cast(nullif(lower(trim(link)),'') AS STRING) AS computed_alias FROM $table WHERE zone IN ('east','west') AND true),
         | all_events AS (SELECT k, max_by(named_struct('v',version,'n',reading),
         | named_struct('v',version,'k',k,'n',reading)) AS best
         | FROM events GROUP BY k),
         | positive AS (SELECT k, max_by(named_struct('v',version,'n',reading),
         | named_struct('v',version,'k',k,'n',reading)) AS best
         | FROM events WHERE coalesce(reading,0)>0 GROUP BY k),
         | linked AS (SELECT k, max_by(named_struct('v',version,'link',computed_alias),
         | named_struct('priority',reading,'rank',named_struct('v',version,'k',k),'link',computed_alias)) AS best
         | FROM events WHERE nullif(trim(computed_alias),'') IS NOT NULL GROUP BY k)
         | SELECT a.k,a.best.v AS version,a.best.n AS latest,p.best.n AS positive,l.best.link AS link
         | FROM all_events a LEFT JOIN positive p ON a.k=p.k LEFT JOIN linked l ON a.k=l.k""".stripMargin
    val body = query(s"$raw $options")
    val report = new ObjectMapper().readTree(
      DeltaInputPlan.explain(spark, s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $body")
    )
    val inputs = report.get("sources")
    inputs.size() shouldBe 1
    inputs.get(0).get("retained_columns").toString should not include "spare"
    inputs.get(0).get("static_filter_sql").asText() should include(" OR ")
    inputs.get(0).get("static_filter_sql").asText() should not include "computed_alias"
    inputs.get(0).get("static_filter_sql").asText() should include("trim(link)")
    create(mv, body)
    val before = mvDataVersion(mv)
    sql(s"DELETE FROM $raw WHERE id=' A '")
    sql(s"INSERT INTO $raw VALUES ('a','east',2,2,'z','unused'),('b','west',5,3,NULL,'unused')")
    val work     = winnerWork(mv, changed = 2, selected = 2)
    val expected = query(s"(SELECT * FROM $raw VERSION AS OF 1 UNION ALL SELECT * FROM $raw WHERE version>1)")
    checkReplacement(
      mv,
      before,
      expected,
      """SELECT op,k,cast(v AS DECIMAL(38,0)),n AS latest,n AS positive,link FROM VALUES
                       | ('delete','a',1,4L,'x'),('insert','a',2,2L,'x'),('insert','b',3,5L,NULL)
                       | AS t(op,k,v,n,link)""".stripMargin
    )
    work shouldBe ((Seq(2L, 3L, 3L), Seq(1L, 2L, 2L), Seq(2L, 2L)))
  })

  for (skip <- Seq(true, false))
    it(s"restricts inherited owners before STACK and grouped lookups (skip=$skip)")(copied {
      val raw = s"diw_stacked_$skip"
      val mv  = s"diw_peaks_$skip"
      sql(s"CREATE TABLE $raw (tag STRING, rev INT, x INT, y INT) USING DELTA")
      sql(s"INSERT INTO $raw SELECT IF(id=0,' A ',concat('idle',id)),1,4,8 FROM range(9)")
      def query(table: String, owner: String = "k") = s"""WITH obs AS (
      | SELECT lower(trim(tag)) AS k,rev,x,y FROM $table
      |), current_values AS (SELECT k,max_by(x,struct(rev,x)) AS latest FROM obs GROUP BY k),
      | channels AS (SELECT k,rev,stack(2,k,x,upper(k),y) AS (channel,score) FROM obs),
      | peaks AS (SELECT $owner AS id,count(*) AS n,max_by(score,named_struct('r',rev,'v',score)) AS peak
      | FROM channels WHERE score>0 GROUP BY $owner),
      | positive AS (SELECT k,max_by(x,struct(rev,x)) AS pos FROM obs WHERE x>0 GROUP BY k)
      | SELECT a.k,a.latest,p.peak,p.n,b.pos FROM current_values a LEFT JOIN peaks p ON a.k=p.id
      | LEFT JOIN positive b ON a.k=b.k""".stripMargin
      val source      = s"$raw WITH ('changeFeedMode'='cdf','skipChangeCommits'='$skip')"
      def generated() = create(s"${mv}_generated", query(source, "channel"))
      val message = if (skip) {
        val refusal = intercept[DeltaInputs.SkipPlanRequired](generated())
        refusal.getMessage should include("OPENIVM_SKIP_PLAN_REQUIRED")
        refusal.getMessage
      } else intercept[AnalysisException](generated()).getMessage
      message should include("MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE")
      create(mv, query(source))
      val before = mvDataVersion(mv)
      sql(s"DELETE FROM $raw WHERE tag=' A '")
      sql(s"INSERT INTO $raw VALUES ('a',2,-1,NULL),('b',2,5,5)")
      val work = winnerWork(mv, changed = 2, selected = 2, stackInputs = Seq(if (skip) 3L else 2L))
      if (skip) work shouldBe ((Seq(2L, 3L, 4L), Seq(2L, 2L, 2L), Seq(2L, 2L)))
      else work shouldBe ((Seq(1L, 2L, 2L), Seq(1L, 1L, 2L), Seq(2L, 2L)))
      val visible  = if (skip) s"(SELECT * FROM $raw VERSION AS OF 1 UNION ALL SELECT * FROM $raw WHERE rev=2)" else raw
      val retained = if (skip) "8,2L,4" else "NULL,NULL,NULL"
      checkReplacement(
        mv,
        before,
        query(visible),
        s"""SELECT * FROM VALUES ('delete','a',4,8,2L,4),('insert','a',-1,$retained),
         | ('insert','b',5,5,2L,5) AS t(op,k,latest,peak,n,pos)""".stripMargin
      )
      guarded(mv).getAs[String]("outcome") shouldBe "no_pending_deltas"
      mvDataVersion(mv) shouldBe before + 1
    })

  it("bounds both images of a move, lost matches and nullable groups without broadcast") {
    val raw = "diw_edits"
    val mv  = "diw_scores"
    sql(s"CREATE TABLE $raw (tag STRING, rev INT, score BIGINT, active BOOLEAN) USING DELTA")
    sql(s"INSERT INTO $raw SELECT concat('idle',id),1,3,true FROM range(95)")
    sql(s"""INSERT INTO $raw VALUES ('a',1,-2,true),('a',1,-2,true),(' A-',3,7,true),
           |('b',1,3,true),(NULL,1,6,true),('gone',2,5,true),('hidden',2,9,true)""".stripMargin)
    def query(table: String) = s"""WITH s AS (
      | SELECT lower(regexp_replace(trim(tag),'-','')) AS k,rev,score FROM $table WHERE active
      |), all_scores AS (SELECT k AS owner, count(*) AS n, max_by(score,struct(rev,score)) AS v FROM s GROUP BY k),
      | positive AS (SELECT k, max_by(score,struct(rev,score)) AS v FROM s WHERE score>0 GROUP BY k),
      | recent AS (SELECT k, max_by(score,struct(rev,score)) AS v FROM s WHERE rev>=3 GROUP BY k),
      | earlier AS (SELECT k, max_by(score,struct(rev,score)) AS v FROM s WHERE rev<3 GROUP BY k)
      | SELECT a.owner,a.n,a.v,p.v AS positive,r.v AS recent,e.v AS earlier FROM all_scores a
      | LEFT JOIN positive p ON p.k=a.owner LEFT JOIN recent r ON a.owner=r.k LEFT JOIN earlier e ON a.owner=e.k""".stripMargin
    create(mv, query(s"$raw $exact"))
    val downstream = s"SELECT n, count(*) AS owners FROM $mv GROUP BY n"
    create("diw_counts", downstream)
    val before = mvDataVersion(mv)
    sql(s"UPDATE $raw SET tag='B-' WHERE rev=3")
    sql(s"UPDATE $raw SET score=9 WHERE tag IS NULL")
    sql(s"UPDATE $raw SET active=false WHERE tag='hidden'")
    sql(s"DELETE FROM $raw WHERE tag='gone'")
    val work = MvCommandHelper.withSessionConf(spark, Map("spark.sql.autoBroadcastJoinThreshold" -> "-1")) {
      winnerWork(mv, changed = 5, selected = 3)
    }
    work shouldBe ((Seq(1L, 2L, 3L, 5L), Seq(1L, 1L, 2L, 3L), Seq(3L, 3L, 3L)))
    mvDataVersion(mv) shouldBe before + 1
    assertMvCorrect(mv, query(raw))
    incremental("diw_counts")
    assertMvCorrect("diw_counts", downstream)
    sql(s"INSERT INTO $raw VALUES ('b',4,99,false)")
    guarded(mv).getAs[String]("outcome") shouldBe "cdf_net_zero_skip"
    mvDataVersion(mv) shouldBe before + 1
    guarded(mv).getAs[String]("outcome") shouldBe "no_pending_deltas"
  }
}
