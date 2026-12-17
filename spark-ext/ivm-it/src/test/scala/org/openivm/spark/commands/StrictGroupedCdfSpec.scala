package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerStageCompleted}
import org.apache.spark.sql.execution.SparkPlanInfo
import org.apache.spark.sql.execution.ui.{SparkListenerSQLAdaptiveExecutionUpdate, SparkListenerSQLExecutionStart}
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable

class StrictGroupedCdfSpec extends IvmParitySpecBase("strict-grouped") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")
  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"
  private val query = """WITH codes AS (
    | SELECT DISTINCT NULLIF(LOWER(TRIM(label)), '') AS k FROM sg_codes WHERE NULLIF(TRIM(label), '') IS NOT NULL
    |), enriched AS (
    | SELECT CAST(f.stamp AS DATE) AS d,f.area,f.kind,f.code,c.k IS NOT NULL AS matched,
    | COALESCE(f.active,false) AS active,CONCAT(IF(f.active,'a','b'),IF(c.k IS NULL,'0','1')) AS bucket,
    | f.stamp,f.score,f.note FROM sg_items f LEFT JOIN codes c ON f.code=c.k
    |), totals AS (
    | SELECT d,area,kind,code,matched,active,bucket,COUNT(*) AS n,
    | SUM(CASE WHEN active THEN 1 ELSE 0 END) AS enabled,
    | SUM(CASE WHEN matched THEN score END) AS total,
    | MIN(CASE WHEN score>0 THEN note END) AS first_note, MAX(stamp) AS latest
    | FROM enriched GROUP BY d,area,kind,code,matched,active,bucket
    |)
    |SELECT SHA2(TO_JSON(NAMED_STRUCT('d',d,'a',area,'k',kind,'c',code,'m',matched,'b',active,'s',bucket)),256) AS id,
    | d,area,kind,code,matched,active,bucket,YEAR(d) AS yr,n,n-enabled AS inactive,
    | CAST(total AS DOUBLE) AS total,first_note,latest FROM totals""".stripMargin

  private def refresh(view: String, expectedGroups: Long, stable: String): Unit = {
    val version = mvDataVersion(view)
    val groups  = mutable.Map.empty[Long, String]
    val counts  = mutable.Map.empty[Long, Long]
    val listener = new SparkListener {
      def visit(n: SparkPlanInfo): Unit = {
        val text = n.simpleString.toLowerCase(java.util.Locale.ROOT)
        if (n.nodeName.endsWith("Aggregate") && text.contains("min(") && text.contains("sum("))
          n.metrics.find(_.name == "number of output rows").foreach(m => groups(m.accumulatorId) = text)
        n.children.foreach(visit)
      }
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case s: SparkListenerSQLExecutionStart          => visit(s.sparkPlanInfo)
        case s: SparkListenerSQLAdaptiveExecutionUpdate => visit(s.sparkPlanInfo)
        case _                                          => ()
      }
      override def onStageCompleted(event: SparkListenerStageCompleted): Unit =
        event.stageInfo.accumulables.foreach { case (id, info) =>
          if (groups.contains(id)) info.value.foreach(n => counts(id) = n.toString.toLong)
        }
    }
    val sc = spark.sparkContext
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    val receipt =
      try {
        val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
        OpenIvmCostCountBus.drain(sc)
        row
      } finally sc.removeSparkListener(listener)
    assertMvCorrect(view, query)
    val refreshId = receipt.getAs[String]("refresh_id")
    val steps     = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == refreshId).map(_.stepName)
    val cdf = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .load(mvDataLocation(view))
      .where(stable)
      .count()
    withClue(s"groups=$counts stable=$cdf $receipt $steps $groups") {
      cdf shouldBe 0L
      counts.values.max shouldBe expectedGroups
      mvDataVersion(view) shouldBe version + 1
      receipt.length shouldBe 7
      receipt.getAs[String]("outcome") shouldBe "incremental_executed"
      receipt.getAs[String]("reason") shouldBe "group_recompute_keys"
      steps should contain("group_recompute_keys")
      RefreshEvidence.evidence(spark, view, refreshId) should include("\"reason\":\"group_recompute_keys\"")
    }
  }

  it("aggregates only the touched group after a stream append with an unchanged distinct lookup") {
    sql(
      "CREATE TABLE sg_input (stamp TIMESTAMP,area STRING,kind STRING,code STRING,active BOOLEAN,score DOUBLE,note STRING) USING DELTA"
    )
    sql("""INSERT INTO sg_input SELECT TIMESTAMP '2026-01-01','east','order',IF(id=5,NULL,CONCAT('k',id)),
      | IF(id=5,NULL,true),id,'sample' FROM range(6)""".stripMargin)
    sql("CREATE TABLE sg_codes (label STRING) USING DELTA")
    sql("INSERT INTO sg_codes SELECT IF(id=4,'other',CONCAT(' K',id,' ')) FROM range(6)")
    def ingest(): Unit = {
      val status = sql("""CREATE STREAMING TABLE sg_items TBLPROPERTIES ('delta.enableChangeDataFeed'='true')
        |OPTIONS ('trigger'='availableNow') AS SELECT * FROM STREAM sg_input""".stripMargin).head()
      Option(spark.streams.get(status.getAs[String]("query_id"))).foreach(_.awaitTermination(120000L) shouldBe true)
    }
    ingest()
    val view = "sg_summary"
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $query")
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    withClue(s"${meta.refreshTypeName} backing=${meta.usesBackingDataTable}") {
      meta.refreshTypeName shouldBe "GROUP_RECOMPUTE"
    }
    sql("INSERT INTO sg_input VALUES ('2026-01-01','east','order','k1',true,1,'sample')")
    ingest()
    refresh(view, 1L, "NOT(code <=> 'k1')")
  }
}
