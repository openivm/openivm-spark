package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerStageCompleted}
import org.apache.spark.sql.execution.SparkPlanInfo
import org.apache.spark.sql.execution.ui.{SparkListenerSQLAdaptiveExecutionUpdate, SparkListenerSQLExecutionStart}
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable

class StrictWindowCdfSpec extends IvmParitySpecBase("strict-window") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.ProfileRefreshKey -> "true")
  private val strict = "REFRESH POLICY INCREMENTAL STRICT"

  // A filter on the result can keep CDF sparse while still ranking every input group.
  private def refresh(view: String, query: String, stable: String): Unit = {
    val version = mvDataVersion(view)
    val inputs = mutable.Set.empty[Long]
    val counts = mutable.Map.empty[Long, Long]
    val listener = new SparkListener {
      def input(n: SparkPlanInfo): Unit = {
        n.metrics.find(_.name == "number of output rows") match {
          case Some(metric) => inputs += metric.accumulatorId
          case None if n.children.size == 1 => input(n.children.head)
          case _ => ()
        }
      }
      def visit(n: SparkPlanInfo): Unit = {
        if (n.nodeName == "Window") n.children.foreach(input)
        n.children.foreach(visit)
      }
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case s: SparkListenerSQLExecutionStart => visit(s.sparkPlanInfo)
        case s: SparkListenerSQLAdaptiveExecutionUpdate => visit(s.sparkPlanInfo)
        case _ => ()
      }
      override def onStageCompleted(event: SparkListenerStageCompleted): Unit =
        event.stageInfo.accumulables.foreach { case (id, info) =>
          if (inputs(id)) info.value.foreach(n => counts(id) = n.toString.toLong)
        }
    }
    val sc = spark.sparkContext
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    try {
      refreshMv(view)
      OpenIvmCostCountBus.drain(sc)
    } finally sc.removeSparkListener(listener)
    assertMvCorrect(view, query)
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(view)).filter(_.stepName.startsWith("window"))
    val cdf = spark.read.format("delta").option("readChangeFeed","true").option("startingVersion",version + 1)
      .load(mvDataLocation(view)).where(stable).count()
    withClue(s"window inputs=$counts, stable CDF=$cdf, ${steps.map(s => s.stepName -> s.detail)}") {
      counts.values.exists(_ > 0) shouldBe true
      counts.values.max should be < 16L
      cdf shouldBe 0L
    }
  }

  it("bounds every ranking and follows a changed lookup back to unchanged winners") {
    sql("CREATE TABLE sw_bids (slot INT, item INT, ts INT) USING DELTA")
    sql("CREATE TABLE sw_rates (item INT, since INT, until INT, category INT) USING DELTA")
    sql("CREATE TABLE sw_tags (category INT, team INT, rev INT) USING DELTA")
    sql("CREATE TABLE sw_teams (team INT, label STRING, rev INT) USING DELTA")
    sql("CREATE TABLE sw_names (item INT, label STRING, rev INT) USING DELTA")
    sql("INSERT INTO sw_bids SELECT id,id,10 FROM range(16)")
    sql("INSERT INTO sw_rates SELECT id,0,NULL,id FROM range(16)")
    sql("INSERT INTO sw_tags SELECT id,id,1 FROM range(16)")
    sql("INSERT INTO sw_teams SELECT id,concat('T',id),1 FROM range(16)")
    sql("INSERT INTO sw_names SELECT id,concat('N',id),1 FROM range(16)")
    val query = """WITH bids AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY slot ORDER BY ts DESC,item) rn FROM sw_bids
      |), matches AS (
      | SELECT b.slot,b.item,r.category,ROW_NUMBER() OVER(PARTITION BY b.slot ORDER BY r.since DESC,r.category) rn
      | FROM bids b LEFT JOIN sw_rates r ON b.item=r.item AND b.ts>=r.since AND b.ts<COALESCE(r.until,100)
      | WHERE b.rn=1
      |), tags AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY category ORDER BY rev DESC,team) rn FROM sw_tags
      |), teams AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY team ORDER BY rev DESC,label) rn FROM sw_teams
      |), names AS (
      | SELECT *,ROW_NUMBER() OVER(PARTITION BY item ORDER BY rev DESC,label) rn FROM sw_names
      |)
      |SELECT COALESCE(CAST(m.slot AS STRING),'-') AS id,t.label AS team,n.label AS item_name
      |FROM matches m LEFT JOIN tags g ON g.category=m.category AND g.rn=1
      |LEFT JOIN teams t ON t.team=g.team AND t.rn=1
      |LEFT JOIN names n ON n.item=m.item AND n.rn=1 WHERE m.rn=1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW sw_prices $strict AS $query")
    sql("UPDATE sw_rates SET category=3 WHERE item=1")
    refresh("sw_prices", query, "id <> '1'")
    sql("UPDATE sw_teams SET label='changed' WHERE team=3")
    refresh("sw_prices", query, "id NOT IN ('1','3')")
    sql("UPDATE sw_bids SET slot=17 WHERE slot=1")
    sql("DELETE FROM sw_tags WHERE category=3")
    refresh("sw_prices", query, "id NOT IN ('1','3','17')")
  }
}
