package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.catalyst.plans.{LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical.{Join, LogicalPlan}
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.util.QueryExecutionListener
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.optimizer.BroadcastBoundedSides
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable

/** A fact joined to a registry, then to lookups too large to broadcast: the second one by a key the first supplies. */
class LeftJoinStagedKeysCdfSpec extends IvmParitySpecBase("left-join-staged-keys") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(
      FeatureGate.StateSyncAsyncEnabledKey -> "false",
      FeatureGate.ProfileRefreshKey        -> "true",
      // Staged keys fit this budget including Spark's hash page. The two lookups, of 650001 rows each, do not.
      "spark.buffer.pageSize"                -> "1m",
      "spark.sql.autoBroadcastJoinThreshold" -> "2097152"
    )

  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  private val view = "ljk_status"
  private val body = """WITH base AS (
                       |  SELECT f.ts, r.path AS owner, r.account FROM ljk_events f
                       |  JOIN (SELECT reg, path, account FROM ljk_registry WHERE live) r ON f.reg = r.reg
                       |)
                       |SELECT b.ts, b.owner, COALESCE(h.hkey, 1) AS hkey FROM base b
                       |LEFT JOIN ljk_matches m ON b.account = m.account
                       |LEFT JOIN ljk_households h ON COALESCE(m.household, -1) = h.household""".stripMargin

  private def reads(plan: LogicalPlan, table: String): Boolean = plan.exists {
    case relation: LogicalRelation =>
      relation.relation match {
        case files: HadoopFsRelation => files.location.rootPaths.exists(_.getName == table)
        case _                       => false
      }
    case _ => false
  }

  /** One entry for each LEFT JOIN whose lookup side is `table`: whether it reads the lookup by a set of keys. */
  private def lookups(plan: LogicalPlan, table: String): Seq[Boolean] = plan.collect {
    case Join(_, lookup, LeftOuter, _, _) if reads(lookup, table) =>
      lookup.exists {
        case Join(scan, _, LeftSemi, _, _) => reads(scan, table)
        case _                             => false
      }
  }

  private final class Refreshed(
      val domains: Seq[LogicalPlan],
      val selected: Seq[LogicalPlan],
      val steps: Map[String, String],
      val nets: Seq[String],
      val shuffled: Long
  )

  private def refresh(): Refreshed = {
    val domains  = mutable.ArrayBuffer.empty[LogicalPlan]
    val selected = mutable.ArrayBuffer.empty[LogicalPlan]
    val listener = new QueryExecutionListener {
      override def onSuccess(name: String, qe: QueryExecution, durationNs: Long): Unit = name match {
        case "left_join_domain"        => domains += qe.optimizedPlan
        case "left_join_selected_rows" => selected += qe.optimizedPlan
        case _                         => ()
      }
      override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = ()
    }
    val shuffled = new java.util.concurrent.atomic.AtomicLong()
    val tasks = new SparkListener {
      override def onTaskEnd(end: SparkListenerTaskEnd): Unit =
        Option(end.taskMetrics).foreach(m => shuffled.addAndGet(m.shuffleWriteMetrics.recordsWritten))
    }
    OpenIvmCostCountBus.drain(spark.sparkContext)
    spark.listenerManager.register(listener)
    spark.sparkContext.addSparkListener(tasks)
    val row =
      try {
        val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
        OpenIvmCostCountBus.drain(spark.sparkContext)
        receipt
      } finally {
        spark.sparkContext.removeSparkListener(tasks)
        spark.listenerManager.unregister(listener)
      }
    row.getAs[String]("outcome") shouldBe "incremental_executed"
    row.getAs[String]("reason") shouldBe "left_join_affected_keys"
    assertMvCorrect(view, body)
    val profile = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == row.getAs[String]("refresh_id"))
    val steps   = profile.map(s => s.stepName -> s.detail).toMap
    // The keys of a single-column lookup prove the rows to replace, so no program is compiled only to be dropped.
    steps.keySet should not contain "generate_refresh_sql.compile"
    // One count for each domain that reads a net no earlier domain read.
    val nets = profile.filter(_.stepName == "left_join_lookup_net_count").sortBy(_.stepOrder).map(_.detail)
    new Refreshed(domains.toSeq, selected.toSeq, steps, nets, shuffled.get())
  }

  it("reads lookups too large to broadcast by staged keys, and no owner arm of a republished lookup") {
    sql("CREATE TABLE ljk_events (ts INT, reg INT) USING DELTA")
    sql("CREATE TABLE ljk_registry (reg INT, path STRING, account INT, live BOOLEAN) USING DELTA")
    sql("CREATE TABLE ljk_matches (account INT, household INT) USING DELTA")
    sql("CREATE TABLE ljk_households (household INT, hkey INT) USING DELTA")
    sql("INSERT INTO ljk_events VALUES (10,1),(11,1),(12,2),(13,3),(14,4),(15,5),(16,6)")
    // Account 900000 has no match, and registry 6 is filtered out.
    sql(
      """INSERT INTO ljk_registry VALUES
          |(1,'a',1,true),(2,'b',2,true),(3,'c',3,true),(4,'d',4,true),(5,'e',900000,true),(6,'f',6,false)""".stripMargin
    )
    // Account 2 matches twice.
    sql(
      "INSERT INTO ljk_matches SELECT CAST(id AS INT), CAST(id % 97 AS INT) FROM range(650000) UNION ALL SELECT 2, 60"
    )
    // Household -1 is the member an owner without a match defaults to.
    sql(
      "INSERT INTO ljk_households SELECT CAST(id AS INT), CAST(id + 100 AS INT) FROM range(650000) UNION ALL SELECT -1, 7"
    )
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    assertMvCorrect(view, body)

    // Appended facts and a new registry row, as an insert-only batch delivers them, and a lookup republished unchanged.
    sql("INSERT INTO ljk_registry VALUES (7,'g',7,true)")
    sql("INSERT INTO ljk_events VALUES (20,1),(21,7),(22,5)")
    sql("UPDATE ljk_households SET hkey = hkey WHERE household < 100")
    val appended = refresh()
    // The republished lookup nets to nothing, so no domain joins the registry to the lookup that leads to it.
    appended.domains should not be empty
    appended.domains.flatMap(lookups(_, "ljk_matches")) shouldBe empty
    // The net of the appended registry row holds a row. The appended facts select no owner.
    appended.steps.get("left_join_lookup_net") shouldBe
      Some("ranked=;netted=default.ljk_events,default.ljk_households,default.ljk_registry")
    appended.steps("left_join_added_input") should include("co_staged=2")
    appended.nets shouldBe Seq("nets=2;empty=1")
    // Each large lookup is probed with the keys of the selected rows before it is joined to them.
    appended.selected.map(lookups(_, "ljk_matches")) shouldBe Seq(Seq(true))
    appended.selected.map(lookups(_, "ljk_households")) shouldBe Seq(Seq(true))
    // Nothing the refresh runs sorts a whole lookup, of 650001 rows, against those few keys.
    appended.shuffled should be < 20000L

    // A changed lookup still reaches its owners: through a moved match, a withdrawn match and a changed member.
    sql("UPDATE ljk_matches SET household = 5 WHERE account = 2 AND household = 60")
    sql("DELETE FROM ljk_matches WHERE account = 3")
    sql("UPDATE ljk_households SET hkey = 999 WHERE household = 5")
    val changed = refresh()
    changed.domains.count(reads(_, "ljk_matches")) shouldBe 1
    changed.domains.exists(_.exists {
      case Join(scan, _, LeftSemi, _, _) => reads(scan, "ljk_matches")
      case _                             => false
    }) shouldBe true
    changed.shuffled should be < 20000L
    changed.nets shouldBe Seq("nets=2;empty=0")
    changed.steps.keySet should contain("left_join_reused_matches")
    changed.selected.exists(reads(_, "ljk_matches")) shouldBe false
    changed.selected.map(lookups(_, "ljk_households")) shouldBe Seq(Seq(true))

    // The default member selects every owner without a match. Facts and registry rows move and leave as well.
    sql("UPDATE ljk_households SET hkey = 8 WHERE household = -1")
    sql("DELETE FROM ljk_events WHERE ts = 20")
    sql("UPDATE ljk_registry SET account = 4 WHERE reg = 1")
    sql("DELETE FROM ljk_registry WHERE reg = 4")
    sql("INSERT INTO ljk_matches VALUES (900000, 5), (3, NULL)")
    refresh().shuffled should be < 20000L

    // Keys too many to broadcast still keep most rows of a large lookup out of the shuffle that joins them.
    val limits = Map(BroadcastBoundedSides.BudgetKey -> "1", "spark.sql.files.openCostInBytes" -> "1")
    val prior  = limits.keys.map(k => k -> spark.conf.getOption(k)).toList
    limits.foreach { case (k, v) => spark.conf.set(k, v) }
    try {
      sql("INSERT INTO ljk_registry VALUES (8,'h',8,true)")
      sql("INSERT INTO ljk_events VALUES (30,8),(31,2)")
      sql("UPDATE ljk_matches SET household = 6 WHERE account = 2 AND household = 5")
      val large = refresh()
      large.selected.map(lookups(_, "ljk_matches")) shouldBe Seq(Seq(true))
      large.shuffled should be < 100000L
    } finally prior.foreach { case (k, v) => v.fold(spark.conf.unset(k))(spark.conf.set(k, _)) }

    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getAs[String]("outcome") shouldBe "no_pending_deltas"
  }
}
