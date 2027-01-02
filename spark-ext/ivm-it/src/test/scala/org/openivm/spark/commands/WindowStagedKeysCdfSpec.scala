package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageCompleted, SparkListenerTaskEnd}
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.execution.joins.BudgetedHashJoinExec
import org.apache.spark.sql.util.QueryExecutionListener
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** The latest event of each registry entry, joined to the small registry and through it to a lookup too large to
  * broadcast.
  */
class WindowStagedKeysCdfSpec extends IvmParitySpecBase("window-staged-keys") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(
      FeatureGate.StateSyncAsyncEnabledKey -> "false",
      FeatureGate.ProfileRefreshKey        -> "true",
      // The registry and its keys fit even with Spark's 1 MiB hash page. The lookup, of 400001 rows, does not.
      "spark.buffer.pageSize"                -> "1m",
      "spark.sql.autoBroadcastJoinThreshold" -> "2097152"
    )

  private val hash = "0123456789abcdef0123456789abcdef"
  private val view = "wsk_latest"
  private val body = """SELECT l.reg, l.ts, r.path, COALESCE(h.hkey, 1) AS hkey FROM (
                       |  SELECT reg, ts FROM (
                       |    SELECT e.reg, e.ts, ROW_NUMBER() OVER (PARTITION BY e.reg ORDER BY e.ts DESC) AS rn
                       |    FROM wsk_events e JOIN wsk_registry r ON e.reg = r.reg
                       |  ) x WHERE rn = 1
                       |) l JOIN wsk_registry r ON l.reg = r.reg
                       |LEFT JOIN wsk_households h ON COALESCE(r.household, -1) = h.household""".stripMargin

  /** Refreshes the view, compares it with a recompute, and returns how many rows the refresh shuffled. */
  private def refresh(): Long = {
    val shuffled = new java.util.concurrent.atomic.AtomicLong()
    val bounded  = new java.util.concurrent.atomic.AtomicBoolean()
    val tasks = new SparkListener with QueryExecutionListener {
      override def onSuccess(name: String, qe: QueryExecution, durationNs: Long): Unit =
        if (name == "window_selected_rows") {
          val shipped = qe.executedPlan.exists {
            case j: BudgetedHashJoinExec if j.joinType == org.apache.spark.sql.catalyst.plans.LeftOuter =>
              j.metrics("dataSize").value > 0L && j.metrics("fallback").value == 0L
            case _ => false
          }
          bounded.set(shipped)
        }
      override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = ()

      override def onTaskEnd(end: SparkListenerTaskEnd): Unit =
        Option(end.taskMetrics).foreach(m => shuffled.addAndGet(m.shuffleWriteMetrics.recordsWritten))
    }
    OpenIvmCostCountBus.drain(spark.sparkContext)
    spark.listenerManager.register(tasks)
    spark.sparkContext.addSparkListener(tasks)
    val outcome =
      try {
        val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
        OpenIvmCostCountBus.drain(spark.sparkContext)
        row.getAs[String]("outcome")
      } finally {
        spark.sparkContext.removeSparkListener(tasks)
        spark.listenerManager.unregister(tasks)
      }
    bounded.get() shouldBe true
    outcome shouldBe "incremental_executed"
    assertMvCorrect(view, body)
    shuffled.get()
  }

  it("reads a lookup too large to broadcast by the keys of a small input") {
    sql("CREATE TABLE wsk_events (reg INT, ts INT) USING DELTA")
    sql("CREATE TABLE wsk_registry (reg INT, path STRING, household INT) USING DELTA")
    sql("CREATE TABLE wsk_households (household INT, hkey INT) USING DELTA")
    sql("INSERT INTO wsk_events VALUES (1,10),(1,11),(2,12),(3,13),(4,14)")
    // Registry 3 has no household, and no household row exists for the one of registry 4.
    sql("INSERT INTO wsk_registry VALUES (1,'a',5),(2,'b',6),(3,'c',NULL),(4,'d',900000)")
    // Household -1 is the member an entry without a household defaults to.
    sql(
      "INSERT INTO wsk_households SELECT CAST(id AS INT), CAST(id + 100 AS INT) FROM range(400000) UNION ALL SELECT -1, 7"
    )
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $body"
    )
    assertMvCorrect(view, body)

    // New winners, one of them for an entry without a household and one for a missing household.
    sql("INSERT INTO wsk_events VALUES (1,20),(3,21),(4,22)")
    // No job of the refresh shuffles the whole lookup.
    refresh() should be < 40000L

    // The household of an entry changes, and a new entry arrives.
    sql("UPDATE wsk_registry SET household = 7 WHERE reg = 1")
    sql("INSERT INTO wsk_registry VALUES (5,'e',8)")
    sql("INSERT INTO wsk_events VALUES (5,30)")
    refresh()

    // Lookup rows change, leave, repeat and arrive, the default member among them.
    sql("UPDATE wsk_households SET hkey = 999 WHERE household IN (-1, 7)")
    sql("DELETE FROM wsk_households WHERE household = 6")
    sql("INSERT INTO wsk_households VALUES (8, 1), (900000, 2)")
    refresh()

    // An entry loses its household, and another its latest event.
    sql("UPDATE wsk_registry SET household = NULL WHERE reg = 5")
    sql("DELETE FROM wsk_events WHERE ts = 20")
    refresh()
  }

  it("bounds affected stored rows by the staged owners of an outer rank-one result") {
    val query = """WITH ranked_lookup AS (
                  |  SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC) AS r FROM wsk_rank_lkp
                  |), lookup AS (
                  |  SELECT k, v FROM ranked_lookup WHERE r = 1
                  |), ranked AS (
                  |  SELECT i.k, i.seq, q.v, ROW_NUMBER() OVER (PARTITION BY i.k ORDER BY i.seq DESC, STRUCT(*)) AS r
                  |  FROM wsk_rank_in i LEFT JOIN lookup q ON q.k = i.k
                  |)
                  |SELECT k, seq, v FROM ranked WHERE r = 1""".stripMargin
    sql("CREATE TABLE wsk_rank_in (k INT, seq INT) USING DELTA")
    sql("CREATE TABLE wsk_rank_lkp (k INT, v INT) USING DELTA")
    sql("INSERT INTO wsk_rank_in SELECT CAST(id AS INT), 0 FROM range(120000)")
    sql("INSERT INTO wsk_rank_lkp VALUES (1, 1), (1, 2)")
    val targets = Seq("wsk_outer_rank" -> true, "wsk_no_stats" -> false)
    val stats   = "spark.databricks.delta.stats.collect"
    val saved   = spark.conf.getOption(stats)
    try
      targets.foreach { case (name, collect) =>
        spark.conf.set(stats, collect.toString)
        sql(
          s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
            s"REFRESH POLICY INCREMENTAL STRICT AS $query"
        )
      }
    finally saved.fold(spark.conf.unset(stats))(spark.conf.set(stats, _))

    sql("INSERT INTO wsk_rank_in SELECT CAST(id AS INT), 1 FROM range(6000)")
    targets.foreach { case (name, known) =>
      val counted = new java.util.concurrent.atomic.AtomicLong()
      val listener = new SparkListener {
        override def onStageCompleted(event: SparkListenerStageCompleted): Unit = {
          val stage = event.stageInfo
          if (stage.name.startsWith("count at "))
            Option(stage.taskMetrics).foreach(m => counted.addAndGet(m.inputMetrics.recordsRead))
        }
      }
      val sc = spark.sparkContext
      OpenIvmCostCountBus.drain(sc)
      sc.addSparkListener(listener)
      try {
        sql(s"REFRESH MATERIALIZED VIEW $name EXPECT QUERY HASH '$hash' IF EXISTS")
          .head()
          .getAs[String]("outcome") shouldBe "incremental_executed"
        OpenIvmCostCountBus.drain(sc)
      } finally sc.removeSparkListener(listener)
      counted.get() should be < 120000L
      val steps = sql("SHOW OPENIVM REFRESH PROFILE")
        .collect()
        .filter(_.getAs[String]("view_name").endsWith(name))
        .map(_.getAs[String]("step_name"))
      if (known) steps should contain("window_affected_count_bound")
      else steps should not contain "window_affected_count_bound"
      steps should not contain "window_affected_count"
      assertMvCorrect(name, query)
    }
  }

}
