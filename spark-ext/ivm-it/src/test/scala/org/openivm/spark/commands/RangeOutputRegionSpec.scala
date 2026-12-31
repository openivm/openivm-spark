package org.openivm.spark.commands

import java.time.Instant
import java.util.concurrent.{Callable, ConcurrentLinkedQueue, Executors, TimeUnit}

import scala.jdk.CollectionConverters._
import scala.util.Try

import org.apache.hadoop.fs.Path
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.{DeltaLog, OptimisticTransaction, TransactionExecutionObserver}
import org.apache.spark.sql.execution.SparkPlanInfo
import org.apache.spark.sql.execution.ui.{SparkListenerSQLAdaptiveExecutionUpdate, SparkListenerSQLExecutionStart}
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class RangeOutputRegionSpec extends IvmParitySpecBase("range-output-region") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                           -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                    -> "false",
    "spark.openivm.deltaInputs.skipChangeCommits.databases" -> "ror_skip",
    "spark.sql.session.timeZone"                            -> "UTC"
  )

  private def at(day: Int): Instant = Instant.parse(f"2026-03-$day%02dT10:00:00Z")

  private def query(table: String, output: String = "owner, pos, active"): String = s"""
    |WITH marks AS (
    |  SELECT k, a AS pos, 1 AS sign FROM $table
    |  UNION ALL SELECT k, b + 1 AS pos, -1 AS sign FROM $table
    |), totals AS (
    |  SELECT k, pos, SUM(sign) AS change FROM marks GROUP BY k, pos
    |), running AS (
    |  SELECT k AS owner, pos, SUM(change) OVER (
    |    PARTITION BY k ORDER BY pos ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    |  ) AS active FROM totals
    |)
    |SELECT $output FROM running WHERE pos <= DAYOFMONTH(CURRENT_TIMESTAMP())
    |""".stripMargin

  private def create(table: String, view: String, body: String): Unit = {
    sql(s"CREATE TABLE $table (k INT, a INT, b INT, id INT) USING DELTA")
    sql(s"INSERT INTO $table SELECT CAST(id AS INT), 1, 3, CAST(id AS INT) FROM range(200)")
    EvaluationClock.withFixedClock(at(3)) {
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body")
    }
  }

  private def check(view: String, body: String, day: Int = 3): Unit =
    assertMvCorrect(view, body.replace("CURRENT_TIMESTAMP()", s"TIMESTAMP '${at(day)}'"))

  private def domains(view: String): Int =
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.split('.').last == view && r.stepName == "range_output_domain")

  private def refresh(view: String, day: Int = 3): Unit =
    EvaluationClock.withFixedClock(at(day)) { refreshMv(view) }

  private def windowInputs(body: => Unit): Vector[Long] = {
    val observed = new ConcurrentLinkedQueue[(Long, Long)]()
    val store    = spark.sharedState.statusStore
    def rowMetric(plan: SparkPlanInfo): Option[Long] =
      plan.metrics.find(_.name == "number of output rows").map(_.accumulatorId).orElse {
        if (plan.children.size == 1) rowMetric(plan.children.head) else None
      }
    def register(id: Long, plan: SparkPlanInfo): Unit = {
      if (Set("Window", "RepairWindow")(plan.nodeName) && plan.simpleString.contains("active"))
        plan.children.headOption.flatMap(rowMetric).foreach(metric => observed.add(id -> metric))
      plan.children.foreach(register(id, _))
    }
    val listener = new SparkListener {
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case e: SparkListenerSQLExecutionStart          => register(e.executionId, e.sparkPlanInfo)
        case e: SparkListenerSQLAdaptiveExecutionUpdate => register(e.executionId, e.sparkPlanInfo)
        case _                                          => ()
      }
    }
    OpenIvmCostCountBus.drain(spark.sparkContext)
    spark.sparkContext.addSparkListener(listener)
    try {
      body
      OpenIvmCostCountBus.drain(spark.sparkContext)
    } finally spark.sparkContext.removeSparkListener(listener)
    observed.iterator().asScala.toVector.distinct.flatMap { case (execution, metric) =>
      store.executionMetrics(execution).get(metric).map(_.replace(",", "").trim.toLong)
    }
  }

  it("evaluates only changed partitions before the prefix window, including NULL and duplicate retractions") {
    val table = "ror_sparse"
    val view  = "ror_sparse_v"
    val body  = query(table)
    create(table, view, body)
    sql(s"INSERT INTO $table VALUES (NULL,1,3,-1),(NULL,1,3,-2)")
    refresh(view)
    check(view, body)
    val before = mvDataVersion(view)
    val taken  = domains(view)
    sql(s"UPDATE $table SET a=2, b=4 WHERE k=0")
    sql(s"DELETE FROM $table WHERE id=-1")
    val inputs = windowInputs { refresh(view) }
    check(view, body)
    domains(view) shouldBe taken + 1
    inputs should not be empty
    assert(inputs.forall(n => n >= 0L && n <= 4L), s"Unbounded prefix inputs: $inputs")
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", before + 1L)
      .option("endingVersion", mvDataVersion(view))
      .load(mvDataLocation(view))
    changes.where("owner IS NOT NULL AND owner <> 0").count() shouldBe 0L
    changes.where("_change_type = 'insert'").count() shouldBe 2L
    changes.where("_change_type = 'delete'").count() shouldBe 2L
    sql(s"DELETE FROM $table WHERE k=0 OR k IS NULL")
    refresh(view)
    check(view, body)
    domains(view) shouldBe taken + 2
  }

  it("retracts one duplicate output when the support of a zero-sum edge disappears") {
    val table = "ror_support"
    val view  = "ror_support_v"
    val body  = query(table, "owner, active")
    create(table, view, body)
    sql(s"INSERT INTO $table VALUES (0,2,1,-1)")
    refresh(view)
    check(view, body)
    val before = mvDataVersion(view)
    val taken  = domains(view)
    sql(s"DELETE FROM $table WHERE id=-1")
    refresh(view)
    check(view, body)
    domains(view) shouldBe taken + 1
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", before + 1L)
      .option("endingVersion", mvDataVersion(view))
      .load(mvDataLocation(view))
    val deleted  = changes.where("_change_type = 'delete'").count()
    val inserted = changes.where("_change_type = 'insert'").count()
    deleted - inserted shouldBe 1L
    changes.where("owner <> 0 OR owner IS NULL").count() shouldBe 0L
    val version = mvDataVersion(view)
    refresh(view)
    check(view, body)
    mvDataVersion(view) shouldBe version
  }

  it("keeps full evaluation for hidden keys, outer aggregates and moving uniform clocks") {
    for (
      (suffix, columns) <- Seq(
        "hidden"    -> "pos, active",
        "aggregate" -> "pos, SUM(active) AS active",
        "clock"     -> "owner, pos, active, CURRENT_TIMESTAMP() AS as_of"
      )
    ) {
      val table = s"ror_$suffix"
      val view  = s"ror_${suffix}_v"
      val body  = query(table, columns) + (if (suffix == "aggregate") " GROUP BY pos" else "")
      create(table, view, body)
      sql(s"UPDATE $table SET a=2 WHERE k=0")
      val day = if (suffix == "clock") 4 else 3
      refresh(view, day)
      check(view, body, day)
      domains(view) shouldBe 0
    }
    val table = "ror_boundary"
    val view  = "ror_boundary_v"
    val body  = query(table)
    create(table, view, body)
    refresh(view, 4)
    check(view, body, 4)
    domains(view) shouldBe 1
    val version = mvDataVersion(view)
    refresh(view, 5)
    check(view, body, 5)
    mvDataVersion(view) shouldBe version
  }

  it("recovers a clock-only output region after publication stops before finalization") {
    val table = "ror_clock_recover"
    val view  = "ror_clock_recover_v"
    val body  = query(table)
    create(table, view, body)
    intercept[IllegalStateException] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("range stopped")) {
        refresh(view, 4)
      }
    }
    EvaluationClock.withFixedClock(at(4)) {
      spark.newSession().sql(s"REFRESH MATERIALIZED VIEW $view").collect()
    }
    check(view, body, 4)
    refresh(view, 5)
    check(view, body, 5)
  }

  it("preserves the subscription writer's accepted rows without consuming raw range groups") {
    sql("CREATE DATABASE IF NOT EXISTS ror_skip")
    val table = "ror_skip.ror_subscription"
    val view  = "ror_subscription_v"
    val body  = query(table)
    create(table, view, body)
    sql(s"DELETE FROM $table WHERE k=0")
    sql(s"INSERT INTO $table VALUES (999,2,4,999)")
    refresh(view)
    val expected = query(
      "(SELECT CAST(id AS INT) AS k, 1 AS a, 3 AS b FROM range(200) " +
        "UNION ALL SELECT 999,2,4)"
    )
    check(view, expected)
    domains(view) shouldBe 0
  }

  it("keeps the target fence when publishing a changed partition") {
    val table = "ror_fence"
    val view  = "ror_fence_v"
    val body  = query(table)
    create(table, view, body)
    val id      = spark.sessionState.sqlParser.parseTableIdentifier(view)
    val initial = MvCatalog.lookup(spark, id).get
    val log     = DeltaLog.forTable(spark, new Path(initial.location))
    val before  = log.update().version
    val prior   = spark.read.format("delta").option("versionAsOf", before).load(initial.location)
    sql(s"UPDATE $table SET a=2 WHERE k=0")
    val external = spark.newSession()
    val pool     = Executors.newSingleThreadExecutor()
    var landed   = false
    val writer = new TransactionExecutionObserver {
      def startingTransaction(f: => OptimisticTransaction): OptimisticTransaction = f
      def preparingCommit[T](f: => T): T                                          = f
      def beginDoCommit(): Unit =
        if (!landed && OptimisticTransaction.getActive().exists(_.deltaLog.dataPath == log.dataPath)) {
          landed = true
          pool
            .submit(new Callable[Unit] {
              def call(): Unit = {
                SparkSession.setActiveSession(external)
                external
                  .sql("SELECT 999 AS owner, 99 AS pos, CAST(99 AS BIGINT) AS active")
                  .write
                  .format("delta")
                  .mode("append")
                  .save(initial.location)
              }
            })
            .get(120, TimeUnit.SECONDS)
        }
      def transactionCommitted(): Unit                = ()
      def transactionAborted(): Unit                  = ()
      def beginBackfill(): Unit                       = ()
      def beginPostCommit(): Unit                     = ()
      def createChild(): TransactionExecutionObserver = this
    }
    try {
      val result = Try(TransactionExecutionObserver.withObserver(writer)(refresh(view)))
      landed shouldBe true
      result.isFailure shouldBe true
      log.update().version shouldBe before + 1L
      val current = MvCatalog.lookup(spark, id).get
      current.lastVersion shouldBe initial.lastVersion
      current.changeWatermarks shouldBe initial.changeWatermarks
      current.properties.get(RangeAggregateState.Property) shouldBe initial.properties.get(RangeAggregateState.Property)
      val expected = prior.unionByName(spark.sql("SELECT 999 AS owner, 99 AS pos, CAST(99 AS BIGINT) AS active"))
      val actual   = spark.read.format("delta").load(initial.location)
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    } finally pool.shutdownNow()
  }
}
