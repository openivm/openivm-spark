package org.apache.spark.sql.execution.joins

import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{LessThan, Literal}
import org.apache.spark.sql.delta.stats.PreparedDeltaFileIndex
import org.apache.spark.sql.execution.{FileSourceScanExec, InSubqueryExec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.optimizer.BalanceRangeJoinInputs
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class RangeJoinBalancePlanningSpec extends IvmParitySpecBase("range-balance-planning") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.shuffle.partitions"                                    -> "4",
    "spark.sql.autoBroadcastJoinThreshold"                            -> "-1",
    "spark.sql.optimizer.dynamicPartitionPruning.reuseBroadcastOnly"  -> "false",
    "spark.sql.optimizer.dynamicPartitionPruning.useStats"            -> "false",
    "spark.sql.optimizer.dynamicPartitionPruning.fallbackFilterRatio" -> "1.0",
    FeatureGate.TextScanGuardEnabledKey                               -> "false"
  )

  private val fact = "rjbp_fact"
  private val dim  = "rjbp_dim"

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark
      .range(256)
      .selectExpr("CAST(id AS INT) AS k", "CAST(id % 4 AS INT) AS p")
      .coalesce(1)
      .write
      .format("delta")
      .partitionBy("p")
      .saveAsTable(fact)
    spark
      .range(4)
      .selectExpr("CAST(id AS INT) AS p", "CAST(id % 2 AS INT) AS keep")
      .coalesce(1)
      .write
      .format("delta")
      .saveAsTable(dim)
  }

  private def nodes(plan: SparkPlan): Seq[SparkPlan] = plan +: (plan match {
    case adaptive: AdaptiveSparkPlanExec => nodes(adaptive.executedPlan)
    case stage: QueryStageExec           => nodes(stage.plan)
    case other                           => other.children.flatMap(nodes)
  })

  private def withoutJobs[A](body: => A): A = {
    val jobs = new AtomicInteger()
    val listener = new SparkListener {
      override def onJobStart(event: SparkListenerJobStart): Unit = { jobs.incrementAndGet(); () }
    }
    spark.sparkContext.listenerBus.waitUntilEmpty(10000L)
    spark.sparkContext.addSparkListener(listener)
    try {
      val result = body
      spark.sparkContext.listenerBus.waitUntilEmpty(10000L)
      jobs.get() shouldBe 0
      result
    } finally spark.sparkContext.removeSparkListener(listener)
  }

  private def owned[A](adaptive: Boolean)(body: SparkSession => A): A =
    SparkSessionAccess.withIsolatedSession(spark) { session =>
      session.conf.set("spark.sql.adaptive.enabled", adaptive.toString)
      session.conf.set(FeatureGate.TextScanGuardScopeKey, "false")
      body(session)
    }

  private val range =
    s"""SELECT /*+ BROADCAST(b) */ s.k, s.p, b.lo
       |FROM $fact s LEFT JOIN (SELECT 0 AS lo, 200 AS hi UNION ALL SELECT 100, 300) b
       |ON s.k BETWEEN b.lo AND b.hi""".stripMargin

  it("leaves pending physical partition-pruning subqueries unevaluated before prepare on both AQE paths") {
    val query =
      s"""SELECT /*+ BROADCAST(d) */ r.k, r.p, r.lo
         |FROM ($range) r JOIN $dim d ON r.p = d.p WHERE d.keep = 0""".stripMargin
    Seq(false, true).foreach { adaptive =>
      withClue(s"adaptive=$adaptive: ") {
        owned(adaptive) { session =>
          val expected = session.sql(query)
          val native   = expected.queryExecution.executedPlan
          val plan = native match {
            case a: AdaptiveSparkPlanExec => a.executedPlan
            case other                    => other
          }
          val pending = nodes(plan)
            .collect { case scan: FileSourceScanExec => scan }
            .flatMap(_.partitionFilters.flatMap(_.collect { case subquery: InSubqueryExec => subquery }))
          withClue(plan.treeString) { pending should not be empty }
          pending.foreach(_.values() shouldBe None)
          session.conf.set(FeatureGate.TextScanGuardScopeKey, "true")
          val unchanged = withoutJobs((new BalanceRangeJoinInputs(session))(plan))
          unchanged.fastEquals(plan) shouldBe true
          pending.foreach(_.values() shouldBe None)
          nodes(unchanged).collect { case input: BalancedJoinInputExec => input } shouldBe empty
          val actual = session.sql(query)
          actual.exceptAll(expected).count() shouldBe 0L
          expected.exceptAll(actual).count() shouldBe 0L
        }
      }
    }
  }

  it("does not reselect prepared files after filter changes or consult a live unprepared Delta index") {
    owned(adaptive = false) { session =>
      val native = session.sql(range).queryExecution.executedPlan
      val scans  = nodes(native).collect { case scan: FileSourceScanExec => scan }
      scans should not be empty
      scans.foreach(_.relation.location shouldBe a[PreparedDeltaFileIndex])
      val live = session
        .table(fact)
        .queryExecution
        .analyzed
        .collect { case relation: LogicalRelation => relation.relation }
        .collectFirst { case relation: HadoopFsRelation => relation.location }
        .getOrElse(fail("missing live Delta relation"))
      live should not be a[PreparedDeltaFileIndex]
      val changed = native.transformUp { case scan: FileSourceScanExec =>
        scan.copy(dataFilters = scan.dataFilters :+ LessThan(scan.output.find(_.name == "k").get, Literal(17)))
      }
      val unprepared = native.transformUp { case scan: FileSourceScanExec =>
        scan.copy(relation = scan.relation.copy(location = live)(session))
      }
      session.conf.set(FeatureGate.TextScanGuardScopeKey, "true")
      Seq(changed, unprepared).foreach { plan =>
        val unchanged = withoutJobs((new BalanceRangeJoinInputs(session))(plan))
        unchanged.fastEquals(plan) shouldBe true
        nodes(unchanged).collect { case input: BalancedJoinInputExec => input } shouldBe empty
      }
    }
  }
}
