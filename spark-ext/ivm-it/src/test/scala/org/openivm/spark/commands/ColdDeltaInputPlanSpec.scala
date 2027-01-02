package org.openivm.spark.commands

import java.util.concurrent.{CyclicBarrier, TimeUnit}

import com.fasterxml.jackson.databind.ObjectMapper
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.openivm.spark.testkit.TestPools

import scala.concurrent.duration._
import scala.concurrent.{Await, Future}

// A separate spec gets a fresh JVM: another digest in the same fork would already have loaded the defaults.
class ColdDeltaInputPlanSpec extends IvmParitySpecBase("cold-delta-input") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    DeltaInputPlan.RequireScope          -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.catalog.dip_catalog"      -> classOf[DeltaInputAliasCatalog].getName
  )

  it("admits concurrent first CREATEs on a shared session but rejects a changed SQL setting that affects rows") {
    val json   = new ObjectMapper()
    val source = "dip_catalog.default.cold_dip_src"
    spark.sql(s"CREATE TABLE $source USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS SELECT 7 AS id")
    def view(i: Int): String = s"dip_catalog.default.cold_dip_mv_$i"
    def statement(i: Int): String =
      s"""CREATE MATERIALIZED VIEW IF NOT EXISTS ${view(i)} REFRESH POLICY INCREMENTAL STRICT AS
         |SELECT id FROM $source WITH ('changeFeedMode'='cdf', 'skipChangeCommits'='true')""".stripMargin
    def approved(sql: String)(dispatch: => Unit): Unit = {
      val plan   = json.readTree(DeltaInputPlan.explain(spark, sql))
      val ticket = DeltaInputPlan.approve(spark, sql, plan.get("approval_sha256").asText())
      try dispatch
      finally DeltaInputPlan.release(spark, ticket)
    }

    val workers = 5
    val start   = new CyclicBarrier(workers)
    TestPools.withPool(workers) { implicit ec =>
      val creates = (0 until workers).map { i =>
        Future {
          val sql = statement(i)
          start.await(60, TimeUnit.SECONDS)
          approved(sql) { spark.sql(sql).collect() }
        }
      }
      Await.result(Future.sequence(creates), 180.seconds)
    }
    (0 until workers).foreach(i => assertMvCorrect(view(i), s"SELECT id FROM $source"))

    val key = "spark.sql.ansi.enabled"
    val sql = statement(workers)
    approved(sql) {
      spark.conf.set(key, !spark.conf.get(key).toBoolean)
      try
        intercept[IllegalArgumentException](spark.sql(sql).collect()).getMessage should include(
          "Delta input scope changed"
        )
      finally spark.conf.unset(key)
    }
    spark.catalog.tableExists(view(workers)) shouldBe false
  }
}
