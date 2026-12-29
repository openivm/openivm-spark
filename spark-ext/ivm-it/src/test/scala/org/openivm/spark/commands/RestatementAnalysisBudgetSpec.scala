package org.openivm.spark.commands

import java.util.concurrent.atomic.AtomicInteger

import org.apache.spark.sql.{AnalysisException, SparkSessionExtensions}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Window}
import org.apache.spark.sql.catalyst.rules.Rule
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

object RestatementWindowAnalyses {
  val observed = new ThreadLocal[AtomicInteger]
}

class RestatementWindowObserver extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit =
    extensions.injectPostHocResolutionRule { _ =>
      new Rule[LogicalPlan] {
        override def apply(plan: LogicalPlan): LogicalPlan = {
          val count = RestatementWindowAnalyses.observed.get()
          if (count != null && plan.output.exists(_.name == "rab_winner") && plan.exists(_.isInstanceOf[Window]))
            count.incrementAndGet()
          plan
        }
      }
    }
}

class RestatementAnalysisBudgetSpec extends IvmParitySpecBase("restatement-analysis-budget") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.extensions" ->
      ("io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions," +
        classOf[RestatementWindowObserver].getName)
  )

  it("checks an unchanged window definition against the live sources in one body analysis") {
    sql("CREATE TABLE rab_events (k INT, v INT) USING DELTA")
    sql("INSERT INTO rab_events VALUES (1, 7), (1, 9), (2, 5)")
    val query = """WITH ranked AS (SELECT k,v,row_number() OVER (PARTITION BY k ORDER BY v DESC) AS rn
                  |FROM rab_events) SELECT k AS rab_key,v AS rab_winner FROM ranked WHERE rn=1""".stripMargin
    def declare(): Unit = sql(
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS rab_latest TBLPROPERTIES " +
        s"('${MaterializedViewLifecycle.QueryHashKey}'='0123456789abcdef0123456789abcdef') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()
    declare()
    val version = mvDataVersion("rab_latest")
    val count   = new AtomicInteger()
    RestatementWindowAnalyses.observed.set(count)
    try declare()
    finally RestatementWindowAnalyses.observed.remove()
    count.get() shouldBe 1
    mvDataVersion("rab_latest") shouldBe version
    assertMvCorrect("rab_latest", query)
  }

  it("refuses reserved explicit and star-expanded outputs even when the caller repeats the query hash") {
    sql("CREATE TABLE rab_guard_src (k INT, v INT) USING DELTA")
    sql("INSERT INTO rab_guard_src VALUES (1, 7)")
    val original = "SELECT k AS rab_key, v AS rab_value FROM rab_guard_src"
    def declare(query: String): Unit = sql(
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS rab_guard TBLPROPERTIES " +
        s"('${MaterializedViewLifecycle.QueryHashKey}'='0123456789abcdef0123456789abcdef') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()
    declare(original)
    val version = mvDataVersion("rab_guard")
    Seq(
      "SELECT k AS _change_type, v AS value FROM rab_guard_src",
      "WITH c AS (SELECT k, v FROM rab_guard_src) SELECT k AS _COMMIT_VERSION, v AS value FROM c",
      "SELECT * FROM (SELECT k AS _commit_timestamp, v AS value FROM rab_guard_src) c"
    ).foreach { query =>
      intercept[AnalysisException](declare(query)).getMessage should include("MATERIALIZED_VIEW_RESERVED_COLUMN_NAME")
      mvDataVersion("rab_guard") shouldBe version
      assertMvCorrect("rab_guard", original)
    }
  }
}
