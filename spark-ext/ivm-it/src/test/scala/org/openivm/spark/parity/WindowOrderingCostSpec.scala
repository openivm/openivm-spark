package org.openivm.spark.parity

import org.apache.spark.sql.execution.SortExec
import org.apache.spark.sql.catalyst.plans.logical.Window
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.catalyst.plans.physical.{RangePartitioning, SinglePartition}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class WindowOrderingCostSpec extends IvmParitySpecBase("window-order-cost") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.adaptive.enabled"                    -> "false",
    "spark.sql.optimizer.windowGroupLimitThreshold" -> "-1",
    "spark.sql.shuffle.partitions"                  -> "4"
  )
  private val shorten    = "spark.openivm.optimizer.redundantWindowOrder.enabled"
  private val distribute = "spark.openivm.optimizer.distributedRowNumber.enabled"
  private val source     = "(SELECT id % 7 AS k, (id DIV 7) % 113 AS t, id AS v FROM range(12000))"
  private def query(rank: String, key: String = "t", table: String = source): String =
    s"""WITH candidates AS (
       | SELECT *, $rank() OVER (PARTITION BY k, $key ORDER BY v DESC, STRUCT(*)) AS rn FROM $table
       |), ordered AS (
       | SELECT *, MIN(t) OVER (PARTITION BY k ORDER BY $key ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS first_t,
       | LAG(v) OVER (PARTITION BY k ORDER BY $key, STRUCT(*)) AS prev_v FROM candidates WHERE rn = 1
       |)
       |SELECT *, LEAD(t) OVER (PARTITION BY k ORDER BY $key, STRUCT(*)) AS next_t FROM ordered""".stripMargin

  private def baseline[A](flag: String)(body: => A): A = {
    val old = spark.conf.getOption(flag)
    spark.conf.set(flag, "false")
    try body
    finally old.fold(spark.conf.unset(flag))(spark.conf.set(flag, _))
  }

  private def compare(flag: String, text: String): Unit = {
    def materialize() = {
      val frame = spark.sql(text)
      spark.createDataFrame(spark.sparkContext.parallelize(frame.collect().toSeq), frame.schema)
    }
    val expected = baseline(flag)(materialize())
    val result   = materialize()
    result.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(result).count() shouldBe 0L
  }

  it("sorts once on k after rank-one makes (k,t) unique") {
    val text = query("ROW_NUMBER")
    compare(shorten, text)
    def sorts = spark.sql(text).queryExecution.executedPlan.collect { case _: SortExec => 1 }.size
    baseline(shorten)(sorts) should be > 2
    sorts shouldBe 2
  }

  it("keeps order suffixes when a rank filter can retain peers") {
    val text  = query("RANK")
    def sorts = spark.sql(text).queryExecution.executedPlan.collect { case _: SortExec => 1 }.size
    sorts shouldBe baseline(shorten)(sorts)
    sorts should be > 2
  }

  it("preserves inexact, uncovered, nondeterministic and partition-only orderings") {
    Seq(
      query("ROW_NUMBER", table = s"(SELECT k, CAST(t AS DOUBLE) AS t, v FROM $source)"),
      s"SELECT LAG(v) OVER (PARTITION BY k ORDER BY t, v) FROM $source",
      s"SELECT LAG(v) OVER (PARTITION BY k ORDER BY t, RAND()) FROM (SELECT k,t,MAX(v) v FROM $source GROUP BY k,t)",
      s"SELECT LAG(t) OVER (PARTITION BY k ORDER BY t, STRUCT(*)) FROM (SELECT k, MAX(t) t FROM $source GROUP BY k)"
    ).foreach { text =>
      def widths   = spark.sql(text).queryExecution.optimizedPlan.collect { case w: Window => w.orderSpec.size }
      val original = baseline(shorten)(widths)
      withClue(text) {
        original should contain(2)
        widths shouldBe original
      }
    }
  }

  it("keeps the STRICT window exact after newer and backdated rows arrive") {
    sql("CREATE TABLE woc_src(k BIGINT, t BIGINT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO woc_src SELECT * FROM $source")
    val text = query("ROW_NUMBER", table = "woc_src")
    sql(s"CREATE MATERIALIZED VIEW woc_mv REFRESH POLICY INCREMENTAL STRICT AS $text")
    baseline(shorten)(assertMvCorrect("woc_mv", text))
    sql("INSERT INTO woc_src VALUES (0, 5, 30000), (1, -1, 30001), (1, 114, 30002)")
    refreshMv("woc_mv")
    baseline(shorten)(assertMvCorrect("woc_mv", text))
  }

  it("replaces the global single-task exchange with a four-way range sort") {
    val text = s"SELECT *, ROW_NUMBER() OVER (ORDER BY k,t,STRUCT(*)) AS sk FROM $source"
    compare(distribute, text)
    def exchanges =
      spark.sql(text).queryExecution.executedPlan.collect { case e: ShuffleExchangeExec => e.outputPartitioning }
    baseline(distribute)(exchanges) should contain(SinglePartition)
    exchanges should not contain SinglePartition
    exchanges.collect { case r: RangePartitioning => r.numPartitions } shouldBe Seq(4)
  }
}
