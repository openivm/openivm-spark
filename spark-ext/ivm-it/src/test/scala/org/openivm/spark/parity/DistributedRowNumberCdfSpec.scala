package org.openivm.spark.parity

import java.util.concurrent.{ConcurrentHashMap, ConcurrentLinkedQueue}

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent}
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.plans.physical.{Partitioning, RangePartitioning, SinglePartition}
import org.apache.spark.sql.execution.{SparkPlan, SparkPlanInfo}
import org.apache.spark.sql.execution.adaptive.{AQEShuffleReadExec, AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.ui.{SparkListenerSQLAdaptiveExecutionUpdate, SparkListenerSQLExecutionStart}
import org.apache.spark.sql.execution.window.WindowExec
import org.apache.spark.sql.types.{DoubleType, FloatType, IntegerType, StringType, StructField, StructType}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.executor.DistributedRowNumberExec
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A ROW_NUMBER over no PARTITION BY whose ORDER BY ties only identical rows is numbered in every partition of a
  * range-partitioned sort, not in one task (#556). Its rows must be those of Spark's window operator.
  */
class DistributedRowNumberCdfSpec extends IvmParitySpecBase("distributed-row-number") with CdfMode {

  override protected def sparkMaster: String = "local[4]"

  // Test JVMs run without adaptive execution, which production runs and these cases replan and coalesce under.
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey            -> "false",
    "spark.sql.adaptive.enabled"                    -> "true",
    "spark.sql.shuffle.partitions"                  -> "8",
    "spark.sql.adaptive.coalescePartitions.enabled" -> "false"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  // The last plan of each SQL execution, and every plan any execution started with or switched to.
  private val finals = new ConcurrentHashMap[Long, SparkPlanInfo]
  private val plans  = new ConcurrentLinkedQueue[SparkPlanInfo]

  private val surrogate =
    "SELECT CAST(ROW_NUMBER() OVER (ORDER BY g1, g2, g3, STRUCT(*)) AS BIGINT) AS sk, * FROM drn_src"

  override def beforeAll(): Unit = {
    super.beforeAll()
    def record(execution: Long, plan: SparkPlanInfo): Unit = {
      finals.put(execution, plan)
      plans.add(plan)
      ()
    }
    spark.sparkContext.addSparkListener(new SparkListener {
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case start: SparkListenerSQLExecutionStart           => record(start.executionId, start.sparkPlanInfo)
        case update: SparkListenerSQLAdaptiveExecutionUpdate => record(update.executionId, update.sparkPlanInfo)
        case _                                               => ()
      }
    })
    // A skewed leading key (60% of rows), NULLs in sort keys and payloads, and rows repeated up to four times.
    sql("CREATE TABLE drn_src (g1 BIGINT, g2 STRING, g3 STRING, payload STRING, outcome INT) USING DELTA")
    sql(
      "INSERT INTO drn_src SELECT CASE WHEN id % 10 < 6 THEN 0 WHEN id % 10 = 6 THEN NULL ELSE id % 50 END, " +
        "CASE WHEN id % 13 = 0 THEN NULL ELSE CAST(id % 7 AS STRING) END, CAST(id * 7919 % 1009 AS STRING), " +
        "CASE WHEN id % 11 = 0 THEN NULL ELSE repeat(CAST(id % 10 AS STRING), 40) END, CAST(id % 3 AS INT) " +
        "FROM range(6000)"
    )
    Seq(1, 2).foreach(_ => sql("INSERT INTO drn_src SELECT * FROM drn_src WHERE outcome = 0 AND g2 = '1'"))
  }

  private def switched[A](on: Boolean)(body: => A): A = {
    spark.conf.set(FeatureGate.DistributedRowNumberEnabledKey, on.toString)
    try body
    finally spark.conf.unset(FeatureGate.DistributedRowNumberEnabledKey)
  }

  private def withSettings[A](settings: Map[String, String])(body: => A): A = {
    val previous = settings.keys.map(key => key -> spark.conf.getOption(key))
    settings.foreach { case (key, value) => spark.conf.set(key, value) }
    try body
    finally
      previous.foreach {
        case (key, Some(value)) => spark.conf.set(key, value)
        case (key, None)        => spark.conf.unset(key)
      }
  }

  private def operators(plan: SparkPlan): Seq[SparkPlan] = plan match {
    case adaptive: AdaptiveSparkPlanExec => operators(adaptive.executedPlan)
    case stage: QueryStageExec           => stage +: operators(stage.plan)
    case other                           => other +: other.children.flatMap(operators)
  }

  private def planned(query: String): Seq[SparkPlan] = operators(spark.sql(query).queryExecution.executedPlan)

  /** The operators of the plan `query` ran in the end, after adaptive execution replanned it. */
  private def ran(query: String): Seq[SparkPlan] = {
    val frame = spark.sql(query)
    frame.collect()
    operators(frame.queryExecution.executedPlan)
  }

  private def distributed(plan: Seq[SparkPlan]): Boolean = plan.exists(_.isInstanceOf[DistributedRowNumberExec])

  private def exchanges(plan: Seq[SparkPlan]): Seq[Partitioning] = plan.collect { case e: ShuffleExchangeExec =>
    e.outputPartitioning
  }

  private def same(name: String, window: DataFrame, numbered: DataFrame): Unit = {
    withClue(s"$name schema: ")(numbered.schema shouldBe window.schema)
    withClue(s"$name: Spark's window EXCEPT ALL distributed: ")(window.exceptAll(numbered).count() shouldBe 0L)
    withClue(s"$name: distributed EXCEPT ALL Spark's window: ")(numbered.exceptAll(window).count() shouldBe 0L)
  }

  /** Writes `query` once through Spark's window operator and once numbered in every partition, then compares them. */
  private def exact(name: String, query: String): Unit = {
    switched(on = false) {
      val plan = planned(query)
      withClue(s"$name with the switch off: ")(distributed(plan) shouldBe false)
      exchanges(plan) should contain(SinglePartition)
      spark.sql(s"CREATE TABLE ${name}_window USING DELTA AS $query")
    }
    val plan = planned(query)
    withClue(s"$name: ")(distributed(plan) shouldBe true)
    exchanges(plan) should not contain SinglePartition
    exchanges(plan).collect { case r: RangePartitioning => r.numPartitions } shouldBe Seq(8)
    spark.sql(s"CREATE TABLE ${name}_numbered USING DELTA AS $query")
    same(name, spark.table(s"${name}_window"), spark.table(s"${name}_numbered"))
  }

  private def nodes(info: SparkPlanInfo): Seq[SparkPlanInfo] = info +: info.children.flatMap(nodes)

  private def exchangeBelow(info: SparkPlanInfo): Option[SparkPlanInfo] =
    info.children.iterator.map(c => if (c.nodeName == "Exchange") Some(c) else exchangeBelow(c)).collectFirst {
      case Some(exchange) => exchange
    }

  /** Runs `body`, then checks that the plans it ran, including the writes they nest, numbered rows in every partition:
    * some execution ended numbering them so, and no plan ever put a window's rows into one partition.
    */
  private def numberedInParallel(body: => Unit): Unit = {
    OpenIvmCostCountBus.drain(spark.sparkContext)
    finals.clear()
    plans.clear()
    body
    OpenIvmCostCountBus.drain(spark.sparkContext)
    val ended = finals.values().toArray(new Array[SparkPlanInfo](0)).toSeq.flatMap(nodes)
    ended.exists(_.nodeName == DistributedRowNumberExec.NodeName) shouldBe true
    val windows = plans.toArray(new Array[SparkPlanInfo](0)).toSeq.flatMap(nodes).filter(_.nodeName == "Window")
    windows.flatMap(exchangeBelow).map(_.simpleString).filter(_.contains("SinglePartition")) shouldBe empty
  }

  it("numbers rows exactly as Spark's window does, across duplicate rows, NULL keys and a skewed leading key") {
    exact("drn_star", surrogate)
    exact(
      "drn_desc",
      "SELECT ROW_NUMBER() OVER (ORDER BY g1 DESC NULLS LAST, g2 NULLS LAST, STRUCT(*) DESC) AS sk, " +
        "g1, g2, g3, payload, outcome FROM drn_src"
    )
    exact(
      "drn_listed",
      "SELECT ROW_NUMBER() OVER (ORDER BY outcome, payload, g1, g2, g3) AS a, " +
        "ROW_NUMBER() OVER (ORDER BY outcome, payload, g1, g2, g3) AS b, payload FROM drn_src"
    )
  }

  it("plans no single-partition exchange for the window, and Spark's window operator when switched off") {
    def explain(): String = spark.sql(s"EXPLAIN $surrogate").head().getString(0)
    val numbered          = explain()
    numbered should include(DistributedRowNumberExec.NodeName)
    numbered should include("rangepartitioning")
    numbered should not include "SinglePartition"
    val window = switched(on = false)(explain())
    window should include("SinglePartition")
    window should not include DistributedRowNumberExec.NodeName
  }

  it("numbers rows ordered by a key a GROUP BY makes unique, also once adaptive execution replans it") {
    val grouped = "SELECT ROW_NUMBER() OVER (ORDER BY g1, g2) AS rn, g1, g2, c " +
      "FROM (SELECT g1, g2, COUNT(*) AS c FROM drn_src GROUP BY g1, g2%s)"
    exact("drn_grouped", grouped.format(""))
    // The aggregates' stages run first; the window is replanned over them, one stage nested in another.
    Seq(
      grouped.format(" HAVING COUNT(*) > 1"),
      "SELECT ROW_NUMBER() OVER (ORDER BY g1) AS rn, g1, d FROM " +
        "(SELECT g1, COUNT(DISTINCT g2) AS d FROM drn_src GROUP BY g1 HAVING COUNT(DISTINCT g3) > 1)"
    ).foreach { query =>
      val plan = ran(query)
      withClue(query)(distributed(plan) shouldBe true)
      withClue(query)(plan.exists(_.isInstanceOf[WindowExec]) shouldBe false)
    }
  }

  it("leaves to Spark's window every window whose rows can tie unequal, or whose input is already one partition") {
    // 0.0 and -0.0 tie on the ORDER BY but read back differently, and no raw bits order them inside an array.
    val signed = "SELECT g1, (outcome - 1) * 0.0D AS z FROM drn_src"
    spark.sql(s"SELECT DISTINCT CAST(z AS STRING) FROM ($signed)").collect().map(_.getString(0)).sorted shouldBe
      Array("-0.0", "0.0")
    Seq(
      "SELECT ROW_NUMBER() OVER (ORDER BY g1, g2, g3) AS rn, * FROM drn_src",
      "SELECT ROW_NUMBER() OVER (ORDER BY g1, STRUCT(g2, g3, payload)) AS rn, * FROM drn_src",
      "SELECT ROW_NUMBER() OVER (ORDER BY g1, g2, g3, STRUCT(*), rand()) AS rn, * FROM drn_src",
      "SELECT ROW_NUMBER() OVER (PARTITION BY g1 ORDER BY g2, STRUCT(*)) AS rn, * FROM drn_src",
      "SELECT RANK() OVER (ORDER BY g1, g2, g3, STRUCT(*)) AS r, * FROM drn_src",
      "SELECT ROW_NUMBER() OVER (ORDER BY g1, g2, g3, payload, outcome) AS rn, " +
        "SUM(outcome) OVER (ORDER BY g1, g2, g3, payload, outcome) AS s, * FROM drn_src",
      s"SELECT ROW_NUMBER() OVER (ORDER BY g1, STRUCT(*)) AS rn, * FROM (SELECT g1, array(z) AS z FROM ($signed))",
      "SELECT ROW_NUMBER() OVER (ORDER BY g1, g2, g3, STRUCT(*)) AS rn, * FROM (SELECT * FROM drn_src LIMIT 100)",
      "SELECT * FROM (SELECT ROW_NUMBER() OVER (ORDER BY g1, g2, g3, STRUCT(*)) AS rn, * FROM drn_src) WHERE rn <= 5"
    ).foreach { query =>
      val plan = planned(query)
      withClue(query)(distributed(plan) shouldBe false)
      withClue(query)(plan.exists(_.isInstanceOf[WindowExec]) shouldBe true)
    }
  }

  it("orders rows that tie but for a zero's sign or a NaN's payload by their bits, on every run and partition count") {
    // Spark's ORDER BY ties 0.0 with -0.0 and a NaN with NaNs of other payloads; its window numbers those as they come.
    val doubles = Seq(0x0L, 0x8000000000000000L, 0x7ff8000000000000L, 0x7ff8000000000001L, 0xfff8000000000002L)
    val floats  = Seq(0x0, 0x80000000, 0x7fc00000, 0x7fc00001, 0xffc00002)
    val schema = StructType(
      Seq(
        StructField("k", IntegerType),
        StructField("d", DoubleType),
        StructField("f", FloatType),
        StructField("s", StringType)
      )
    )
    // Built where the tasks read them: Java serialization of a driver's rows would make every NaN the canonical one.
    val source = spark.sparkContext.parallelize(0 until 3000, 4).map { i =>
      Row(
        i % 7,
        java.lang.Double.longBitsToDouble(doubles(i % 5)),
        java.lang.Float.intBitsToFloat(floats(i / 5 % 5)),
        s"s${i % 3}"
      )
    }
    spark.createDataFrame(source, schema).createOrReplaceTempView("drn_bits_src")
    val kept = spark.table("drn_bits_src").collect()
    withClue("bit patterns the source keeps: ") {
      kept.map(row => java.lang.Double.doubleToRawLongBits(row.getDouble(1))).distinct.length shouldBe 5
      kept.map(row => java.lang.Float.floatToRawIntBits(row.getFloat(2))).distinct.length shouldBe 5
    }
    val query = "SELECT CAST(ROW_NUMBER() OVER (ORDER BY k, STRUCT(*)) AS BIGINT) AS sk, * FROM drn_bits_src"
    type Numbered = (Long, Int, Long, Int, String)
    def numbered(): Vector[Numbered] = spark
      .sql(query)
      .collect()
      .toVector
      .map { row =>
        (
          row.getLong(0),
          row.getInt(1),
          java.lang.Double.doubleToRawLongBits(row.getDouble(2)),
          java.lang.Float.floatToRawIntBits(row.getFloat(3)),
          row.getString(4)
        )
      }
      .sortBy(_._1)
    // The rows Spark's ordering ties: equal key and string, and values equal as Spark compares them.
    def tie(row: Numbered): (Int, String, String, String) = {
      def value(v: Double): String = if (v.isNaN) "NaN" else if (v == 0.0d) "0" else v.toString
      val float                    = java.lang.Float.intBitsToFloat(row._4).toDouble
      (row._2, row._5, value(java.lang.Double.longBitsToDouble(row._3)), value(float))
    }
    distributed(planned(query)) shouldBe true
    spark.sql(s"EXPLAIN $query").head().getString(0) should include("raw_bits")
    val runs = Seq(1, 3, 8, 8, 16).map(n => withSettings(Map("spark.sql.shuffle.partitions" -> n.toString))(numbered()))
    withClue("runs over 1, 3, 8, 8 and 16 partitions: ")(runs.distinct.size shouldBe 1)
    val rows = runs.head
    rows.map(_._1) shouldBe (1L to rows.size.toLong).toVector
    // Within each tie the rows go by the raw bits of d, then of f.
    rows.groupBy(tie).values.foreach { group =>
      val bits = group.sortBy(_._1).map(row => (row._3, row._4))
      bits shouldBe bits.sorted
    }
    // Spark's window gives each tie the same numbers, over the same rows, bit for bit.
    val window = switched(on = false)(numbered())
    def numbers(found: Vector[Numbered]): Map[(Int, String, String, String), Vector[Long]] =
      found.groupBy(tie).map { case (key, group) => key -> group.map(_._1).sorted }
    numbers(rows) shouldBe numbers(window)
    def values(found: Vector[Numbered]): Vector[(Int, Long, Int, String)] =
      found.map(row => (row._2, row._3, row._4, row._5)).sorted
    values(rows) shouldBe values(window)
  }

  it("numbers the coalesced partitions of an adaptive range shuffle exactly") {
    val query  = "SELECT ROW_NUMBER() OVER (ORDER BY outcome, STRUCT(*)) AS sk, * FROM drn_src"
    val window = switched(on = false)(spark.sql(query).collect())
    withSettings(
      Map(
        "spark.sql.adaptive.coalescePartitions.enabled"             -> "true",
        "spark.sql.adaptive.coalescePartitions.parallelismFirst"    -> "false",
        "spark.sql.adaptive.coalescePartitions.initialPartitionNum" -> "32",
        "spark.sql.adaptive.coalescePartitions.minPartitionSize"    -> "1k",
        "spark.sql.adaptive.advisoryPartitionSizeInBytes"           -> "128k"
      )
    ) {
      val numbered = spark.sql(query)
      val rows     = numbered.collect()
      val plan     = operators(numbered.queryExecution.executedPlan)
      distributed(plan) shouldBe true
      val reads = plan.collect { case read: AQEShuffleReadExec if read.hasCoalescedPartition => read }
      val sizes = plan.collect { case read: AQEShuffleReadExec => read.partitionSpecs.size }
      withClue(s"read partitions $sizes: ")(reads.map(_.partitionSpecs.size).exists(n => n > 1 && n < 32) shouldBe true)
      def frame(found: Array[Row]): DataFrame =
        spark.createDataFrame(spark.sparkContext.parallelize(found.toSeq), numbered.schema)
      same("drn_coalesced", frame(window), frame(rows))
    }
  }

  it("creates a STRICT surrogate-key view and recomputes a FULL one with every partition numbering its rows") {
    sql("CREATE TABLE drn_v_src (k INT, t TIMESTAMP, v STRING, n INT) USING DELTA")
    sql(
      "INSERT INTO drn_v_src SELECT CAST(id % 1500 AS INT), timestamp_seconds(1797724800 + id % 97), " +
        "CAST(id % 7 AS STRING), CAST(id % 5 AS INT) FROM range(4000)"
    )
    val raw = "drn_v_src WITH ('changeFeedMode' = 'log', 'skipChangeCommits' = 'true')"
    def create(view: String, policy: String, query: String): Unit =
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
          s"REFRESH POLICY $policy AS $query"
      ).collect()
    def refresh(view: String): String =
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
    create(
      "drn_v_latest",
      "INCREMENTAL STRICT",
      "WITH r AS (SELECT k, t, v, n, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC, struct(*)) AS rn " +
        s"FROM $raw) SELECT k, t, v, n FROM r WHERE rn = 1"
    )
    create("drn_v_counts", "INCREMENTAL STRICT", s"SELECT k, COUNT(*) AS c, MAX(t) AS last_t FROM $raw GROUP BY k")
    val keys = "SELECT CAST(ROW_NUMBER() OVER (ORDER BY a.k, struct(*)) AS BIGINT) AS sk, a.k, a.v, b.c " +
      "FROM drn_v_latest a LEFT JOIN drn_v_counts b ON a.k = b.k"
    numberedInParallel(create("drn_v_keys", "INCREMENTAL STRICT", keys))
    numberedInParallel(create("drn_v_full", "FULL", keys))
    def correct(): Unit = switched(on = false) {
      assertMvCorrect("drn_v_keys", keys)
      assertMvCorrect("drn_v_full", keys)
    }
    correct()

    Seq(
      "INSERT INTO drn_v_src VALUES (-5, TIMESTAMP'2026-12-26 00:00:00', 'a', 1), " +
        "(-5, TIMESTAMP'2026-12-26 00:00:00', 'a', 1), (700, TIMESTAMP'2026-12-27 00:00:00', 'z', 9)",
      "INSERT INTO drn_v_src VALUES (3, TIMESTAMP'2026-12-28 00:00:00', 'q', 4), " +
        "(-7, TIMESTAMP'2026-12-28 00:00:00', 'b', 2)"
    ).foreach { change =>
      sql(change)
      Seq("drn_v_latest", "drn_v_counts", "drn_v_keys").foreach { view =>
        withClue(s"$view after $change")(refresh(view) shouldBe "incremental_executed")
      }
      withClue(change)(numberedInParallel(refresh("drn_v_full")))
      withClue(change)(correct())
    }
  }
}
