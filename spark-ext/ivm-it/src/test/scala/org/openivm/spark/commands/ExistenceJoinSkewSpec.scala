package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.plans.ExistenceJoin
import org.apache.spark.sql.execution.{CoalescedPartitionSpec, PartialReducerPartitionSpec, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, AQEShuffleReadExec, QueryStageExec}
import org.apache.spark.sql.execution.joins.{ShuffledHashJoinExec, SortMergeJoinExec}
import org.apache.spark.sql.functions.{col, count, expr}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ExistenceJoinSkewSpec extends IvmParitySpecBase("existence-join-skew") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.adaptive.enabled"                                  -> "true",
    "spark.sql.shuffle.partitions"                                -> "16",
    "spark.sql.autoBroadcastJoinThreshold"                        -> "-1",
    "spark.sql.adaptive.autoBroadcastJoinThreshold"               -> "-1",
    "spark.sql.adaptive.localShuffleReader.enabled"               -> "false",
    "spark.sql.adaptive.coalescePartitions.enabled"               -> "true",
    "spark.sql.adaptive.coalescePartitions.minPartitionSize"      -> "1024",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes"             -> "4096",
    "spark.sql.adaptive.skewJoin.enabled"                         -> "true",
    "spark.sql.adaptive.skewJoin.skewedPartitionFactor"           -> "2",
    "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes" -> "1024",
    "spark.sql.adaptive.forceOptimizeSkewedJoin"                  -> "false",
    "spark.shuffle.compress"                                      -> "false"
  )

  private def nodes(plan: SparkPlan): Seq[SparkPlan] = plan +: (plan match {
    case adaptive: AdaptiveSparkPlanExec => nodes(adaptive.executedPlan)
    case stage: QueryStageExec           => nodes(stage.plan)
    case other                           => other.children.flatMap(nodes)
  })

  private def joins(plan: SparkPlan): Seq[(Boolean, SparkPlan)] = nodes(plan).collect {
    case join: SortMergeJoinExec if join.joinType.isInstanceOf[ExistenceJoin]    => join.isSkewJoin -> join.left
    case join: ShuffledHashJoinExec if join.joinType.isInstanceOf[ExistenceJoin] => join.isSkewJoin -> join.left
  }

  private def query(hint: String, skewed: Boolean): DataFrame = {
    val key =
      if (skewed) "CASE WHEN id % 4 < 2 THEN 0 WHEN id % 4 = 2 THEN CAST(NULL AS BIGINT) ELSE id % 97 + 1 END"
      else "id % 1024"
    spark
      .range(0L, 32768L, 1L, 32)
      .selectExpr("id", s"$key AS k", "CAST(id % 3 AS INT) AS p")
      .createOrReplaceTempView("ejs_left")
    val dim = spark.range(0L, 64L, 1L, 4).selectExpr("id AS k", "CAST(id % 3 AS INT) AS p")
    dim
      .unionByName(dim)
      .unionByName(spark.range(1L).selectExpr("CAST(NULL AS BIGINT) AS k", "0 AS p"))
      .createOrReplaceTempView("ejs_right")
    sql(s"""SELECT id, k, p,
        EXISTS (SELECT /*+ $hint(d) */ 1 FROM ejs_right d WHERE s.k = d.k AND s.p >= d.p) AS found
      FROM ejs_left s""")
      .selectExpr("*", "CASE WHEN found THEN CAST(k AS STRING) ELSE '-1' END AS resolved")
  }

  private def evaluated(
      hint: String,
      skewed: Boolean,
      grouped: Boolean = false,
      repartitioned: Boolean = false
  ): (DataFrame, SparkPlan) = {
    val source = query(hint, skewed)
    val rows =
      if (grouped)
        source.groupBy("k").agg(count("*").as("rows"), expr("SUM(CASE WHEN found THEN 1 ELSE 0 END)").as("found"))
      else if (repartitioned) source.repartition(16, col("k"))
      else source
    val result = rows.collect().toSeq
    val plan   = rows.queryExecution.executedPlan
    assert(plan.isInstanceOf[AdaptiveSparkPlanExec])
    if (repartitioned) rows.rdd.getNumPartitions shouldBe 16
    (spark.createDataFrame(spark.sparkContext.parallelize(result, 2), rows.schema), plan)
  }

  private def same(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  private def checkSplit(hint: String, maxPartitions: Option[Int] = None): Unit = {
    val (expected, unsplit) =
      MvCommandHelper.withSessionConf(spark, Map("spark.sql.adaptive.skewJoin.enabled" -> "false")) {
        evaluated(hint, skewed = true)
      }
    joins(unsplit).map(_._1) shouldBe Seq(false)
    val (actual, plan) = evaluated(hint, skewed = true)
    val found          = joins(plan)
    found.map(_._1) shouldBe Seq(true)
    val parts = nodes(found.head._2).collect { case read: AQEShuffleReadExec =>
      read.partitionSpecs.collect { case part: PartialReducerPartitionSpec => part }
    }.flatten
    val partitions = spark.conf.get("spark.sql.shuffle.partitions").toInt
    val hot =
      sql(s"SELECT pmod(hash(CAST(0 AS BIGINT)), $partitions), pmod(hash(CAST(NULL AS BIGINT)), $partitions)").head()
    parts.count(_.reducerIndex == hot.getInt(0)) should be > 1
    parts.count(_.reducerIndex == hot.getInt(1)) should be > 1
    maxPartitions.foreach(limit => found.head._2.execute().getNumPartitions should be < limit)
    actual.where("k IS NULL AND found").count() shouldBe 0L
    actual.where("k > 63 AND found").count() shouldBe 0L
    same(actual, expected)
  }

  it("splits skewed sort-merge existence joins including NULL keys without losing rows or flags") {
    checkSplit("MERGE")
  }

  it("splits skewed shuffled-hash existence joins without multiplying duplicate dimension matches") {
    checkSplit("SHUFFLE_HASH")
  }

  it("leaves balanced existence joins unsplit") {
    val (expected, _) = MvCommandHelper.withSessionConf(spark, Map("spark.sql.adaptive.skewJoin.enabled" -> "false")) {
      evaluated("MERGE", skewed = false)
    }
    val (actual, plan) = evaluated("MERGE", skewed = false)
    joins(plan).map(_._1) shouldBe Seq(false)
    same(actual, expected)
  }

  it("adds a shuffle required by a parent only when Spark forceOptimizeSkewedJoin permits it") {
    val (expected, _) = MvCommandHelper.withSessionConf(spark, Map("spark.sql.adaptive.skewJoin.enabled" -> "false")) {
      evaluated("MERGE", skewed = true, grouped = true)
    }
    Seq(false, true).foreach { force =>
      MvCommandHelper.withSessionConf(spark, Map("spark.sql.adaptive.forceOptimizeSkewedJoin" -> force.toString)) {
        val (actual, plan) = evaluated("MERGE", skewed = true, grouped = true)
        withClue(s"force=$force") {
          joins(plan).map(_._1) shouldBe Seq(force)
          same(actual, expected)
        }
      }
    }
  }

  it("preserves an explicitly requested output repartition") {
    val (expected, _) = MvCommandHelper.withSessionConf(spark, Map("spark.sql.adaptive.skewJoin.enabled" -> "false")) {
      evaluated("MERGE", skewed = true, repartitioned = true)
    }
    val (actual, _) = evaluated("MERGE", skewed = true, repartitioned = true)
    same(actual, expected)
  }

  Seq("MERGE", "SHUFFLE_HASH").foreach { hint =>
    it(s"keeps small partitions coalesced after splitting $hint existence joins") {
      MvCommandHelper.withSessionConf(spark, Map("spark.sql.shuffle.partitions" -> "1024")) {
        checkSplit(hint, maxPartitions = Some(256))
      }
    }
  }

  it("does not re-coalesce when Spark coalescing is disabled or excluded") {
    Seq(
      "spark.sql.adaptive.coalescePartitions.enabled" -> "false",
      "spark.sql.adaptive.optimizer.excludedRules" -> "org.apache.spark.sql.execution.adaptive.CoalesceShufflePartitions"
    ).foreach { setting =>
      MvCommandHelper.withSessionConf(spark, Map("spark.sql.shuffle.partitions" -> "64", setting)) {
        val (_, plan) = evaluated("MERGE", skewed = true)
        val found     = joins(plan)
        found.map(_._1) shouldBe Seq(true)
        val widths = nodes(found.head._2).collect { case read: AQEShuffleReadExec =>
          read.partitionSpecs.collect { case part: CoalescedPartitionSpec =>
            part.endReducerIndex - part.startReducerIndex
          }
        }.flatten
        widths should not be empty
        widths.forall(_ == 1) shouldBe true
      }
    }
  }

  it("leaves skewed joins alone when the OpenIVM application feature gate is off") {
    stopSpark()
    val builder = SparkSession
      .builder()
      .master(sparkMaster)
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config(FeatureGate.EnabledKey, "false")
      .config("spark.sql.warehouse.dir", warehouseDir)
      .config("spark.ui.enabled", "false")
    extraSparkConf.foreach { case (key, value) => builder.config(key, value) }
    spark = builder.getOrCreate()
    val (_, plan) = evaluated("MERGE", skewed = true)
    joins(plan).map(_._1) shouldBe Seq(false)
  }
}
