package org.openivm.spark.commands

import java.util.concurrent.atomic.AtomicLong

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageCompleted}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{EqualTo, IsNull, LessThan, Literal, Or, ScalarSubquery}
import org.apache.spark.sql.catalyst.plans.logical.Filter
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.functions.{col, lit, when}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.util.QueryExecutionListener
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog, MvMetadata, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ClockDiffAdaptiveCdfSpec extends IvmParitySpecBase("clock-diff-adaptive") with CdfMode {
  private val ShufflePartitions = 128

  override protected def sparkMaster: String = "local[2]"
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.shuffle.partitions"                           -> ShufflePartitions.toString,
    "spark.sql.adaptive.enabled"                             -> "true",
    "spark.sql.adaptive.coalescePartitions.enabled"          -> "true",
    "spark.sql.adaptive.coalescePartitions.parallelismFirst" -> "false",
    "spark.sql.adaptive.advisoryPartitionSizeInBytes"        -> "67108864",
    "spark.sql.ansi.enabled"                                 -> "true",
    "spark.databricks.delta.snapshotPartitions"              -> "2",
    FeatureGate.ProfileRefreshKey                            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                     -> "false"
  )

  private def peakTasks(run: => Unit): Long = {
    val peak        = new AtomicLong()
    val cachedDiffs = new AtomicLong()
    val listener = new SparkListener {
      override def onStageCompleted(event: SparkListenerStageCompleted): Unit =
        peak.updateAndGet(previous => math.max(previous, event.stageInfo.numTasks.toLong))
    }
    val queries = new QueryExecutionListener {
      override def onSuccess(name: String, execution: QueryExecution, durationNs: Long): Unit =
        execution.withCachedData.foreach {
          case relation: InMemoryRelation if relation.output.exists(_.name.startsWith("openivm_diff_")) =>
            cachedDiffs.incrementAndGet()
          case _ =>
        }
      override def onFailure(name: String, execution: QueryExecution, error: Exception): Unit = ()
    }
    val sc = spark.sparkContext
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    spark.listenerManager.register(queries)
    try {
      run
      OpenIvmCostCountBus.drain(sc)
      cachedDiffs.get() shouldBe 0L
      peak.get()
    } finally {
      spark.listenerManager.unregister(queries)
      sc.removeSparkListener(listener)
    }
  }

  private def same(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  private def check(regional: Boolean, repeated: Boolean = false): Unit = {
    val path   = if (regional) "region" else "whole"
    val prefix = s"cdac_${path}_${if (repeated) "shared" else "opaque"}"
    val source = s"${prefix}_source"
    val view   = s"${prefix}_mv"
    sql(s"CREATE TABLE $source(k BIGINT, v STRING) USING DELTA")
    sql(s"INSERT INTO $source SELECT IF(id % 7 = 0, NULL, id), concat('v', id) FROM range(1000)")
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('delta.enableDeletionVectors'='true') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM $source"
    )
    val meta   = MvCatalog.lookup(spark, TableIdentifier(view, Some("default"))).get
    val before = DeltaTableVersion.requireLatest(spark, meta.location)
    val prior  = spark.read.format("delta").option("versionAsOf", before).load(meta.location)
    val fresh = prior
      .where(col("k").isNull || col("k") >= 8L)
      .withColumn("v", when(col("k") === 9L, lit("changed")).otherwise(col("v")))
      .unionByName(prior.where(col("k") === 11L))

    def repeatedJoin(frame: DataFrame): DataFrame = {
      val incoming = frame.withColumn("unused", col("v").cast("int")).as("incoming")
      val keys     = spark.range(2).select(col("id").as("bucket"))
      val joined = incoming
        .join(keys, col("incoming.k") % 2L === col("bucket"), "left")
        .select("incoming.k", "incoming.v")
      val copies = joined
        .where(col("k").isNull || col("k") < 12L)
        .unionByName(joined.where(col("k").isNull || col("k") >= 12L))
      val one = ScalarSubquery(spark.range(1).selectExpr("count(*)").queryExecution.analyzed)
      StreamingDatasetAccess.ofRows(spark, Filter(EqualTo(one, Literal(1L)), copies.queryExecution.analyzed))
    }
    val expected = if (repeated) repeatedJoin(fresh) else fresh
    if (repeated) same(expected, fresh.unionByName(fresh.where(col("k").isNull)))
    val expectedEvaluations = fresh.count()
    val evaluations         = spark.sparkContext.longAccumulator(s"$prefix-evaluations")
    val observed = fresh.queryExecution.toRdd.mapPartitions { rows =>
      rows.map { row =>
        evaluations.add(1L)
        row
      }
    }
    val observedRows = StreamingDatasetAccess.fromInternalRows(spark, observed, fresh.schema)
    val measured     = if (repeated) repeatedJoin(observedRows) else observedRows
    def write(stored: MvMetadata): Long = {
      val profile   = RefreshProfile.start(spark, s"default.$view", RefreshProfile.Mode.Refresh)
      var completed = false
      try {
        val tasks = peakTasks {
          if (regional) {
            val output = measured.queryExecution.analyzed.output
            val key    = output.find(_.name == "k").get
            val piece = ClockDelta.Piece(
              Or(IsNull(key), LessThan(key, Literal(20L))),
              Some("(v.`k` IS NULL OR v.`k` < 20)")
            )
            val region = ClockDelta.Region(output, Seq(piece), Seq(piece), "adaptive-clock-diff")
            ClockDelta.write(spark, stored, measured, region, profile) shouldBe true
          } else {
            ClockWindow.write(spark, stored, measured, profile) shouldBe None
          }
        }
        completed = true
        tasks
      } finally profile.flush(if (completed) Some("incremental_executed") else None)
    }

    val tasks = write(meta)
    evaluations.value shouldBe expectedEvaluations
    tasks should be > 0L
    tasks should be < ShufflePartitions.toLong
    val after = DeltaTableVersion.requireLatest(spark, meta.location)
    after shouldBe before + 1L
    same(spark.read.format("delta").load(meta.location), expected)
    val cdf = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", after)
      .option("endingVersion", after)
      .load(meta.location)
    def images(kind: String): DataFrame =
      cdf.where(col("_change_type") === kind).select(prior.columns.toIndexedSeq.map(col): _*)
    same(images("insert"), expected.exceptAll(prior))
    same(images("delete"), prior.exceptAll(expected))

    write(meta.copy(lastVersion = after)) should be < ShufflePartitions.toLong
    evaluations.value shouldBe expectedEvaluations * 2L
    DeltaTableVersion.requireLatest(spark, meta.location) shouldBe after
    same(spark.read.format("delta").load(meta.location), expected)
  }

  it("coalesces the whole-window diff before caching and preserves exact bags and change rows") {
    check(regional = false)
  }

  it("coalesces the regional diff before caching without changing rows outside its region") {
    check(regional = true)
  }

  it("shares a whole-window join beside a scalar subquery while preserving nulls, duplicate bags and CDF") {
    check(regional = false, repeated = true)
  }

  it("shares a repeated regional join without widening the write or duplicating its input evaluation") {
    check(regional = true, repeated = true)
  }

  private def checkNullness(broadcast: Boolean): Unit =
    MvCommandHelper.withSessionConf(
      spark,
      Map("spark.sql.autoBroadcastJoinThreshold" -> (if (broadcast) "10485760" else "-1"))
    ) {
      val prefix = s"cdac_nullness_${if (broadcast) "local" else "rdd"}"
      val source = s"${prefix}_source"
      val view   = s"${prefix}_mv"
      sql(s"CREATE TABLE $source(k STRING, v BIGINT, d DATE) USING DELTA")
      sql(
        s"INSERT INTO $source VALUES ('a',1,current_date()),('a',2,current_date())," +
          "('b',3,current_date()),('c',4,current_date()),('old',9,date_sub(current_date(),40))"
      )
      val query = s"""WITH g AS (
          SELECT k, COUNT(*) AS n, SUM(v) AS s, MAX(CASE WHEN k = 'b' THEN NULL ELSE v END) AS maybe
          FROM $source WHERE d >= date_sub(current_date(), 30) GROUP BY k)
        SELECT 'groups' AS what, COUNT(n) AS value FROM g
        UNION ALL SELECT 'sum', SUM(s) FROM g
        UNION ALL SELECT 'kept', COUNT(*) FROM g WHERE n IS NOT NULL
        UNION ALL SELECT 'missing', SUM(CASE WHEN n IS NULL THEN 1 ELSE 0 END) FROM g
        UNION ALL SELECT 'nullable', COUNT(maybe) FROM g"""
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
      val meta = MvCatalog.lookup(spark, TableIdentifier(view, Some("default"))).get
      meta.refreshTypeName shouldBe "CLOCK_WINDOW_RECOMPUTE"
      same(spark.table(view), spark.sql(query))
      val before = DeltaTableVersion.requireLatest(spark, meta.location)
      val prior  = spark.read.format("delta").option("versionAsOf", before).load(meta.location)
      sql(s"INSERT INTO $source VALUES ('d',5,current_date())")
      refreshMv(view)
      val expected = spark.sql(query)
      same(spark.table(view), expected)
      MvCatalog.lookup(spark, TableIdentifier(view, Some("default"))).get.refreshTypeName shouldBe
        "CLOCK_WINDOW_RECOMPUTE"
      RefreshProfileCatalog
        .scanAll(spark)
        .filter(step => step.viewName.endsWith(view) && step.stepName == "clock_window_shared_plan") should not be empty
      val after = DeltaTableVersion.requireLatest(spark, meta.location)
      after shouldBe before + 1L
      val cdf = spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", after)
        .option("endingVersion", after)
        .load(meta.location)
      def images(kind: String): DataFrame =
        cdf.where(col("_change_type") === kind).select(prior.columns.toIndexedSeq.map(col): _*)
      same(images("insert"), expected.exceptAll(prior))
      same(images("delete"), prior.exceptAll(expected))
    }

  it("preserves non-null and nullable aggregate nullness through local clock-window sharing") {
    checkNullness(broadcast = true)
  }

  it("preserves non-null and nullable aggregate nullness through RDD clock-window sharing") {
    checkNullness(broadcast = false)
  }
}
