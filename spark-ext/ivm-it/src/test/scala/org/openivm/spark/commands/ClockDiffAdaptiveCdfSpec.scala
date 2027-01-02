package org.openivm.spark.commands

import java.util.concurrent.atomic.AtomicLong

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageCompleted}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{IsNull, LessThan, Literal, Or}
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.functions.{col, lit, when}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.util.QueryExecutionListener
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, MvCatalog, MvMetadata}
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

  private def check(regional: Boolean): Unit = {
    val prefix = if (regional) "cdac_region" else "cdac_whole"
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

    val expectedEvaluations = fresh.count()
    val evaluations         = spark.sparkContext.longAccumulator(s"$prefix-evaluations")
    val observed = fresh.queryExecution.toRdd.mapPartitions { rows =>
      rows.map { row =>
        evaluations.add(1L)
        row
      }
    }
    val measured = StreamingDatasetAccess.fromInternalRows(spark, observed, fresh.schema)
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
    same(spark.read.format("delta").load(meta.location), fresh)
    val cdf = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", after)
      .option("endingVersion", after)
      .load(meta.location)
    def images(kind: String): DataFrame =
      cdf.where(col("_change_type") === kind).select(prior.columns.toIndexedSeq.map(col): _*)
    same(images("insert"), fresh.exceptAll(prior))
    same(images("delete"), prior.exceptAll(fresh))

    write(meta.copy(lastVersion = after)) should be < ShufflePartitions.toLong
    evaluations.value shouldBe expectedEvaluations * 2L
    DeltaTableVersion.requireLatest(spark, meta.location) shouldBe after
    same(spark.read.format("delta").load(meta.location), fresh)
  }

  it("coalesces the whole-window diff before caching and preserves exact bags and change rows") {
    check(regional = false)
  }

  it("coalesces the regional diff before caching without changing rows outside its region") {
    check(regional = true)
  }
}
