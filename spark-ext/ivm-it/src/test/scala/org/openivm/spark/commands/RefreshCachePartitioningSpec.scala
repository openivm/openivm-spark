package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageCompleted}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.lang.management.ManagementFactory

import scala.collection.mutable

class RefreshCachePartitioningSpec extends IvmParitySpecBase("refresh-cache-partitioning") with CdfMode {
  override protected def sparkMaster: String = "local-cluster[1,2,1024]"
  override def afterAll(): Unit = {
    val app = Option(spark).map(_.sparkContext.applicationId)
    try super.afterAll()
    finally app.foreach(id => deleteDir(new File("work", id)))
  }

  private val cachedPlanKey = "spark.sql.optimizer.canChangeCachedPlanOutputPartitioning"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                               -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey               -> "rcp_landing",
    "spark.databricks.delta.properties.defaults.enableDeletionVectors" -> "false",
    "spark.sql.shuffle.partitions"                                     -> "500",
    "spark.default.parallelism"                                        -> "192",
    "spark.executor.extraClassPath"                                    -> sys.props("java.class.path"),
    "spark.executor.extraJavaOptions" -> ManagementFactory.getRuntimeMXBean.getInputArguments.toArray
      .map(_.toString)
      .filter(a => a.startsWith("--add-opens") || a.startsWith("--add-exports"))
      .mkString(" "),
    "spark.executorEnv.JAVA_HOME" -> sys.props("java.home"),
    "spark.executorEnv.SPARK_SCALA_VERSION" -> scala.util.Properties.versionNumberString
      .split('.')
      .take(2)
      .mkString("."),
    "spark.executorEnv.SPARK_SQL_TESTING"                    -> "1",
    "spark.sql.adaptive.enabled"                             -> "true",
    "spark.sql.adaptive.coalescePartitions.enabled"          -> "true",
    "spark.sql.adaptive.coalescePartitions.parallelismFirst" -> "false"
  )

  it("keeps a command clone from inheriting a transient caller coalescing setting") {
    val key = "spark.sql.adaptive.coalescePartitions.enabled"
    MvCommandHelper.withSessionConf(spark, Map(key -> "false")) {
      MvCommandHelper.withIsolatedCommandSession(spark) { isolated =>
        isolated.conf.get(key) shouldBe "true"
        spark.conf.get(key) shouldBe "false"
      }
      spark.conf.get(key) shouldBe "false"
    }
  }

  Seq(false, true).foreach { mutablePartitioning =>
    it(s"coalesces refresh-owned caches without changing caller caches ($mutablePartitioning)") {
      val saved = spark.conf.getOption(cachedPlanKey)
      spark.conf.set(cachedPlanKey, mutablePartitioning.toString)
      val table = s"rcp_landing.source_$mutablePartitioning"
      val view  = s"rcp_view_$mutablePartitioning"
      val query = s"SELECT k,id FROM (SELECT k,id,ROW_NUMBER() OVER (PARTITION BY k ORDER BY d DESC, id DESC) AS rn " +
        s"FROM $table WHERE d >= date_sub(current_date(),7)) WHERE rn=1"
      val unrelated = spark.range(0, 30, 1, 2).selectExpr("id % 3 AS k").groupBy("k").count().cache()
      try {
        unrelated.collect()
        val callerPartitions = unrelated.rdd.getNumPartitions
        if (!mutablePartitioning) callerPartitions shouldBe 500
        val callerCache = unrelated.queryExecution.withCachedData.asInstanceOf[InMemoryRelation].cacheBuilder
        sql("CREATE DATABASE IF NOT EXISTS rcp_landing")
        sql(
          s"CREATE TABLE $table (id BIGINT, k STRING, d DATE) USING DELTA PARTITIONED BY (d) TBLPROPERTIES ('delta.enableDeletionVectors'='false')"
        )
        sql(
          s"INSERT INTO $table SELECT id,CAST(id % 1000 AS STRING),date_sub(current_date(), CAST(id DIV 1000 + 1 AS INT)) FROM range(4000)"
        )
        sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
        sql(s"INSERT INTO $table SELECT id+10000,CAST(id AS STRING),current_date() FROM range(1000)")
        val stages = mutable.ArrayBuffer.empty[(Int, Int, Seq[(Int, Int)])]
        val listener = new SparkListener {
          override def onStageCompleted(event: SparkListenerStageCompleted): Unit = {
            val stage  = event.stageInfo
            val caches = stage.rddInfos.filter(_.storageLevel.useMemory).map(r => r.id -> r.numPartitions)
            if (caches.nonEmpty) stages += ((stage.stageId, stage.numTasks, caches.toSeq))
          }
        }
        val sc = spark.sparkContext
        OpenIvmCostCountBus.drain(sc)
        sc.addSparkListener(listener)
        try {
          refreshMv(view)
          OpenIvmCostCountBus.drain(sc)
        } finally sc.removeSparkListener(listener)
        assertMvCorrect(view, query)
        spark.conf.get(cachedPlanKey) shouldBe mutablePartitioning.toString
        spark.conf.get("spark.sql.shuffle.partitions") shouldBe "500"
        unrelated.queryExecution.withCachedData
          .asInstanceOf[InMemoryRelation]
          .cacheBuilder should be theSameInstanceAs callerCache
        unrelated.rdd.getNumPartitions shouldBe callerPartitions
        withClue(s"refresh cache stages: $stages") {
          stages should not be empty
          stages.map(_._2).max should be < 500
          stages.flatMap(_._3.map(_._2)).max should be < 500
        }
      } finally {
        unrelated.unpersist(blocking = true)
        saved.fold(spark.conf.unset(cachedPlanKey))(spark.conf.set(cachedPlanKey, _))
      }
    }
  }
}
