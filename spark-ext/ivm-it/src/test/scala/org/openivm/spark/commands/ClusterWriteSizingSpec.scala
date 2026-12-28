package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.AddFile
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.lang.management.ManagementFactory

class ClusterWriteSizingSpec extends IvmParitySpecBase("cluster-write-sizing") with CdfMode {
  override protected def sparkMaster: String = "local-cluster[1,2,1024]"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                        -> "false",
    "spark.sql.shuffle.partitions"                              -> "500",
    "spark.default.parallelism"                                 -> "192",
    "spark.sql.adaptive.enabled"                                -> "true",
    "spark.sql.optimizer.canChangeCachedPlanOutputPartitioning" -> "false",
    "spark.executor.extraClassPath"                             -> sys.props("java.class.path"),
    "spark.executor.extraJavaOptions" -> ManagementFactory.getRuntimeMXBean.getInputArguments.toArray
      .map(_.toString)
      .filter(a => a.startsWith("--add-opens") || a.startsWith("--add-exports"))
      .mkString(" "),
    "spark.executorEnv.JAVA_HOME" -> sys.props("java.home"),
    "spark.executorEnv.SPARK_SCALA_VERSION" -> scala.util.Properties.versionNumberString
      .split('.')
      .take(2)
      .mkString("."),
    "spark.executorEnv.SPARK_SQL_TESTING" -> "1"
  )

  override def afterAll(): Unit = {
    val app = Option(spark).map(_.sparkContext.applicationId)
    try super.afterAll()
    finally app.foreach(id => deleteDir(new File("work", id)))
  }

  private def refreshFiles(view: String, query: String): Int = {
    val log      = DeltaLog.forTable(spark, new Path(mvDataLocation(view)))
    val snapshot = log.update()
    val before   = snapshot.allFiles.collect().map(_.path).toSet
    refreshMv(view)
    assertMvCorrect(view, query)
    // A later OPTIMIZE can hide fan-out. Count the original writes, excluding deletion-vector re-adds.
    log
      .getChanges(snapshot.version + 1, failOnDataLoss = true)
      .flatMap(_._2)
      .collect {
        case file: AddFile if file.dataChange && !before(file.path) => file.path
      }
      .toSet
      .size
  }

  it("bounds a filtered projection append fed by 192 input files") {
    val table = "cws_projection_src"
    val view  = "cws_projection"
    def append(from: Long, files: Int): Unit =
      spark
        .range(from, from + 900, 1, files)
        .selectExpr("id", "repeat('p', 64) AS payload")
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(table)
    append(0L, 4)
    val query = s"SELECT id, payload FROM $table %s WHERE id %% 3 <> 0"
    val body  = query.format("WITH ('changeFeedMode'='log','skipChangeCommits'='true')")
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body").collect()
    assertMvCorrect(view, query.format(""))
    append(10000L, 192)
    refreshFiles(view, query.format("")) shouldBe 1
  }

  it("sizes an append from a skip-listed database before auto-compaction") {
    val table = "cws_landing.src"
    val view  = "cws_listed"
    val query = s"SELECT id, payload FROM $table WHERE id >= 0"
    sql("CREATE DATABASE cws_landing")
    spark.conf.set(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey, "cws_landing")
    try {
      def append(from: Long, until: Long, files: Int): Unit =
        spark
          .range(from, until, 1, files)
          .selectExpr("id", "sha2(CAST(id AS STRING), 256) AS payload")
          .write
          .format("delta")
          .mode("append")
          .saveAsTable(table)
      append(0L, 10000L, 4)
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
      assertMvCorrect(view, query)
      append(10000L, 11000L, 192)
      refreshFiles(view, query) shouldBe 1
    } finally spark.conf.unset(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey)
  }

  Seq(false, true).foreach { mutablePartitioning =>
    it(s"bounds ranked winners without shuffle coalescing (mutable cached partitioning: $mutablePartitioning)") {
      val table  = s"cws_ranked_src_$mutablePartitioning"
      val view   = s"cws_ranked_$mutablePartitioning"
      val cached = "spark.sql.optimizer.canChangeCachedPlanOutputPartitioning"
      val saved  = spark.conf.get(cached)
      spark.conf.set(cached, mutablePartitioning.toString)
      val key   = "spark.sql.adaptive.coalescePartitions.enabled"
      val prior = spark.conf.get(key)
      spark.conf.set(key, "false")
      try {
        sql(s"CREATE TABLE $table (k STRING, ts BIGINT, status STRING, v BIGINT) USING DELTA")
        sql(
          s"INSERT INTO $table SELECT concat('r', CAST(id % 400 AS STRING)), id, " +
            "CASE WHEN id % 5 = 0 THEN 'void' WHEN id % 2 = 0 THEN 'ok' ELSE 'retry' END, id % 13 FROM range(0, 4000)"
        ).collect()
        val query = s"SELECT k, ts, status, v FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC, " +
          s"CASE WHEN status = 'ok' THEN 0 ELSE 1 END, v, struct(*)) AS rn FROM $table WHERE status <> 'void') WHERE rn = 1"
        sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
        assertMvCorrect(view, query)
        sql(s"INSERT INTO $table SELECT concat('r', CAST(id AS STRING)), 100000 + id, 'ok', id % 7 FROM range(0, 240)")
          .collect()
        refreshFiles(view, query) should (be >= 1 and be <= 2)
      } finally {
        spark.conf.set(key, prior)
        spark.conf.set(cached, saved)
      }
    }
  }
}
