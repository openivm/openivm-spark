package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.lang.management.ManagementFactory

class ClusterWriteSizingSpec extends IvmParitySpecBase("cluster-write-sizing") with CdfMode {
  override protected def sparkMaster: String = "local-cluster[1,2,1024]"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                        -> "false",
    FeatureGate.DeltaAutoCompactKey                             -> "false",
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
    val log    = DeltaLog.forTable(spark, new Path(mvDataLocation(view)))
    def paths  = log.update().allFiles.collect().map(_.path).toSet
    val before = paths
    refreshMv(view)
    assertMvCorrect(view, query)
    // A deletion-vector update retains its path and is not a new physical data file.
    (paths -- before).size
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

  it("bounds the changed winners of a ranked slice without shuffle coalescing") {
    val table = "cws_ranked_src"
    val view  = "cws_ranked"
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
    } finally spark.conf.set(key, prior)
  }
}
