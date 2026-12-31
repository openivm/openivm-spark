package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.commands.DeletionVectorUtils
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.lang.management.ManagementFactory
import java.util.concurrent.atomic.AtomicLong

class WindowClusterTargetCdfSpec extends IvmParitySpecBase("window-cluster-target") with CdfMode {
  override protected def sparkMaster: String = "local-cluster[1,2,1024]"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey            -> "false",
    FeatureGate.ProfileRefreshKey                   -> "true",
    "spark.databricks.delta.stats.collect"          -> "true",
    "spark.databricks.delta.history.metricsEnabled" -> "true",
    "spark.openivm.delta.enableDeletionVectors"     -> "true",
    "spark.sql.shuffle.partitions"                  -> "6",
    "spark.sql.adaptive.enabled"                    -> "true",
    "spark.executor.extraClassPath"                 -> sys.props("java.class.path"),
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

  override protected def stopSpark(): Unit = {
    val app = Option(spark).map(_.sparkContext.applicationId)
    try super.stopSpark()
    finally app.foreach(id => deleteDir(new File("work", id)))
  }

  private def measured[A](run: => A): (A, Long, Long) = {
    val records = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(end: SparkListenerTaskEnd): Unit =
        Option(end.taskMetrics).foreach(m => records.addAndGet(m.inputMetrics.recordsRead))
    }
    val context = spark.sparkContext
    OpenIvmCostCountBus.drain(context)
    context.addSparkListener(listener)
    val start = System.nanoTime()
    try {
      val result = run
      OpenIvmCostCountBus.drain(context)
      (result, records.get(), (System.nanoTime() - start) / 1000000L)
    } finally context.removeSparkListener(listener)
  }

  it("reuses stored row positions for exact backdated repairs on Spark executors") {
    val rows = 400000
    val hash = "0123456789abcdef0123456789abcdef"
    val body =
      """SELECT k, account, ts, LOWER(TRIM(payload)) AS payload, ROW_NUMBER() OVER
        |  (PARTITION BY k ORDER BY ts DESC, account DESC, payload DESC) AS rn
        |FROM wct_events WHERE region = 'active'""".stripMargin
    sql("CREATE TABLE wct_events (k STRING, account BIGINT, ts BIGINT, payload STRING, region STRING) USING DELTA")
    sql(
      s"""INSERT INTO wct_events SELECT IF(id % 2000 = 0, NULL, concat('k', id % 2000)),
         |  id, id, sha2(CAST(id AS STRING), 256), IF(id % 3 = 0, 'outside', 'active')
         |FROM range($rows)""".stripMargin
    )
    sql(
      s"CREATE MATERIALIZED VIEW wct_view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $body"
    )
    val before = mvDataVersion("wct_view")
    sql(
      s"""INSERT INTO wct_events SELECT IF(id = 0, NULL, concat('k', id)),
         |  $rows + id, 100000, concat('backdated-', id), 'active' FROM range(1600)""".stripMargin
    )
    val (receipt, read, ms) = measured {
      sql(s"REFRESH MATERIALIZED VIEW wct_view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    }
    receipt.getAs[String]("outcome") shouldBe "incremental_executed"
    val (_, ctasRead, ctasMs) = measured(sql(s"CREATE TABLE wct_full USING DELTA AS $body").collect())
    val path                  = mvDataLocation("wct_view")
    val after                 = mvDataVersion("wct_view")
    after shouldBe before + 1L
    val columns                              = spark.table("wct_full").columns.toSeq
    def visible(frame: DataFrame): DataFrame = frame.selectExpr(columns: _*)
    val prior   = visible(spark.read.format("delta").option("versionAsOf", before).load(path))
    val full    = visible(spark.table("wct_full"))
    val current = visible(spark.table("wct_view"))
    val cdf = spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", after).load(path)
    val inserts = visible(cdf.where("_change_type IN ('insert', 'update_postimage')"))
    val deletes = visible(cdf.where("_change_type IN ('delete', 'update_preimage')"))
    def same(a: DataFrame, b: DataFrame): Unit = {
      a.exceptAll(b).count() shouldBe 0L
      b.exceptAll(a).count() shouldBe 0L
    }
    same(current, full)
    same(prior.unionAll(inserts), full.unionAll(deletes))
    val steps = RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.refreshId == receipt.getAs[String]("refresh_id"))
      .map(_.stepName)
      .toSet
    withClue(s"refresh records=$read ms=$ms; CTAS records=$ctasRead ms=$ctasMs; steps=$steps: ") {
      steps should contain("window_located_replace")
      read should be < ctasRead * 3
    }
  }

  it("publishes a mixed-file left repair with a path column and deletion vectors") {
    mixedFile(vectors = true)
  }

  it("publishes mixed-file repairs and their exact changes on executors without deletion vectors") {
    restartSpark(extraSparkConf.updated(FeatureGate.DeltaEnableDeletionVectorsKey, "false"))
    mixedFile(vectors = false)
  }

  private def mixedFile(vectors: Boolean): Unit = {
    val prefix = if (vectors) "wct_dv" else "wct_plain"
    val hash   = "0123456789abcdef0123456789abcdef"
    sql(s"CREATE TABLE ${prefix}_input (k INT, ts INT) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_owner (k INT, h INT) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_member (h INT, v INT) USING DELTA")
    sql(s"INSERT INTO ${prefix}_input VALUES (1,10),(1,11),(2,20)")
    sql(s"INSERT INTO ${prefix}_owner VALUES (1,5),(2,6)")
    sql(s"INSERT INTO ${prefix}_member VALUES (6,60)")
    sql(s"CREATE TABLE ${prefix}_match (h INT, m INT) USING DELTA")
    sql(s"INSERT INTO ${prefix}_match VALUES (5,5),(6,6)")
    val ranked = s"""SELECT k, ts FROM (SELECT e.k, e.ts, ROW_NUMBER() OVER
                   |(PARTITION BY e.k ORDER BY e.ts DESC) AS rn
                   |FROM ${prefix}_input e JOIN ${prefix}_owner o ON e.k = o.k) r WHERE rn = 1""".stripMargin
    def lookup(alias: String) =
      s"""SELECT f.ts, o.k AS $alias, COALESCE(m.v, 1) AS v FROM ${prefix}_input f
         |JOIN ${prefix}_owner o ON f.k = o.k LEFT JOIN ${prefix}_match t ON o.h = t.h
         |LEFT JOIN ${prefix}_member m ON COALESCE(t.m,-1) = m.h""".stripMargin
    val shapes = Seq(
      "window" -> s"""SELECT f.k, f.ts AS path, COALESCE(m.v, 1) AS v FROM ($ranked) f
                     |JOIN ${prefix}_owner o ON f.k = o.k LEFT JOIN ${prefix}_member m ON COALESCE(o.h,-1) = m.h""".stripMargin,
      "left_join" -> lookup("owner")
    )
    val queries = if (vectors) shapes :+ ("path" -> lookup("path")) else shapes
    queries.foreach { case (kind, body) =>
      sql(
        s"CREATE MATERIALIZED VIEW ${prefix}_$kind TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $body"
      )
    }
    sql(s"INSERT INTO ${prefix}_member VALUES (5,50),(5,50)")
    def assertChanges(path: String, before: Long): Unit = {
      val feed =
        spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", before + 1L).load(path)
      val old                           = spark.read.format("delta").option("versionAsOf", before).load(path)
      val now                           = spark.read.format("delta").load(path)
      def images(op: String): DataFrame = feed.where(s"_change_type = '$op'").selectExpr(old.columns.toSeq: _*)
      val a                             = old.unionAll(images("insert"))
      val b                             = now.unionAll(images("delete"))
      a.exceptAll(b).count() shouldBe 0L
      b.exceptAll(a).count() shouldBe 0L
    }
    queries.foreach { case (kind, body) =>
      val view   = s"${prefix}_$kind"
      val path   = mvDataLocation(view)
      val before = mvDataVersion(view)
      val head   = DeltaLog.forTable(spark, new Path(path)).update()
      DeletionVectorUtils.deletionVectorsWritable(head) shouldBe vectors
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      val steps =
        RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == receipt.getAs[String]("refresh_id")).map(_.stepName)
      val repair = if (kind == "path") "left_join" else kind
      steps should contain(s"${repair}_located_replace")
      if (vectors && kind != "left_join") {
        head.metadata.schema.fieldNames.toSeq should contain("path")
        DeltaLog
          .forTable(spark, new Path(path))
          .update()
          .allFiles
          .collect()
          .forall(_.deletionVector == null) shouldBe true
      }
      mvDataVersion(view) shouldBe before + 1L
      assertMvCorrect(view, body)
      assertChanges(path, before)
    }
    val view   = s"${prefix}_window"
    val before = mvDataVersion(view)
    sql(s"INSERT INTO ${prefix}_input VALUES (1,12),(1,13),(2,19)")
    val id =
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("refresh_id")
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == id).map(_.stepName)
    steps should contain("window_appended_winners")
    steps should not contain "generate_refresh_sql.compile"
    assertMvCorrect(view, shapes.head._2)
    assertChanges(mvDataLocation(view), before)

    // A missing partition has no stored row proving membership or carrying its lookup payload.
    sql(s"INSERT INTO ${prefix}_input VALUES (1,14),(3,30)")
    val fallback      = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    val fallbackSteps = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == fallback.getAs[String]("refresh_id"))
    fallbackSteps.map(_.stepName) should contain("window_selected_rows_stage")
    assertMvCorrect(view, shapes.head._2)
  }
}
