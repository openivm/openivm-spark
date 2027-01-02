package org.openivm.spark.commands

import java.util.concurrent.atomic.AtomicLong

import scala.jdk.CollectionConverters._

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.delta.actions.AddCDCFile
import org.apache.spark.sql.functions.lit
import org.apache.spark.sql.execution.window.{RepairWindowExec, WindowExec, WindowRepairPlanning}
import org.openivm.spark.common.{CollectedChangeFeed, DeltaTableVersion, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class WindowRepairSpillCdfSpec extends IvmParitySpecBase("window-repair-spill") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.adaptive.enabled"         -> "false",
    "spark.io.encryption.enabled"        -> "true"
  )
  private val hash = "0123456789abcdef0123456789abcdef"

  it("spills a wide changed history and repairs its predecessor without rewriting the other owner") {
    sql("CREATE TABLE wrs_events(k BIGINT,t BIGINT,v STRING) USING DELTA")
    sql("CREATE TABLE wrs_keys(k BIGINT,p BIGINT) USING DELTA")
    sql("INSERT INTO wrs_events VALUES (1,0,NULL),(1,2,'end'),(2,0,'unchanged')")
    sql("INSERT INTO wrs_keys VALUES (1,4),(2,5)")
    val query =
      """WITH ranked AS (SELECT *,row_number() OVER (PARTITION BY k,t ORDER BY v,struct(*)) n FROM wrs_events),
        | changes AS (SELECT *,lag(v) OVER (PARTITION BY k ORDER BY t) prev,
        | min(t) OVER (PARTITION BY k ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) lo
        | FROM ranked WHERE n=1),
        | bounds AS (SELECT *,lead(t) OVER (PARTITION BY k ORDER BY t) hi FROM changes WHERE NOT (v <=> prev))
        | SELECT b.k,b.t,b.v,b.lo,b.hi,d.p FROM bounds b LEFT JOIN wrs_keys d ON b.k=d.k""".stripMargin
    sql(
      s"CREATE MATERIALIZED VIEW wrs_mv TBLPROPERTIES('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    val prior = mvDataVersion("wrs_mv")
    sql("INSERT INTO wrs_events SELECT 1,id,rpad(cast(id AS STRING),4096,'x') FROM range(1,301)")
    val spilled = new AtomicLong
    val tasks = new SparkListener {
      override def onTaskEnd(e: SparkListenerTaskEnd): Unit =
        if (e.taskInfo.successful)
          e.taskInfo.accumulables.filter(_.name.contains("window bytes spilled")).foreach { metric =>
            metric.update.foreach(bytes => spilled.addAndGet(bytes.toString.toLong))
          }
    }
    spark.sparkContext.addSparkListener(tasks)
    try {
      val result = sql(s"REFRESH MATERIALIZED VIEW wrs_mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
      OpenIvmCostCountBus.drain(spark.sparkContext)
      result.getAs[String]("outcome") shouldBe "incremental_executed"
      result.getAs[String]("reason") shouldBe "ordered_partition_repair"
      spilled.get() should be > 0L
    } finally spark.sparkContext.removeSparkListener(tasks)
    assertMvCorrect("wrs_mv", query)
    spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", prior + 1)
      .load(mvDataLocation("wrs_mv"))
      .where("k=2")
      .count() shouldBe 0L
  }

  it("overwrites a costly dense ordered history with a complete inferred change feed") {
    val name = "wrs_dense_mv"
    val id   = spark.sessionState.sqlParser.parseTableIdentifier(name)
    sql("CREATE TABLE wrs_dense_events(k BIGINT,t BIGINT,v STRING) USING DELTA")
    sql("CREATE TABLE wrs_dense_keys(k BIGINT,p BIGINT) USING DELTA")
    sql("INSERT INTO wrs_dense_events VALUES (1,0,'a'),(1,2,'b'),(1,2,'b'),(2,0,'c')")
    sql("INSERT INTO wrs_dense_keys VALUES (1,4),(2,5)")
    val query =
      """WITH ranked AS (SELECT *,row_number() OVER (PARTITION BY k,t ORDER BY v,struct(*)) n FROM wrs_dense_events),
        | changes AS (SELECT *,lag(v) OVER (PARTITION BY k ORDER BY t) prev,
        | max(t) OVER (PARTITION BY k ORDER BY t ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) seen
        | FROM ranked WHERE n=1),
        | bounds AS (SELECT *,lead(t) OVER (PARTITION BY k ORDER BY t) hi FROM changes WHERE NOT (v <=> prev))
        | SELECT b.k,b.t,b.v,b.seen,b.hi,d.p FROM bounds b LEFT JOIN wrs_dense_keys d ON b.k=d.k""".stripMargin
    sql(
      s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"PARTITIONED BY (p) REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    def recordCosts(): Unit = {
      val meta    = MvCatalog.lookup(spark, id).get
      val cluster = RepairLimit.cluster(spark)
      MvCatalog.updateProperties(
        spark,
        id,
        meta.properties ++ Map(
          RepairLimit.RepairMsProperty  -> s"90000;$cluster",
          RepairLimit.ComputeMsProperty -> s"1000;$cluster"
        )
      )
    }
    def refresh(): String =
      MvCommandHelper.withSessionConf(spark, Map(FeatureGate.RepairLimitMinMsKey -> "10000")) {
        sql(s"REFRESH MATERIALIZED VIEW $name EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("reason")
      }

    recordCosts()
    sql("UPDATE wrs_dense_events SET v='other' WHERE k=2")
    refresh() shouldBe "ordered_partition_repair"
    assertMvCorrect(name, query)

    val path = mvDataLocation(name)
    val from = mvDataVersion(name)
    val old =
      spark.read.format("delta").option("versionAsOf", from).load(path).withColumn("_change_type", lit("delete"))
    recordCosts()
    sql("INSERT INTO wrs_dense_events VALUES (1,1,'late'),(1,3,'new')")
    refresh() shouldBe CalendarKeyed.OrderedOverwriteStep
    assertMvCorrect(name, query)
    val end = DeltaTableVersion.requireSnapshot(spark, path)
    end.version shouldBe from + 1L
    val actions = end.deltaLog.getChanges(end.version, failOnDataLoss = true).next()._2
    actions.exists(_.isInstanceOf[AddCDCFile]) shouldBe false
    val columns  = old.columns.toSeq
    val actual   = CollectedChangeFeed.read(spark, path, end.version, end, byteExact = true).selectExpr(columns: _*)
    val fresh    = sql(query).withColumn("_change_type", lit("insert"))
    val expected = old.unionByName(fresh)
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  it("bounds replay for a null owner across simultaneous nullable frames, only inside a repair") {
    val query =
      """WITH r AS (SELECT IF(id<800,CAST(NULL AS BIGINT),id%2) k,id,
        | IF(id%7=0,NULL,rpad(cast(id AS STRING),2048,'z')) v FROM range(900))
        | SELECT k,id,v,lag(v,3) IGNORE NULLS OVER w prev,lead(v,2) OVER w next,
        | first_value(v) IGNORE NULLS OVER (PARTITION BY k ORDER BY id ROWS BETWEEN 3 PRECEDING AND CURRENT ROW) recent
        | FROM r WINDOW w AS (PARTITION BY k ORDER BY id)""".stripMargin
    val expected = spark.sql(query)
    expected.queryExecution.executedPlan.collect { case r: RepairWindowExec => r } shouldBe empty
    val original = expected.queryExecution.executedPlan.collectFirst { case w: WindowExec => w }.get
    val planned  = new WindowRepairPlanning(spark)
    WindowRepairPlanning.scoped(spark, ranked = true) {
      val repaired = planned.preColumnarTransitions(original)
      original.equals(repaired) shouldBe false
      repaired.requiredChildDistribution shouldBe original.requiredChildDistribution
      repaired.requiredChildOrdering shouldBe original.requiredChildOrdering
      repaired.output shouldBe original.output
    }
    val baseline = spark.createDataFrame(expected.collect().toList.asJava, expected.schema)
    WindowRepairPlanning.scoped(spark, ranked = true) {
      val changed = spark.sql(query)
      val nodes   = changed.queryExecution.executedPlan.collect { case r: RepairWindowExec => r }
      nodes should have size 1
      val output = spark.createDataFrame(changed.collect().toList.asJava, changed.schema)
      nodes.head.metrics("spillSize").value should be > 0L
      output.exceptAll(baseline).count() shouldBe 0L
      baseline.exceptAll(output).count() shouldBe 0L
    }
  }
}
