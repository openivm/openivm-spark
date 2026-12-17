package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerTaskEnd}
import org.apache.spark.sql.execution.SparkPlanInfo
import org.apache.spark.sql.execution.ui.{SparkListenerSQLAdaptiveExecutionUpdate, SparkListenerSQLExecutionStart}
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable

class StrictDistinctUnionCdfSpec extends IvmParitySpecBase("strict-distinct-union") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")
  private val hash                                           = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"
  private def guarded(view: String) =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  // Correlate task updates with the outer DISTINCT and the joins feeding its partial aggregates.
  // A filter above DISTINCT or a sparse MERGE alone does not bound the defining calculation.
  private def check(view: String, query: String, keys: Long, owners: Long, deletes: Long, inserts: Long): Unit = {
    val version = mvDataVersion(view)
    val groups  = mutable.Set.empty[Long]
    val inputs  = mutable.Set.empty[Long]
    val rows    = mutable.Map.empty[Long, Long].withDefaultValue(0L)
    val listener = new SparkListener {
      def output(p: SparkPlanInfo): Option[Long] =
        p.metrics.find(_.name == "number of output rows").map(_.accumulatorId)
      def beforeDistinct(p: SparkPlanInfo): Unit = {
        if (p.nodeName.endsWith("Join")) inputs ++= output(p)
        else if (!p.nodeName.endsWith("Aggregate") && (p.children.size == 1 || p.nodeName == "Union"))
          p.children.foreach(beforeDistinct)
      }
      def visit(p: SparkPlanInfo, nested: Boolean = false): Unit = {
        val aggregate = p.nodeName.endsWith("Aggregate")
        if (aggregate && p.simpleString.contains("functions=[]")) {
          if (!nested) groups ++= output(p)
          p.children.foreach(beforeDistinct)
        }
        p.children.foreach(visit(_, nested || aggregate))
      }
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case s: SparkListenerSQLExecutionStart          => visit(s.sparkPlanInfo)
        case s: SparkListenerSQLAdaptiveExecutionUpdate => visit(s.sparkPlanInfo)
        case _                                          => ()
      }
      override def onTaskEnd(e: SparkListenerTaskEnd): Unit =
        if (e.taskInfo.successful)
          e.taskInfo.accumulables.foreach { a =>
            if (a.name.contains("number of output rows")) a.update.foreach(n => rows(a.id) += n.toString.toLong)
          }
    }
    val sc = spark.sparkContext
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    val receipt =
      try {
        val row = guarded(view)
        OpenIvmCostCountBus.drain(sc)
        row
      } finally sc.removeSparkListener(listener)
    assertMvCorrect(view, query)
    val after = mvDataVersion(view)
    val changes =
      if (after == version) Map.empty[String, Long]
      else
        spark.read
          .format("delta")
          .option("readChangeFeed", "true")
          .option("startingVersion", version + 1)
          .load(mvDataLocation(view))
          .groupBy("_change_type")
          .count()
          .collect()
          .map(r => r.getString(0) -> r.getLong(1))
          .toMap
    val output  = groups.toVector.flatMap(rows.get)
    val reached = inputs.toVector.map(rows)
    withClue(s"DISTINCT output=$output, input=$reached, CDF=$changes: ") {
      receipt.getAs[String]("outcome") shouldBe "incremental_executed"
      output should not be empty
      output.max shouldBe keys
      reached should not be empty
      reached.sum shouldBe owners
      changes shouldBe Map("delete" -> deletes, "insert" -> inserts).filter(_._2 != 0)
      after shouldBe version + (if (deletes + inserts == 0) 0 else 1)
    }
  }

  it("bounds the DISTINCT input to old and new keys when only the independent arm changes") {
    Seq("sdu_parcels", "sdu_crates").foreach { t =>
      sql(s"CREATE TABLE ${t}_raw (i INT,code STRING,alt STRING,units BIGINT,title STRING,shade STRING) USING DELTA")
      sql(s"""INSERT INTO ${t}_raw SELECT i,CONCAT('p',i),CONCAT('q',i),i*10,CONCAT('t',i),
        | IF(i=3,NULL,'red') FROM (SELECT id % 7 AS i FROM range(8))""".stripMargin)
      sql(s"CREATE MATERIALIZED VIEW $t $strict AS SELECT * FROM ${t}_raw")
    }
    val view = "sdu_labels"
    val query = """WITH lanes AS (
      | SELECT 'front' AS lane,code AS item,title,'box' AS kind,shade,
      | CAST(units AS INT) AS qty,CAST(units / 10 AS INT) AS packs,'none' AS note
      | FROM sdu_parcels WHERE code IS NOT NULL
      | UNION ALL
      | SELECT 'back','-','fixed','bin','-',CAST(units AS INT),CAST(NULL AS INT),alt FROM sdu_parcels WHERE alt IS NOT NULL
      | UNION ALL
      | SELECT 'side',code,title,'box',shade,CAST(units AS INT),CAST(units / 10 AS INT),'none'
      | FROM sdu_crates WHERE code IS NOT NULL
      |), labels AS (
      |SELECT DISTINCT lane,item,title,kind,shade,qty,packs,note,
      | CASE WHEN lane='back' THEN CONCAT_WS(':',note,COALESCE(CAST(qty AS STRING),'?'))
      | ELSE CONCAT_WS(':',COALESCE(title,'?'),COALESCE(shade,'?'),CAST(qty AS STRING)) END AS caption
      |FROM lanes)
      |SELECT * FROM labels""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $query")
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    meta.refreshTypeName shouldBe "GROUP_RECOMPUTE"
    assertMvCorrect(view, query)
    sql("UPDATE sdu_crates_raw SET title='edited' WHERE i=3")
    refreshMv("sdu_crates")
    check(view, query, keys = 2, owners = 1, deletes = 1, inserts = 1)
  }
}
