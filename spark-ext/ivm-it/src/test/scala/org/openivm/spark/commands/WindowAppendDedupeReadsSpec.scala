package org.openivm.spark.commands

import org.apache.logging.log4j.LogManager
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerEvent, SparkListenerJobStart, SparkListenerTaskEnd}
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionStart
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

import scala.jdk.CollectionConverters._

/** What a refresh of a per-key dedupe window over an exploded append-only source reads when an append brings only new
  * keys (#34): the latest row per hash key over each source row's zones, ranked by time with a `STRUCT(*)` tiebreak.
  * The new keys' winners are the appended rows' own, so the refresh reads the appended rows and the stored keys once,
  * not the source again.
  */
class WindowAppendDedupeReadsSpec extends IvmParitySpecBase("window-append-dedupe-reads") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.DeltaAutoCompactKey      -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val log = LogManager.getLogger(getClass)

  private def rows(from: Long, until: Long): String =
    s"""SELECT id, CAST(id % 32 AS INT) AS k1, CAST(id % 33 AS INT) AS k2, CAST(id % 3 AS INT) AS fam,
       |  DATE_FORMAT(DATE_ADD(DATE'2026-12-07', CAST(id % 20 AS INT)), 'yyyyMMdd') AS d, '1,2,3' AS zones,
       |  TIMESTAMP_SECONDS(1797900000 + id % 900000) AS t, id % 97 AS v
       |FROM range($from, $until)""".stripMargin

  private val view =
    """WITH s_rows AS (SELECT *, EXPLODE(SPLIT(zones, ',')) AS zone FROM wadr_s),
      |keyed AS (SELECT SHA2(CONCAT_WS('||', s.k1, s.k2, s.zone, s.d, s.id), 256) AS pk, s.k1, s.k2, s.zone, s.d, s.t,
      |  s.v FROM s_rows s),
      |ranked AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY pk ORDER BY t DESC, STRUCT(*)) AS rn FROM keyed)
      |SELECT pk, k1, k2, zone, d, t, v FROM ranked WHERE rn = 1""".stripMargin

  /** The records the tasks of `body` read, in all and by the SQL execution that read them. */
  private def rowsRead(body: => Unit): (Long, Seq[(String, Long)]) = {
    val sc          = spark.sparkContext
    val total       = new AtomicLong()
    val described   = new ConcurrentHashMap[Long, String]()
    val stageQuery  = new ConcurrentHashMap[Int, java.lang.Long]()
    val byExecution = new ConcurrentHashMap[Long, AtomicLong]()
    val listener = new SparkListener {
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case start: SparkListenerSQLExecutionStart =>
          described.put(start.executionId, start.description.replaceAll("\\s+", " ").take(80))
        case _ =>
      }
      override def onJobStart(job: SparkListenerJobStart): Unit =
        Option(job.properties).flatMap(p => Option(p.getProperty("spark.sql.execution.id"))).foreach { id =>
          job.stageIds.foreach(stage => stageQuery.put(stage, java.lang.Long.valueOf(id.toLong)))
        }
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
        Option(event.taskMetrics).foreach { metrics =>
          val read = metrics.inputMetrics.recordsRead
          total.addAndGet(read)
          val execution = Option(stageQuery.get(event.stageId)).map(_.longValue).getOrElse(-1L)
          byExecution.computeIfAbsent(execution, _ => new AtomicLong()).addAndGet(read)
        }
    }
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    try {
      body
      OpenIvmCostCountBus.drain(sc)
      val parts = byExecution.asScala.toSeq.collect {
        case (execution, read) if read.get > 0 =>
          Option(described.get(execution)).getOrElse(s"execution $execution") -> read.get
      }
      total.get -> parts.sortBy(-_._2)
    } finally sc.removeSparkListener(listener)
  }

  private def steps(view: String): Seq[String] =
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.viewName.split("\\.").last == view)
      .collect { case r if r.stepName.startsWith("window_") => s"${r.stepName}=${r.detail}" }

  it("reads the appended rows and the stored keys once when an append brings only new keys") {
    sql(s"CREATE TABLE wadr_s USING DELTA AS ${rows(0L, 200000L)}")
    val (created, _) = rowsRead {
      spark.sql(s"CREATE MATERIALIZED VIEW wadr_v USING DELTA REFRESH POLICY INCREMENTAL STRICT AS $view").collect()
    }
    val stored = spark.table("wadr_v").count()
    sql(s"INSERT INTO wadr_s ${rows(200000L, 204000L)}")
    RefreshProfileCatalog.removeAll(spark)
    val (refreshed, parts) = rowsRead(refreshMv("wadr_v"))
    assertMvCorrect("wadr_v", view)
    val taken = steps("wadr_v")
    log.info(
      s"rows read: create=$created refresh=$refreshed stored=$stored steps=${taken.mkString(",")} by execution: " +
        parts.map { case (what, read) => s"$read <- $what" }.mkString("; ")
    )
    taken should contain allOf ("window_rank_stored_keys=keys=0", "window_cdf_winners=append")
    // One read of the stored keys, the change feed and the appended rows' winners: no replay of the source and no
    // second read of the stored rows.
    refreshed should be <= stored + 12L * 4000L
  }

  it("picks the same winners as the STRUCT(*) tiebreak when appended rows reach stored keys") {
    sql(s"CREATE TABLE wadr_t USING DELTA AS ${rows(0L, 2000L)}")
    val tied = view.replace("wadr_s", "wadr_t")
    spark.sql(s"CREATE MATERIALIZED VIEW wadr_w USING DELTA REFRESH POLICY INCREMENTAL STRICT AS $tied").collect()
    // Stored keys meet a later row, rows at the same time with a smaller and a larger v, and an identical row.
    sql(
      """INSERT INTO wadr_t
        |SELECT id, k1, k2, fam, d, zones, t + INTERVAL 1 SECOND, v FROM wadr_t WHERE id % 10 = 1
        |UNION ALL SELECT id, k1, k2, fam, d, zones, t, v - 1 FROM wadr_t WHERE id % 10 = 2
        |UNION ALL SELECT id, k1, k2, fam, d, zones, t, v + 1 FROM wadr_t WHERE id % 10 = 3
        |UNION ALL SELECT * FROM wadr_t WHERE id % 10 = 4""".stripMargin
    )
    RefreshProfileCatalog.removeAll(spark)
    refreshMv("wadr_w")
    assertMvCorrect("wadr_w", tied)
    steps("wadr_w") should contain("window_cdf_winners=upsert")
  }

  it("keeps the scoped recompute when a batch deletes or updates source rows") {
    sql(s"CREATE TABLE wadr_u USING DELTA AS ${rows(0L, 2000L)}")
    val changed = view.replace("wadr_s", "wadr_u")
    spark.sql(s"CREATE MATERIALIZED VIEW wadr_x USING DELTA REFRESH POLICY INCREMENTAL STRICT AS $changed").collect()
    sql(s"INSERT INTO wadr_u ${rows(2000L, 2040L)}")
    sql("DELETE FROM wadr_u WHERE id % 50 = 7")
    sql("UPDATE wadr_u SET t = t + INTERVAL 1 HOUR, zones = '2,4' WHERE id % 50 = 9")
    RefreshProfileCatalog.removeAll(spark)
    refreshMv("wadr_x")
    assertMvCorrect("wadr_x", changed)
    val taken = steps("wadr_x")
    taken should contain("window_cdf_append_eligibility=rejected=not_insert_only")
    taken.exists(_.startsWith("window_execution_scope=scope=affected_partitions")) shouldBe true
  }
}
