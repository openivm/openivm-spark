package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart}
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.util.concurrent.atomic.AtomicLong

/** Spark copies a CTE into every reference and gives each copy that a join reads beside another new IDs. A clock-window
  * view that joins a summarized CTE to itself three times keeps the one state a single read keeps: each refresh writes
  * it once, whatever the number of copies, every copy reads it, and the view stays exact.
  */
class MaintainedReadCopiesSpec extends IvmParitySpecBase("maintained-read-copies") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    "spark.databricks.delta.stats.collect"   -> "true",
    "spark.sql.session.timeZone"             -> "UTC"
  )

  private val json   = new ObjectMapper()
  private val hash   = "4a6c8e0b2d4f6a8c0e2b4d6f8a0c2e4b"
  private val T0     = Instant.parse("2026-03-10T10:30:00Z")
  private val write  = """save at (Maintained|Sliced|Ranked)Reads\.scala""".r
  private val writes = new AtomicLong

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.sparkContext.addSparkListener(new SparkListener {
      override def onJobStart(start: SparkListenerJobStart): Unit =
        if (start.stageInfos.exists(stage => write.findFirstIn(stage.name).isDefined)) writes.incrementAndGet()
    })
  }

  private def at(days: Long, hours: Long = 0L): Instant = T0.plusSeconds(days * 86400L + hours * 3600L)

  private def frozen(query: String, when: Instant): String =
    query.replaceAll("(?i)current_date\\(\\)", s"DATE '${when.atOffset(ZoneOffset.UTC).toLocalDate}'")

  private def created(view: String, query: String): Unit = {
    EvaluationClock.withFixedClock(T0) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .get
      .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(query, T0))
  }

  /** What a refresh of `view` at `when` did, after it checks the view against its query there. */
  private case class Refreshed(outcomes: Seq[String], reads: Int, writes: Long)

  private def refreshed(view: String, query: String, when: Instant): Refreshed = {
    OpenIvmCostCountBus.drain(spark.sparkContext)
    val before = writes.get()
    val evidence = EvaluationClock.withFixedClock(when) {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
    }
    OpenIvmCostCountBus.drain(spark.sparkContext)
    val written = writes.get() - before
    assertMvCorrect(view, frozen(query, when))
    val reads = evidence.path("maintained_reads")
    val outcomes = (0 until reads.size()).map(reads.get).map { read =>
      val reason = read.path("reason")
      read.get("input").asText().split('.').last + " " + read.get("outcome").asText() +
        (if (reason.isTextual) s":${reason.asText()}" else "")
    }
    Refreshed(outcomes.sorted, evidence.path("clock_window").path("maintained").size(), written)
  }

  /** The state folders `view` keeps, one for each summarized read whatever the number of its copies. */
  private def states(view: String): Int = {
    val location = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get.location
    val root     = MaintainedReads.rootOf(spark, location)
    val fs       = root.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(root)) 0 else fs.listStatus(root).count(_.isDirectory)
  }

  /** Creates `query` with one read and with three copies of it, refreshes both at `first` and again at `second` after
    * `change`. Three copies are three summaries that keep the states one read keeps, record its outcomes and start no
    * more Spark jobs that write state.
    */
  private def likeOne(prefix: String, query: Int => String, first: Instant, change: => Unit, second: Instant): Unit = {
    val (one, three) = (s"${prefix}_one", s"${prefix}_three")
    created(one, query(1))
    created(three, query(3))
    def compared(when: Instant): Refreshed = {
      val single = refreshed(one, query(1), when)
      val copied = refreshed(three, query(3), when)
      copied.reads shouldBe 3 * single.reads
      copied.outcomes shouldBe single.outcomes
      copied.writes shouldBe single.writes
      states(three) shouldBe states(one)
      single
    }
    val built = compared(first)
    built.outcomes.map(_.split(' ').last).distinct shouldBe Seq("rebuilt:no_state")
    built.writes should be > 0L
    change
    compared(second).outcomes should not be empty
  }

  it("keeps one ranked state for three joined copies of a ranked read") {
    sql("""CREATE TABLE mrc_r_events (node_key STRING, status STRING, ingest_ts TIMESTAMP, event_month STRING)
          |USING DELTA PARTITIONED BY (event_month)""".stripMargin)
    sql("""INSERT INTO mrc_r_events
          |SELECT node_key, status, ingest_ts, DATE_FORMAT(ingest_ts, 'yyyyMM') FROM (
          |  SELECT CONCAT('n', CAST(n.id AS STRING)) AS node_key,
          |         CASE WHEN (d.id + n.id) % 3 = 0 THEN 'down' ELSE 'up' END AS status,
          |         TIMESTAMP '2025-01-01 06:00:00' + make_dt_interval(CAST(d.id AS INT), CAST(n.id AS INT), 0, 0)
          |           AS ingest_ts
          |  FROM range(432) d CROSS JOIN range(4) n
          |)""".stripMargin)
    sql("CREATE TABLE mrc_r_beats (node_key STRING, beat_ts TIMESTAMP) USING DELTA")
    sql("""INSERT INTO mrc_r_beats VALUES
          |('n0', TIMESTAMP '2026-03-01 00:00:00'), ('n1', TIMESTAMP '2026-03-02 00:00:00'),
          |('n2', TIMESTAMP '2026-02-20 00:00:00'), ('n3', TIMESTAMP '2025-11-01 00:00:00')""".stripMargin)
    def query(copies: Int): String = {
      val joined = (2 to copies).map(i => s"JOIN seed s$i ON s1.node_key = s$i.node_key").mkString(" ")
      s"""WITH params AS (
         |  SELECT TRUNC(ADD_MONTHS(current_date(), -1), 'MM') AS source_start_date
         |), tracked AS (
         |  SELECT DISTINCT node_key FROM mrc_r_beats
         |  WHERE beat_ts >= CAST(DATE_SUB(current_date(), 60) AS TIMESTAMP)
         |), in_window AS (
         |  SELECT e.node_key, e.status, e.ingest_ts FROM mrc_r_events e CROSS JOIN params p
         |  WHERE e.event_month >= DATE_FORMAT(p.source_start_date, 'yyyyMM')
         |), seed AS (
         |  SELECT node_key, status, ingest_ts FROM (
         |    SELECT e.node_key, e.status, e.ingest_ts,
         |           ROW_NUMBER() OVER (PARTITION BY e.node_key
         |             ORDER BY e.ingest_ts DESC, e.status DESC NULLS LAST, STRUCT(*)) AS seed_rn
         |    FROM mrc_r_events e CROSS JOIN params p
         |    INNER JOIN tracked t ON e.node_key = t.node_key
         |    WHERE e.event_month < DATE_FORMAT(p.source_start_date, 'yyyyMM')
         |  ) s WHERE seed_rn = 1
         |)
         |SELECT s1.node_key, s1.status, s$copies.ingest_ts, 'seed' AS part FROM seed s1 $joined
         |UNION ALL
         |SELECT node_key, status, ingest_ts, 'window' AS part FROM in_window""".stripMargin
    }
    likeOne(
      "mrc_r",
      query,
      at(1, 1),
      sql("INSERT INTO mrc_r_events VALUES ('n2', 'late', TIMESTAMP '2026-01-31 23:00:00', '202601')"),
      at(1, 2)
    )
  }

  it("keeps one aggregate state for three joined copies of an aggregated read") {
    sql("CREATE TABLE mrc_a_a (event_ts TIMESTAMP, unit_class STRING, units INT) USING DELTA")
    sql("""INSERT INTO mrc_a_a VALUES
          |  (TIMESTAMP '2026-03-01 08:00:00', 'pool', 3), (TIMESTAMP '2026-03-08 21:00:00', 'pooled_item', 5),
          |  (TIMESTAMP '2026-03-09 06:00:00', 'single', 7), (NULL, 'pool', 1)""".stripMargin)
    sql("CREATE TABLE mrc_a_m (d DATE, k STRING, total_items INT, units INT) USING DELTA")
    sql("""INSERT INTO mrc_a_m VALUES
          |  (DATE '2026-03-09', 'a', 3, 0), (DATE '2026-03-01', 'b', 0, 2), (DATE '2026-01-01', 'c', 1, 1),
          |  (DATE '2026-03-10', 'd', 0, 0)""".stripMargin)
    def query(copies: Int): String = {
      val joined = (2 to copies).map(i => s"CROSS JOIN latest l$i").mkString(" ")
      s"""WITH latest AS (
         |  SELECT MAX(CAST(event_ts AS DATE)) AS latest_date FROM mrc_a_a WHERE event_ts IS NOT NULL
         |)
         |SELECT m.d, m.k, m.total_items, LEAST(l1.latest_date, DATE_SUB(CURRENT_DATE(), 1)) AS usage_through_date,
         |       l$copies.latest_date AS last_copy
         |FROM mrc_a_m m CROSS JOIN latest l1 $joined
         |WHERE m.d >= DATE_SUB(CURRENT_DATE(), 30) AND (m.total_items > 0 OR m.units <> 0)""".stripMargin
    }
    likeOne(
      "mrc_a",
      query,
      at(1),
      sql("INSERT INTO mrc_a_a VALUES (TIMESTAMP '2026-03-11 02:00:00', 'pool', 4)"),
      at(2)
    )
  }

  it("keeps one sliced state for three joined copies of a read of daily groups") {
    Seq("mrc_s_legacy" -> 0.0, "mrc_s_recent" -> 0.5).foreach { case (table, offset) =>
      sql(
        s"CREATE TABLE $table (snapshot_date DATE, holder STRING, account_id BIGINT, units DOUBLE, is_active BOOLEAN) " +
          "USING DELTA"
      )
      sql(s"""INSERT INTO $table
             |SELECT /*+ REPARTITION_BY_RANGE(12, snapshot_date) */ snapshot_date, holder, account_id, units, is_active
             |FROM (
             |  SELECT DATE_ADD(DATE '2024-01-01', CAST(w.id * 7 AS INT)) AS snapshot_date,
             |         CONCAT('h', CAST(h.id AS STRING)) AS holder,
             |         CASE WHEN h.id = 2 THEN CAST(NULL AS BIGINT) ELSE h.id END AS account_id,
             |         CAST((w.id + h.id + s.id) % 4 AS DOUBLE) / 2 + $offset AS units,
             |         (w.id + s.id) % 3 <> 0 AS is_active
             |  FROM range(115) w CROSS JOIN range(3) h CROSS JOIN range(5) s
             |)""".stripMargin)
    }
    val boundary = "DATE_SUB(ADD_MONTHS(DATE_SUB(CURRENT_DATE(), 1), -12), 55)"
    def query(copies: Int): String = {
      val joined = (2 to copies)
        .map(i => s"JOIN annual a$i ON a1.holder = a$i.holder AND a1.account_id <=> a$i.account_id AND a1.yr = a$i.yr")
        .mkString(" ")
      s"""WITH daily_source AS (
         |  SELECT snapshot_date, holder, account_id, units, is_active FROM mrc_s_legacy
         |  WHERE snapshot_date < $boundary
         |  UNION ALL
         |  SELECT snapshot_date, holder, account_id, units, is_active FROM mrc_s_recent
         |  WHERE snapshot_date >= $boundary
         |),
         |daily AS (
         |  SELECT snapshot_date, holder, account_id, SUM(COALESCE(units, 0)) AS units,
         |         MAX(CASE WHEN is_active THEN 1 ELSE 0 END) = 1 AS active
         |  FROM daily_source GROUP BY snapshot_date, holder, account_id
         |),
         |annual AS (
         |  SELECT holder, account_id, YEAR(snapshot_date) AS yr, MIN(snapshot_date) AS first_seen_in_year,
         |         MAX(CASE WHEN active THEN snapshot_date END) AS last_active_in_year,
         |         MAX(CASE WHEN active AND snapshot_date < $boundary THEN snapshot_date END) AS last_active_before_window,
         |         SUM(units) AS units_in_year
         |  FROM daily GROUP BY holder, account_id, YEAR(snapshot_date)
         |)
         |SELECT a1.holder, a1.account_id, a1.yr, a1.first_seen_in_year, a1.last_active_in_year,
         |       a$copies.last_active_before_window, a1.units_in_year
         |FROM annual a1 $joined""".stripMargin
    }
    likeOne(
      "mrc_s",
      query,
      at(1, 1),
      sql("UPDATE mrc_s_recent SET units = units + 1 WHERE snapshot_date = DATE '2026-02-02' AND holder = 'h1'"),
      at(1, 2)
    )
  }
}
