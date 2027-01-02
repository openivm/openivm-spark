package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.openivm.spark.common.{FeatureGate, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.util.concurrent.atomic.AtomicLong

/** The newest event of each database, kept by a child view for a reader above it, equals the written MAX_BY. */
class OwnedInnerMaxBySpec extends IvmParitySpecBase("owned-inner-max-by") with CdfMode {
  override protected def sparkMaster: String = "local[2]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.DeltaAutoCompactKey      -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val json    = new ObjectMapper()
  private val hash    = "4d2f6b8a0c1e3f5a7b9d1c3e5f7a9b0d"
  private val history = 4096L

  private def refresh(view: String): JsonNode = {
    val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
  }

  private def rowsRead(body: => Unit): Long = {
    val sc   = spark.sparkContext
    val rows = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
        Option(event.taskMetrics).foreach(metrics => rows.addAndGet(metrics.inputMetrics.recordsRead))
    }
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    try {
      body
      OpenIvmCostCountBus.drain(sc)
      rows.get()
    } finally sc.removeSparkListener(listener)
  }

  private def captured(query: String): (LogicalPlan, CdfCreateSnapshots.Captured) = {
    val analyzed               = sql(query).queryExecution.analyzed
    val (names, schemas, _, _) = MvCommandHelper.collectSourceSchemas(analyzed)
    analyzed -> CdfCreateSnapshots.capture(spark, names, schemas, Nil, analyzed)
  }

  private def analyze(query: String): Option[OwnedInnerMaxBy.Split] = {
    val (analyzed, cut) = captured(query)
    OwnedInnerMaxBy.analyze(spark, query, analyzed, cut)
  }

  private def raw(p: String): Unit = {
    sql(
      s"CREATE TABLE ${p}_raw (database_arm_id STRING, instance STRING, name STRING, size_mb DOUBLE, state STRING, " +
        "is_encrypted BOOLEAN, event_time TIMESTAMP, ingest TIMESTAMP) USING DELTA"
    )
    sql(
      s"INSERT INTO ${p}_raw SELECT concat('db-', id % 8), concat('s', id % 3), 'old', id / 8, 'ONLINE', true, " +
        s"timestamp_seconds(id), timestamp_seconds(id) FROM range($history)"
    )
    sql(s"CREATE MATERIALIZED VIEW ${p}_source REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM ${p}_raw")
  }

  private def event(id: String, instance: String, size: String, time: String, ingest: Int = 0): String =
    s"($id, '$instance', 'new', $size, 'ONLINE', true, $time, timestamp_seconds($ingest))"

  /** Splits `query`, then applies each change and requires how the child took it, and the rows of both views. */
  private def maintains(p: String, query: String)(changes: (String, String)*): Unit = {
    val (analyzed, cut) = captured(query)
    val split = OwnedInnerMaxBy.analyze(spark, query, analyzed, cut).getOrElse(fail("The MAX_BY was not split"))
    val child = TableIdentifier(s"${p}_child__ivm_data")
    split.admitsOuter(spark, child) shouldBe true
    CreateMaterializedViewCommand(
      child,
      spark.sessionState.sqlParser.parsePlan(split.innerSql),
      split.childProperties + (MaterializedViewLifecycle.QueryHashKey -> hash),
      ifNotExists = false,
      provider = None,
      originalQueryText = split.innerSql,
      refreshPolicy = RefreshPolicy.IncrementalStrict,
      inputDefaults = false,
      ownedInputCut = Some(captured(split.innerSql)._2)
    ).run(spark)
    sql(
      s"CREATE MATERIALIZED VIEW ${p}_public TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        "REFRESH POLICY INCREMENTAL STRICT AS " + split
          .outerSql(child)
          .replace(MvCommandHelper.sqlIdent(child), s"${child.table} WITH ('changeFeedMode'='log')")
    )
    def check(): Unit = {
      val rebound = split.bind(spark, spark.table(child.table).select(split.inner.output.map(a => $(a.name)): _*))
      rebound.queryExecution.analyzed.output shouldBe analyzed.output
      sql(split.outerSql(child)).schema shouldBe sql(query).schema
      rebound.exceptAll(sql(query)).count() shouldBe 0L
      sql(query).exceptAll(rebound).count() shouldBe 0L
      assertMvCorrect(s"${p}_public", query)
    }
    check()
    changes.foreach { case (change, expected) =>
      withClue(s"$change: ") {
        change.split(";").map(_.trim).filter(_.nonEmpty).foreach(sql(_))
        refreshMv(s"${p}_source")
        var step = json.createObjectNode(): JsonNode
        val read = rowsRead { step = refresh(child.table).path("append_state") }
        val took =
          if (step.path("applied").asBoolean(false)) step.path("shape").asText()
          else s"kept:${step.path("reason").asText()}"
        withClue(s"$step: ")(took shouldBe expected)
        if (expected == "ranked") read should be < history / 4
        refresh(s"${p}_public")
        check()
      }
    }
  }

  private def $(name: String) = org.apache.spark.sql.functions.col(name)

  it("keeps the newest event of each case-folded key behind a second grouping and an outer join") {
    val p = "oimb_i"
    raw(p)
    sql(s"CREATE TABLE ${p}_servers (id STRING, region STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_servers VALUES ('s0', 'a'), ('s1', 'b'), ('s9', 'c'), ('s7', 'd')")
    val insert = s"INSERT INTO ${p}_raw VALUES"
    maintains(
      p,
      s"""WITH latest_databases AS (
         |  SELECT
         |    MAX_BY(
         |      STRUCT(instance, name, size_mb),
         |      STRUCT(event_time, ingest, *)
         |    ) AS db
         |  FROM ${p}_source
         |  GROUP BY LOWER(database_arm_id)
         |),
         |stats AS (
         |  SELECT db.instance AS instance, COUNT(CASE WHEN LOWER(db.name) NOT IN ('master') THEN 1 END) AS n,
         |    SUM(CASE WHEN LOWER(db.name) NOT IN ('master') THEN db.size_mb ELSE 0 END) AS size
         |  FROM latest_databases
         |  GROUP BY db.instance
         |)
         |SELECT s.id, s.region, CAST(t.n AS INT) AS n, CAST(t.size AS DECIMAL(18, 2)) AS size
         |FROM ${p}_servers s LEFT JOIN stats t ON s.id = t.instance""".stripMargin
    )(
      // A database moves to another instance under another spelling, beside an event that came late.
      s"$insert ${event("'DB-1'", "s9", "5", "timestamp_seconds(9000)")}, ${event("'db-2'", "s9", "7", "timestamp_seconds(1)")}" ->
        "ranked",
      s"$insert ${event("NULL", "s0", "1", "NULL")}, ${event("'db-3'", "s0", "1", "NULL")}" -> "ranked",
      // The same event again, and a newer one with the same values.
      s"$insert ${event("'DB-1'", "s9", "5", "timestamp_seconds(9000)")}, ${event("NULL", "s0", "1", "NULL", 1)}" -> "ranked",
      s"DELETE FROM ${p}_raw WHERE database_arm_id = 'DB-1'" -> "kept:winner_retracted",
      s"INSERT INTO ${p}_servers VALUES ('s2', 'e'); DELETE FROM ${p}_servers WHERE id = 's0'" -> "absent"
    )
  }

  it("keeps the newest event of each key where tied orders differ only in the sign of zero or a NaN") {
    val p      = "oimb_d"
    val insert = s"INSERT INTO ${p}_raw VALUES"
    raw(p)
    maintains(
      p,
      s"""WITH latest AS (
         |  SELECT database_arm_id,
         |    MAX_BY(STRUCT(instance, state, event_time, size_mb), STRUCT(event_time, *)) AS discovery
         |  FROM ${p}_source
         |  GROUP BY database_arm_id
         |)
         |SELECT l.database_arm_id AS id, l.discovery.instance AS server, l.discovery.event_time AS created,
         |  l.discovery.state AS state, l.discovery.size_mb AS size
         |FROM latest l""".stripMargin
    )(
      s"$insert ${event("'DB-1'", "s1", "0D", "timestamp_seconds(9000)")}, ${event("'db-1'", "s1", "CAST('NaN' AS DOUBLE)", "timestamp_seconds(9000)")}" ->
        "ranked",
      s"$insert ${event("'DB-1'", "s1", "-0D", "timestamp_seconds(9000)")}, ${event("'db-1'", "s1", "CAST('Infinity' AS DOUBLE)", "timestamp_seconds(9000)")}" ->
        "ranked",
      s"DELETE FROM ${p}_raw WHERE database_arm_id = 'DB-1' AND size_mb = 0" -> "kept:winner_retracted",
      s"DELETE FROM ${p}_raw WHERE database_arm_id = 'db-5'"                 -> "kept:winner_retracted"
    )
  }

  it("leaves a MAX_BY alone whose winner its order does not settle, or that is not the only one") {
    raw("oimb_r")
    def query(columns: String) = s"SELECT database_arm_id, $columns FROM oimb_r_source GROUP BY database_arm_id"
    analyze(query("MAX_BY(size_mb, STRUCT(event_time, size_mb)) AS v")) should not be empty
    Seq(
      "MAX_BY(size_mb, STRUCT(event_time)) AS v",
      "MAX_BY(size_mb, event_time) AS v",
      "MAX_BY(size_mb, STRUCT(event_time, size_mb)) FILTER (WHERE is_encrypted) AS v",
      "MAX_BY(size_mb, STRUCT(event_time, size_mb)) AS v, COUNT(*) AS n"
    ).foreach(columns => withClue(columns)(analyze(query(columns)) shouldBe empty))
  }
}
