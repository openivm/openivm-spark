package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.util.concurrent.atomic.AtomicLong

/** A view of MAX_BY or MIN_BY per key over inputs that skip change commits keeps each aggregate as a maintained summary
  * next to the view, and each refresh recomputes the keys its appends reach from those summaries (#522).
  */
class AppendStateSummarySpec extends IvmParitySpecBase("append-state-summary") with CdfMode {
  override protected def sparkMaster: String = "local[2]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.DeltaAutoCompactKey      -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val json    = new ObjectMapper()
  private val hash    = "0f2e4d6c8b1a3f5e7d9c0b2a4f6e8d1c"
  private val options = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"

  private def create(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()

  private def refresh(view: String): JsonNode = {
    val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
  }

  private def appendState(evidence: JsonNode): String = {
    val node = evidence.path("append_state")
    if (node.isMissingNode) "absent"
    else if (node.path("applied").asBoolean(false)) node.path("shape").asText()
    else s"kept:${node.path("reason").asText()}"
  }

  /** How the refresh brought each summary to the version it read: `outcome` or `outcome:reason`, in order. */
  private def summaries(evidence: JsonNode): Seq[String] = {
    val reads = evidence.path("maintained_reads")
    (0 until reads.size()).map(reads.get).map { read =>
      val reason = read.path("reason")
      read.get("outcome").asText() + (if (reason.isTextual) s":${reason.asText()}" else "")
    }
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

  // Each machine's latest operating system, latest positive core count and latest known version, from separately
  // filtered rows joined on the machine.
  private def current(source: String, tagged: Boolean = false): String = {
    val tag     = if (tagged) ", 'kind', 'observed'" else ""
    val display = if (tagged) ", b.winner.kind AS observation_kind" else ""
    s"""WITH candidates AS (
       |  SELECT arm AS arm_id, os AS os_name, version AS os_version, cores AS physical_cores, seq AS sequence_number,
       |    CAST(id AS STRING) AS notification_id, NAMED_STRUCT('seq', seq, 'id', CAST(id AS STRING)) AS selection_rank
       |  FROM $source
       |), base_rows AS (
       |  SELECT arm_id, MAX_BY(NAMED_STRUCT('os_name', os_name, 'os_version', os_version,
       |    'sequence_number', sequence_number$tag), STRUCT(selection_rank, *)) AS winner
       |  FROM candidates GROUP BY arm_id
       |), physical_rows AS (
       |  SELECT arm_id, MAX_BY(NAMED_STRUCT('physical_cores', physical_cores, 'sequence_number', sequence_number),
       |    STRUCT(selection_rank, *)) AS winner
       |  FROM candidates WHERE COALESCE(physical_cores, 0) > 0 GROUP BY arm_id
       |), version_rows AS (
       |  SELECT arm_id, MAX_BY(os_version, STRUCT(selection_rank, *)) AS version_name,
       |    MAX_BY(sequence_number, STRUCT(selection_rank, *)) AS version_sequence
       |  FROM candidates WHERE os_version <> 'v0' GROUP BY arm_id
       |)
       |SELECT b.arm_id, b.winner.os_name AS os_name, b.winner.os_version AS os_version,
       |  b.winner.sequence_number AS selected_sequence_number, p.winner.physical_cores AS physical_cores,
       |  v.version_name, v.version_sequence$display
       |FROM base_rows AS b LEFT JOIN physical_rows AS p ON b.arm_id = p.arm_id
       |LEFT JOIN version_rows AS v ON b.arm_id = v.arm_id""".stripMargin
  }

  private val machines = "(id BIGINT, arm STRING, os STRING, version STRING, cores BIGINT, seq BIGINT)"

  private def report(tables: Seq[String], from: Long, until: Long, arms: Int, seq: String, cores: String): Unit =
    tables.foreach { table =>
      sql(
        s"INSERT INTO $table SELECT id, concat('arm', CAST(id % $arms AS STRING)), " +
          s"concat('os', CAST(id % 3 AS STRING)), concat('v', CAST(id % 5 AS STRING)), $cores, $seq " +
          s"FROM range($from, $until)"
      ).collect()
    }

  it("keeps each machine's latest attributes as summaries of its reports, and skips change commits") {
    sql(s"CREATE TABLE apss_machines $machines USING DELTA")
    sql(s"CREATE TABLE apss_ledger $machines USING DELTA")
    val both = Seq("apss_machines", "apss_ledger")
    report(both, 0L, 300L, 40, "id", "CASE WHEN id % 4 = 0 THEN NULL ELSE id % 9 END")
    create("apss_current", current(s"apss_machines $options"))
    assertMvCorrect("apss_current", current("apss_ledger"))

    // Later reports of known machines, and new machines.
    report(both, 300L, 360L, 50, "id", "id % 7")
    val first = refresh("apss_current")
    appendState(first) shouldBe "summarized"
    summaries(first) shouldBe Seq.fill(3)("rebuilt:no_state")
    assertMvCorrect("apss_current", current("apss_ledger"))

    // Replayed reports ranked behind the stored winners, after a DELETE and an UPDATE the view never sees.
    sql("DELETE FROM apss_machines WHERE id % 40 = 3").collect()
    sql("UPDATE apss_machines SET os = 'patched' WHERE id % 40 = 5").collect()
    report(both, 360L, 400L, 40, "id - 1000", "0")
    val second = refresh("apss_current")
    appendState(second) shouldBe "summarized"
    summaries(second) shouldBe Seq.fill(3)("updated")
    assertMvCorrect("apss_current", current("apss_ledger"))
  }

  it("builds nested winner summaries by default and bounds subsequent refresh reads") {
    sql(s"CREATE TABLE apss_history $machines USING DELTA")
    report(Seq("apss_history"), 0L, 6000L, 20, "id", "id % 11")
    create("apss_latest", current(s"apss_history $options", tagged = true))
    report(Seq("apss_history"), 6000L, 6040L, 25, "id", "id % 13")
    val cold = refresh("apss_latest")
    appendState(cold) shouldBe "summarized"
    summaries(cold) shouldBe Seq.fill(3)("rebuilt:no_state")
    assertMvCorrect("apss_latest", current("apss_history", tagged = true))
    for (from <- Seq(6040L, 6080L)) {
      report(Seq("apss_history"), from, from + 40L, 25, "id", "id % 13")
      var evidence: JsonNode = null
      val read               = rowsRead { evidence = refresh("apss_latest") }
      summaries(evidence) shouldBe Seq.fill(3)("updated")
      assertMvCorrect("apss_latest", current("apss_history", tagged = true))
      withClue(s"rows read: $read; ")(read should be < 1000L)
    }
  }

  it("keeps target reads flat across dense replacements from warm summaries") {
    val table = "apss_dense"
    val view  = "apss_dense_current"
    sql(s"CREATE TABLE $table $machines USING DELTA")
    report(Seq(table), 0L, 4096L, 1024, "id", "id % 13")
    create(view, current(s"$table $options", tagged = true))
    report(Seq(table), 4096L, 5120L, 1024, "id", "id % 13")
    summaries(refresh(view)) shouldBe Seq.fill(3)("rebuilt:no_state")
    val reads = (0 until 3).map { day =>
      val from = 5120L + day * 1024L
      report(Seq(table), from, from + 1024L, 1024, "id", "id % 13")
      val before = mvDataVersion(view)
      val read   = rowsRead { summaries(refresh(view)) shouldBe Seq.fill(3)("updated") }
      assertMvCorrect(view, current(table, tagged = true))
      spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", before + 1L)
        .load(mvDataLocation(view))
        .count() shouldBe 2048L
      read
    }
    withClue(s"warm refresh input rows: $reads")(reads.max - reads.min should be < 512L)
  }

  it("keeps the earliest row per key of a MIN_BY") {
    sql("CREATE TABLE apss_first (k STRING, at BIGINT, v STRING) USING DELTA")
    sql("INSERT INTO apss_first VALUES ('a', 5, 'x'), ('a', 3, 'y'), ('b', 9, 'z'), (NULL, 1, 'n')").collect()
    val query = s"SELECT k, MIN_BY(v, STRUCT(at, v)) AS earliest, COUNT(*) AS n FROM apss_first $options GROUP BY k"
    create("apss_first_mv", query)
    sql("INSERT INTO apss_first VALUES ('a', 1, 'w'), ('b', 10, 'q'), ('c', 2, 'r'), (NULL, 0, 'm')").collect()
    appendState(refresh("apss_first_mv")) shouldBe "summarized"
    assertMvCorrect("apss_first_mv", query.replace(options, ""))
  }

  it("keeps its usual maintenance, and says so, while summaries are off") {
    sql(s"CREATE TABLE apss_off $machines USING DELTA")
    report(Seq("apss_off"), 0L, 60L, 8, "id", "id % 4")
    create("apss_off_mv", current(s"apss_off $options"))
    report(Seq("apss_off"), 60L, 80L, 8, "id", "id % 4")
    spark.conf.set(FeatureGate.AppendStateSummariesEnabledKey, "false")
    try appendState(refresh("apss_off_mv")) shouldBe "kept:summaries_disabled"
    finally spark.conf.unset(FeatureGate.AppendStateSummariesEnabledKey)
    assertMvCorrect("apss_off_mv", current("apss_off"))
  }

  it("rebuilds its summaries after a whole-table overwrite") {
    sql(s"CREATE TABLE apss_reset $machines USING DELTA")
    report(Seq("apss_reset"), 0L, 100L, 10, "id", "id % 5")
    create("apss_reset_mv", current(s"apss_reset $options"))
    report(Seq("apss_reset"), 100L, 120L, 10, "id", "id % 5")
    summaries(refresh("apss_reset_mv")) shouldBe Seq.fill(3)("rebuilt:no_state")
    sql(
      "INSERT OVERWRITE TABLE apss_reset SELECT id, concat('arm', CAST(id % 4 AS STRING)), 'os9', 'v9', 1, id " +
        "FROM range(500, 520)"
    ).collect()
    appendState(refresh("apss_reset_mv")) shouldBe "absent"
    assertMvCorrect("apss_reset_mv", current("apss_reset"))
    report(Seq("apss_reset"), 520L, 530L, 6, "id", "id % 3")
    val after = refresh("apss_reset_mv")
    appendState(after) shouldBe "summarized"
    // The overwrite restarted the input at a new baseline, which signs other summaries.
    summaries(after) shouldBe Seq.fill(3)("rebuilt:no_state")
    assertMvCorrect("apss_reset_mv", current("apss_reset"))
  }

  it("adds to the summaries an earlier driver stored") {
    val catalog = extraSparkConf ++ Map(
      "spark.sql.catalogImplementation"             -> "hive",
      "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
    )
    try {
      restartSpark(catalog)
      sql(s"CREATE TABLE apss_restart $machines USING DELTA")
      report(Seq("apss_restart"), 0L, 200L, 30, "id", "id % 6")
      create("apss_restart_mv", current(s"apss_restart $options"))
      report(Seq("apss_restart"), 200L, 240L, 30, "id", "id % 6")
      summaries(refresh("apss_restart_mv")) shouldBe Seq.fill(3)("rebuilt:no_state")
      restartSpark(catalog)
      report(Seq("apss_restart"), 240L, 280L, 35, "id", "id % 7")
      val after = refresh("apss_restart_mv")
      appendState(after) shouldBe "summarized"
      summaries(after) shouldBe Seq.fill(3)("updated")
      assertMvCorrect("apss_restart_mv", current("apss_restart"))
    } finally restartSpark(extraSparkConf)
  }
}
