package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.{FileUtil, Path}
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.UUID

/** The state a clock-window view keeps of an input it only aggregates outlives data-preserving maintenance of the state,
  * the input and the view, and a refresh stopped after writing it, but never its view: a view created again under the
  * same name builds its own.
  */
class ClockWindowMaintainedStateSpec extends IvmParitySpecBase("clock-window-maintained-state") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey            -> "true",
    FeatureGate.StateSyncAsyncEnabledKey     -> "false",
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1",
    "spark.sql.session.timeZone"             -> "UTC"
  )

  private val json      = new ObjectMapper()
  private val hash      = "9e1c3a5b7d9f1b3d5f7a9c1e3b5d7f9a"
  private val cdf       = "WITH ('changeFeedMode' = 'cdf', 'skipChangeCommits' = 'false')"
  private val log       = "WITH ('changeFeedMode' = 'log', 'skipChangeCommits' = 'true')"
  private val timestamp = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0        = Instant.parse("2026-03-10T10:30:00Z")

  private def days(n: Long): Instant = T0.plusSeconds(n * 86400L)

  // Rows reach these inputs only by appends and by changes no reader skips, so the accepted rows equal the tables.
  private def frozen(query: String, at: Instant): String =
    query
      .replace(cdf, "")
      .replace(log, "")
      .replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${timestamp.format(at)}'")
      .replaceAll("(?i)current_date\\(\\)", s"DATE '${at.atOffset(ZoneOffset.UTC).toLocalDate}'")

  private def location(view: String): String =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get.location

  private def created(view: String, query: String, at: Instant = T0): Unit = {
    EvaluationClock.withFixedClock(at) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .get
      .refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect(view, frozen(query, at))
  }

  private def refresh(view: String, at: Instant): JsonNode =
    EvaluationClock.withFixedClock(at) {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
    }

  private def refreshed(view: String, query: String, at: Instant): JsonNode = {
    val evidence = refresh(view, at)
    assertMvCorrect(view, frozen(query, at))
    evidence
  }

  private def outcomes(evidence: JsonNode): Map[String, String] = {
    val reads = evidence.path("maintained_reads")
    (0 until reads.size())
      .map(reads.get)
      .map { read =>
        val reason = read.path("reason")
        read.get("input").asText().split('.').last ->
          (read.get("outcome").asText() + (if (reason.isTextual) s":${reason.asText()}" else ""))
      }
      .toMap
  }

  private def fs(path: Path) = path.getFileSystem(spark.sessionState.newHadoopConf())

  /** The generations of state `view` keeps, one Delta table each. */
  private def generations(view: String): Seq[Path] = {
    val root = MaintainedReads.rootOf(spark, location(view))
    if (!fs(root).exists(root)) Nil
    else
      fs(root).listStatus(root).toSeq.filter(_.isDirectory).flatMap { folder =>
        fs(root).listStatus(folder.getPath).toSeq.filter(_.isDirectory).map(_.getPath)
      }
  }

  /** Rewrites every file of the Delta table at `path` into a copy, without changing its rows, as OPTIMIZE does. */
  private def rewrite(path: Path): Unit = {
    val delta    = DeltaLog.forTable(spark, path)
    val snapshot = delta.update()
    val conf     = spark.sessionState.newHadoopConf()
    val actions = snapshot.allFiles.collect().toSeq.flatMap { add =>
      val copy = s"part-00000-${UUID.randomUUID()}-c000.snappy.parquet"
      FileUtil.copy(fs(path), new Path(delta.dataPath, add.path), fs(path), new Path(delta.dataPath, copy), false, conf)
      Seq(
        add.removeWithTimestamp(System.currentTimeMillis(), dataChange = false),
        add.copy(path = copy, dataChange = false)
      )
    }
    delta.startTransaction(None, None).commit(actions, DeltaOperations.ManualUpdate)
  }

  private def usage(table: String): Unit = {
    sql(s"CREATE TABLE $table (event_ts TIMESTAMP, unit_class STRING, units INT) USING DELTA")
    sql(s"""INSERT INTO $table VALUES
           |  (TIMESTAMP '2026-03-01 08:00:00', 'pool', 3), (TIMESTAMP '2026-03-09 06:00:00', 'single', 7),
           |  (NULL, 'pool', 1)""".stripMargin)
  }

  private def metrics(table: String): Unit = {
    sql(s"CREATE TABLE $table (d DATE, k STRING, total_items INT) USING DELTA")
    sql(
      s"INSERT INTO $table VALUES (DATE '2026-03-09', 'a', 3), (DATE '2026-03-01', 'b', 1), (DATE '2026-01-01', 'c', 1)"
    )
  }

  // The latest usage day on each metrics row of the last 30 days, both read with change-feed options.
  private def latest(prefix: String, options: String): (String, String) = {
    usage(s"${prefix}_u")
    metrics(s"${prefix}_m")
    s"${prefix}_v" ->
      s"""WITH latest AS (
         |  SELECT MAX(CAST(event_ts AS DATE)) AS latest_date FROM ${prefix}_u $options WHERE event_ts IS NOT NULL
         |),
         |recent AS (SELECT d, k, total_items FROM ${prefix}_m $options WHERE d >= DATE_SUB(CURRENT_DATE(), 30))
         |SELECT r.d, r.k, r.total_items, l.latest_date FROM recent r CROSS JOIN latest l""".stripMargin
  }

  it("keeps its state valid through OPTIMIZE and VACUUM of the state, the input and the view") {
    val (view, query) = latest("cwms_kept", cdf)
    created(view, query)
    outcomes(refreshed(view, query, days(1))) shouldBe Map("cwms_kept_u" -> "rebuilt:no_state")
    val states = generations(view)
    states should not be empty
    states.foreach(rewrite)
    sql("INSERT INTO cwms_kept_u VALUES (TIMESTAMP '2026-03-10 04:00:00', 'pool', 2)")
    Seq("cwms_kept_u", "cwms_kept_m").foreach { table =>
      sql(s"OPTIMIZE $table").collect()
      sql(s"VACUUM $table RETAIN 168 HOURS").collect()
    }
    sql(s"OPTIMIZE delta.`${location(view)}`").collect()
    (states :+ new Path(location(view))).foreach(path => sql(s"VACUUM delta.`$path` RETAIN 168 HOURS").collect())
    outcomes(refreshed(view, query, days(2))) shouldBe Map("cwms_kept_u" -> "updated")
  }

  it("stays exact after a refresh stops between writing its state and publishing the view") {
    val (view, query) = latest("cwms_stop", cdf)
    created(view, query)
    refreshed(view, query, days(1))
    sql("INSERT INTO cwms_stop_u VALUES (TIMESTAMP '2026-03-11 04:00:00', 'single', 1)")
    val stopped = intercept[Exception] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("stopped")) {
        refresh(view, days(2))
      }
    }
    Iterator.iterate[Throwable](stopped)(_.getCause).takeWhile(_ != null).map(_.getMessage).toList should
      contain("stopped")
    refreshed(view, query, days(2))
    sql("INSERT INTO cwms_stop_u VALUES (TIMESTAMP '2026-03-12 04:00:00', 'single', 1)")
    outcomes(refreshed(view, query, days(3))) shouldBe Map("cwms_stop_u" -> "updated")
  }

  it("never adopts the state of a view dropped and created again under the same name") {
    val (view, query) = latest("cwms_again", cdf)
    created(view, query)
    refreshed(view, query, days(1))
    val root   = MaintainedReads.rootOf(spark, location(view))
    val states = generations(view)
    val before = location(view)
    states should not be empty
    val kept = new Path(root.getParent, s"_kept_${root.getName}")
    FileUtil.copy(fs(root), root, fs(root), kept, false, spark.sessionState.newHadoopConf())
    sql(s"DROP MATERIALIZED VIEW $view").collect()
    states.filter(path => fs(path).exists(path)) shouldBe empty
    // A DROP that left its state behind changes nothing: the next view signs its state by its own table.
    FileUtil.copy(fs(kept), kept, fs(root), root, true, spark.sessionState.newHadoopConf())
    sql("DELETE FROM cwms_again_u WHERE CAST(event_ts AS DATE) = DATE '2026-03-09'")
    created(view, query, days(1))
    outcomes(refreshed(view, query, days(2))) shouldBe Map("cwms_again_u" -> "rebuilt:no_state")
    // At the same location, that refresh also removes the state no current aggregate signs.
    if (location(view) == before) states.filter(path => fs(path).exists(path)) shouldBe empty
  }

  it("maintains the latest day of a skipping log-mode input from its appends") {
    val (view, query) = latest("cwms_log", log)
    created(view, query)
    refreshed(view, query, days(1))
    sql("INSERT INTO cwms_log_u VALUES (TIMESTAMP '2026-03-11 04:00:00', 'single', 1)")
    outcomes(refreshed(view, query, days(2))) shouldBe Map("cwms_log_u" -> "updated")
    outcomes(refreshed(view, query, days(4))) shouldBe Map("cwms_log_u" -> "reused")
  }

  it("rebuilds its state once, for a typed reason, after VACUUM removed the changes since it") {
    val (view, query) = latest("cwms_vacuum", "")
    created(view, query)
    refreshed(view, query, days(1))
    sql("UPDATE cwms_vacuum_u SET units = units + 1 WHERE unit_class = 'single'")
    val cleaner = spark.newSession()
    cleaner.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    cleaner.sql("VACUUM cwms_vacuum_u RETAIN 0 HOURS").collect()
    // Without the input's changes the view recomputes from its snapshot, and its state waits for the next replay.
    val recomputed = refreshed(view, query, days(2))
    recomputed.path("reason").asText() shouldBe "clocked_cdf_plan_unavailable"
    outcomes(recomputed) shouldBe empty
    sql("INSERT INTO cwms_vacuum_u VALUES (TIMESTAMP '2026-03-12 04:00:00', 'single', 1)")
    outcomes(refreshed(view, query, days(3))) shouldBe Map("cwms_vacuum_u" -> "rebuilt:history_unavailable")
    sql("INSERT INTO cwms_vacuum_u VALUES (TIMESTAMP '2026-03-13 04:00:00', 'single', 1)")
    outcomes(refreshed(view, query, days(4))) shouldBe Map("cwms_vacuum_u" -> "updated")
  }
}
