package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaSourceChanges, FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, StandardOpenOption}
import java.util.UUID
import scala.jdk.CollectionConverters._

/** A relation-local Delta input that CREATE OR REPLACE TABLE replaces in place is read as the exact difference between
  * the rows its view last read and the rows it reads now, so the view stays incremental under AUTO and INCREMENTAL
  * STRICT: a replacement with the same rows changes nothing, and a skipping input never skips one. Without the earlier
  * rows the refresh rebuilds the view, and a replacement that retypes a column the view reads still stops it.
  */
class DeltaInputReplacementDiffCdfSpec extends IvmParitySpecBase("delta-input-replacement-diff") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                           -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                    -> "false",
    "spark.databricks.delta.retentionDurationCheck.enabled" -> "false"
  )

  private val hash    = "5c1e0a9f3b7d4e2a8c6f1b0d9e3a7c52"
  private val exact   = "WITH ('changeFeedMode'='log', 'skipChangeCommits'='false')"
  private val skip    = "WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')"
  private val feed    = "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
  private val Rebuild = "correctness_repair_executed" -> "whole_source_overwrite"
  private val json    = new ObjectMapper()

  private def create(view: String, query: String, policy: String = "INCREMENTAL STRICT"): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    ).collect()

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def outcome(row: Row): (String, String) = row.getString(5) -> row.getString(6)

  /** The evidence a guarded refresh recorded for the one input of `view`. */
  private def input(view: String, row: Row): JsonNode =
    json.readTree(RefreshEvidence.evidence(spark, view, row.getString(4))).get("sources").get(0)

  /** The rows the refresh `row` deleted and inserted for `view`'s replaced input. */
  private def difference(view: String, row: Row): (Long, Long) = {
    val node = input(view, row)
    node.get("change_capture").asText() shouldBe "snapshot_diff"
    node.get("change_capture_reason").asText() shouldBe "input_replaced"
    val diff = node.get("snapshot_diff")
    diff.get("deleted_rows").asLong() -> diff.get("inserted_rows").asLong()
  }

  private def source(table: String, rows: String): Unit = {
    spark.sql(s"CREATE TABLE $table (k INT, v INT) USING DELTA $feed")
    spark.sql(s"INSERT INTO $table VALUES $rows")
    ()
  }

  private def replace(table: String, rows: String): Unit = {
    spark.sql(s"CREATE OR REPLACE TABLE $table USING DELTA $feed AS SELECT * FROM VALUES $rows AS t(k, v)")
    ()
  }

  private def location(table: String): String =
    spark.sessionState.catalog.getTableMetadata(TableIdentifier(table)).location.toString

  private def log(table: String): DeltaLog = DeltaLog.forTable(spark, location(table))

  private def tableId(table: String): String = log(table).update().metadata.id

  /** CREATE OR REPLACE TABLE AS SELECT as Fabric's Delta commits it: every file removed and the new rows added, with
    * no metadata, so the table keeps its ID.
    */
  private def replaceKeepingId(table: String, rows: String): Unit = {
    val stage = s"${table}_stage_${log(table).update().version}"
    spark.sql(s"CREATE TABLE $stage USING DELTA AS SELECT * FROM VALUES $rows AS t(k, v)")
    val (from, to) = (new File(new URI(location(stage))), new File(new URI(location(table))))
    val now        = System.currentTimeMillis()
    val removes    = log(table).update().allFiles.collect().toSeq.map(_.removeWithTimestamp(now).json)
    val adds = log(stage).update().allFiles.collect().toSeq.map { add =>
      val name = s"copy-${UUID.randomUUID()}.parquet"
      Files.copy(new File(from, add.path).toPath, new File(to, name).toPath)
      add.copy(path = name, dataChange = true).json
    }
    val info    = """{"commitInfo":{"operation":"CREATE OR REPLACE TABLE AS SELECT","operationParameters":{}}}"""
    val version = log(table).update().version + 1L
    Files.write(
      new File(to, f"_delta_log/$version%020d.json").toPath,
      ((info +: removes) ++ adds).mkString("", "\n", "\n").getBytes(StandardCharsets.UTF_8),
      StandardOpenOption.CREATE_NEW
    )
    log(table).update().version shouldBe version
    ()
  }

  it("maintains an exact input from each replacement's difference, and writes nothing for the same rows") {
    val (src, mv, child) = ("rdf_exact", "rdf_exact_mv", "rdf_exact_child")
    source(src, "(1, 10), (2, 20), (2, 21), (3, 30)")
    val query = "SELECT k, SUM(v) AS total, COUNT(*) AS n FROM %s GROUP BY k"
    create(mv, query.format(s"$src $exact"))
    create(child, s"SELECT n, COUNT(*) AS keys FROM $mv GROUP BY n")
    Seq(
      ("a partial change", "(1, 10), (2, 20), (2, 22), (4, 40)", (2L, 2L)),
      ("the same rows", "(1, 10), (2, 20), (2, 22), (4, 40)", (0L, 0L)),
      ("every row changed", "(5, 50), (6, 60)", (4L, 2L))
    ).foreach { case (label, rows, changes) =>
      withClue(label) {
        val (before, version) = (tableId(src), mvDataVersion(mv))
        replace(src, rows)
        tableId(src) should not be before
        val row = refresh(mv)
        difference(mv, row) shouldBe changes
        if (changes == ((0L, 0L))) {
          outcome(row) shouldBe ("noop_fast_exit" -> "input_replaced")
          mvDataVersion(mv) shouldBe version
        } else outcome(row)._1 shouldBe "incremental_executed"
        assertMvCorrect(mv, query.format(src))
        Seq("correctness_repair_executed", "full_refresh_executed") should not contain refresh(child).getString(5)
        assertMvCorrect(child, s"SELECT n, COUNT(*) AS keys FROM (${query.format(src)}) GROUP BY n")
      }
    }
  }

  it("diffs an input that skips by its listed database from the rows it retained, never skipping the replacement") {
    spark.sql("CREATE DATABASE IF NOT EXISTS rdf_feeds")
    val (src, mv) = ("rdf_feeds.rdf_skip", "rdf_skip_mv")
    source(src, "(1, 10), (2, 20), (3, 30)")
    // A copy of the input holds the rows it retained.
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.RetainedCopyEnabledKey -> "true")) {
      spark.conf.set(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey, "rdf_feeds")
      try create(mv, s"SELECT k, v FROM $src")
      finally spark.conf.unset(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey)
      spark.sql(s"DELETE FROM $src WHERE k = 1")
      outcome(refresh(mv)) shouldBe ("noop_fast_exit" -> "skip_change_commits")
      replace(src, "(2, 20), (4, 40)")
      spark.sql(s"DELETE FROM $src WHERE k = 4")
      spark.sql(s"INSERT INTO $src VALUES (5, 50)")
      val row = refresh(mv)
      outcome(row)._1 shouldBe "incremental_executed"
      difference(mv, row) shouldBe (2L -> 2L)
      input(mv, row).get("snapshot_diff").get("prior").asText() shouldBe "retained"
    }
    assertMvCorrect(mv, "SELECT * FROM VALUES (2, 20), (4, 40), (5, 50) AS t(k, v)")
  }

  private def refused(mv: String): DeltaSourceChanges.DestructiveReset = {
    def state = {
      val meta = MvCatalog.lookup(spark, TableIdentifier(mv)).get
      (
        meta,
        mvDataVersion(mv),
        CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(meta.name), meta.sourceTables)
      )
    }
    val before = state
    val error  = intercept[Exception](refresh(mv))
    state shouldBe before
    Iterator
      .iterate[Throwable](error)(_.getCause)
      .takeWhile(_ != null)
      .collectFirst { case reset: DeltaSourceChanges.DestructiveReset => reset }
      .getOrElse(throw error)
  }

  it("guards a listed input's accepted bag and authorizes only the exact refused cut") {
    val (src, mv) = ("rdf_guarded.src", "rdf_guarded_mv")
    spark.sql("CREATE DATABASE IF NOT EXISTS rdf_guarded")
    source(src, "(1, 10), (1, 10), (2, 20), (3, 30)")
    MvCommandHelper.withSessionConf(
      spark,
      Map(FeatureGate.RetainedCopyEnabledKey -> "true", FeatureGate.SkipOnResetKey -> "fail")
    ) {
      MvCommandHelper.withSessionConf(
        spark,
        Map(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> "rdf_guarded")
      ) {
        create(mv, s"SELECT k, v FROM $src")
      }
      spark.sql(s"DELETE FROM $src WHERE k = 1")
      spark.sql(s"UPDATE $src SET v = 31 WHERE k = 3")
      spark.sql(s"INSERT INTO $src VALUES (4, 40)")
      refresh(mv)
      spark.sql(s"OPTIMIZE $src").collect()
      spark.sql(s"VACUUM $src RETAIN 168 HOURS").collect()
      refresh(mv)
      val original = "SELECT * FROM VALUES (1, 10), (1, 10), (2, 20), (3, 30), (4, 40) AS t(k,v)"
      assertMvCorrect(mv, original)
      replace(src, "(1, 10), (3, 30), (5, 50)")
      spark.sql(s"DELETE FROM $src WHERE k = 3")
      spark.sql(s"INSERT INTO $src VALUES (4, 40)")
      val first = refused(mv)
      first.input should endWith(src)
      first.deletedRows shouldBe 2L
      first.operation should include("REPLACE")
      first.fromTableId should not be first.toTableId
      val evidence = RefreshProfileCatalog.scanAll(spark).filter(_.stepName == "delta_input_reset_refused").last
      val detail   = json.readTree(evidence.detail)
      detail.get("change_capture_reason").asText() shouldBe "input_replaced"
      detail.get("acceptance").asText() shouldBe first.acceptance
      assertMvCorrect(mv, original)
      spark.sql(s"INSERT INTO $src VALUES (2, 20)")
      val second = MvCommandHelper.withSessionConf(spark, Map(FeatureGate.SkipAcceptResetKey -> first.acceptance)) {
        refused(mv)
      }
      second.deletedRows shouldBe 1L
      second.toVersion shouldBe first.toVersion + 1L
      MvCommandHelper.withSessionConf(spark, Map(FeatureGate.SkipAcceptResetKey -> second.acceptance)) {
        val accepted = refresh(mv)
        outcome(accepted)._1 shouldBe "incremental_executed"
        input(mv, accepted).get("accepted_reset").get("acceptance").asText() shouldBe second.acceptance
        spark.sql(s"INSERT INTO $src VALUES (6, 60)")
        outcome(refresh(mv))._1 shouldBe "incremental_executed"
        replace(src, "(7, 70)")
        refused(mv).deletedRows shouldBe 6L
      }
      assertMvCorrect(mv, "SELECT * FROM VALUES (1, 10), (3, 30), (5, 50), (4, 40), (2, 20), (6, 60) AS t(k,v)")
    }
  }

  it("checks same-ID replacement through a catalog alias and allows a lossless reload") {
    val (src, alias, mv) = ("rdf_physical", "rdf_alias", "rdf_alias_mv")
    source(src, "(1, 10), (2, 20)")
    spark.sql(s"CREATE TABLE $alias USING DELTA LOCATION '${location(src)}'")
    create(mv, s"SELECT k, v FROM $alias $skip", "AUTO")
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.SkipOnResetKey -> "fail")) {
      spark.sql(s"DELETE FROM $src WHERE k = 1")
      refresh(mv)
      replaceKeepingId(src, "(2, 20)")
      val error = refused(mv)
      error.input should endWith(alias)
      error.fromTableId shouldBe error.toTableId
      error.deletedRows shouldBe 1L
      assertMvCorrect(mv, "SELECT * FROM VALUES (1, 10), (2, 20) AS t(k,v)")
      replaceKeepingId(src, "(1, 10), (2, 20), (3, 30)")
      refresh(mv)
      assertMvCorrect(mv, s"SELECT * FROM $src")
    }
  }

  it("checks whole-source overwrites even on the rebuild path but not a scoped overwrite") {
    val (src, mv) = ("rdf_overwrite", "rdf_overwrite_mv")
    source(src, "(1, 10), (2, 20)")
    create(mv, s"SELECT k, v FROM $src $skip")
    MvCommandHelper.withSessionConf(
      spark,
      Map(FeatureGate.SkipOnResetKey -> "fail", FeatureGate.ReplacementDiffEnabledKey -> "false")
    ) {
      spark.sql(s"INSERT INTO $src REPLACE WHERE k = 2 SELECT 2, 25")
      refresh(mv)
      spark.sql(s"INSERT OVERWRITE TABLE $src VALUES (1, 10), (2, 25)")
      val error = refused(mv)
      error.fromTableId shouldBe error.toTableId
      error.deletedRows shouldBe 1L
      assertMvCorrect(mv, "SELECT * FROM VALUES (1, 10), (2, 20) AS t(k,v)")
      MvCommandHelper.withSessionConf(spark, Map(FeatureGate.SkipAcceptResetKey -> error.acceptance)) {
        input(mv, refresh(mv)).get("accepted_reset").get("operation").asText() shouldBe "WRITE"
      }
      assertMvCorrect(mv, s"SELECT * FROM $src")
    }
  }

  it("diffs a cdf input replaced with its change data feed under AUTO, then reads its feed again") {
    val (src, mv) = ("rdf_feed", "rdf_feed_mv")
    source(src, "(1, 10), (2, 20)")
    val query = "SELECT k, SUM(v) AS total FROM %s GROUP BY k"
    create(mv, query.format(s"$src WITH ('changeFeedMode'='cdf', 'skipChangeCommits'='false')"), "AUTO")
    replace(src, "(1, 10), (2, 25), (3, 30)")
    val row = refresh(mv)
    outcome(row)._1 shouldBe "incremental_executed"
    difference(mv, row) shouldBe (1L -> 2L)
    assertMvCorrect(mv, query.format(src))
    spark.sql(s"INSERT INTO $src VALUES (4, 40)")
    outcome(refresh(mv))._1 shouldBe "incremental_executed"
    assertMvCorrect(mv, query.format(src))
  }

  it("diffs a replacement that keeps the table ID, as Fabric's Delta commits it") {
    val (src, mv) = ("rdf_same_id", "rdf_same_id_mv")
    source(src, "(1, 10), (2, 20)")
    val query = "SELECT k, SUM(v) AS total FROM %s GROUP BY k"
    create(mv, query.format(s"$src $exact"))
    val id = tableId(src)
    replaceKeepingId(src, "(2, 20), (3, 30)")
    tableId(src) shouldBe id
    val row = refresh(mv)
    outcome(row)._1 shouldBe "incremental_executed"
    difference(mv, row) shouldBe (1L -> 1L)
    val diff = input(mv, row).get("snapshot_diff")
    diff.get("from_table_id").asText() shouldBe diff.get("to_table_id").asText()
    assertMvCorrect(mv, query.format(src))
  }

  it("rebuilds the view from an exact input whose replaced rows were vacuumed") {
    val (src, mv) = ("rdf_vacuumed", "rdf_vacuumed_mv")
    source(src, "(1, 10), (2, 20)")
    val query = "SELECT k, SUM(v) AS total FROM %s GROUP BY k"
    create(mv, query.format(s"$src $exact"))
    replace(src, "(2, 20), (3, 30)")
    spark.sql(s"VACUUM $src RETAIN 0 HOURS").collect()
    val row = refresh(mv)
    outcome(row) shouldBe Rebuild
    input(mv, row).has("change_capture") shouldBe false
    assertMvCorrect(mv, query.format(src))
  }

  // A snapshot input reads the rows a replacement removed from their files, so without them it rebuilds the view, as
  // an exact input does; a copy holds them.
  for (copy <- Seq(true, false))
    it(s"diffs a skipping input whose replaced rows were vacuumed from the rows it retained (COPY=$copy)") {
      val (src, mv) = (s"rdf_vacuumed_skip_$copy", s"rdf_vacuumed_skip_mv_$copy")
      source(src, "(1, 10), (2, 20)")
      MvCommandHelper.withSessionConf(spark, Map(FeatureGate.RetainedCopyEnabledKey -> copy.toString)) {
        create(mv, s"SELECT k, v FROM $src $skip")
        replace(src, "(2, 20), (3, 30)")
        spark.sql(s"VACUUM $src RETAIN 0 HOURS").collect()
        val row = refresh(mv)
        if (copy) {
          outcome(row)._1 shouldBe "incremental_executed"
          difference(mv, row) shouldBe (1L -> 1L)
        } else outcome(row) shouldBe Rebuild
      }
      assertMvCorrect(mv, s"SELECT k, v FROM $src")
    }

  it("refuses a replacement that retypes a column the view reads and leaves the view as it was") {
    val (src, mv) = ("rdf_retyped", "rdf_retyped_mv")
    source(src, "(1, 10), (2, 20)")
    create(mv, s"SELECT k, v FROM $src $exact")
    val version = mvDataVersion(mv)
    spark.sql(
      s"CREATE OR REPLACE TABLE $src USING DELTA $feed AS SELECT k, CAST(v AS BIGINT) AS v FROM VALUES (1, 10) AS t(k, v)"
    )
    val error = intercept[Exception](refresh(mv))
    def replacement(error: Throwable): Option[DeltaSourceChanges.IncompatibleReplacement] =
      Iterator
        .iterate[Throwable](error)(_.getCause)
        .takeWhile(_ != null)
        .collectFirst { case refused: DeltaSourceChanges.IncompatibleReplacement => refused }
    replacement(error) should not be empty
    // CREATE IF NOT EXISTS of the same view refuses it as the refresh does, naming the view (#478).
    val created = intercept[Exception](
      sql(
        s"CREATE MATERIALIZED VIEW IF NOT EXISTS $mv TBLPROPERTIES " +
          s"('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT AS " +
          s"SELECT k, v FROM $src $exact"
      ).collect()
    )
    val refused = replacement(created)
    refused.flatMap(_.subscription) should not be empty
    refused.get.getMessage should (include(src) and include(s"DROP MATERIALIZED VIEW"))
    mvDataVersion(mv) shouldBe version
    assertMvCorrect(mv, "SELECT * FROM VALUES (1, 10), (2, 20) AS t(k, v)")
  }

  it("reports in EXPLAIN CREATE how a refresh reads each input's replacement") {
    source("rdf_explain_a", "(1, 10)")
    source("rdf_explain_b", "(1, 10)")
    spark.sql(s"CREATE TABLE rdf_explain_m (k INT, tags MAP<STRING, INT>) USING DELTA $feed")
    def replaces(body: String): Seq[String] =
      json
        .readTree(sql(s"EXPLAIN CREATE MATERIALIZED VIEW rdf_explain_mv AS $body").head().getString(0))
        .get("delta_inputs")
        .get("inputs")
        .elements()
        .asScala
        .map(_.path("on_replace").asText())
        .toSeq
    replaces(
      s"SELECT a.k, a.v, b.v AS w FROM rdf_explain_a $exact AS a JOIN rdf_explain_b $skip AS b ON a.k = b.k"
    ) shouldBe Seq("snapshot_diff", "snapshot_diff")
    replaces(s"SELECT k, tags FROM rdf_explain_m $exact") shouldBe Seq("rebuild")
    replaces("SELECT k, v FROM rdf_explain_a") shouldBe Seq("snapshot_diff")
    replaces("SELECT k, tags FROM rdf_explain_m") shouldBe Seq("rebaseline")
    spark.conf.set(FeatureGate.ReplacementDiffEnabledKey, "false")
    try {
      replaces(s"SELECT k, v FROM rdf_explain_a $exact") shouldBe Seq("rebuild")
      replaces("SELECT k, v FROM rdf_explain_a") shouldBe Seq("rebaseline")
    } finally spark.conf.unset(FeatureGate.ReplacementDiffEnabledKey)
  }
}
