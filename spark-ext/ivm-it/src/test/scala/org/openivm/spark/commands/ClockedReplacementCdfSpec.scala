package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, StandardOpenOption}
import java.time.{Instant, ZoneOffset}
import java.util.UUID

/** A clocked INCREMENTAL STRICT view reads an input that CREATE OR REPLACE TABLE AS SELECT replaced whole as the exact
  * difference between the rows it last read and the rows it reads now, as a view without a clock does (#477, #478,
  * #503): whether the replacement keeps the table ID, as Fabric commits it, or gives it a new one, as open-source Delta
  * does (#574). Where that difference can't be read, the refresh refuses typed, names the input and leaves the view.
  */
class ClockedReplacementCdfSpec extends IvmParitySpecBase("clocked-replacement") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey        -> "true",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val hash = "5740c10c4ed0a5e1ac2d3b4f6e7a8c90"
  private val json = new ObjectMapper()
  private val T0   = Instant.parse("2026-03-10T10:30:00Z")

  private def days(n: Long): Instant = T0.plusSeconds(n * 86400L)

  private def frozen(query: String, at: Instant): String =
    query.replace("current_date()", s"DATE '${at.atOffset(ZoneOffset.UTC).toLocalDate}'")

  // The issue's view, a calendar-keyed GROUP_RECOMPUTE over the last week, and the same view without its clock.
  private def clocked(source: String): String =
    s"SELECT d, count(*) AS n, sum(v) AS v FROM $source WHERE d >= date_sub(current_date(), 7) GROUP BY d"
  private def unclocked(source: String): String = s"SELECT d, count(*) AS n, sum(v) AS v FROM $source GROUP BY d"

  // On 2026-03-10 the window starts on 2026-03-03, so the row of 2026-03-02 is outside it.
  private val week =
    "(1, DATE '2026-03-10', 10), (2, DATE '2026-03-10', 20), (3, DATE '2026-03-09', 30), " +
      "(4, DATE '2026-03-04', 40), (5, DATE '2026-03-02', 50)"
  // An update, a delete, inserts, a row moved to another day and a change outside the window.
  private val changed =
    "(1, DATE '2026-03-10', 11), (2, DATE '2026-03-10', 20), (4, DATE '2026-03-05', 40), " +
      "(5, DATE '2026-03-02', 55), (6, DATE '2026-03-08', 60), (7, DATE '2026-03-10', 70)"

  private def source(table: String, rows: String): Unit = {
    sql(s"CREATE TABLE $table (k INT, d DATE, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $table VALUES $rows")
  }

  private def create(view: String, query: String, clock: Boolean = true): Unit = {
    EvaluationClock.withFixedClock(T0) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }
    MvCatalog.lookupStored(spark, TableIdentifier(view)).get.properties.contains(ClockedCdf.Property) shouldBe clock
  }

  private def refresh(view: String, at: Instant): String =
    EvaluationClock.withFixedClock(at) {
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
    }

  // The outcome of a refresh at `at`, once the view equals its query there.
  private def refreshed(view: String, query: String, at: Instant = T0): String = {
    val outcome = refresh(view, at)
    assertMvCorrect(view, frozen(query, at))
    outcome
  }

  private def steps(view: String): Seq[String] =
    sql("SHOW OPENIVM REFRESH PROFILE")
      .collect()
      .toSeq
      .filter(_.getAs[String]("view_name").endsWith(view))
      .map(_.getAs[String]("step_name"))

  private def location(table: String): String =
    spark.sessionState.catalog.getTableMetadata(TableIdentifier(table)).location.toString

  private def directory(location: String): File =
    if (location.startsWith("file:")) new File(new URI(location)) else new File(location)

  /** Replaces `table` with `rows` as Fabric commits CREATE OR REPLACE TABLE AS SELECT over an existing table: one
    * commit under that operation that removes every file and adds the new ones, with no metadata, so the table keeps
    * its ID.
    */
  private def fabricReplace(table: String, rows: String): Unit = {
    val staged = s"${table}_next"
    sql(s"CREATE TABLE $staged (k INT, d DATE, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $staged VALUES $rows")
    val log        = DeltaLog.forTable(spark, location(table))
    val before     = log.update()
    val now        = System.currentTimeMillis()
    val (from, to) = (directory(location(staged)), directory(location(table)))
    val adds = DeltaLog.forTable(spark, location(staged)).update().allFiles.collect().toSeq.map { add =>
      val name = s"part-00000-${UUID.randomUUID()}-c000.snappy.parquet"
      Files.copy(new File(from, add.path).toPath, new File(to, name).toPath)
      add.copy(path = name, dataChange = true, modificationTime = now)
    }
    val info   = json.createObjectNode()
    val commit = info.putObject("commitInfo")
    commit.put("timestamp", now)
    commit.put("operation", "CREATE OR REPLACE TABLE AS SELECT")
    val parameters = commit.putObject("operationParameters")
    parameters.put("partitionBy", "[]")
    parameters.put("clusterBy", "[]")
    parameters.put("isManaged", "true")
    parameters.put("properties", "{\"delta.enableChangeDataFeed\":\"true\"}")
    parameters.put("isV1SaveAsTableOverwrite", "true")
    commit.put("readVersion", before.version)
    commit.put("isolationLevel", "Serializable")
    commit.put("isBlindAppend", false)
    val metrics = commit.putObject("operationMetrics")
    metrics.put("numFiles", adds.size.toString)
    metrics.put("numOutputRows", spark.table(staged).count().toString)
    metrics.put("numOutputBytes", adds.map(_.size).sum.toString)
    commit.put("txnId", UUID.randomUUID().toString)
    val removes = before.allFiles.collect().toSeq.map(_.removeWithTimestamp(now).json)
    val version = before.version + 1L
    val lines   = (json.writeValueAsString(info) +: removes) ++ adds.map(_.json)
    Files.write(
      new File(to, f"_delta_log/$version%020d.json").toPath,
      lines.mkString("", "\n", "\n").getBytes(StandardCharsets.UTF_8),
      StandardOpenOption.CREATE_NEW
    )
    val after = log.update()
    after.version shouldBe version
    after.metadata.id shouldBe before.metadata.id
    sql(s"DROP TABLE $staged")
  }

  // Replaces `table` with `rows` as open-source Delta commits CREATE OR REPLACE TABLE AS SELECT: under a new table ID.
  private def republish(table: String, rows: String, valueType: String = "BIGINT"): Unit = {
    val id = DeltaLog.forTable(spark, location(table)).update().metadata.id
    sql(
      s"CREATE OR REPLACE TABLE $table USING DELTA AS SELECT CAST(k AS INT) AS k, CAST(d AS DATE) AS d, " +
        s"CAST(v AS $valueType) AS v FROM VALUES $rows AS t(k, d, v)"
    ).collect()
    DeltaLog.forTable(spark, location(table)).update().metadata.id should not be id
  }

  it("reads an input Fabric replaced in place with the same rows as no change, as a view without a clock does") {
    source("crc_same", week)
    create("crc_same_k", clocked("crc_same"))
    create("crc_same_u", unclocked("crc_same"), clock = false)
    refreshed("crc_same_k", clocked("crc_same")) shouldBe "no_pending_deltas"
    refreshed("crc_same_u", unclocked("crc_same")) shouldBe "no_pending_deltas"
    val version = mvDataVersion("crc_same_k")
    fabricReplace("crc_same", week)
    refreshed("crc_same_k", clocked("crc_same")) shouldBe "incremental_executed"
    refreshed("crc_same_u", unclocked("crc_same")) shouldBe "noop_fast_exit"
    mvDataVersion("crc_same_k") shouldBe version
    steps("crc_same_k").count(_ == "replacement_diff") shouldBe 1
    steps("crc_same_k") should contain("clocked_inputs")
  }

  it("applies the updates, deletes and inserts of an input Fabric replaced in place, as CREATE computes them") {
    source("crc_rows", week)
    create("crc_rows_k", clocked("crc_rows"))
    create("crc_rows_u", unclocked("crc_rows"), clock = false)
    fabricReplace("crc_rows", changed)
    refreshed("crc_rows_k", clocked("crc_rows")) shouldBe "incremental_executed"
    refreshed("crc_rows_u", unclocked("crc_rows")) shouldBe "incremental_executed"
    create("crc_rows_kc", clocked("crc_rows"))
    assertMvCorrect("crc_rows_k", "SELECT d, n, v FROM crc_rows_kc")
    sql("INSERT INTO crc_rows VALUES (8, DATE '2026-03-09', 80)")
    refreshed("crc_rows_k", clocked("crc_rows")) shouldBe "incremental_executed"
  }

  it("reads open-source replacements under new table IDs as the difference of their rows, with later changes") {
    source("crc_id", week)
    create("crc_id_k", clocked("crc_id"))
    create("crc_id_u", unclocked("crc_id"), clock = false)
    val version = mvDataVersion("crc_id_k")
    republish("crc_id", week)
    refreshed("crc_id_k", clocked("crc_id")) shouldBe "incremental_executed"
    refreshed("crc_id_u", unclocked("crc_id")) shouldBe "noop_fast_exit"
    mvDataVersion("crc_id_k") shouldBe version
    republish("crc_id", changed)
    sql("INSERT INTO crc_id VALUES (8, DATE '2026-03-09', 80)")
    refreshed("crc_id_k", clocked("crc_id")) shouldBe "incremental_executed"
    refreshed("crc_id_u", unclocked("crc_id")) shouldBe "incremental_executed"
    sql("DELETE FROM crc_id WHERE k = 6")
    refreshed("crc_id_k", clocked("crc_id")) shouldBe "incremental_executed"
  }

  it("reads later appends after RESTORE undoes a source replacement under a new table ID") {
    val table = "crc_restore"
    source(table, week)
    val log = DeltaLog.forTable(spark, location(table))
    val k   = clocked(table)
    val u   = unclocked(table)
    create("crc_restore_k", k)
    create("crc_restore_u", u, clock = false)
    sql(s"INSERT INTO $table VALUES (8, DATE '2026-03-09', 80)")
    val before = log.update()
    republish(table, changed)
    sql(s"RESTORE TABLE $table TO VERSION AS OF ${before.version}").collect()
    log.update().metadata.id shouldBe before.metadata.id
    sql(s"INSERT INTO $table VALUES (9, DATE '2026-03-08', 90)")
    refreshed("crc_restore_k", k) shouldBe "incremental_executed"
    refreshed("crc_restore_u", u) shouldBe "incremental_executed"
    refreshed("crc_restore_k", k) shouldBe "no_pending_deltas"
    refreshed("crc_restore_u", u) shouldBe "no_pending_deltas"
  }

  it("reads every input of a union that Fabric replaced in place in the same refresh") {
    source("crc_ua", week)
    source("crc_ub", week)
    val query =
      "SELECT d, count(*) AS n, sum(v) AS v FROM (SELECT d, v FROM crc_ua UNION ALL SELECT d, v FROM crc_ub) u " +
        "WHERE d >= date_sub(current_date(), 7) GROUP BY d"
    create("crc_union_k", query)
    refreshed("crc_union_k", query) shouldBe "no_pending_deltas"
    fabricReplace("crc_ua", changed)
    fabricReplace("crc_ub", week)
    refreshed("crc_union_k", query) shouldBe "incremental_executed"
    steps("crc_union_k").count(_ == "replacement_diff") shouldBe 2
  }

  it("reads a replaced input beside an upstream view it joins, whether that view changed or not") {
    source("crc_mix", week)
    sql("CREATE TABLE crc_mix_p (k INT, label STRING) USING DELTA")
    sql("INSERT INTO crc_mix_p VALUES (1, 'a'), (2, 'b'), (3, 'c'), (4, 'd'), (6, 'f'), (7, 'g')")
    val upstream = "SELECT k, max(label) AS label FROM crc_mix_p GROUP BY k"
    val query =
      "SELECT s.d, count(*) AS n, sum(s.v) AS v, max(u.label) AS label FROM crc_mix s JOIN crc_mix_up u " +
        "ON s.k = u.k WHERE s.d >= date_sub(current_date(), 7) GROUP BY s.d"
    create("crc_mix_up", upstream, clock = false)
    create("crc_mix_k", query)
    fabricReplace("crc_mix", changed)
    refreshed("crc_mix_up", upstream) shouldBe "no_pending_deltas"
    refreshed("crc_mix_k", query) shouldBe "incremental_executed"
    sql("UPDATE crc_mix_p SET label = 'b2' WHERE k = 2")
    refreshed("crc_mix_up", upstream) shouldBe "incremental_executed"
    fabricReplace("crc_mix", week)
    refreshed("crc_mix_k", query) shouldBe "incremental_executed"
  }

  it("moves its window past a day boundary in the same refresh that reads a replacement") {
    source("crc_day", week)
    create("crc_day_k", clocked("crc_day"))
    refreshed("crc_day_k", clocked("crc_day")) shouldBe "no_pending_deltas"
    // On 2026-03-12 the window starts on 2026-03-05: the row of 2026-03-04 leaves it and the moved row enters it.
    fabricReplace("crc_day", changed + ", (9, DATE '2026-03-12', 90)")
    refreshed("crc_day_k", clocked("crc_day"), days(2)) shouldBe "incremental_executed"
    republish("crc_day", week + ", (9, DATE '2026-03-12', 91), (10, DATE '2026-03-07', 100)")
    refreshed("crc_day_k", clocked("crc_day"), days(4)) shouldBe "incremental_executed"
  }

  it("refuses typed, naming the input, while the difference is off, then reads the same pending replacement") {
    source("crc_off", week)
    create("crc_off_k", clocked("crc_off"))
    fabricReplace("crc_off", changed)
    val version = mvDataVersion("crc_off_k")
    spark.conf.set(FeatureGate.ReplacementDiffEnabledKey, "false")
    try {
      val refused = intercept[IllegalStateException](refresh("crc_off_k", T0)).getMessage
      Seq(
        "INCREMENTAL STRICT refuses a full refresh of `crc_off_k`: clocked_input_replaced",
        "crc_off: a whole-table replacement rewrote it in (",
        s"${FeatureGate.ReplacementDiffEnabledKey} is false",
        "REFRESH MATERIALIZED VIEW `crc_off_k` FULL"
      ).foreach(fragment => refused should include(fragment))
    } finally spark.conf.unset(FeatureGate.ReplacementDiffEnabledKey)
    mvDataVersion("crc_off_k") shouldBe version
    refreshed("crc_off_k", clocked("crc_off")) shouldBe "incremental_executed"
  }

  it("refuses typed when a replacement retypes a column the view reads, and REFRESH FULL rebuilds it") {
    source("crc_type", week)
    create("crc_type_k", clocked("crc_type"))
    spark
      .sql(s"SELECT k, d, CAST(v AS DECIMAL(20, 0)) AS v FROM VALUES $changed AS t(k, d, v)")
      .write
      .format("delta")
      .mode("overwrite")
      .option("overwriteSchema", "true")
      .saveAsTable("crc_type")
    val version = mvDataVersion("crc_type_k")
    val refused = intercept[AnalysisException](refresh("crc_type_k", T0)).getMessage
    refused should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
    refused should include("REFRESH MATERIALIZED VIEW `crc_type_k` FULL")
    mvDataVersion("crc_type_k") shouldBe version
    EvaluationClock.withFixedClock(T0)(sql("REFRESH MATERIALIZED VIEW crc_type_k FULL").collect())
    assertMvCorrect("crc_type_k", frozen(clocked("crc_type"), T0))
    sql("INSERT INTO crc_type VALUES (8, DATE '2026-03-09', 80)")
    refreshed("crc_type_k", clocked("crc_type")) shouldBe "incremental_executed"
  }

  it("names a same-profile FULL remedy when only an intermediate replacement changed a read column") {
    val src       = "crc_intermediate"
    val view      = "crc_intermediate_k"
    val peer      = "crc_intermediate_peer"
    val mixed     = "crc_intermediate_mixed"
    val query     = clocked(src)
    val skipInput = s"$peer WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')"
    val mixedQuery =
      s"SELECT p.d, count(*) AS n, sum(p.v * q.v) AS v FROM $src p " +
        s"JOIN (SELECT * FROM $skipInput) q ON p.k = q.k WHERE p.d >= date_sub(current_date(), 7) GROUP BY p.d"
    source(src, week)
    source(peer, week)
    create(view, query)
    create(mixed, mixedQuery)
    sql(s"DELETE FROM $peer WHERE k = 1")
    refresh(mixed, T0)
    val retained = frozen(mixedQuery, T0).replace(skipInput, s"(SELECT * FROM VALUES $week AS rows(k,d,v))")
    assertMvCorrect(mixed, retained)
    republish(src, changed, "INT")
    val intermediate = DeltaLog.forTable(spark, location(src)).update().version
    republish(src, week)
    val refused = intercept[CdfCreateSnapshots.UnverifiedHistory](refresh(view, T0)).getMessage
    refused should include(s"Delta metadata or protocol change at version $intermediate: schema: changed `v`")
    refused should include("REFRESH MATERIALIZED VIEW")
    refused should include("FULL using the effective SQL settings of the scheduled refresh")
    val mixedRefused = intercept[Exception](refresh(mixed, T0)).getMessage
    mixedRefused should include(s"version $intermediate")
    mixedRefused.matches("(?s).*REFRESH MATERIALIZED VIEW .* FULL.*") shouldBe false
    assertMvCorrect(mixed, retained)
    EvaluationClock.withFixedClock(T0)(sql(s"REFRESH MATERIALIZED VIEW $view FULL").collect())
    assertMvCorrect(view, frozen(query, T0))
    sql(s"INSERT INTO $src VALUES (8, DATE '2026-03-09', 80)")
    refreshed(view, query) shouldBe "incremental_executed"
  }

  it("refuses typed when its input was dropped and created again, which no commit connects to the table it read") {
    source("crc_new", week)
    create("crc_new_k", clocked("crc_new"))
    sql("DROP TABLE crc_new")
    source("crc_new", week)
    val version = mvDataVersion("crc_new_k")
    val refused = intercept[AnalysisException](refresh("crc_new_k", T0)).getMessage
    Seq(
      CdfCreateSnapshots.SourceReplacedErrorClass,
      "crc_new: source_identity_changed",
      "REFRESH MATERIALIZED VIEW `crc_new_k` FULL"
    ).foreach(fragment => refused should include(fragment))
    mvDataVersion("crc_new_k") shouldBe version
  }
}
