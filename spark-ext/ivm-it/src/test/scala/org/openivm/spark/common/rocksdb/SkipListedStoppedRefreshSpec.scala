package org.openivm.spark.common.rocksdb

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.{CommandConcurrencyInjection, EvaluationClock, MaterializedViewLifecycle}
import org.openivm.spark.common.{
  DeltaSourcePolicy,
  FeatureGate,
  OpenIvmInputRebaselineRequiredException,
  RefreshPolicy,
  RefreshTypeCode
}

import java.io.File
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import scala.jdk.CollectionConverters._

/** A refresh of a view over skip-listed inputs whose state publication was lost: the next application restores the
  * state from before it, and dbt's CREATE IF NOT EXISTS and REFRESH run. A view whose inputs keep no copy publishes
  * the stopped refresh from the cut its write recorded, keeping the rows its skipped commits removed. A STRICT view
  * whose retained chain the lost publication held restores and replays it. One it can neither publish nor restore
  * refuses with the re-baseline, changing nothing, and the statement that refusal names resumes it, as dbt's CREATE IF
  * NOT EXISTS does. A foreign write keeps its refusal (#516, #518).
  */
class SkipListedStoppedRefreshSpec extends StrictRefreshLagSpecBase("skip-listed-stopped-refresh") {
  // The lost chains are those of views built before skipping inputs kept no copy.
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf ++ Map(
      unmarkedRefreshes                                    -> "false",
      FeatureGate.DeltaAutoCompactKey                      -> "false",
      FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> "slr_landing",
      FeatureGate.RetainedCopyEnabledKey                   -> "true",
      FeatureGate.StatePathKey                             -> new File(warehouseDir, "state").getAbsolutePath,
      FeatureGate.StateSyncDrainTimeoutKey                 -> "0s",
      "spark.sql.session.timeZone"                         -> "UTC"
    )

  private val json    = new ObjectMapper()
  private val hash    = "5b2e1d0c9f8a7b6c5d4e3f2a1b0c9d8e"
  private val props   = s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')"
  private val instant = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val text    = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneOffset.UTC)
  private val month   = DateTimeFormatter.ofPattern("yyyyMM").withZone(ZoneOffset.UTC)
  private val T0      = Instant.parse("2026-03-05T10:30:00Z")

  private def coldStartWithFreshLocalState(): Unit = {
    val stateRoot = FeatureGate.statePath(spark).map(new File(_)).getOrElse(fail("local state path is not configured"))
    coldStart(deleteDir(stateRoot))
  }

  private def hours(n: Long): Instant = T0.plusSeconds(n * 3600L)

  private def frozen(query: String, at: Instant): String =
    query.replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${instant.format(at)}'")

  /** The recorded cut entry of each skip-listed input of `view`. */
  private def entries(view: String): Seq[JsonNode] =
    json
      .readTree(meta(view).properties(DeltaSourcePolicy.Property))
      .get("sources")
      .elements()
      .asScala
      .filter(_.get("skip_change_commits").asBoolean())
      .toVector

  /** Two skip-listed inputs under an hour window, recomputed from their snapshots, and a ledger of each one's accepted
    * rows.
    */
  private final class Feeds(p: String) {
    val inputs: Seq[String]  = Seq(0, 1).map(i => s"slr_landing.${p}_t$i")
    val ledgers: Seq[String] = Seq(0, 1).map(i => s"${p}_l$i")
    val view                 = s"${p}_events"

    def id(i: Int, k: Int): String = s"${p}_${i}_$k"

    def row(i: Int, id: String, at: Instant): String =
      s"('$id', '${text.format(at)}', 'eastus', '${month.format(at)}')"

    def seed(): Unit = {
      spark.sql("CREATE DATABASE IF NOT EXISTS slr_landing")
      (inputs ++ ledgers).foreach { table =>
        sql(
          s"CREATE TABLE $table (id STRING, logged_at STRING, region STRING, event_month STRING) " +
            "USING DELTA PARTITIONED BY (event_month)"
        )
      }
      Seq(0, 1).foreach(i =>
        append(
          i,
          Seq(-150L, -20L, -3L, -1L).zipWithIndex.map { case (h, k) =>
            row(i, id(i, k), hours(h))
          }
        )
      )
    }

    def append(i: Int, rows: Seq[String]): Unit =
      Seq(inputs(i), ledgers(i)).foreach(t => sql(s"INSERT INTO $t VALUES ${rows.mkString(", ")}"))

    def body(tables: Seq[String]): String = {
      val months = "s.event_month BETWEEN date_format(CAST(date_sub(to_date(current_timestamp()), 9) AS TIMESTAMP), " +
        "'yyyyMM') AND date_format(current_timestamp(), 'yyyyMM')"
      val branches = tables.zipWithIndex.map { case (table, i) =>
        s"""SELECT '${p}_t$i' AS feed_name, CAST(s.id AS STRING) AS message_id,
           |  TRY_CAST(s.logged_at AS TIMESTAMP) AS event_time, CAST(s.region AS STRING) AS source_region
           |FROM $table AS s
           |WHERE $months""".stripMargin
      }
      s"""WITH source_rows AS (
         |${branches.mkString("\nUNION ALL\n")}
         |)
         |SELECT r.feed_name, r.message_id, r.event_time, r.source_region
         |FROM source_rows AS r
         |WHERE r.event_time >= DATE_TRUNC('HOUR', CURRENT_TIMESTAMP()) - INTERVAL 197 HOURS
         |  AND r.event_time <= CURRENT_TIMESTAMP()""".stripMargin
    }

    /** dbt's statement for the view: CREATE at the first run, CREATE IF NOT EXISTS at every later one. */
    def create(at: Instant): Unit = EvaluationClock.withFixedClock(at) {
      sql(
        s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view $props REFRESH POLICY INCREMENTAL STRICT AS ${body(inputs)}"
      ).collect()
    }

    def refresh(at: Instant): Unit = EvaluationClock.withFixedClock(at)(refreshMv(view))

    def check(at: Instant): Unit = assertMvCorrect(view, frozen(body(ledgers), at))

    def compensated(i: Int): Long =
      entries(view)
        .find(_.get("name").asText().endsWith(s"${p}_t$i"))
        .flatMap(entry => Option(entry.get("compensation")))
        .fold(0L)(_.get("rows").asLong())
  }

  it("publishes a refresh whose state publication was lost, keeping the rows its inputs' skipped DELETEs removed") {
    val feeds = new Feeds("slrw")
    feeds.seed()
    feeds.create(T0)
    meta(feeds.view).refreshTypeName shouldBe RefreshTypeCode.ClockWindowRecomputeName
    entries(feeds.view).map(_.get("accepted_source").asText()).toSet shouldBe Set("snapshot")
    sql(s"DELETE FROM ${feeds.inputs(1)} WHERE id = '${feeds.id(1, 2)}'").collect()
    feeds.refresh(hours(1))
    feeds.check(hours(1))
    feeds.compensated(1) shouldBe 1L
    val recorded = meta(feeds.view).lastVersion

    feeds.append(0, Seq(feeds.row(0, "late", hours(2))))
    sql(s"DELETE FROM ${feeds.inputs(0)} WHERE id = '${feeds.id(0, 3)}'").collect()
    EvaluationClock.withFixedClock(hours(3))(losePublication(feeds.view))
    mvDataVersion(feeds.view) should be > recorded

    coldStartWithFreshLocalState()
    meta(feeds.view).lastVersion shouldBe recorded
    feeds.create(hours(4))
    // dbt's CREATE IF NOT EXISTS leaves the stopped refresh to the REFRESH, which can publish it.
    entries(feeds.view).exists(_.has("resumed")) shouldBe false
    feeds.refresh(hours(4))
    // The refresh published the stopped one as it wrote it, at its clock, rather than restoring its rows.
    feeds.check(hours(3))
    meta(feeds.view).lastVersion shouldBe mvDataVersion(feeds.view)
    commits(feeds.view, recorded).map(_._1) should not contain "RESTORE"
    Seq(0, 1).map(feeds.compensated) shouldBe Seq(1L, 1L)

    feeds.append(1, Seq(feeds.row(1, "next", hours(5))))
    feeds.refresh(hours(6))
    feeds.check(hours(6))
  }

  private def latest(src: String): String =
    "SELECT observation_id, seq, v FROM (SELECT observation_id, seq, v, ROW_NUMBER() OVER (PARTITION BY " +
      s"observation_id ORDER BY seq DESC, v) AS rn FROM $src) WHERE rn = 1"

  /** A view whose skip-listed input keeps a retained chain, refreshed into a lost publication, with a ledger of the
    * input's accepted rows.
    */
  private def lostChain(tag: String, view: String): (String, String, Long) = {
    spark.sql("CREATE DATABASE IF NOT EXISTS slr_landing")
    val src    = s"slr_landing.${tag}_obs"
    val ledger = s"${tag}_accepted"
    Seq(src, ledger).foreach(t => sql(s"CREATE TABLE $t (observation_id STRING, seq INT, v INT) USING DELTA"))
    def append(rows: String): Unit = Seq(src, ledger).foreach(t => sql(s"INSERT INTO $t VALUES $rows"))
    append("('a', 1, 10), ('a', 2, 20), ('b', 1, 30)")
    val create = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view $props REFRESH POLICY INCREMENTAL STRICT AS " +
      latest(src)
    sql(create).collect()
    entries(view).foreach(_.has("history_id") shouldBe true)
    sql(s"DELETE FROM $src WHERE observation_id = 'b'").collect()
    append("('a', 3, 5), ('c', 1, 7)")
    val recorded = meta(view).lastVersion
    losePublication(view)
    mvDataVersion(view) should be > recorded
    (create, latest(ledger), recorded)
  }

  // The recorded version's data files that the table's head no longer reads: the ones VACUUM may remove.
  private def retired(location: String, recorded: Long): Seq[String] = {
    val log  = DeltaLog.forTable(spark, location)
    val live = log.update().allFiles.collect().map(_.path).toSet
    log.getSnapshotAt(recorded).allFiles.collect().map(_.path).filterNot(live).toSeq
  }

  // Runs `body` with each MERGE keeping deletion vectors (true) or rewriting the files it changes (false). Set
  // explicitly, a small target's MERGE also keeps this choice instead of the small-target copy-on-write.
  private def withMergeVectors[T](persistent: Boolean)(body: => T): T = {
    val key = "spark.databricks.delta.merge.deletionVectors.persistent"
    spark.conf.set(key, persistent.toString)
    try body
    finally spark.conf.unset(key)
  }

  private def withMergeRewrites[T](body: => T): T = withMergeVectors(persistent = false)(body)

  it("restores and replays a view whose retained chain the lost publication held, keeping its skipped DELETE") {
    val view                       = "slrc_latest"
    val (create, oracle, recorded) = withMergeVectors(persistent = true)(lostChain("slrc", view))
    // Its keyed replace kept deletion vectors, so VACUUM finds no file of the recorded version to remove.
    retired(meta(view).location, recorded) shouldBe empty

    coldStartWithFreshLocalState()
    sql(create).collect()
    refreshMv(view)
    assertMvCorrect(view, oracle)
    meta(view).lastVersion shouldBe mvDataVersion(view)
    commits(view, recorded).map(_._1) should contain("RESTORE")
  }

  it("refuses with the re-baseline a lost refresh it can neither publish nor restore, and resumes with it") {
    // Only a refresh that rewrites its files retires any of the recorded version's, for VACUUM to remove.
    val view                       = "slrv_latest"
    val (create, oracle, recorded) = withMergeRewrites(lostChain("slrv", view))
    vacuum(meta(view).location, recorded)
    val live = mvDataVersion(view)

    coldStartWithFreshLocalState()
    var refusal = ""
    assertUnchangedAfter(view, recorded, live) {
      val refused = intercept[OpenIvmInputRebaselineRequiredException](refreshMv(view))
      refused.condition shouldBe OpenIvmInputRebaselineRequiredException.Condition
      refused.getMessage should startWith(s"[${OpenIvmInputRebaselineRequiredException.Condition}]")
      refused.getMessage should include("Nothing was modified")
      refused.getMessage should not include "DROP MATERIALIZED VIEW"
      refusal = refused.getMessage
    }
    // The statement the refusal names keeps the row the skipped DELETE removed, and the view's policy.
    val remedy = "ALTER MATERIALIZED VIEW \\S+ RESUME INPUTS FROM CURRENT SNAPSHOT".r.findFirstIn(refusal)
    remedy.getOrElse(fail(refusal)) should include(view)
    sql(remedy.get).collect()
    assertMvCorrect(view, oracle)
    meta(view).refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
    meta(view).lastVersion shouldBe mvDataVersion(view)

    sql(create).collect()
    refreshMv(view)
    assertMvCorrect(view, oracle)
  }

  it("resumes at dbt's CREATE IF NOT EXISTS a lost refresh it can neither publish nor restore") {
    val view                       = "slrd_latest"
    val (create, oracle, recorded) = withMergeRewrites(lostChain("slrd", view))
    vacuum(meta(view).location, recorded)

    coldStartWithFreshLocalState()
    sql(create).collect()
    refreshMv(view)
    assertMvCorrect(view, oracle)
    // The REFRESH refused the re-baseline, so it resumed the inputs the CREATE IF NOT EXISTS before it restated.
    entries(view).exists(_.has("resumed")) shouldBe true
    meta(view).refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
    meta(view).lastVersion shouldBe mvDataVersion(view)
  }

  it("refuses a foreign write after lost publication and names a working rebuild for the skip-listed view") {
    val view                       = "slrf_latest"
    val (create, oracle, recorded) = lostChain("slrf", view)
    foreignWrite(meta(view).location, "")
    val live = mvDataVersion(view)

    coldStartWithFreshLocalState()
    val auto   = s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY AUTO"
    val strict = s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT"
    assertUnchangedAfter(view, recorded, live) {
      val refused = intercept[IllegalStateException] {
        sql(create).collect()
        refreshMv(view)
      }
      refused should not be an[OpenIvmInputRebaselineRequiredException]
      val message = refused.getMessage.replace("`", "")
      message should include("state_lag")
      message should include(s"ALTER MATERIALIZED VIEW $view RESUME INPUTS FROM CURRENT SNAPSHOT")
      message should include("compensating for skipped commits")
      message should not include "SET REFRESH POLICY FULL"
    }
    sql(auto).collect()
    refreshMv(view)
    sql(strict).collect()
    assertMvCorrect(view, oracle)
    meta(view).refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
    meta(view).lastVersion shouldBe mvDataVersion(view)
  }

  it("restores and replays a stopped refresh that an earlier release wrote without its intent") {
    val feeds = new Feeds("slri")
    feeds.seed()
    feeds.create(T0)
    entries(feeds.view).map(_.get("accepted_source").asText()).toSet shouldBe Set("snapshot")
    sql(s"DELETE FROM ${feeds.inputs(1)} WHERE id = '${feeds.id(1, 2)}'").collect()
    feeds.refresh(hours(1))
    val recorded = meta(feeds.view).lastVersion

    feeds.append(0, Seq(feeds.row(0, "late", hours(2))))
    sql(s"DELETE FROM ${feeds.inputs(0)} WHERE id = '${feeds.id(0, 3)}'").collect()
    CommandConcurrencyInjection.withoutRefreshIntent {
      EvaluationClock.withFixedClock(hours(3))(losePublication(feeds.view))
    }
    mvDataVersion(feeds.view) should be > recorded

    coldStartWithFreshLocalState()
    feeds.append(1, Seq(feeds.row(1, "next", hours(4))))
    feeds.create(hours(5))
    feeds.refresh(hours(5))
    feeds.check(hours(5))
    commits(feeds.view, recorded).map(_._1) should contain("RESTORE")
    Seq(0, 1).map(feeds.compensated) shouldBe Seq(1L, 1L)
  }
}
