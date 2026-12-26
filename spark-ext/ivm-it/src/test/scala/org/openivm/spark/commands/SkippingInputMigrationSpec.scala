package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, MvCatalog, RetainedDeltaRows}
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBRegistry, RocksDBCodec}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import scala.jdk.CollectionConverters._

/** A view created with a copy of a skipping input in its state (`retainedCopy`) moves to reading the input's snapshot
  * at its next refresh, exactly: the rows the copy holds and the snapshot lacks become its compensation, and that
  * refresh removes the copy from the state it synchronizes once its cut is committed (#510). A floor drops compensation
  * rows at the rising floor its clock allows (#509).
  */
class SkippingInputMigrationSpec extends IvmParitySpecBase("skipping-input-migration") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaAutoCompactKey                      -> "false",
    FeatureGate.ProfileRefreshKey                        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> "sim_landing",
    "spark.sql.session.timeZone"                         -> "UTC"
  )

  private val json = new ObjectMapper()
  private val hash = "4d2c8e6a0f1b3d5c7e9a2b4c6d8e0f13"
  private val day  = DateTimeFormatter.ofPattern("yyyyMMdd").withZone(ZoneOffset.UTC)
  private val date = DateTimeFormatter.ofPattern("yyyy-MM-dd").withZone(ZoneOffset.UTC)
  // Days well before the actual time, which caps how far a floor may rise.
  private val T0 = Instant.parse("2026-03-05T12:00:00Z")

  private def days(n: Long): Instant = T0.plusSeconds(n * 86400L)

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.sql("CREATE DATABASE IF NOT EXISTS sim_landing")
    ()
  }

  private def messages(failure: Throwable): String =
    Iterator.iterate(failure)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString("\n")

  /** A skip-listed input and its ledger of accepted rows. */
  private final class Feed(name: String, columns: String) {
    val input  = s"sim_landing.$name"
    val ledger = s"${name}_ledger"
    Seq(input, ledger).foreach(table => sql(s"CREATE TABLE $table ($columns) USING DELTA"))

    def append(rows: Seq[String]): Unit =
      Seq(input, ledger).foreach(table => sql(s"INSERT INTO $table VALUES ${rows.mkString(", ")}"))

    /** A change commit the view skips: its readers keep what it removed and never see what it wrote. */
    def skip(statement: String): Unit = sql(statement.replace("$input", input)).collect()
  }

  private def create(view: String, query: String, at: Instant = Instant.now(), copy: Boolean = false): Unit = {
    if (copy) spark.conf.set(FeatureGate.RetainedCopyEnabledKey, "true")
    try
      EvaluationClock.withFixedClock(at) {
        sql(
          s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
            s"REFRESH POLICY INCREMENTAL STRICT AS $query"
        ).collect()
      }
    finally spark.conf.unset(FeatureGate.RetainedCopyEnabledKey)
  }

  private def refresh(view: String, at: Instant = Instant.now()): Row = EvaluationClock.withFixedClock(at) {
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
  }

  private def cut(view: String): JsonNode =
    json.readTree(MvCatalog.lookup(spark, TableIdentifier(view)).get.properties(DeltaSourcePolicy.Property))

  private def entry(view: String): JsonNode =
    cut(view).get("sources").elements().asScala.find(_.get("skip_change_commits").asBoolean()).get

  private def compensated(view: String): Long = Option(entry(view).get("compensation")).fold(0L)(_.get("rows").asLong())

  private def statePath(view: String): String =
    RetainedDeltaRows.statePath(
      spark,
      MvCommandHelper.metaName(MvCatalog.lookup(spark, TableIdentifier(view)).get.name)
    )

  /** Keys of copied input rows the view's synchronized state holds. */
  private def copies(view: String): Int = {
    val db = OpenIvmRocksDBRegistry.getOrOpen(spark, statePath(view), Seq.empty)
    db.prefixScan("default", RocksDBCodec.utf8("accepted_input:v1:")).size
  }

  /** Bytes of the files the view's state synchronizes. */
  private def stateBytes(view: String): Long = {
    def size(file: File): Long =
      if (file.isDirectory) Option(file.listFiles()).toSeq.flatten.map(size).sum else file.length()
    size(new File(statePath(view)))
  }

  private def checked(view: String, query: String, feed: Feed, at: Option[Instant] = None): Unit =
    assertMvCorrect(
      view,
      at.fold(query)(clock => query.replace("current_date()", s"DATE '${date.format(clock)}'"))
        .replace(feed.input, feed.ledger)
    )

  it("moves a projection and a latest-per-key view off their copies exactly, then retires the copies") {
    val feed = new Feed("sim_obs", "id BIGINT, k STRING, ts BIGINT, v STRING")
    // Hashes keep the copies from compressing away, so retiring them visibly shrinks the state.
    Seq(feed.input, feed.ledger).foreach { table =>
      sql(s"INSERT INTO $table SELECT id, concat('k', id % 6), id, sha2(CAST(id AS STRING), 512) FROM range(1, 20001)")
    }
    val views = Map(
      "sim_obs_proj" -> s"SELECT id, k, v FROM ${feed.input} WHERE v <> 'hidden'",
      "sim_obs_latest" -> (s"SELECT k, id, ts, v FROM (SELECT k, id, ts, v, ROW_NUMBER() OVER (PARTITION BY k " +
        s"ORDER BY ts DESC, id DESC, v) AS rn FROM ${feed.input}) t WHERE rn = 1")
    )
    views.foreach { case (view, query) => create(view, query, copy = true) }
    views.keys.foreach { view =>
      entry(view).has("history_id") shouldBe true
      copies(view) should be > 0
    }
    // The copies keep the rows a skipped DELETE removed, including each key's latest.
    feed.skip("DELETE FROM $input WHERE id IN (2, 19999, 20000)")
    feed.append((20001 to 20004).map(i => s"($i, 'k${i % 3}', ${i - 30000}, 'v$i')"))
    val before = views.keys.map(view => view -> stateBytes(view)).toMap

    views.foreach { case (view, query) =>
      refresh(view).getString(5) shouldBe "incremental_executed"
      entry(view).get("accepted_source").asText() shouldBe "snapshot_feed"
      entry(view).has("history_id") shouldBe false
      compensated(view) shouldBe 3L
      checked(view, query, feed)
    }
    feed.append(Seq("(45, 'k1', 99, 'v45')"))
    views.foreach { case (view, query) =>
      refresh(view)
      copies(view) shouldBe 0
      stateBytes(view) should be < before(view)
      checked(view, query, feed)
    }
  }

  it("keeps a migrated copy's frozen floor, and refuses a clock behind it typed before anything advances") {
    val feed   = new Feed("sim_floor", "id BIGINT, v STRING, ymd STRING")
    val window = "ymd >= date_format(date_sub(current_date(), 7), 'yyyyMMdd')"
    val query  = s"SELECT id, v, ymd FROM ${feed.input} WHERE $window"
    feed.append((0 to 12).map(back => s"($back, 'v$back', '${day.format(days(-back.toLong))}')"))
    create("sim_floor_mv", query, days(0), copy = true)
    entry("sim_floor_mv").has("retained_floor") shouldBe true
    feed.skip(s"DELETE FROM $$input WHERE id = 3")
    feed.append(Seq(s"(20, 'v20', '${day.format(days(1))}')"))
    refresh("sim_floor_mv", days(1))
    entry("sim_floor_mv").get("accepted_source").asText() shouldBe "snapshot_feed"
    entry("sim_floor_mv").has("retained_floor") shouldBe true
    checked("sim_floor_mv", query, feed, Some(days(1)))

    val before = (cut("sim_floor_mv").toString, mvDataVersion("sim_floor_mv"))
    messages(intercept[Exception](refresh("sim_floor_mv", days(-3)))) should include(RetainedFloor.ClockRegression)
    (cut("sim_floor_mv").toString, mvDataVersion("sim_floor_mv")) shouldBe before
    refresh("sim_floor_mv", days(2))
    checked("sim_floor_mv", query, feed, Some(days(2)))
  }

  it("drops a floored input's compensation rows once its rising floor passes them") {
    val feed   = new Feed("sim_rise", "id BIGINT, v STRING, ymd STRING")
    val window = "ymd >= date_format(date_sub(current_date(), 7), 'yyyyMMdd')"
    val query  = s"SELECT id, v, ymd FROM ${feed.input} WHERE $window"
    feed.append((0 to 10).map(back => s"($back, 'v$back', '${day.format(days(-back.toLong))}')"))
    create("sim_rise_mv", query, days(0))
    entry("sim_rise_mv").get("accepted_source").asText() shouldBe "snapshot_feed"
    // A producer's retention DELETE the view skips: it keeps the rows its window still selects.
    feed.skip(s"DELETE FROM $$input WHERE ymd < '${day.format(days(-3))}'")
    refresh("sim_rise_mv", days(1))
    checked("sim_rise_mv", query, feed, Some(days(1)))
    compensated("sim_rise_mv") should be > 0L
    feed.append(Seq(s"(30, 'v30', '${day.format(days(12))}')"))
    refresh("sim_rise_mv", days(12))
    checked("sim_rise_mv", query, feed, Some(days(12)))
    refresh("sim_rise_mv", days(14))
    compensated("sim_rise_mv") shouldBe 0L
    entry("sim_rise_mv").get("compensation_floor_micros").asLong() should be > 0L
    checked("sim_rise_mv", query, feed, Some(days(14)))
  }
}
