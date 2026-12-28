package org.openivm.spark.common.rocksdb

import java.io.File
import java.time.{Instant, LocalDate, ZoneOffset}
import java.time.format.DateTimeFormatter

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.{FileUtil, Path}
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.commands.{
  CommandConcurrencyInjection,
  EvaluationClock,
  MaterializedViewLifecycle,
  RefreshEvidence
}
import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, MvCatalog, RetainedDeltaRows}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.concurrent.duration._

/** A raised floor and its pruned chain survive state sync: a new driver resumes from the floor, a generation older
  * than the view's table recovers exactly, and a refresh stopped before it published, before or after it deleted the
  * copy it replaced, recovers exactly.
  */
class RetainedFloorRestoreSpec extends IvmParitySpecBase("retained-floor-restore") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.DeltaAutoCompactKey      -> "false",
    FeatureGate.ProfileRefreshKey        -> "true",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val json    = new ObjectMapper()
  private val options = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
  private val day0    = LocalDate.now(ZoneOffset.UTC).minusDays(60)
  private def remote  = new File(warehouseDir, "state-sync-remote")

  private def ymd(day: LocalDate): String           = day.format(DateTimeFormatter.BASIC_ISO_DATE)
  private def noon(day: LocalDate): Instant         = day.atTime(12, 0).toInstant(ZoneOffset.UTC)
  private def window(at: String = "current_date()") = s"ymd >= date_format(date_sub($at, 7), 'yyyyMMdd')"

  private def idle(): Unit = {
    val deadline = 30.seconds.fromNow
    while (!OpenIvmStateSync.allBackupStatesIdleForTesting && deadline.hasTimeLeft()) Thread.sleep(20L)
    OpenIvmStateSync.allBackupStatesIdleForTesting shouldBe true
  }

  private def copy(from: File, to: File): Unit = {
    val conf = spark.sessionState.newHadoopConf()
    val fs   = new Path(from.toURI).getFileSystem(conf)
    deleteDir(to)
    FileUtil.copy(fs, new Path(from.toURI), fs, new Path(to.toURI), false, conf) shouldBe true
  }

  /** The published state, as it stands now. */
  private def image(name: String): File = {
    idle()
    val saved = new File(warehouseDir, name)
    copy(remote, saved)
    saved
  }

  /** Each file of the published generations, with its size: not the writer lease, which renews on its own. */
  private def published: Set[(String, Long)] = {
    idle()
    def walk(file: File, at: String): Seq[(String, Long)] =
      if (file.isDirectory) Option(file.listFiles()).toSeq.flatten.flatMap(f => walk(f, s"$at/${f.getName}"))
      else Seq(at -> file.length())
    val generations = Seq("commits", "snapshots").map(folder => s"/.openivm-state-sync/$folder/")
    val files       = walk(remote, "").filter { case (at, _) => generations.exists(at.contains) }.toSet
    files should not be empty
    files
  }

  /** A new driver: no local state, and `published` as the newest generation. */
  private def restore(published: File): Unit = {
    idle()
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(warehouseDir, "_openivm"))
    OpenIvmStateSync.resetForTesting()
    if (published != remote) copy(published, remote)
    OpenIvmStateSync.maybeRestore(spark)
  }

  /** An input that reads a MAP column, so it keeps a retained chain, and a view over its last seven days. */
  private final class Input(prefix: String) {
    val src          = s"${prefix}_src"
    val mv           = s"${prefix}_mv"
    private val hash = "%032x".format(prefix.hashCode.toLong & 0xffffffffL)
    private var next = 0L
    spark.sql(s"CREATE TABLE $src (id BIGINT, attrs MAP<STRING, STRING>, ymd STRING) USING DELTA PARTITIONED BY (ymd)")

    def append(day: LocalDate): Unit = {
      next += 1
      spark.sql(s"INSERT INTO $src SELECT $next, map('k', 'v$next'), '${ymd(day)}'").collect()
      ()
    }

    def create(at: LocalDate, ifNotExists: Boolean = false): Unit = EvaluationClock.withFixedClock(noon(at)) {
      val guard = if (ifNotExists) "IF NOT EXISTS " else ""
      sql(
        s"CREATE MATERIALIZED VIEW $guard$mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS SELECT id, attrs['k'] AS k, ymd FROM $src $options WHERE ${window()}"
      ).collect()
    }

    def refreshAt(day: LocalDate): Row = EvaluationClock.withFixedClock(noon(day)) {
      sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
    }

    def explicit(day: LocalDate): Unit = EvaluationClock.withFixedClock(noon(day)) {
      sql(s"REFRESH MATERIALIZED VIEW $mv").collect()
      ()
    }

    def record: String = MvCatalog.lookup(spark, TableIdentifier(mv)).get.properties(DeltaSourcePolicy.Property)

    /** Appends a row for `day` and refreshes at its noon. */
    def advance(day: LocalDate): Row = {
      append(day)
      refreshAt(day)
    }

    def floor: JsonNode =
      json
        .readTree(MvCatalog.lookup(spark, TableIdentifier(mv)).get.properties(DeltaSourcePolicy.Property))
        .get("sources")
        .get(0)
        .get("retained_floor")

    def raised(receipt: Row): JsonNode =
      json
        .readTree(RefreshEvidence.evidence(spark, mv, receipt.getString(4)))
        .get("sources")
        .get(0)
        .get("retained_floor_raised")

    def segments: Set[String] = {
      val id   = MvCatalog.lookup(spark, TableIdentifier(mv)).get.name
      val name = id.database.fold(id.table)(db => s"$db.${id.table}")
      val db   = OpenIvmRocksDBRegistry.getOrOpen(spark, RetainedDeltaRows.statePath(spark, name), Seq.empty)
      db.prefixScan("default", RocksDBCodec.utf8("accepted_input:v1:"))
        .map { case (key, _) => RocksDBCodec.fromUtf8(key).split(":", 4)(2) }
        .toSet
    }

    // No skipped commit: the input holds every row the view accepted.
    def check(day: LocalDate): Unit =
      assertMvCorrect(mv, s"SELECT id, attrs['k'] AS k, ymd FROM $src WHERE ${window(s"DATE '$day'")}")
  }

  it("resumes from the raised floor on a new driver, and CREATE IF NOT EXISTS keeps it") {
    val input = new Input("rfrs_new")
    (0 to 12).foreach(back => input.append(day0.minusDays(back.toLong)))
    input.create(day0)
    (1 to 3).foreach(d => input.advance(day0.plusDays(d.toLong)))
    val floor = input.floor
    floor.get("raised").asBoolean() shouldBe true
    val kept = input.segments
    kept.size shouldBe 1

    restore(remote)
    input.floor shouldBe floor
    input.segments shouldBe kept
    input.create(day0.plusDays(3), ifNotExists = true)
    input.floor shouldBe floor
    // The floor rises again once a quarter of the rows held fall below it, three days later.
    val raised = (4 to 6).map(d => day0.plusDays(d.toLong)).map { day =>
      val receipt = input.advance(day)
      receipt.getString(5) shouldBe "incremental_executed"
      input.check(day)
      Option(input.raised(receipt))
    }
    raised.init.flatten shouldBe empty
    raised.last.get.get("from_instant").asText() shouldBe floor.get("instant").asText()
    input.segments.size shouldBe 1
  }

  it("recovers exactly from a generation older than a pruning refresh's commit, and from the newest one") {
    // Two views take the same days: one continues from the older generation, the other from the newest.
    val (older, newer) = (new Input("rfrs_old"), new Input("rfrs_cur"))
    Seq(older, newer).foreach { input =>
      (0 to 12).foreach(back => input.append(day0.minusDays(back.toLong)))
      input.create(day0)
      (1 to 2).foreach(d => input.advance(day0.plusDays(d.toLong)))
    }
    val before = image("rfrs_before")
    Seq(older, newer).foreach(input => input.raised(input.advance(day0.plusDays(3))) should not be null)
    val newest = image("rfrs_newest")

    // The older generation still holds the chain its cut names, but the view's own refresh moved its table past it.
    // The stopped-refresh recovery restores that refresh from the older chain, so the view loses no row.
    restore(before)
    older.append(day0.plusDays(4))
    older.refreshAt(day0.plusDays(4))
    older.check(day0.plusDays(4))

    restore(newest)
    newer.append(day0.plusDays(4))
    newer.refreshAt(day0.plusDays(4))
    newer.check(day0.plusDays(4))
  }

  it("recovers exactly from a refresh stopped after it raised the floor, before it published") {
    val input = new Input("rfrs_stop")
    (0 to 12).foreach(back => input.append(day0.minusDays(back.toLong)))
    input.create(day0)
    (1 to 2).foreach(d => input.advance(day0.plusDays(d.toLong)))
    val replaced = input.segments
    input.append(day0.plusDays(3))
    val failed = intercept[IllegalStateException] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize(
        throw new IllegalStateException("injected publication failure")
      ) {
        input.refreshAt(day0.plusDays(3))
      }
    }
    failed.getMessage should include("injected publication failure")
    val written = mvDataVersion(input.mv)
    OpenIvmRocksDBRegistry.closeAll()

    input.refreshAt(day0.plusDays(3)).getString(5) shouldBe "incremental_executed"
    mvDataVersion(input.mv) shouldBe written
    input.check(day0.plusDays(3))
    input.floor.get("instant").asText() shouldBe noon(day0.plusDays(1)).toString
    (input.segments intersect replaced) shouldBe empty
    input.segments.size shouldBe 1
  }

  it("recovers exactly from a refresh stopped after it deleted the copy it replaced, before it published") {
    val input = new Input("rfrs_kill")
    (0 to 12).foreach(back => input.append(day0.minusDays(back.toLong)))
    input.create(day0)
    (1 to 2).foreach(d => input.advance(day0.plusDays(d.toLong)))
    val replaced = input.segments
    val before   = published
    input.append(day0.plusDays(3))
    val failed = intercept[IllegalStateException] {
      CommandConcurrencyInjection.withAfterRetainedRetire(throw new IllegalStateException("injected stop")) {
        input.refreshAt(day0.plusDays(3))
      }
    }
    failed.getMessage should include("injected stop")
    // The refresh committed its raised floor and deleted the copy it replaced, but published nothing.
    input.floor.get("instant").asText() shouldBe noon(day0.plusDays(1)).toString
    (input.segments intersect replaced) shouldBe empty
    input.segments.size shouldBe 1
    published shouldBe before
    val written = mvDataVersion(input.mv)
    input.check(day0.plusDays(3))

    // A retry finds nothing left to do and publishes; a new driver resumes from what it published.
    input.refreshAt(day0.plusDays(3)).getString(5) shouldBe "no_pending_deltas"
    mvDataVersion(input.mv) shouldBe written
    published should not be before
    restore(remote)
    input.segments.size shouldBe 1
    input.advance(day0.plusDays(4)).getString(5) shouldBe "incremental_executed"
    input.check(day0.plusDays(4))
  }

  private def unpublishedRaise(prefix: String, append: Boolean): Input = {
    val input = new Input(prefix)
    (0 to 12).foreach(back => input.append(day0.minusDays(back.toLong)))
    input.create(day0)
    (1 to 2).foreach(d => input.advance(day0.plusDays(d.toLong)))
    sql(s"ALTER MATERIALIZED VIEW ${input.mv} SET REFRESH POLICY AUTO").collect()
    val before = image(s"${prefix}_before")
    if (append) input.append(day0.plusDays(3))
    input.refreshAt(day0.plusDays(3))
    input.floor.get("raised").asBoolean() shouldBe true
    restore(before)
    input
  }

  it("keeps the old cut on an early retry and recovers the raised copy on an explicit refresh") {
    val input   = unpublishedRaise("rfrs_retry", append = false)
    val record  = input.record
    val written = mvDataVersion(input.mv)
    intercept[Exception](input.explicit(day0.minusDays(7)))
    (input.record, mvDataVersion(input.mv)) shouldBe ((record, written))
    input.explicit(day0.plusDays(4))
    input.check(day0.plusDays(4))
  }

  it("recovers a lost floor raise including the rows accepted by that refresh") {
    val input = unpublishedRaise("rfrs_added", append = true)
    input.explicit(day0.plusDays(4))
    input.check(day0.plusDays(4))
  }

  it("refuses to reconstruct a lost floor raise without its published predecessor") {
    val input = unpublishedRaise("rfrs_missing", append = false)
    val cut   = input.record
    val head  = json.readTree(cut).get("sources").get(0).get("history_id").asText()
    val id    = MvCatalog.lookup(spark, TableIdentifier(input.mv)).get.name
    RetainedDeltaRows.discard(spark, id.database.fold(id.table)(db => s"$db.${id.table}"), head)
    val written = mvDataVersion(input.mv)
    intercept[Exception](input.explicit(day0.plusDays(4)))
    (input.record, mvDataVersion(input.mv)) shouldBe ((cut, written))
  }
}
