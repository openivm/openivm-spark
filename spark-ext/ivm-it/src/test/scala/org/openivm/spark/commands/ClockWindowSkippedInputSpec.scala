package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, MvCatalog, RefreshTypeCode, RetainedDeltaRows}
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBRegistry, RocksDBCodec}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import scala.jdk.CollectionConverters._

/** A clock-window view over skip-listed inputs in the shape of a staging view over many feeds: a UNION ALL with one
  * branch per input and its own month window, under an hour window and a lookup join. The view keeps no copy of its
  * inputs. Each refresh must equal the query at the instant it recorded over the inputs' accepted rows: every row
  * appended since the last reset, including rows a skipped DELETE or UPDATE removed, and none a skipped commit wrote.
  */
class ClockWindowSkippedInputSpec extends IvmParitySpecBase("clock-window-skipped-input") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaAutoCompactKey                      -> "false",
    FeatureGate.ProfileRefreshKey                        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> "cwsk_landing",
    "spark.sql.session.timeZone"                         -> "UTC"
  )

  private val json    = new ObjectMapper()
  private val hash    = "6a1f0c2e7d3b4a5f8e9d0c1b2a394857"
  private val instant = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val text    = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(ZoneOffset.UTC)
  private val month   = DateTimeFormatter.ofPattern("yyyyMM").withZone(ZoneOffset.UTC)
  private val T0      = Instant.parse("2026-03-05T10:30:00Z")

  private def hours(n: Long): Instant = T0.plusSeconds(n * 3600L)

  // Row k of each input: from a month before the window to hours ahead of the clock, one outside the region filter.
  private val Seeds =
    Seq(-1000L -> "eastus", -400L -> "westus", -150L -> "eastus", -100L -> "brazilsouth", -20L -> "westus") ++
      Seq(-1L -> "eastus", 5L -> "westus")

  private def frozen(query: String, at: Instant): String =
    query.replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${instant.format(at)}'")

  private def messages(failure: Throwable): String =
    Iterator.iterate(failure)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString("\n")

  /** `count` skip-listed per-type inputs and, when `ledgered`, a table of each one's accepted rows. */
  private final class Feeds(p: String, count: Int, ledgered: Boolean = true) {
    val inputs: Seq[String]  = (0 until count).map(i => s"cwsk_landing.${p}_t$i")
    val ledgers: Seq[String] = if (ledgered) (0 until count).map(i => s"${p}_l$i") else inputs
    val dim                  = s"${p}_dim"
    val view                 = s"${p}_staged_events"

    def id(i: Int, k: Int): String = s"${p}_${i}_$k"

    def row(i: Int, id: String, at: Instant, region: String = "eastus", resource: String = "RES/X"): String =
      s"('$id', '${text.format(at)}', '$region', '$resource/$i', '${month.format(at)}')"

    def seed(): Unit = {
      spark.sql("CREATE DATABASE IF NOT EXISTS cwsk_landing")
      sql(s"CREATE TABLE $dim (feed_name STRING) USING DELTA")
      sql(s"INSERT INTO $dim VALUES ${(0 until count by 2).map(i => s"('${p}_t$i')").mkString(", ")}")
      (inputs ++ ledgers).distinct.foreach { table =>
        sql(
          s"CREATE TABLE $table (id STRING, logged_at STRING, region STRING, resource STRING, event_month STRING) " +
            "USING DELTA PARTITIONED BY (event_month)"
        )
      }
      (0 until count).foreach { i =>
        append(i, Seeds.zipWithIndex.map { case ((offset, region), k) => row(i, id(i, k), hours(offset), region) })
      }
    }

    def append(i: Int, rows: Seq[String]): Unit =
      Seq(inputs(i), ledgers(i)).distinct.foreach(t => sql(s"INSERT INTO $t VALUES ${rows.mkString(", ")}"))

    /** A change commit the view skips. Only the input changes: its accepted rows keep what it removed. */
    def skip(statement: String): Unit = sql(statement).collect()

    def body(tables: Seq[String]): String = {
      val months = "s.event_month BETWEEN date_format(CAST(date_sub(to_date(current_timestamp()), 9) AS TIMESTAMP), " +
        "'yyyyMM') AND date_format(current_timestamp(), 'yyyyMM')"
      val branches = tables.zipWithIndex.map { case (table, i) =>
        s"""SELECT '${p}_t$i' AS feed_name, CAST(s.id AS STRING) AS message_id,
           |  TRY_CAST(s.logged_at AS TIMESTAMP) AS event_time, CAST(s.region AS STRING) AS source_region,
           |  CAST(s.resource AS STRING) AS resource_name
           |FROM $table AS s
           |WHERE $months AND s.region IN ('eastus', 'westus')""".stripMargin
      }
      s"""WITH source_rows AS (
         |${branches.mkString("\nUNION ALL\n")}
         |), staged AS (
         |  SELECT r.feed_name, r.message_id, r.event_time, r.source_region,
         |    LOWER(TRIM(r.resource_name)) AS resource_key
         |  FROM source_rows AS r
         |  WHERE r.event_time >= DATE_TRUNC('HOUR', CURRENT_TIMESTAMP()) - INTERVAL 197 HOURS
         |    AND r.event_time <= CURRENT_TIMESTAMP()
         |)
         |SELECT r.feed_name, r.message_id, r.event_time, r.source_region, r.resource_key,
         |  CASE WHEN d.feed_name IS NULL THEN 'unmatched_feed' ELSE 'staged' END AS outcome
         |FROM staged AS r
         |LEFT JOIN $dim AS d ON r.feed_name = d.feed_name""".stripMargin
    }

    def create(at: Instant): Unit = EvaluationClock.withFixedClock(at) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS ${body(inputs)}"
      ).collect()
    }

    def refresh(at: Instant): JsonNode = EvaluationClock.withFixedClock(at) {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      json.readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
    }

    /** The view equals its query over the accepted rows at `at`, and VERIFY replays the refresh from its evidence. */
    def check(at: Instant, evidence: Option[JsonNode] = None): Unit = {
      assertMvCorrect(view, frozen(body(ledgers), at))
      evidence.foreach { e =>
        e.get("evaluation_clock").get("micros").asLong() shouldBe DateTimeUtils.instantToMicros(at)
        val refreshId = e.get("refresh_id").asText()
        val actual    = RefreshEvidence.actual(spark, view, refreshId)
        val columns   = actual.columns.toSeq
        val replayed  = RefreshEvidence.expected(spark, view, refreshId).select(columns.head, columns.tail: _*)
        replayed.exceptAll(actual).count() shouldBe 0L
        actual.exceptAll(replayed).count() shouldBe 0L
      }
    }

    def refreshAndCheck(at: Instant): Unit = check(at, Some(refresh(at)))

    /** The recorded cut entry of each skip-listed input. */
    def entries: Seq[JsonNode] = {
      val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
      json
        .readTree(meta.properties(DeltaSourcePolicy.Property))
        .get("sources")
        .elements()
        .asScala
        .filter(_.get("skip_change_commits").asBoolean())
        .toVector
    }

    def entry(i: Int): JsonNode = entries.find(_.get("name").asText().endsWith(s"${p}_t$i")).get

    def compensated(i: Int): Long = Option(entry(i).get("compensation")).fold(0L)(_.get("rows").asLong())

    /** The tables of input `i`'s compensation generations, oldest first. */
    def generations(i: Int): Seq[(String, String)] =
      Option(entry(i).get("compensation")).toSeq
        .flatMap(c => Option(c.get("generations")).fold(Seq(c))(_.elements().asScala.toSeq))
        .map(g => g.get("path").asText() -> g.get("table_id").asText())

    /** Blocks of copied input rows the view's state holds. */
    def copies: Int = {
      val name = MvCommandHelper.metaName(MvCatalog.lookup(spark, TableIdentifier(view)).get.name)
      val db   = OpenIvmRocksDBRegistry.getOrOpen(spark, RetainedDeltaRows.statePath(spark, name), Seq.empty)
      db.prefixScan("default", RocksDBCodec.utf8("accepted_input:v1:")).size
    }
  }

  private def strategy(view: String): String =
    MvCatalog.lookup(spark, TableIdentifier(view)).get.refreshTypeName

  it("keeps no copy of 56 skip-listed inputs and stays exact as the clock advances") {
    val feeds = new Feeds("cwsk_fleet", 56, ledgered = false)
    feeds.seed()
    val explained = EvaluationClock.withFixedClock(T0) {
      json.readTree(
        sql(
          s"EXPLAIN CREATE MATERIALIZED VIEW ${feeds.view}_plan REFRESH POLICY INCREMENTAL STRICT AS " +
            feeds.body(feeds.inputs)
        ).head().getString(0)
      )
    }
    explained.get("clock_window").get("strategy").asText() shouldBe RefreshTypeCode.ClockWindowRecomputeName
    val declared = explained.get("delta_inputs").get("inputs").elements().asScala.toVector
    declared.filter(_.get("skip_change_commits").asBoolean()).map(_.get("accepted_source").asText()).toSet shouldBe
      Set("snapshot")

    feeds.create(T0)
    strategy(feeds.view) shouldBe RefreshTypeCode.ClockWindowRecomputeName
    feeds.entries.size shouldBe 56
    feeds.entries.foreach { entry =>
      entry.get("accepted_source").asText() shouldBe "snapshot"
      entry.has("history_id") shouldBe false
      entry.has("compensation") shouldBe false
    }
    feeds.copies shouldBe 0
    feeds.check(T0)

    feeds.append(3, Seq(feeds.row(3, "late", hours(-30)), feeds.row(3, "next", hours(1))))
    feeds.append(40, Seq(feeds.row(40, "ahead", hours(30), "westus")))
    feeds.refreshAndCheck(hours(2))
    feeds.refreshAndCheck(hours(48))
    // The window has passed every seeded row.
    feeds.refreshAndCheck(hours(9L * 24L))
    feeds.entries.exists(_.has("compensation")) shouldBe false
    feeds.copies shouldBe 0
  }

  it("keeps the rows a skipped DELETE removed while the window can select them") {
    // One generation, which each refresh that skips a commit replaces.
    spark.conf.set(FeatureGate.CompensationGenerationsKey, "1")
    try {
      val feeds = new Feeds("cwsk_del", 3)
      feeds.seed()
      feeds.create(T0)
      feeds.skip(s"DELETE FROM ${feeds.inputs(1)} WHERE id IN ('${feeds.id(1, 4)}', '${feeds.id(1, 5)}')")
      feeds.refreshAndCheck(hours(1))
      feeds.compensated(1) shouldBe 2L
      feeds.compensated(0) shouldBe 0L
      feeds.copies shouldBe 0

      feeds.append(1, Seq(feeds.row(1, "fresh", hours(3))))
      feeds.refreshAndCheck(hours(4))
      feeds.compensated(1) shouldBe 2L
      val root = new Path(feeds.entry(1).get("compensation").get("path").asText()).getParent
      val fs   = root.getFileSystem(spark.sessionState.newHadoopConf())
      def generations: Set[String] =
        if (fs.exists(root)) fs.listStatus(root).filter(_.isDirectory).map(_.getPath.getName).toSet else Set.empty
      feeds.skip(s"DELETE FROM ${feeds.inputs(1)} WHERE id = '${feeds.id(1, 6)}'")
      feeds.refreshAndCheck(hours(6))
      feeds.compensated(1) shouldBe 3L
      def named: String = new Path(feeds.entry(1).get("compensation").get("path").asText()).getName
      val before        = generations
      (before - named) should not be empty
      feeds.refreshAndCheck(hours(7))
      // Generations its cut no longer names stay for the retention: state restored from before that cut reads them.
      generations should contain allElementsOf before
      spark.conf.set(FeatureGate.CompensationRetentionKey, "0")
      try {
        feeds.refreshAndCheck(hours(8))
        // A refresh keeps only the generation its recorded cut names, once a publication covered the others.
        generations shouldBe Set(named)
        // Once the window, less the floor margin, passes them, no later refresh can select them.
        feeds.refreshAndCheck(hours(12L * 24L))
        feeds.compensated(1) shouldBe 0L
        feeds.refreshAndCheck(hours(12L * 24L + 1L))
        feeds.refreshAndCheck(hours(12L * 24L + 2L))
        generations shouldBe empty
      } finally spark.conf.unset(FeatureGate.CompensationRetentionKey)
    } finally spark.conf.unset(FeatureGate.CompensationGenerationsKey)
  }

  it("adds each refresh's skipped rows as a generation and nets them as one once a skipped commit adds rows") {
    val feeds = new Feeds("cwsk_gen", 2)
    feeds.seed()
    feeds.create(T0)
    feeds.skip(s"DELETE FROM ${feeds.inputs(1)} WHERE id = '${feeds.id(1, 4)}'")
    feeds.refreshAndCheck(hours(1))
    val first = feeds.generations(1)
    first.size shouldBe 1
    feeds.skip(s"DELETE FROM ${feeds.inputs(1)} WHERE id = '${feeds.id(1, 5)}'")
    feeds.refreshAndCheck(hours(2))
    feeds.generations(1).size shouldBe 2
    feeds.generations(1).head shouldBe first.head
    feeds.compensated(1) shouldBe 2L
    val both = feeds.generations(1)
    feeds.append(1, Seq(feeds.row(1, "fresh", hours(3))))
    feeds.refreshAndCheck(hours(3))
    feeds.generations(1) shouldBe both

    // A skipped UPDATE writes rows a later skipped commit can remove again, so the compensation nets as one.
    feeds.skip(s"UPDATE ${feeds.inputs(1)} SET resource = 'RES/CHANGED' WHERE id = '${feeds.id(1, 6)}'")
    feeds.refreshAndCheck(hours(4))
    feeds.generations(1).size shouldBe 1
    feeds.skip(s"DELETE FROM ${feeds.inputs(1)} WHERE id = '${feeds.id(1, 6)}'")
    feeds.refreshAndCheck(hours(5))
    feeds.generations(1).size shouldBe 1
  }

  it("merges the two adjacent generations with the fewest rows past the configured count, staying exact") {
    spark.conf.set(FeatureGate.CompensationGenerationsKey, "2")
    try {
      val feeds = new Feeds("cwsk_merge", 2)
      feeds.seed()
      feeds.create(T0)
      feeds.skip(s"DELETE FROM ${feeds.inputs(0)} WHERE id IN ('${feeds.id(0, 2)}', '${feeds.id(0, 4)}')")
      feeds.refreshAndCheck(hours(1))
      val oldest = feeds.generations(0)
      Seq(5, 6).zipWithIndex.foreach { case (k, n) =>
        feeds.skip(s"DELETE FROM ${feeds.inputs(0)} WHERE id = '${feeds.id(0, k)}'")
        feeds.refreshAndCheck(hours(2L + n))
      }
      // Of 2, 1 and 1 rows, the two newer generations merge, and the oldest stays as it was written.
      feeds.generations(0).size shouldBe 2
      feeds.generations(0).head shouldBe oldest.head
      feeds.compensated(0) shouldBe 4L
    } finally spark.conf.unset(FeatureGate.CompensationGenerationsKey)
  }

  it("drops a generation whole once the window passed all of its rows, and keeps the others as written") {
    val feeds = new Feeds("cwsk_pass", 2)
    feeds.seed()
    feeds.create(T0)
    feeds.skip(s"DELETE FROM ${feeds.inputs(0)} WHERE id = '${feeds.id(0, 2)}'")
    feeds.refreshAndCheck(hours(1))
    feeds.skip(s"DELETE FROM ${feeds.inputs(0)} WHERE id = '${feeds.id(0, 5)}'")
    feeds.refreshAndCheck(hours(2))
    feeds.generations(0).size shouldBe 2
    val newest = feeds.generations(0).last
    // The floor has passed the first generation's row, from 150 hours before the view was created.
    feeds.refreshAndCheck(hours(100))
    feeds.generations(0) shouldBe Seq(newest)
    feeds.compensated(0) shouldBe 1L
  }

  it("refuses a clock too far behind the floor its compensation was pruned at, before anything advances") {
    val feeds = new Feeds("cwsk_back", 2)
    feeds.seed()
    feeds.create(T0)
    feeds.skip(s"DELETE FROM ${feeds.inputs(0)} WHERE id = '${feeds.id(0, 5)}'")
    feeds.refreshAndCheck(hours(48))
    feeds.entry(0).get("compensation_floor_micros").asLong() shouldBe DateTimeUtils.instantToMicros(hours(0))
    val before = (feeds.entries.map(_.toString), mvDataVersion(feeds.view))
    // The rows the compensation dropped below hours(0) are gone, so a clock under a day past it can select them.
    messages(intercept[Exception](feeds.refresh(hours(23)))) should include(RetainedFloor.ClockRegression)
    (feeds.entries.map(_.toString), mvDataVersion(feeds.view)) shouldBe before
    feeds.refreshAndCheck(hours(24))
  }

  it("shows the rows a skipped UPDATE replaced and hides the rows it wrote") {
    val feeds = new Feeds("cwsk_upd", 2)
    feeds.seed()
    feeds.create(T0)
    feeds.skip(
      s"UPDATE ${feeds.inputs(0)} SET resource = 'RES/CHANGED' WHERE id IN ('${feeds.id(0, 4)}', '${feeds.id(0, 5)}')"
    )
    feeds.skip(s"UPDATE ${feeds.inputs(0)} SET region = 'brazilsouth' WHERE id = '${feeds.id(0, 2)}'")
    feeds.refreshAndCheck(hours(2))
    feeds.compensated(0) should be > 0L
    feeds.refreshAndCheck(hours(30))
  }

  it("leaves nothing behind for skipped DELETEs of rows the window has passed") {
    val feeds = new Feeds("cwsk_ret", 2)
    feeds.seed()
    feeds.create(T0)
    feeds.skip(s"DELETE FROM ${feeds.inputs(0)} WHERE event_month < '${month.format(hours(-400))}'")
    feeds.skip(s"DELETE FROM ${feeds.inputs(1)} WHERE id = '${feeds.id(1, 1)}'")
    feeds.refreshAndCheck(hours(1))
    feeds.entries.exists(_.has("compensation")) shouldBe false
  }

  it("restarts at a whole-table overwrite of a skip-listed input") {
    val feeds = new Feeds("cwsk_over", 2)
    feeds.seed()
    feeds.create(T0)
    feeds.skip(s"DELETE FROM ${feeds.inputs(1)} WHERE id = '${feeds.id(1, 5)}'")
    feeds.refreshAndCheck(hours(1))
    feeds.compensated(1) shouldBe 1L
    val replacement = Seq(feeds.row(1, "reset_a", hours(-2)), feeds.row(1, "reset_b", hours(-60), "westus"))
    Seq(feeds.inputs(1), feeds.ledgers(1)).foreach { table =>
      sql(s"INSERT OVERWRITE TABLE $table VALUES ${replacement.mkString(", ")}").collect()
    }
    feeds.refreshAndCheck(hours(2))
    feeds.compensated(1) shouldBe 0L
  }

  it("removes its compensation with the view and fails closed once VACUUM removed a skipped commit's files") {
    val feeds = new Feeds("cwsk_drop", 2)
    feeds.seed()
    feeds.create(T0)
    feeds.skip(s"DELETE FROM ${feeds.inputs(0)} WHERE id = '${feeds.id(0, 4)}'")
    feeds.refreshAndCheck(hours(1))
    val stored = new Path(feeds.entry(0).get("compensation").get("path").asText())
    val fs     = stored.getFileSystem(spark.sessionState.newHadoopConf())
    fs.exists(stored) shouldBe true
    sql(s"DROP MATERIALIZED VIEW ${feeds.view}").collect()
    fs.exists(stored.getParent) shouldBe false

    // A new view accepts its inputs as they are now, without the row the first view's skipped DELETE kept.
    sql(s"DELETE FROM ${feeds.ledgers(0)} WHERE id = '${feeds.id(0, 4)}'").collect()
    feeds.create(hours(1))
    feeds.skip(s"DELETE FROM ${feeds.inputs(1)} WHERE id = '${feeds.id(1, 5)}'")
    val vacuum = spark.newSession()
    vacuum.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    vacuum.sql(s"VACUUM ${feeds.inputs(1)} RETAIN 0 HOURS").collect()
    // A deletion vector keeps the deleted row's file; a rewrite leaves only VACUUM's copy of it gone.
    val vectors = spark.conf.getOption("spark.databricks.delta.properties.defaults.enableDeletionVectors")
    if (vectors.contains("true")) feeds.refreshAndCheck(hours(2))
    else messages(intercept[Exception](feeds.refresh(hours(2)))) should include("Delta input history is unavailable")
  }
}
