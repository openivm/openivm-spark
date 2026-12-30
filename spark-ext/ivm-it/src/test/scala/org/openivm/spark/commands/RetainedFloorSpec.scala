package org.openivm.spark.commands

import java.io.File
import java.time.{Instant, LocalDate, LocalTime, ZoneId, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart, SparkListenerTaskEnd}
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, MvCatalog, PathInputs}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable
import scala.jdk.CollectionConverters._

/** A skipping input bounded from below by the clock retains only the rows a later evaluation can select. */
class RetainedFloorSpec extends IvmParitySpecBase("retained-floor") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaAutoCompactKey      -> "false",
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    // These cases capture copies of their inputs, which a frozen floor bounds.
    FeatureGate.RetainedCopyEnabledKey -> "true",
    // Keep the CREATE clock near local noon, so the floor falls two days before today.
    "spark.sql.session.timeZone" -> ZoneOffset.ofHours(12 - LocalTime.now(ZoneOffset.UTC).getHour).getId
  )

  private val json    = new ObjectMapper()
  private val options = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
  private def window(days: Int, at: String = "current_date()") =
    s"ymd >= date_format(date_sub($at, $days), 'yyyyMMdd') AND team IN ('a', 'b')"

  private lazy val zone: ZoneId             = ZoneId.of(spark.conf.get("spark.sql.session.timeZone"))
  private lazy val today: LocalDate         = spark.sql("SELECT current_date()").head().getDate(0).toLocalDate
  private def ymd(day: LocalDate): String   = day.format(DateTimeFormatter.BASIC_ISO_DATE)
  private def noon(day: LocalDate): Instant = day.atTime(12, 0).atZone(zone).toInstant
  // A CREATE at today's clock freezes its floor two days earlier.
  private lazy val floorDay: LocalDate = today.minusDays(2)

  // Rows read from the input by the retained capture of `body`.
  private def captureReads(body: => Unit): Long = {
    val sc     = spark.sparkContext
    val stages = ConcurrentHashMap.newKeySet[Int]()
    val reads  = new AtomicLong()
    val listener = new SparkListener {
      override def onJobStart(event: SparkListenerJobStart): Unit =
        if (event.stageInfos.exists(_.name.contains("RetainedDeltaRows"))) event.stageIds.foreach(stages.add(_))
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
        if (stages.contains(event.stageId)) reads.addAndGet(event.taskMetrics.inputMetrics.recordsRead)
    }
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    try {
      body
      OpenIvmCostCountBus.drain(sc)
      reads.get()
    } finally sc.removeSparkListener(listener)
  }

  // A partitioned source and the rows its skipping reader must see: the snapshot at the last reset plus every
  // later append, including rows that later deletes removed.
  private final class Input(prefix: String, table: Option[String] = None) {
    val src               = table.getOrElse(s"${prefix}_src")
    val mv                = s"${prefix}_mv"
    private val rows      = mutable.ArrayBuffer.empty[Row]
    private var next      = 0L
    private var queryHash = ""
    spark.sql(s"CREATE TABLE $src (id BIGINT, team STRING, v STRING, ymd STRING) USING DELTA PARTITIONED BY (ymd)")

    def append(day: LocalDate): Long = {
      val batch = Seq("a", "b", "z").map { team =>
        next += 1
        Row(next, team, s"v$next", ymd(day))
      }
      spark.sql(
        s"INSERT INTO $src SELECT /*+ COALESCE(1) */ * FROM VALUES " +
          batch.map(r => s"(${r(0)}, '${r(1)}', '${r(2)}', '${r(3)}')").mkString(", ") + " AS t(id, team, v, ymd)"
      )
      rows ++= batch
      next - 2L
    }

    def delete(id: Long): Unit = spark.sql(s"DELETE FROM $src WHERE id = $id").collect()

    def snapshot(): Unit = {
      rows.clear()
      rows ++= spark.table(src).collect()
    }

    def create(days: Int): Unit = {
      // Each lookback is its own definition, with its own query hash.
      queryHash = f"$days%032x"
      sql(
        s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$queryHash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS SELECT id, team, v, ymd FROM $src $options WHERE ${window(days)}"
      ).collect()
    }

    def refreshAt(day: LocalDate): Row =
      EvaluationClock.withFixedClock(noon(day)) {
        sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$queryHash' IF EXISTS").head()
      }

    def entry: JsonNode =
      json
        .readTree(MvCatalog.lookup(spark, TableIdentifier(mv)).get.properties(DeltaSourcePolicy.Property))
        .get("sources")
        .get(0)

    private def ledger: DataFrame = {
      val frame = spark.createDataFrame(rows.asJava, spark.table(src).schema)
      frame.createOrReplaceTempView(s"${prefix}_ledger")
      frame
    }

    /** A temporary view of the rows the input must show. */
    def ledgerName: String = {
      ledger
      s"${prefix}_ledger"
    }

    // The view as of `day`, over the rows the input must show.
    def check(day: LocalDate, days: Int): Unit = {
      ledger
      assertMvCorrect(mv, s"SELECT id, team, v, ymd FROM ${prefix}_ledger WHERE ${window(days, s"DATE '$day'")}")
    }

    // Exactly the rows of our teams from `from` on, or all of them.
    def retains(from: Option[LocalDate]): Unit = {
      val stored   = RetainedCaptureSpec.retained(spark, mv, src)
      val expected = ledger.where("team IN ('a', 'b')" + from.fold("")(day => s" AND ymd >= '${ymd(day)}'"))
      stored.exceptAll(expected.select("id", "team", "v", "ymd")).count() shouldBe 0L
      expected.select("id", "team", "v", "ymd").exceptAll(stored).count() shouldBe 0L
    }

    def floorDate: LocalDate =
      LocalDate.ofInstant(Instant.parse(entry.get("retained_floor").get("instant").asText()), zone)
  }

  it("captures only partitions a lookback can still select, and stays exact as the clock advances") {
    val input = new Input("rflr_days")
    (0 until 60).foreach(back => input.append(today.minusDays(back.toLong)))
    // Delete a row outside the floor: a scan still reads the rows that a deletion vector hides.
    input.delete(92L)
    input.snapshot()
    val reads = captureReads(input.create(7))
    reads shouldBe spark.table(input.src).where(s"ymd >= '${ymd(floorDay.minusDays(7))}'").count()
    val floor = input.entry.get("retained_floor")
    floor.get("predicate").asText() should include("current_date()")
    floor.get("bound").asText() should include(s"DATE '$floorDay'")
    input.floorDate shouldBe floorDay
    input.retains(Some(floorDay.minusDays(7)))
    input.check(today, 7)

    // New partitions arrive, late rows land in earlier ones, and skipped deletes keep their rows.
    Seq(1L, 3L, 10L).foreach { ahead =>
      val day  = today.plusDays(ahead)
      val late = input.append(day.minusDays(5))
      input.append(day)
      input.append(today.minusDays(30))
      input.delete(late)
      input.refreshAt(day).getString(5) shouldBe "incremental_executed"
      input.check(day, 7)
    }
    input.retains(Some(floorDay.minusDays(7)))
  }

  it("recaptures the input without its floor when a refresh clock falls more than a day behind its CREATE") {
    val input = new Input("rflr_back")
    (0 until 30).foreach(back => input.append(today.minusDays(back.toLong)))
    input.snapshot()
    input.create(7)
    input.floorDate shouldBe floorDay
    input.delete(input.append(today))

    // Rows from 12 to 10 days back were never retained, but a clock 5 days back selects them.
    val past = today.minusDays(5)
    input.refreshAt(past).getString(5) shouldBe "incremental_executed"
    input.check(past, 7)
    input.entry.has("retained_floor") shouldBe false
    val released = input.entry.get("retained_floor_released")
    LocalDate.ofInstant(Instant.parse(released.get("floor_instant").asText()), zone) shouldBe floorDay
    released.get("clock_instant").asText() shouldBe noon(past).toString
    input.retains(None)

    input.append(today.plusDays(1))
    input.refreshAt(today.plusDays(1)).getString(5) shouldBe "incremental_executed"
    input.check(today.plusDays(1), 7)
    input.entry.has("retained_floor_released") shouldBe false
    input.retains(None)
  }

  it("captures the current snapshot again under the floor of a new lookback") {
    val input = new Input("rflr_redef")
    (0 until 40).foreach(back => input.append(today.minusDays(back.toLong)))
    input.snapshot()
    input.create(7)
    input.delete(input.append(today))
    input.refreshAt(today).getString(5) shouldBe "incremental_executed"
    input.check(today, 7)

    // A different lookback is a different definition: the view is dropped and created again, from the current
    // snapshot, under its own floor.
    sql(s"DROP MATERIALIZED VIEW ${input.mv}").collect()
    input.snapshot()
    input.create(30)
    input.entry.get("retained_floor").get("bound").asText() should include("30")
    input.floorDate shouldBe floorDay
    input.retains(Some(floorDay.minusDays(30)))
    input.check(today, 30)
    input.append(today.plusDays(2))
    input.refreshAt(today.plusDays(2)).getString(5) shouldBe "incremental_executed"
    input.check(today.plusDays(2), 30)
  }

  it("trims each UNION ALL branch by a floor above the union") {
    val inputs = Seq(new Input("rflr_union_a"), new Input("rflr_union_b"))
    inputs.foreach(input => (0 until 40).foreach(back => input.append(today.minusDays(back.toLong))))
    inputs.foreach(_.snapshot())
    val mv = "rflr_union_mv"
    // Each branch keeps five weeks through a BETWEEN, which Spark 4 keeps whole. The union above them keeps one, through
    // a clock cast to its own type, as generated SQL often renders its windows.
    def union(tables: Seq[String], date: String = "current_date()"): String = {
      val branches = tables.map { table =>
        s"SELECT id, team, v, ymd FROM $table WHERE ymd BETWEEN date_format(date_sub($date, 35), 'yyyyMMdd') AND " +
          s"date_format($date, 'yyyyMMdd') AND team IN ('a', 'b')"
      }
      s"SELECT * FROM (${branches.mkString(" UNION ALL ")}) u " +
        s"WHERE ymd >= date_format(date_sub(CAST($date AS DATE), 7), 'yyyyMMdd')"
    }
    // A clock-window view would read its skipping inputs from their snapshots and keep no floor, so this view takes
    // the exact strategy that copies them.
    spark.conf.set(FeatureGate.ClockWindowEnabledKey, "false")
    try
      sql(
        s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS " +
          union(inputs.map(input => s"${input.src} $options"))
      ).collect()
    finally spark.conf.unset(FeatureGate.ClockWindowEnabledKey)
    val cut = json.readTree(MvCatalog.lookup(spark, TableIdentifier(mv)).get.properties(DeltaSourcePolicy.Property))
    cut.get("sources").size() shouldBe 2
    cut.get("sources").elements().asScala.foreach(_.has("retained_floor") shouldBe true)
    inputs.foreach { input =>
      val stored = RetainedCaptureSpec.retained(spark, mv, input.src)
      val expected = spark
        .table(input.ledgerName)
        .where(s"team IN ('a', 'b') AND ymd >= '${ymd(floorDay.minusDays(7))}'")
        .select("id", "team", "v", "ymd")
      stored.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(stored).count() shouldBe 0L
    }

    val day = today.plusDays(2)
    inputs.foreach(_.append(day))
    EvaluationClock.withFixedClock(noon(day))(refreshMv(mv))
    assertMvCorrect(mv, union(inputs.map(_.ledgerName), s"DATE '$day'"))
  }

  it("reports no floor for a bound whose row side reads the clock through a projection") {
    val src = "rflr_shift_src"
    spark.sql(s"CREATE TABLE $src (id BIGINT, ymd STRING) USING DELTA PARTITIONED BY (ymd)")
    // `due` runs ahead of the clock, so `due >= current_date()` admits later the rows it rejects today.
    val due = "date_add(current_date(), datediff(current_date(), DATE '2020-01-01') + CAST(id % 20 AS INT))"
    def planned(where: String): JsonNode = {
      val create = "CREATE MATERIALIZED VIEW rflr_shift_mv REFRESH POLICY INCREMENTAL STRICT AS SELECT id, ymd " +
        s"FROM (SELECT *, $due AS due FROM $src $options) WHERE $where"
      json.readTree(DeltaInputPlan.explain(spark, create)).get("sources").get(0)
    }
    planned("due >= current_date()").has("retained_floor") shouldBe false
    planned("ymd >= date_format(current_date(), 'yyyyMMdd')").has("retained_floor") shouldBe true
  }

  it("freezes the floor of an input that skips change commits by its table property") {
    val input = new Input("rflr_prop")
    spark.sql(s"ALTER TABLE ${input.src} SET TBLPROPERTIES ('${DeltaInputs.SkipChangeCommitsProperty}'='true')")
    (0 until 15).foreach(back => input.append(today.minusDays(back.toLong)))
    input.snapshot()
    val body     = s"SELECT id, team, v, ymd FROM ${input.src} WHERE ${window(7)}"
    val explain  = json.readTree(sql(s"EXPLAIN CREATE MATERIALIZED VIEW ${input.mv}_plan AS $body").head().getString(0))
    val declared = explain.get("delta_inputs").get("inputs").get(0)
    declared.get("options").asText() shouldBe "table_property"
    declared.get("retained_floor").get("frozen").asText() should include("capture")
    sql(s"CREATE MATERIALIZED VIEW ${input.mv} REFRESH POLICY INCREMENTAL STRICT AS $body").collect()
    input.floorDate shouldBe floorDay
    input.retains(Some(floorDay.minusDays(7)))
    input.check(today, 7)
  }

  it("freezes the floor of a skipping input read by path, as of one read by name") {
    val folder = new File(warehouseDir, "rflr_path_events").getAbsolutePath
    val input  = new Input("rflr_path", Some(s"delta.`$folder`"))
    (0 until 30).foreach(back => input.append(today.minusDays(back.toLong)))
    input.snapshot()
    val reads = captureReads(input.create(7))
    PathInputs.isName(input.entry.get("name").asText()) shouldBe true
    reads shouldBe spark.table(input.src).where(s"ymd >= '${ymd(floorDay.minusDays(7))}'").count()
    input.floorDate shouldBe floorDay
    input.retains(Some(floorDay.minusDays(7)))
    input.check(today, 7)
    val later = today.plusDays(2)
    input.delete(input.append(later.minusDays(4)))
    input.append(later)
    input.refreshAt(later).getString(5) shouldBe "incremental_executed"
    input.check(later, 7)
  }

  it("keeps retaining the whole input of a view created without a floor") {
    val input = new Input("rflr_off")
    (0 until 20).foreach(back => input.append(today.minusDays(back.toLong)))
    input.snapshot()
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.RetainedClockFloorEnabledKey -> "false")) {
      input.create(7)
    }
    input.entry.has("retained_floor") shouldBe false
    input.append(today)
    input.append(today.minusDays(15))
    input.refreshAt(today.plusDays(1)).getString(5) shouldBe "incremental_executed"
    input.entry.has("retained_floor") shouldBe false
    input.retains(None)
    input.check(today.plusDays(1), 7)
  }

  it("reports the floor in EXPLAIN and in refresh evidence") {
    val input = new Input("rflr_report")
    (0 until 15).foreach(back => input.append(today.minusDays(back.toLong)))
    val create =
      s"CREATE MATERIALIZED VIEW ${input.mv} REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT id, team, v, ymd FROM ${input.src} $options WHERE ${window(7)}"
    def planned(statement: String): JsonNode =
      json.readTree(DeltaInputPlan.explain(spark, statement)).get("sources").get(0).get("retained_floor")
    planned(create).get("frozen").asText() should include("capture")
    input.create(7)
    val recorded = input.entry.get("retained_floor")
    planned(s"REFRESH MATERIALIZED VIEW ${input.mv}") shouldBe recorded
    input.append(today)
    val receipt  = input.refreshAt(today.plusDays(1))
    val evidence = json.readTree(RefreshEvidence.evidence(spark, input.mv, receipt.getString(4)))
    evidence.get("sources").get(0).get("retained_floor") shouldBe recorded
  }
}
