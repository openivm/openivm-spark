package org.openivm.spark.commands

import java.time.{Instant, LocalDate, ZoneOffset}
import java.time.format.DateTimeFormatter

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, MvCatalog, RetainedDeltaRows}
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBRegistry, RocksDBCodec}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable
import scala.jdk.CollectionConverters._

/** A skipping input under a lookback keeps only the rows a later evaluation can select: each refresh raises the
  * input's floor as the clock advances, drops the retained rows below it, and deletes the chain it replaced. Each
  * input reads a MAP column, so it keeps a retained chain rather than reading its snapshot.
  */
class RetainedFloorPruningSpec extends IvmParitySpecBase("retained-floor-pruning") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaAutoCompactKey      -> "false",
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val json    = new ObjectMapper()
  private val options = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
  // Simulated days lie in the past, since no refresh raises a floor past the actual time.
  private val day0 = LocalDate.now(ZoneOffset.UTC).minusDays(60)

  private def ymd(day: LocalDate): String   = day.format(DateTimeFormatter.BASIC_ISO_DATE)
  private def noon(day: LocalDate): Instant = day.atTime(12, 0).toInstant(ZoneOffset.UTC)
  private def window(at: String = "current_date()") =
    s"ymd >= date_format(date_sub($at, 7), 'yyyyMMdd') AND team IN ('a', 'b')"
  private def messages(failure: Throwable): String =
    Iterator.iterate(failure)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString("\n")

  // Removes the files no current version reads, however recent.
  private def vacuum(table: String): Unit = {
    val session = spark.newSession()
    session.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    session.sql(s"VACUUM $table RETAIN 0 HOURS").collect()
    ()
  }

  /** A partitioned input, a view over its last seven days, and every row the input ever held. */
  private class Input(prefix: String) {
    val src           = s"${prefix}_src"
    val mv            = s"${prefix}_mv"
    protected val ref = mutable.ArrayBuffer.empty[Row]
    private var next  = 0L
    private val hash  = "%032x".format(prefix.hashCode.toLong & 0xffffffffL)
    spark.sql(
      s"CREATE TABLE $src (id BIGINT, team STRING, attrs MAP<STRING, STRING>, ymd STRING) USING DELTA " +
        "PARTITIONED BY (ymd)"
    )

    protected def body: String = s"SELECT id, team, attrs['k'] AS k, ymd FROM $src $options WHERE ${window()}"
    protected def expected(day: LocalDate): String =
      s"SELECT id, team, attrs['k'] AS k, ymd FROM ${prefix}_ledger WHERE ${window(s"DATE '$day'")}"

    protected def insert(batch: Seq[Row]): Unit = {
      spark
        .createDataFrame(batch.asJava, spark.table(src).schema)
        .coalesce(1)
        .write
        .format("delta")
        .mode("append")
        .saveAsTable(src)
      ref ++= batch
    }

    def append(day: LocalDate): Unit = insert(Seq("a", "b", "z").map { team =>
      next += 1
      Row(next, team, Map("k" -> s"v$next"), ymd(day))
    })

    /** The producer's retention: deletes the rows before `day`, a commit the view skips. */
    def expire(day: LocalDate): Unit = spark.sql(s"DELETE FROM $src WHERE ymd < '${ymd(day)}'").collect()

    def create(at: LocalDate, ifNotExists: Boolean = false): Unit = EvaluationClock.withFixedClock(noon(at)) {
      val guard = if (ifNotExists) "IF NOT EXISTS " else ""
      sql(
        s"CREATE MATERIALIZED VIEW $guard$mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $body"
      ).collect()
    }

    def refreshAt(day: LocalDate): Row = EvaluationClock.withFixedClock(noon(day)) {
      sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
    }

    def entry: JsonNode =
      json
        .readTree(MvCatalog.lookup(spark, TableIdentifier(mv)).get.properties(DeltaSourcePolicy.Property))
        .get("sources")
        .get(0)

    def evidence(receipt: Row): JsonNode =
      json.readTree(RefreshEvidence.evidence(spark, mv, receipt.getString(4))).get("sources").get(0)

    def floorDay: LocalDate =
      LocalDate.ofInstant(Instant.parse(entry.get("retained_floor").get("instant").asText()), ZoneOffset.UTC)

    /** The day of the candidate floor at which the latest count kept the floor where it is. */
    def countedDay: Option[LocalDate] =
      Option(entry.get("retained_floor_counted")).map { count =>
        LocalDate.ofInstant(Instant.parse(count.get("instant").asText()), ZoneOffset.UTC)
      }

    protected def ledger: DataFrame = {
      val frame = spark.createDataFrame(ref.asJava, spark.table(src).schema)
      frame.createOrReplaceTempView(s"${prefix}_ledger")
      frame
    }

    /** The view as of `day`, over every row the input ever held. */
    def check(day: LocalDate): Unit = {
      ledger
      assertMvCorrect(mv, expected(day))
    }

    private def ours(from: LocalDate): DataFrame =
      ledger.where(s"team IN ('a', 'b') AND ymd >= '${ymd(from)}'").select("id", "team", "ymd")

    /** The input retains exactly the rows of our teams from `from` on. */
    def retains(from: LocalDate): Unit = {
      val stored = RetainedCaptureSpec.retained(spark, mv, src).select("id", "team", "ymd")
      val all    = ours(from)
      stored.exceptAll(all).count() shouldBe 0L
      all.exceptAll(stored).count() shouldBe 0L
    }

    /** At most a third more rows held than those of our teams from `from` on. */
    def holdsAtMostAThirdMoreThan(from: LocalDate): Unit =
      RetainedCaptureSpec.retained(spark, mv, src).count() * 3L should be <= ours(from).count() * 4L

    /** The retained segments the view's state holds. */
    def segments: Set[String] = {
      val name = MvCommandHelper.metaName(MvCatalog.lookup(spark, TableIdentifier(mv)).get.name)
      val db   = OpenIvmRocksDBRegistry.getOrOpen(spark, RetainedDeltaRows.statePath(spark, name), Seq.empty)
      db.prefixScan("default", RocksDBCodec.utf8("accepted_input:v1:"))
        .map { case (key, _) => RocksDBCodec.fromUtf8(key).split(":", 4)(2) }
        .toSet
    }

    /** Appends a day, and a late row for three days before it, then refreshes at its noon. */
    def advance(day: LocalDate): Row = {
      append(day)
      append(day.minusDays(3))
      refreshAt(day)
    }
  }

  it("raises the floor once a quarter of the retained rows fall below it, counting them only when they can be") {
    val input = new Input("rfpr_daily")
    (0 to 14).foreach(back => input.append(day0.minusDays(back.toLong)))
    input.create(day0)
    input.floorDay shouldBe day0.minusDays(2)
    input.retains(day0.minusDays(9))
    val days = (1 to 8).map(d => day0.plusDays(d.toLong)).map { day =>
      // The producer keeps four days; the view keeps showing the rows it deletes.
      input.expire(day.minusDays(4))
      val from    = input.floorDay
      val receipt = input.advance(day)
      receipt.getString(5) shouldBe "incremental_executed"
      input.check(day)
      input.retains(input.floorDay.minusDays(7))
      // The rows a floor raised at this clock would keep.
      input.holdsAtMostAThirdMoreThan(day.minusDays(9))
      val raised = Option(input.evidence(receipt).get("retained_floor_raised")).map { note =>
        note.get("from_instant").asText() shouldBe noon(from).toString
        note.get("to_instant").asText() shouldBe noon(day.minusDays(2)).toString
        note.get("pruned_rows").asLong() should be > 0L
        input.entry.get("retained_floor").get("raised").asBoolean() shouldBe true
        input.floorDay shouldBe day.minusDays(2)
        input.segments.size shouldBe 1
        day
      }
      raised -> input.countedDay
    }
    days.flatMap(_._1) shouldBe Seq(day0.plusDays(4), day0.plusDays(8))
    // A count that finds too few rows below its candidate floor is the last until a quarter could drop.
    days.flatMap(_._2).distinct shouldBe Seq(day0.minusDays(1), day0.plusDays(1), day0.plusDays(3))
  }

  it("raises the floor on time for a copy created with less history than its window") {
    val input = new Input("rfpr_short")
    // Two days of rows under a seven-day window: none lies near the floor CREATE freezes.
    (0 to 1).foreach(back => input.append(day0.minusDays(back.toLong)))
    input.create(day0)
    (1 to 12).map(d => day0.plusDays(d.toLong)).foreach { day =>
      input.append(day)
      input.refreshAt(day).getString(5) shouldBe "incremental_executed"
      input.check(day)
      input.holdsAtMostAThirdMoreThan(day.minusDays(9))
    }
    input.floorDay shouldBe day0.plusDays(9)
  }

  it("refuses a clock more than a day behind a raised floor, before anything advances") {
    val input = new Input("rfpr_back")
    (0 to 12).foreach(back => input.append(day0.minusDays(back.toLong)))
    input.create(day0)
    (1 to 4).foreach(d => input.advance(day0.plusDays(d.toLong)))
    input.floorDay shouldBe day0.plusDays(2)
    input.append(day0.plusDays(5))
    val before = (input.entry.toString, mvDataVersion(input.mv), input.segments)
    messages(intercept[Exception](input.refreshAt(day0.plusDays(1)))) should include(RetainedFloor.ClockRegression)
    (input.entry.toString, mvDataVersion(input.mv), input.segments) shouldBe before
    input.refreshAt(day0.plusDays(5)).getString(5) shouldBe "incremental_executed"
    input.check(day0.plusDays(5))
  }

  it("stays exact when the producer deletes rows and VACUUM removes their files after pruning") {
    val input = new Input("rfpr_vacuum")
    (0 to 12).foreach(back => input.append(day0.minusDays(back.toLong)))
    input.create(day0)
    (1 to 4).foreach(d => input.advance(day0.plusDays(d.toLong)))
    input.entry.get("retained_floor").get("raised").asBoolean() shouldBe true
    // Rows the view still shows and rows below its floor alike.
    input.expire(day0.plusDays(4))
    vacuum(input.src)
    (5 to 8).map(d => day0.plusDays(d.toLong)).foreach { day =>
      input.advance(day).getString(5) shouldBe "incremental_executed"
      input.check(day)
      input.retains(input.floorDay.minusDays(7))
    }
    input.floorDay shouldBe day0.plusDays(6)
  }

  it("refuses a clock behind its CREATE floor once VACUUM removed the history a recapture reads, moving nothing") {
    val input = new Input("rfpr_release")
    (0 to 12).foreach(back => input.append(day0.minusDays(back.toLong)))
    input.create(day0)
    input.expire(day0.minusDays(8))
    vacuum(input.src)
    val before = (input.entry.toString, mvDataVersion(input.mv), input.segments)
    messages(intercept[Exception](input.refreshAt(day0.minusDays(5)))) should include(RetainedFloor.ClockRegression)
    (input.entry.toString, mvDataVersion(input.mv), input.segments) shouldBe before
    input.advance(day0.plusDays(1)).getString(5) shouldBe "incremental_executed"
    input.check(day0.plusDays(1))
  }

  it("prunes at the first refresh after an upgrade a view that retained every row before") {
    val input = new Input("rfpr_upgrade")
    (0 to 12).foreach(back => input.append(day0.minusDays(back.toLong)))
    // Without pruning a view keeps its CREATE floor and every row since, as a build without pruning leaves it.
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.RetainedFloorPruningEnabledKey -> "false")) {
      input.create(day0)
      (1 to 5).foreach(d => input.advance(day0.plusDays(d.toLong)))
    }
    input.entry.get("retained_floor").has("raised") shouldBe false
    input.floorDay shouldBe day0.minusDays(2)
    input.retains(day0.minusDays(9))
    input.segments.size shouldBe 6
    val day     = day0.plusDays(6)
    val receipt = input.advance(day)
    receipt.getString(5) shouldBe "incremental_executed"
    input.evidence(receipt).get("retained_floor_raised").get("from_instant").asText() shouldBe
      noon(day0.minusDays(2)).toString
    input.floorDay shouldBe day.minusDays(2)
    input.retains(day.minusDays(9))
    input.segments.size shouldBe 1
    input.check(day)
  }

  it("deletes the chain a whole-table overwrite replaced") {
    val input = new Input("rfpr_reset")
    (0 to 9).foreach(back => input.append(day0.minusDays(back.toLong)))
    input.create(day0)
    input.advance(day0.plusDays(1))
    val replaced = input.segments
    // A reload replaces the input whole: from then on the view accepts only the rows it wrote.
    val reload = spark
      .table(input.src)
      .where(s"ymd >= '${ymd(day0.minusDays(3))}'")
      .selectExpr("id + 1000 AS id", "team", "attrs", "ymd")
      .collect()
    spark.createDataFrame(reload.toSeq.asJava, spark.table(input.src).schema).createOrReplaceTempView("rfpr_reload")
    sql(s"INSERT OVERWRITE TABLE ${input.src} SELECT * FROM rfpr_reload").collect()
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.StrictRepairEnabledKey -> "true")) {
      input.refreshAt(day0.plusDays(2))
    }
    (input.segments intersect replaced) shouldBe empty
    input.segments.size shouldBe 1
    assertMvCorrect(
      input.mv,
      s"SELECT id, team, attrs['k'] AS k, ymd FROM ${input.src} WHERE ${window(s"DATE '${day0.plusDays(2)}'")}"
    )
  }

  it("keeps a latest-row dedupe exact as its floor rises, and lets a loser win once the winner leaves") {
    // `id` orders the rows of a key; the winner is its highest. Every row shares the key of `id % 4`.
    def dedupe(from: String, where: String): String =
      s"""SELECT key, id, k, ymd FROM (
         |  SELECT key, id, k, ymd, ROW_NUMBER() OVER (PARTITION BY key ORDER BY id DESC, k, ymd) AS rn
         |  FROM (SELECT CAST(id % 4 AS STRING) AS key, id, attrs['k'] AS k, ymd FROM $from WHERE $where)
         |) WHERE rn = 1""".stripMargin
    val input = new Input("rfpr_dedupe") {
      override protected def body: String = dedupe(s"$src $options", window())
      override protected def expected(day: LocalDate): String =
        dedupe(s"${src.stripSuffix("_src")}_ledger", window(s"DATE '$day'"))
    }
    (0 to 12).foreach(back => input.append(day0.minusDays(back.toLong)))
    input.create(day0)
    (1 to 6).map(d => day0.plusDays(d.toLong)).foreach { day =>
      // Late rows carry the highest ids, so each wins its key until its day leaves the window.
      input.advance(day).getString(5) shouldBe "incremental_executed"
      input.check(day)
      input.retains(input.floorDay.minusDays(7))
    }
    input.floorDay shouldBe day0.plusDays(2)
  }
}
