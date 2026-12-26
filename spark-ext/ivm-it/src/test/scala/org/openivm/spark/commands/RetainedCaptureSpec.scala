package org.openivm.spark.commands

import java.time.{LocalDate, LocalTime, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.concurrent.atomic.AtomicInteger

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart}
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, MvCatalog, RetainedDeltaRows}
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBRegistry, RocksDBCodec}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable
import scala.jdk.CollectionConverters._

/** A skipChangeCommits input retains its rows in one full-width scan job, however many files and commits feed it. */
class RetainedCaptureSpec extends IvmParitySpecBase("retained-capture") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaAutoCompactKey -> "false",
    // These cases capture whole inputs, not the rows above a clock floor.
    FeatureGate.RetainedClockFloorEnabledKey -> "false",
    // These cases capture copies of their inputs.
    FeatureGate.RetainedCopyEnabledKey -> "true",
    // Every input file is its own scan partition, as with large source files. A clocked view pins its SQL
    // settings, so this holds for the whole suite.
    "spark.sql.files.openCostInBytes" -> "1g",
    // Keep every commit and check on one calendar day, even in a suite started near UTC midnight.
    "spark.sql.session.timeZone" -> ZoneOffset.ofHours(12 - LocalTime.now(ZoneOffset.UTC).getHour).getId
  )

  private val options = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
  private val window  = "ymd >= date_format(date_sub(current_date(), 30), 'yyyyMMdd') AND team IN ('a', 'b')"

  private lazy val today: LocalDate = spark.sql("SELECT current_date()").head().getDate(0).toLocalDate

  private def captureJobs(body: => Unit): Int = {
    val sc   = spark.sparkContext
    val jobs = new AtomicInteger()
    val listener = new SparkListener {
      override def onJobStart(event: SparkListenerJobStart): Unit =
        if (event.stageInfos.exists(_.name.contains("RetainedDeltaRows"))) jobs.incrementAndGet()
    }
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    try {
      body
      OpenIvmCostCountBus.drain(sc)
      jobs.get()
    } finally sc.removeSparkListener(listener)
  }

  private def retained(mv: String, src: String): DataFrame = RetainedCaptureSpec.retained(spark, mv, src)

  private def sameRows(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  // A partitioned source and the rows its skipChangeCommits reader must see: the snapshot at the last reset plus
  // every later append, including rows that later deletes and updates removed or rewrote.
  private final class Input(prefix: String) {
    val src          = s"${prefix}_src"
    val mv           = s"${prefix}_mv"
    private val rows = mutable.ArrayBuffer.empty[Row]
    private var next = 0L
    spark.sql(
      s"CREATE TABLE $src (id BIGINT, team STRING, v STRING, pad STRING, ymd STRING) USING DELTA PARTITIONED BY (ymd)"
    )

    def append(back: Int): Unit = {
      val ymd = today.minusDays(back.toLong).format(DateTimeFormatter.BASIC_ISO_DATE)
      val batch = Seq("a", "b", "z").map { team =>
        next += 1
        Row(next, team, s"v$next", "p", ymd)
      }
      spark.sql(
        s"INSERT INTO $src SELECT /*+ COALESCE(1) */ * FROM VALUES " +
          batch.map(r => s"(${r(0)}, '${r(1)}', '${r(2)}', 'p', '$ymd')").mkString(", ") +
          " AS t(id, team, v, pad, ymd)"
      )
      rows ++= batch
    }

    // Rewrites earlier rows in place. A skipping reader keeps seeing them as they were.
    def rewrite(i: Long): Unit = {
      spark.sql(s"DELETE FROM $src WHERE id = ${3 * i - 4}").collect()
      spark.sql(s"UPDATE $src SET v = 'changed' WHERE id = ${3 * i - 7}").collect()
    }

    // An insert-only MERGE is an append. Deleting its row afterwards is a skipped change commit.
    def mergeThenDelete(id: Long): Unit = {
      val ymd = today.format(DateTimeFormatter.BASIC_ISO_DATE)
      spark
        .sql(
          s"MERGE INTO $src t USING (SELECT ${id}L AS id, 'a' AS team, 'merged' AS v, 'p' AS pad, '$ymd' AS ymd) s " +
            "ON t.id = s.id WHEN NOT MATCHED THEN INSERT *"
        )
        .collect()
      rows += Row(id, "a", "merged", "p", ymd)
      spark.sql(s"DELETE FROM $src WHERE id = $id").collect()
    }

    def snapshot(): Unit = {
      rows.clear()
      rows ++= spark.table(src).collect()
    }

    def create(): Unit =
      sql(
        s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS " +
          s"SELECT id, team, v, ymd FROM $src $options WHERE $window"
      ).collect()

    def check(): Unit = {
      val all = spark.createDataFrame(rows.asJava, spark.table(src).schema)
      all.createOrReplaceTempView(s"${prefix}_ledger")
      val stored = retained(mv, src)
      stored.columns.toSeq shouldBe Seq("id", "team", "v", "ymd")
      sameRows(stored, all.where("team IN ('a', 'b')").select(stored.columns.map(col).toSeq: _*))
      assertMvCorrect(mv, s"SELECT id, team, v, ymd FROM ${prefix}_ledger WHERE $window")
    }
  }

  it("captures an initial input written by hundreds of commits in one scan job") {
    val input = new Input("rcap_init")
    (1 to 150).foreach { i =>
      input.append(i % 60)
      if (i          % 30 == 0) input.rewrite(i.toLong)
    }
    input.snapshot()
    val jobs = captureJobs(input.create())
    input.check()
    jobs shouldBe 1
  }

  it("appends a catch-up of hundreds of commits in one scan job, keeping rows later commits removed") {
    val input = new Input("rcap_tail")
    (1 to 3).foreach(input.append)
    input.snapshot()
    input.create()
    (1 to 150).foreach { i =>
      input.append(i % 60)
      if (i          % 20 == 0) input.rewrite(i.toLong + 3L)
      if (i == 75) spark.sql(s"OPTIMIZE ${input.src}").collect()
    }
    input.mergeThenDelete(100000L)
    val jobs = captureJobs(refreshMv(input.mv))
    input.check()
    jobs shouldBe 1
  }

  it("restarts the retained input from a whole-source overwrite and appends after it") {
    val input = new Input("rcap_reset")
    (1 to 40).foreach(i => input.append(i % 60))
    input.create()
    spark
      .sql(
        s"INSERT OVERWRITE TABLE ${input.src} SELECT * FROM ${input.src} " +
          s"WHERE id % 2 = 0 AND ymd >= '${today.minusDays(20L).format(DateTimeFormatter.BASIC_ISO_DATE)}'"
      )
      .collect()
    input.snapshot()
    (1 to 40).foreach(i => input.append(i % 60))
    val jobs = captureJobs(refreshMv(input.mv))
    input.check()
    jobs shouldBe 1
  }

  it("pages an input partition larger than one pull") {
    val src = "rcap_wide_src"
    val mv  = "rcap_wide_mv"
    // 160k incompressible 256-byte payloads in one file: about 40 MiB of encoded blocks.
    spark
      .range(0, 160000, 1, 1)
      .selectExpr(
        "id",
        "unhex(concat(sha2(concat('a', CAST(id AS STRING)), 512), sha2(concat('b', CAST(id AS STRING)), 512), " +
          "sha2(concat('c', CAST(id AS STRING)), 512), sha2(concat('d', CAST(id AS STRING)), 512))) AS payload"
      )
      .write
      .format("delta")
      .saveAsTable(src)
    val jobs = captureJobs(
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS SELECT id, payload FROM $src $options")
        .collect()
    )
    def digests(frame: DataFrame) = frame.selectExpr("id", "sha2(payload, 256) AS digest")
    val stored                    = retained(mv, src)
    sameRows(digests(stored), digests(spark.table(src)))
    assertMvCorrect(mv, s"SELECT id, payload FROM $src")
    withClue(s"retained ${stored.selectExpr("sum(length(payload))").head().get(0)} payload bytes: ") {
      jobs should (be >= 2 and be <= 4)
    }
  }
}

object RetainedCaptureSpec {
  private val json = new ObjectMapper()

  /** New tables default to deletion vectors and change data feed, as on Fabric, and DML keeps its vectors. */
  val FabricTables: Map[String, String] = Map(
    "spark.databricks.delta.properties.defaults.enableDeletionVectors" -> "true",
    "spark.databricks.delta.properties.defaults.enableChangeDataFeed"  -> "true"
  ) ++ Seq("delete", "update", "merge").map(op => s"spark.databricks.delta.$op.deletionVectors.persistent" -> "true")

  /** The rows retained for a view's input `src`, read back from its published chain. */
  def retained(spark: SparkSession, mv: String, src: String): DataFrame = {
    val meta    = MvCatalog.lookup(spark, TableIdentifier(mv)).get
    val view    = MvCommandHelper.metaName(meta.name)
    val sources = json.readTree(meta.properties(DeltaSourcePolicy.Property)).get("sources").elements().asScala.toVector
    val input   = if (sources.size == 1) sources.head else sources.find(_.get("name").asText().endsWith(src)).get
    val head = RetainedDeltaRows.Head(
      input.get("history_id").asText(),
      input.get("history_version").asLong(),
      input.get("history_sha256").asText()
    )
    val db       = OpenIvmRocksDBRegistry.getOrOpen(spark, RetainedDeltaRows.statePath(spark, view), Seq.empty)
    val stamp    = db.get("default", RocksDBCodec.utf8(s"accepted_input:v1:${head.id}:-1")).get
    val identity = RocksDBCodec.fromUtf8(stamp).split("\n", -1).head
    val columns  = input.get("retained_columns").elements().asScala.map(_.asText()).toVector
    val schema   = StructType(columns.map(spark.table(src).schema(_)))
    RetainedDeltaRows.read(spark, view, head, identity, input.get("retained_scan").asText(), schema)
  }
}
