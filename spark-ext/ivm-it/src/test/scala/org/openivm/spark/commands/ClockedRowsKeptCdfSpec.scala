package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.openivm.spark.common.{ChangeWatermark, DeltaCommitClassifier, FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.util.concurrent.atomic.AtomicLong

/** A view with a CURRENT_DATE() flag over a fact joined to dimensions reads no input on REFRESH when the pending
  * commits of its inputs only rewrite files, record maintenance or change a property: OPTIMIZE, REORG PURGE, VACUUM and
  * ALTER TABLE ... SET TBLPROPERTIES change no row (#507). A refresh's rows read are its tasks' input records, which on
  * Spark 3.5 include a few dozen records of Delta's log replays, so reading no input stays far below one fact scan.
  */
class ClockedRowsKeptCdfSpec extends IvmParitySpecBase("clocked-rows-kept") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                           -> "true",
    FeatureGate.StateSyncAsyncEnabledKey                    -> "false",
    "spark.sql.session.timeZone"                            -> "UTC",
    "spark.databricks.delta.retentionDurationCheck.enabled" -> "false",
    "spark.databricks.delta.vacuum.logging.enabled"         -> "true"
  )

  private val FactRows = 60000L
  private val NoScan   = FactRows / 100
  private val T0       = Instant.parse("2026-03-10T10:30:00Z")
  private val Sizes    = Seq(8, 9, 7)

  private def day(n: Long): Instant = T0.plusSeconds(n * 86400L)

  private def frozen(query: String, at: Instant): String =
    query.replace("current_date()", s"DATE '${at.atOffset(ZoneOffset.UTC).toLocalDate}'")

  /** The fact rows `from` until `until`: five days from 2026-03-01, keyed into dimensions of 8, 9 and 7 rows. */
  private def factRows(from: Long, until: Long): String = {
    val keys = Sizes.indices.map(i => s"CAST(id % ${Sizes(i)} AS INT) AS k${i + 1}").mkString(", ")
    s"SELECT id, $keys, DATE_ADD(DATE '2026-03-01', CAST(id % 5 AS INT)) AS day, " +
      s"TIMESTAMP_SECONDS(1772323200 + id % 5 * 86400 + id % 3600) AS seen_at, id % 500 AS cnt FROM range($from, $until)"
  }

  /** A fact of `FactRows` rows and `dimensions` dimensions in two files each, all with a change data feed and the
    * dimensions with `properties`. Returns the view's query: groups of the fact joined to every dimension, flagged
    * stale a week after they were last seen.
    */
  private def tables(prefix: String, dimensions: Int, properties: String = ""): String = {
    val feed                = "'delta.enableChangeDataFeed' = 'true'"
    val dimensionProperties = (feed +: Seq(properties).filter(_.nonEmpty)).mkString(", ")
    spark.sql(s"CREATE TABLE ${prefix}_f USING DELTA TBLPROPERTIES ($feed) AS ${factRows(0L, FactRows)}")
    val dims = 1 to dimensions
    dims.foreach { d =>
      spark.sql(
        s"CREATE TABLE ${prefix}_d$d USING DELTA TBLPROPERTIES ($dimensionProperties) AS SELECT /*+ REPARTITION(2) */ " +
          s"CAST(id AS INT) AS k$d, CONCAT('l$d-', id) AS label$d FROM range(${Sizes(d - 1)})"
      )
    }
    val grouped = (dims.map(d => s"f.k$d") ++ Seq("f.day") ++ dims.map(d => s"d$d.label$d")).mkString(", ")
    val joins   = dims.map(d => s"INNER JOIN ${prefix}_d$d d$d ON f.k$d = d$d.k$d").mkString(" ")
    s"WITH g AS (SELECT $grouped, MAX(f.seen_at) AS last_seen, SUM(f.cnt) AS total FROM ${prefix}_f f $joins " +
      s"GROUP BY $grouped) SELECT *, COALESCE(DATEDIFF(current_date(), TO_DATE(last_seen)) > 7, TRUE) AS is_stale FROM g"
  }

  private def create(view: String, query: String, reason: String = "calendar_flag_repair"): Unit = {
    EvaluationClock.withFixedClock(T0) {
      spark.sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    }
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    ClockedCdf
      .prepare(spark, meta.querySql, spark.sql(meta.querySql).queryExecution.analyzed, meta.sourceTables, T0)
      .get
      .plan
      .reason shouldBe reason
    assertMvCorrect(view, frozen(query, T0))
  }

  /** OPTIMIZE, a property update and VACUUM: commits that keep every row of `table`. */
  private def maintain(table: String): Unit = {
    val before = DeltaCommitClassifier.latestVersion(spark, table)
    spark.sql(s"OPTIMIZE $table")
    spark.sql(s"ALTER TABLE $table SET TBLPROPERTIES ('maintained' = 'v$before')")
    spark.sql(s"VACUUM $table RETAIN 0 HOURS")
    DeltaCommitClassifier.latestVersion(spark, table) should be >= before + 3L
  }

  private def rowsRead(body: => Unit): Long = {
    val sc   = spark.sparkContext
    val rows = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
        Option(event.taskMetrics).foreach(metrics => rows.addAndGet(metrics.inputMetrics.recordsRead))
    }
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    try {
      body
      OpenIvmCostCountBus.drain(sc)
      rows.get()
    } finally sc.removeSparkListener(listener)
  }

  /** Refreshes `view` at `at`, checks that it equals its query there and returns the rows the refresh read. */
  private def refreshed(view: String, query: String, at: Instant): Long = {
    val read = rowsRead(EvaluationClock.withFixedClock(at)(refreshMv(view)))
    assertMvCorrect(view, frozen(query, at))
    read
  }

  private def profiled(view: String, step: String): Seq[String] =
    RefreshProfileCatalog.scanAll(spark).filter(r => r.viewName.endsWith(view) && r.stepName == step).map(_.detail)

  it("reads no input after OPTIMIZE, property and VACUUM commits on two dimensions") {
    val query = tables("crk1", 2)
    create("crk1_v", query)
    maintain("crk1_d1")
    maintain("crk1_d2")
    refreshed("crk1_v", query, T0) should be < NoScan
    profiled("crk1_v", "clocked_rows_kept") shouldBe Seq("inputs=2")
    profiled("crk1_v", "clocked_slice_empty") should have size 1
    // The refresh consumed both ranges, so the next one reads only the fact's new row.
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("crk1_v")).get
    meta.changeWatermarks shouldBe meta.sourceTables.map { source =>
      source -> ChangeWatermark.DeltaVersion(DeltaCommitClassifier.latestVersion(spark, source))
    }.toMap
    spark.sql("INSERT INTO crk1_f VALUES (60000, 1, 2, 3, DATE '2026-03-09', TIMESTAMP '2026-03-09 12:00:00', 5)")
    refreshed("crk1_v", query, T0) should be > 0L
  }

  it("reads no input after such commits on three dimensions and the fact") {
    val query = tables("crk2", 3)
    create("crk2_v", query)
    (1 to 3).foreach(d => maintain(s"crk2_d$d"))
    maintain("crk2_f")
    refreshed("crk2_v", query, T0) should be < NoScan
    profiled("crk2_v", "clocked_rows_kept") shouldBe Seq("inputs=4")
  }

  it("flips the flags of a date advance after such commits reading no more than without them") {
    val query = tables("crk3", 2)
    create("crk3_v", query)
    def stale  = spark.table("crk3_v").where("is_stale").count()
    val before = stale
    val plain  = refreshed("crk3_v", query, day(1))
    stale should be > before
    maintain("crk3_d1")
    maintain("crk3_d2")
    val flipped = stale
    refreshed("crk3_v", query, day(2)) should be < plain + NoScan
    stale should be > flipped
    profiled("crk3_v", "clocked_rows_kept") shouldBe Seq("inputs=2")
  }

  it("reads a changed dimension as before when another one only had such commits") {
    val query = tables("crk4", 2)
    create("crk4_v", query)
    spark.sql("UPDATE crk4_d1 SET label1 = 'moved-0' WHERE k1 = 0")
    val alone = refreshed("crk4_v", query, T0)
    alone should be >= FactRows
    spark.sql("UPDATE crk4_d1 SET label1 = 'moved-1' WHERE k1 = 1")
    maintain("crk4_d2")
    refreshed("crk4_v", query, T0) should be < alone + NoScan
    profiled("crk4_v", "clocked_rows_kept") shouldBe Seq("inputs=1")
  }

  it("still refuses a dimension whose change data feed was turned off") {
    val query = tables("crk5", 2)
    create("crk5_v", query)
    maintain("crk5_d2")
    spark.sql("ALTER TABLE crk5_d1 SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false')")
    val refused = intercept[Exception](EvaluationClock.withFixedClock(T0)(refreshMv("crk5_v")))
    Iterator
      .iterate[Throwable](refused)(_.getCause)
      .takeWhile(_ != null)
      .map(e => String.valueOf(e.getMessage))
      .mkString(" ") should include("the change data feed is not enabled")
    assertMvCorrect("crk5_v", frozen(query, T0))
  }

  it("reads a RESTORE of a dimension as a change") {
    val query = tables("crk6", 2)
    create("crk6_v", query)
    val original = DeltaCommitClassifier.latestVersion(spark, "crk6_d1")
    spark.sql("UPDATE crk6_d1 SET label1 = 'moved' WHERE k1 < 4")
    val update = refreshed("crk6_v", query, T0)
    spark.sql(s"RESTORE TABLE crk6_d1 TO VERSION AS OF $original")
    maintain("crk6_d2")
    val restore = refreshed("crk6_v", query, T0)
    restore should be >= FactRows
    restore should be < update + NoScan
    profiled("crk6_v", "clocked_rows_kept") shouldBe Seq("inputs=1")
  }

  it("reads no input after two dimensions purge deletion vectors of deletes already read") {
    val query = tables("crk7", 2, properties = "'delta.enableDeletionVectors' = 'true'")
    create("crk7_v", query)
    spark.sql("DELETE FROM crk7_d1 WHERE k1 = 7")
    spark.sql("DELETE FROM crk7_d2 WHERE k2 = 8")
    refreshed("crk7_v", query, T0) should be >= FactRows
    Seq("crk7_d1", "crk7_d2").foreach { table =>
      val before = DeltaCommitClassifier.latestVersion(spark, table)
      spark.sql(s"REORG TABLE $table APPLY (PURGE)")
      DeltaCommitClassifier.latestVersion(spark, table) shouldBe before + 1L
    }
    refreshed("crk7_v", query, T0) should be < NoScan
    profiled("crk7_v", "clocked_rows_kept") shouldBe Seq("inputs=2")
  }

  it("reads a fact's append as before when its dimensions only had such commits") {
    val query = tables("crk8", 2)
    create("crk8_v", query)
    spark.sql(s"INSERT INTO crk8_f ${factRows(FactRows, FactRows + 100)}")
    val alone = refreshed("crk8_v", query, T0)
    spark.sql(s"INSERT INTO crk8_f ${factRows(FactRows + 100, FactRows + 200)}")
    maintain("crk8_d1")
    maintain("crk8_d2")
    refreshed("crk8_v", query, T0) should be < alone + NoScan
    profiled("crk8_v", "clocked_rows_kept") shouldBe Seq("inputs=2")
  }

  it("reads no input after such commits on the dimensions of a keyed projection without a clock") {
    tables("crk9", 2)
    val query = "SELECT f.id, f.k1, f.k2, d1.label1, d2.label2, f.cnt FROM crk9_f f " +
      "INNER JOIN crk9_d1 d1 ON f.k1 = d1.k1 INNER JOIN crk9_d2 d2 ON f.k2 = d2.k2 WHERE f.id % 1000 = 3"
    create("crk9_v", query, "scoped_group_repair")
    maintain("crk9_d1")
    maintain("crk9_d2")
    refreshed("crk9_v", query, T0) should be < NoScan
    profiled("crk9_v", "clocked_rows_kept") shouldBe Seq("inputs=2")
  }
}
