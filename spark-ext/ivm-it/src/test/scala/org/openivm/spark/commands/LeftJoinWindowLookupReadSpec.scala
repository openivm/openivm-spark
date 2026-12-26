package org.openivm.spark.commands

import java.util.concurrent.atomic.AtomicLong

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions.col
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A fact exploded per zone and LEFT JOINed to the latest row of each key of a lookup (#34). The lookup's ROW_NUMBER
  * makes the view a WINDOW_PARTITION view. An append of new fact rows changes no stored row, so its refresh must read
  * the appended rows and evaluate the lookup once, never the view's own rows. A lookup change that reaches most of the
  * lookup's keys recomputes the view and writes only the rows that differ. CREATE reads both inputs, as a full
  * recompute does.
  */
class LeftJoinWindowLookupReadSpec extends IvmParitySpecBase("left-join-window-lookup-read") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey        -> "true",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val rows = 20000L

  private val cdf     = "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
  private val nullKey = "CAST(NULL AS INT)"

  private def generated(from: Long, to: Long, column: String, k1: String = "CAST(id % 32 AS INT)"): String =
    s"""SELECT id, $k1 AS k1, CAST(id % 33 AS INT) AS k2, CAST(id % 3 AS INT) AS fam,
       |DATE_FORMAT(DATE_ADD(DATE'2026-12-07', CAST(id % 20 AS INT)), 'yyyyMMdd') AS d, $column,
       |TIMESTAMP_SECONDS(1797900000 + id % 900000) AS t, id % 97 AS v FROM range($from, $to)""".stripMargin

  /** The rows the tasks of `body` read from files. */
  private def rowsRead(body: => Unit): Long = {
    val sc   = spark.sparkContext
    val read = new AtomicLong()
    val listener = new SparkListener {
      override def onTaskEnd(event: SparkListenerTaskEnd): Unit =
        Option(event.taskMetrics).foreach(metrics => read.addAndGet(metrics.inputMetrics.recordsRead))
    }
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(listener)
    try {
      body
      OpenIvmCostCountBus.drain(sc)
      read.get()
    } finally sc.removeSparkListener(listener)
  }

  /** The fact `<p>_s`, exploded per zone, LEFT JOINed to the latest row of each key of the lookup `<p>_q`. */
  private def query(p: String): String =
    s"""WITH s_rows AS (SELECT *, EXPLODE(SPLIT(zones, ',')) AS zone FROM ${p}_s),
       |latest AS (SELECT k1, k2, fam, d, w FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY k1, k2, fam, d
       |  ORDER BY t DESC, STRUCT(*)) AS rn FROM ${p}_q) WHERE rn = 1)
       |SELECT s.id, s.k1, s.k2, s.zone, s.d, s.t, s.v, l.w FROM s_rows s
       |LEFT JOIN latest l ON s.k1 = l.k1 AND s.k2 = l.k2 AND s.fam = l.fam AND s.d = l.d""".stripMargin

  private def inputs(p: String): Unit = {
    spark.sql(s"CREATE TABLE ${p}_s USING DELTA $cdf AS ${generated(0, rows, "'1,2,3' AS zones")}")
    spark.sql(s"CREATE TABLE ${p}_q USING DELTA $cdf AS ${generated(0, rows, "id % 89 AS w")}")
  }

  /** The view `<p>_v` and the rows its CREATE read. */
  private def create(p: String): Long =
    rowsRead(sql(s"CREATE MATERIALIZED VIEW ${p}_v REFRESH POLICY INCREMENTAL STRICT AS ${query(p)}").collect())

  /** Lookup rows `from` until `from + n`, each later than every earlier row of its key. */
  private def relookup(p: String, from: Long, n: Long): Unit =
    spark.sql(s"INSERT INTO ${p}_q ${generated(from, from + n, "id % 89 AS w")}")

  private def same(a: DataFrame, b: DataFrame): Boolean = a.exceptAll(b).isEmpty && b.exceptAll(a).isEmpty

  /** The rows a view's change feed deleted and inserted after `before`, and the rows its table lost and gained. */
  private final class Feed(
      val deleted: DataFrame,
      val inserted: DataFrame,
      val removed: DataFrame,
      val added: DataFrame
  )

  private def feed(view: String, before: Long, columns: Seq[String]): Feed = {
    val location = mvDataLocation(view)
    val after    = mvDataVersion(view)
    def at(version: Long) =
      spark.read.format("delta").option("versionAsOf", version).load(location).select(columns.map(col): _*)
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", before + 1)
      .load(location)
    def changed(kinds: String*) = changes.where(col("_change_type").isin(kinds: _*)).select(columns.map(col): _*)
    new Feed(
      changed("delete", "update_preimage"),
      changed("insert", "update_postimage"),
      at(before).exceptAll(at(after)),
      at(after).exceptAll(at(before))
    )
  }

  /** The step names of the view's latest refresh, with their details. */
  private def steps(view: String): Map[String, String] = {
    val all = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith(view))
    all.groupBy(_.refreshId).values.maxBy(_.head.profileTimestamp.getTime).map(s => s.stepName -> s.detail).toMap
  }

  it("reads the appended fact rows and the lookup once when only the fact grows") {
    inputs("lwl")
    val created = create("lwl")
    spark.sql(s"INSERT INTO lwl_s ${generated(rows, rows + rows / 50, "'1,2,3' AS zones")}")
    val refreshed = rowsRead(sql("REFRESH MATERIALIZED VIEW lwl_v").collect())
    assertMvCorrect("lwl_v", query("lwl"))
    withClue(s"CREATE read $created rows and REFRESH read $refreshed: ") {
      refreshed should be <= created * 3 / 4
    }
  }

  it("recomputes the view and writes only the changed rows when a lookup change reaches most of its keys") {
    inputs("lwr")
    // A NULL key: the lookup's window partitions those rows together, and the join never matches them.
    spark.sql(s"INSERT INTO lwr_s ${generated(rows, rows + 40, "'1,2,3' AS zones", nullKey)}")
    spark.sql(s"INSERT INTO lwr_q ${generated(rows, rows + 40, "id % 89 AS w", nullKey)}")
    val created = create("lwr")
    // Readers of the view, which must consume its change data incrementally.
    val down = "SELECT zone, COUNT(*) AS n, SUM(COALESCE(w, -1)) AS total FROM lwr_v GROUP BY zone"
    val kept = "SELECT id, zone, w FROM lwr_v WHERE zone <> '2'"
    sql(s"CREATE MATERIALIZED VIEW lwr_down REFRESH POLICY INCREMENTAL STRICT AS $down")
    sql(s"CREATE MATERIALIZED VIEW lwr_kept REFRESH POLICY INCREMENTAL STRICT AS $kept")
    val before = Seq("lwr_v", "lwr_down", "lwr_kept").map(view => view -> mvDataVersion(view)).toMap
    // 4,000 of the lookup's 5,280 keys get a later row, as do NULL keys.
    relookup("lwr", 4 * rows, 4000)
    spark.sql(s"INSERT INTO lwr_q ${generated(5 * rows, 5 * rows + 10, "id % 89 AS w", nullKey)}")
    val refreshed = rowsRead(sql("REFRESH MATERIALIZED VIEW lwr_v").collect())
    Seq("lwr_down", "lwr_kept").foreach(view => sql(s"REFRESH MATERIALIZED VIEW $view").collect())
    assertMvCorrect("lwr_v", query("lwr"))
    assertMvCorrect("lwr_down", down)
    assertMvCorrect("lwr_kept", kept)
    val taken = steps("lwr_v")
    taken.get(StrictRecomputeDiff.GateStep).exists(_.startsWith("fired=true")) shouldBe true
    taken.keySet should contain(StrictRecomputeDiff.Step)
    // The view's one commit carries exactly its change.
    mvDataVersion("lwr_v") shouldBe before("lwr_v") + 1
    val view = feed("lwr_v", before("lwr_v"), Seq("id", "k1", "k2", "zone", "d", "t", "v", "w"))
    same(view.deleted, view.removed) shouldBe true
    same(view.inserted, view.added) shouldBe true
    // A reader's key-slice write can republish an unchanged row of its slice as a delete and an identical insert, so
    // each reader's feed nets to its change.
    Seq("lwr_down" -> Seq("zone", "n", "total"), "lwr_kept" -> Seq("id", "zone", "w")).foreach {
      case (reader, columns) =>
        val f = feed(reader, before(reader), columns)
        withClue(s"$reader: ") {
          same(f.deleted.exceptAll(f.inserted), f.removed) shouldBe true
          same(f.inserted.exceptAll(f.deleted), f.added) shouldBe true
        }
    }
    // The projection reader rewrote only the rows the change reached, not all of its rows.
    feed("lwr_kept", before("lwr_kept"), Seq("id", "zone", "w")).deleted.count() should be <
      spark.table("lwr_kept").count()
    spark.read
      .format("delta")
      .load(mvDataLocation("lwr_v"))
      .groupBy("id", "zone")
      .count()
      .where(col("count") > 1)
      .isEmpty shouldBe true
    withClue(s"CREATE read $created rows and REFRESH read $refreshed: ") {
      refreshed should be <= created * 3
    }
  }

  it("keeps the partition replacement for a lookup change that reaches few keys, or with the switch off") {
    inputs("lwk")
    create("lwk")
    relookup("lwk", 4 * rows, 10)
    sql("REFRESH MATERIALIZED VIEW lwk_v").collect()
    assertMvCorrect("lwk_v", query("lwk"))
    val small = steps("lwk_v")
    small.get(StrictRecomputeDiff.GateStep).exists(_.startsWith("fired=false")) shouldBe true
    small.keySet should contain(WindowPartitionKeys.Step)
    small.keySet should not contain StrictRecomputeDiff.Step
    relookup("lwk", 6 * rows, 4000)
    spark.conf.set(FeatureGate.StrictRecomputeDiffEnabledKey, "false")
    try sql("REFRESH MATERIALIZED VIEW lwk_v").collect()
    finally spark.conf.unset(FeatureGate.StrictRecomputeDiffEnabledKey)
    assertMvCorrect("lwk_v", query("lwk"))
    val off = steps("lwk_v")
    off.keySet should contain(WindowPartitionKeys.Step)
    off.keySet should not contain StrictRecomputeDiff.GateStep
  }
}
