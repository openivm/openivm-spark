package org.openivm.spark.commands

import java.util.concurrent.atomic.AtomicLong

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A fact exploded per zone and LEFT JOINed to the latest row of each key of a lookup (#34). The lookup's ROW_NUMBER
  * makes the view a WINDOW_PARTITION view. An append of new fact rows changes no stored row, so its refresh must read
  * the appended rows and evaluate the lookup once, never the view's own rows. CREATE reads both inputs, as a full
  * recompute does.
  */
class LeftJoinWindowLookupReadSpec extends IvmParitySpecBase("left-join-window-lookup-read") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val rows = 20000L

  private def generated(from: Long, to: Long, column: String): String =
    s"""SELECT id, CAST(id % 32 AS INT) AS k1, CAST(id % 33 AS INT) AS k2, CAST(id % 3 AS INT) AS fam,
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

  it("reads the appended fact rows and the lookup once when only the fact grows") {
    val cdf = "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')"
    spark.sql(s"CREATE TABLE lwl_s USING DELTA $cdf AS ${generated(0, rows, "'1,2,3' AS zones")}")
    spark.sql(s"CREATE TABLE lwl_q USING DELTA $cdf AS ${generated(0, rows, "id % 89 AS w")}")
    val query =
      """WITH s_rows AS (SELECT *, EXPLODE(SPLIT(zones, ',')) AS zone FROM lwl_s),
        |latest AS (SELECT k1, k2, fam, d, w FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY k1, k2, fam, d
        |  ORDER BY t DESC, STRUCT(*)) AS rn FROM lwl_q) WHERE rn = 1)
        |SELECT s.id, s.k1, s.k2, s.zone, s.d, s.t, s.v, l.w FROM s_rows s
        |LEFT JOIN latest l ON s.k1 = l.k1 AND s.k2 = l.k2 AND s.fam = l.fam AND s.d = l.d""".stripMargin
    val created = rowsRead(sql(s"CREATE MATERIALIZED VIEW lwl_v REFRESH POLICY INCREMENTAL STRICT AS $query").collect())
    spark.sql(s"INSERT INTO lwl_s ${generated(rows, rows + rows / 50, "'1,2,3' AS zones")}")
    val refreshed = rowsRead(sql("REFRESH MATERIALIZED VIEW lwl_v").collect())
    assertMvCorrect("lwl_v", query)
    withClue(s"CREATE read $created rows and REFRESH read $refreshed: ") {
      refreshed should be <= created * 3 / 4
    }
  }
}
