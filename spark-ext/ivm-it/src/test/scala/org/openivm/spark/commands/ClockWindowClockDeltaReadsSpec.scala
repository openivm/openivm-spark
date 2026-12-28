package org.openivm.spark.commands

import org.apache.logging.log4j.LogManager
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.concurrent.atomic.AtomicLong

/** What a refresh reads when only the clock moved, over the staging shape on stub inputs (#506): a UNION ALL of
  * skip-listed typed inputs, each with a month window, under a 197-hour floor, a ceiling at the clock and a lookup join.
  * A whole recompute reads the inputs through the windows and the whole view. The region refresh reads the view's rows
  * the floor drops and the inputs' rows the ceiling admits, which Delta can skip files by when the instants are typed.
  */
class ClockWindowClockDeltaReadsSpec extends IvmParitySpecBase("clock-window-clock-delta-reads") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaAutoCompactKey                      -> "false",
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> "cwcdr_landing",
    "spark.sql.session.timeZone"                         -> "UTC",
    // Delta skips files by their statistics, as production tables keep them; a file holds a day of an input.
    "spark.databricks.delta.stats.collect"               -> "true",
    "spark.databricks.delta.dataSkipping.numIndexedCols" -> "32",
    "spark.sql.files.maxRecordsPerFile"                  -> "1440"
  )

  private val log     = LogManager.getLogger(getClass)
  private val hash    = "2f3a4b5c6d7e8f9a0b1c2d3e4f5a6b7c"
  private val instant = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0      = Instant.parse("2026-03-20T10:30:00Z")
  private val Inputs  = 8
  private val Days    = 12
  private val PerDay  = 1440

  private def frozen(query: String, at: Instant): String =
    query.replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${instant.format(at)}'")

  /** The rows the tasks of `body` read from files. */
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

  /** Skip-listed inputs with one commit per day of rows a minute apart, the newest a minute before `T0`. */
  private def seed(p: String, typed: Boolean): Seq[String] = {
    spark.sql("CREATE DATABASE IF NOT EXISTS cwcdr_landing")
    sql(s"CREATE TABLE ${p}_dim (feed_name STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_dim VALUES ${(0 until Inputs by 2).map(i => s"('${p}_t$i')").mkString(", ")}")
    (0 until Inputs).map { i =>
      val table = s"cwcdr_landing.${p}_t$i"
      sql(
        s"CREATE TABLE $table (id STRING, logged_at ${if (typed) "TIMESTAMP" else "STRING"}, region STRING, " +
          "resource STRING, event_month STRING) USING DELTA PARTITIONED BY (event_month)"
      )
      (0 until Days).foreach { d =>
        val first = T0.getEpochSecond - (Days - d).toLong * 86400L
        spark
          .range(PerDay.toLong)
          .selectExpr(
            "id AS n",
            s"concat('${p}_${i}_${d}_', id) AS id",
            s"timestamp_seconds($first + id * 60) AS at"
          )
          .selectExpr(
            "id",
            if (typed) "at AS logged_at" else "date_format(at, 'yyyy-MM-dd HH:mm:ss') AS logged_at",
            "CASE WHEN n % 7 = 0 THEN 'brazilsouth' WHEN n % 2 = 0 THEN 'eastus' ELSE 'westus' END AS region",
            s"concat('RES/', n % 50, '/$i') AS resource",
            "date_format(at, 'yyyyMM') AS event_month"
          )
          .write
          .format("delta")
          .mode("append")
          .saveAsTable(table)
      }
      table
    }
  }

  private def body(p: String, tables: Seq[String]): String = {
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
       |LEFT JOIN ${p}_dim AS d ON r.feed_name = d.feed_name""".stripMargin
  }

  /** The rows a whole recompute and a region refresh read when the clock moves an hour past the views' CREATE. */
  private def measure(p: String, typed: Boolean): (Long, Long) = {
    val query = body(p, seed(p, typed))
    val views = Seq(s"${p}_whole", s"${p}_region")
    EvaluationClock.withFixedClock(T0) {
      views.foreach { view =>
        sql(
          s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
            s"REFRESH POLICY INCREMENTAL STRICT AS $query"
        ).collect()
      }
    }
    val at = T0.plusSeconds(3600L)
    def refresh(view: String): Long = rowsRead {
      EvaluationClock.withFixedClock(at) {
        sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").collect()
      }
    }
    spark.conf.set(FeatureGate.ClockWindowClockDeltaEnabledKey, "false")
    val whole =
      try refresh(views.head)
      finally spark.conf.unset(FeatureGate.ClockWindowClockDeltaEnabledKey)
    val region = refresh(views(1))
    views.foreach(view => assertMvCorrect(view, frozen(query, at)))
    whole -> region
  }

  it("reads a fraction of what a whole recompute reads when only the clock moves") {
    val (textWhole, textRegion)   = measure("cwcdr_text", typed = false)
    val (typedWhole, typedRegion) = measure("cwcdr_typed", typed = true)
    log.info(
      s"clock-delta rows read for an hour's clock move with unchanged inputs: text instants whole=$textWhole " +
        s"region=$textRegion; typed instants whole=$typedWhole region=$typedRegion"
    )
    textRegion should be < textWhole
    typedRegion should be < typedWhole / 4
  }
}
