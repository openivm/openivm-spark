package org.openivm.spark.bench

import java.io.{File, PrintWriter}
import java.time.{Instant, LocalDate, ZoneOffset}
import java.time.format.DateTimeFormatter

import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.commands.{EvaluationClock, MaterializedViewLifecycle, RetainedCaptureSpec}
import org.openivm.spark.common.{FeatureGate, MvCatalog, RetainedDeltaRows}
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBRegistry, RocksDBCodec}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** The retained state of a wide skipping input under a seven-day lookback over simulated days, with and without
  * raising its floor. The producer keeps four days, a commit each view skips. Writes one line per day and view to
  * `target/retained-floor-state.tsv`: rows held, live bytes of the retained chain, and bytes of the view's store on
  * disk, dropped keys included until compaction removes them.
  *
  * Run: ivmIt/testOnly org.openivm.spark.bench.RetainedFloorStateSizeHarness -- -n org.openivm.spark.tags.MicroBenchmark
  */
class RetainedFloorStateSizeHarness extends IvmParitySpecBase("retained-floor-state-size") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaAutoCompactKey      -> "false",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val Days       = 20
  private val History    = 10
  private val RowsPerDay = 2000
  private val day0       = LocalDate.now(ZoneOffset.UTC).minusDays(Days + 30L)
  private val options    = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
  private val hash       = "7d1c4b2a9e8f3a6b5c4d3e2f1a0b9c8d"

  private def ymd(day: LocalDate): String   = day.format(DateTimeFormatter.BASIC_ISO_DATE)
  private def noon(day: LocalDate): Instant = day.atTime(12, 0).toInstant(ZoneOffset.UTC)

  private def bytes(file: File): Long =
    if (file.isDirectory) Option(file.listFiles()).fold(0L)(_.map(bytes).sum) else file.length()

  it(
    "measures the retained state of a lookback view over simulated days, with and without pruning",
    MicroBenchmarkTag
  ) {
    val views = Seq("rfss_pruned" -> true, "rfss_kept" -> false)
    views.foreach { case (view, _) =>
      spark.sql(
        s"CREATE TABLE ${view}_src (id BIGINT, url STRING, body STRING, attrs MAP<STRING, STRING>, ymd STRING) " +
          "USING DELTA PARTITIONED BY (ymd)"
      )
    }
    var next = 0L
    def load(day: LocalDate): Unit = {
      views.foreach { case (view, _) =>
        spark.sql(
          s"""INSERT INTO ${view}_src SELECT $next + id, concat('https://example.test/r/', CAST($next + id AS STRING)),
             |  concat_ws('', transform(sequence(1, 6),
             |    i -> sha2(concat(CAST($next + id AS STRING), '-', CAST(i AS STRING)), 512))),
             |  map('k', CAST(id % 7 AS STRING)), '${ymd(day)}'
             |FROM range($RowsPerDay)""".stripMargin
        )
      }
      next += RowsPerDay
    }
    def pruning[A](enabled: Boolean)(body: => A): A = {
      spark.conf.set(FeatureGate.RetainedFloorPruningEnabledKey, enabled.toString)
      try body
      finally spark.conf.unset(FeatureGate.RetainedFloorPruningEnabledKey)
    }

    (History - 1 to 0 by -1).foreach(back => load(day0.minusDays(back.toLong)))
    EvaluationClock.withFixedClock(noon(day0)) {
      views.foreach { case (view, _) =>
        sql(
          s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
            s"REFRESH POLICY INCREMENTAL STRICT AS SELECT id, url, body, attrs['k'] AS k, ymd FROM ${view}_src " +
            s"$options WHERE ymd >= date_format(date_sub(current_date(), 7), 'yyyyMMdd')"
        ).collect()
      }
    }

    val report = new File("target/retained-floor-state.tsv")
    val out    = new PrintWriter(report)
    out.println("day\tview\theld_rows\tchain_bytes\tstore_bytes")
    var held = Map.empty[String, Long]
    var peak = 0L
    try {
      (1 to Days).foreach { d =>
        val day = day0.plusDays(d.toLong)
        load(day)
        views.foreach { case (view, _) =>
          spark.sql(s"DELETE FROM ${view}_src WHERE ymd < '${ymd(day.minusDays(4))}'").collect()
        }
        views.foreach { case (view, prune) =>
          pruning(prune) {
            EvaluationClock.withFixedClock(noon(day)) {
              sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").collect()
            }
          }
          val id    = MvCatalog.lookup(spark, TableIdentifier(view)).get.name
          val path  = RetainedDeltaRows.statePath(spark, id.database.fold(id.table)(db => s"$db.${id.table}"))
          val db    = OpenIvmRocksDBRegistry.getOrOpen(spark, path, Seq.empty)
          val chain = db.prefixScan("default", RocksDBCodec.utf8("accepted_input:v1:")).map(_._2.length.toLong).sum
          val rows  = RetainedCaptureSpec.retained(spark, view, s"${view}_src").count()
          held += view -> rows
          if (prune) peak = math.max(peak, rows)
          out.println(s"$d\t$view\t$rows\t$chain\t${bytes(new File(path))}")
        }
      }
    } finally out.close()

    // A raised floor keeps the window plus three days, and rises once a quarter of the rows held fall below it.
    peak * 3 should be <= 10L * RowsPerDay * 4
    held("rfss_kept") shouldBe (History + Days).toLong * RowsPerDay
  }
}
