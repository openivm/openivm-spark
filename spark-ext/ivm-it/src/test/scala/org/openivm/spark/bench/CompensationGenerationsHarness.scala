package org.openivm.spark.bench

import java.io.{File, PrintWriter}
import java.time.{Instant, LocalDate, ZoneOffset}
import java.time.format.DateTimeFormatter
import java.util.concurrent.atomic.AtomicLong

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.execution.{FileSourceScanExec, QueryExecution, SparkPlan}
import org.apache.spark.sql.execution.adaptive.{AdaptiveSparkPlanExec, QueryStageExec}
import org.apache.spark.sql.util.QueryExecutionListener
import org.openivm.spark.commands.{EvaluationClock, MaterializedViewLifecycle}
import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, MvCatalog, RewriteLineage}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.jdk.CollectionConverters._

/** The cost of a skipping input's compensation over simulated days, kept as one generation rewritten at each refresh
  * that skips a commit, and as generations. A projection keeps every row its input accepted; the producer keeps four
  * days and deletes the oldest each day but every fifth, a commit the views skip. Writes one line per day and view to
  * `target/compensation-generations.tsv`: the compensation's rows and generations, the bytes of the generations a
  * refresh left, the bytes of all of the view's generations on disk, and the rows and bytes its scans read from them.
  *
  * Run: ivmIt/testOnly org.openivm.spark.bench.CompensationGenerationsHarness -- -n org.openivm.spark.tags.MicroBenchmark
  */
class CompensationGenerationsHarness extends IvmParitySpecBase("compensation-generations") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaAutoCompactKey      -> "false",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val Days       = 60
  private val Kept       = 4
  private val RowsPerDay = 2000
  private val day0       = LocalDate.now(ZoneOffset.UTC).minusDays(Days + 30L)
  private val options    = "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
  private val hash       = "3c5e7a9b1d2f4a6c8e0b2d4f6a8c0e1d"
  private val json       = new ObjectMapper()

  private def ymd(day: LocalDate): String   = day.format(DateTimeFormatter.BASIC_ISO_DATE)
  private def noon(day: LocalDate): Instant = day.atTime(12, 0).toInstant(ZoneOffset.UTC)

  private def bytes(file: File): Long =
    if (file.isDirectory) Option(file.listFiles()).fold(0L)(_.map(bytes).sum) else file.length()

  /** Rows and bytes the scans of compensation tables read, outside their Delta logs. */
  private final class CompensationReads extends QueryExecutionListener {
    val rows  = new AtomicLong(0L)
    val bytes = new AtomicLong(0L)

    private def measure(node: SparkPlan): Unit = node match {
      case adaptive: AdaptiveSparkPlanExec => measure(adaptive.executedPlan)
      case stage: QueryStageExec           => measure(stage.plan)
      case scan: FileSourceScanExec if scan.relation.location.rootPaths.map(_.toString).exists { path =>
            path.contains("/_ivm/skipped_changes/") && !path.contains("_delta_log")
          } =>
        scan.metrics.get("numOutputRows").foreach(m => rows.addAndGet(m.value))
        scan.metrics.get("filesSize").foreach(m => bytes.addAndGet(m.value))
      case other =>
        other.children.foreach(measure)
        other.subqueries.foreach(measure)
    }

    override def onSuccess(name: String, qe: QueryExecution, durationNs: Long): Unit = measure(qe.executedPlan)
    override def onFailure(name: String, qe: QueryExecution, error: Exception): Unit = ()
  }

  it("measures a compensation kept whole and as generations over simulated days", MicroBenchmarkTag) {
    // One generation, rewritten whole at each refresh that skips a commit, and the default count of generations.
    val views  = Seq("cgh_whole" -> Some("1"), "cgh_layered" -> None)
    val ledger = "cgh_ledger"
    (views.map(v => s"${v._1}_src") :+ ledger).foreach { table =>
      spark.sql(s"CREATE TABLE $table (id BIGINT, body STRING, ymd STRING) USING DELTA PARTITIONED BY (ymd)")
    }
    var next = 0L
    def load(day: LocalDate): Unit = {
      (views.map(v => s"${v._1}_src") :+ ledger).foreach { table =>
        spark.sql(
          s"""INSERT INTO $table SELECT $next + id,
             |  concat_ws('', transform(sequence(1, 3),
             |    i -> sha2(concat(CAST($next + id AS STRING), '-', CAST(i AS STRING)), 512))), '${ymd(day)}'
             |FROM range($RowsPerDay)""".stripMargin
        )
      }
      next += RowsPerDay
    }
    def retain(day: LocalDate): Unit =
      views.foreach { case (view, _) =>
        spark.sql(s"DELETE FROM ${view}_src WHERE ymd <= '${ymd(day.minusDays(Kept.toLong))}'").collect()
      }
    def generations(view: String): Int = {
      val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
      json
        .readTree(meta.properties(DeltaSourcePolicy.Property))
        .get("sources")
        .elements()
        .asScala
        .flatMap(e => Option(e.get("compensation")))
        .map(c => Option(c.get("generations")).fold(1)(_.size()))
        .sum
    }
    def compensated(view: String): Long = {
      val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
      json
        .readTree(meta.properties(DeltaSourcePolicy.Property))
        .get("sources")
        .elements()
        .asScala
        .flatMap(e => Option(e.get("compensation")))
        .map(_.get("rows").asLong())
        .sum
    }
    val root = new File(warehouseDir, "_ivm/skipped_changes")
    // The view's generations, where the engine keeps them: superseded ones stay for the retention, which no simulated
    // day passes.
    def stored(view: String): Map[String, Long] = {
      val location = MvCatalog.lookup(spark, TableIdentifier(view)).get.location
      Option(new File(root, RewriteLineage.sha256Utf8(location)).listFiles()).toSeq.flatten
        .filter(_.isDirectory)
        .map(g => g.getAbsolutePath -> bytes(g))
        .toMap
    }

    (Kept - 1 to 0 by -1).foreach(back => load(day0.minusDays(back.toLong)))
    EvaluationClock.withFixedClock(noon(day0)) {
      views.foreach { case (view, _) =>
        sql(
          s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
            s"REFRESH POLICY INCREMENTAL STRICT AS SELECT id, body, ymd FROM ${view}_src $options"
        ).collect()
      }
    }

    val out = new PrintWriter(new File("target/compensation-generations.tsv"))
    try {
      out.println(
        "day\tview\tskipped\tcompensation_rows\tgenerations\tbytes_left\tbytes_on_disk\trows_read\tbytes_read\trefresh_ms"
      )
      (1 to Days).foreach { n =>
        val day     = day0.plusDays(n.toLong)
        val skipped = n % 5 != 0
        load(day)
        if (skipped) retain(day)
        views.foreach { case (view, cap) =>
          cap.foreach(spark.conf.set(FeatureGate.CompensationGenerationsKey, _))
          val reads  = new CompensationReads
          val before = stored(view).keySet
          OpenIvmCostCountBus.drain(spark.sparkContext)
          spark.listenerManager.register(reads)
          val started = System.nanoTime()
          try
            EvaluationClock.withFixedClock(noon(day)) {
              sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").collect()
            }
          finally {
            OpenIvmCostCountBus.drain(spark.sparkContext)
            spark.listenerManager.unregister(reads)
            spark.conf.unset(FeatureGate.CompensationGenerationsKey)
          }
          val ms    = (System.nanoTime() - started) / 1000000L
          val after = stored(view)
          val left  = after.filter { case (path, _) => !before.contains(path) }.values.sum
          out.println(
            Seq(
              n,
              view,
              skipped,
              compensated(view),
              generations(view),
              left,
              after.values.sum,
              reads.rows.get(),
              reads.bytes.get(),
              ms
            ).mkString("\t")
          )
          out.flush()
          if (n % 20 == 0 || n == Days) assertMvCorrect(view, s"SELECT id, body, ymd FROM $ledger")
        }
      }
    } finally out.close()
  }
}
