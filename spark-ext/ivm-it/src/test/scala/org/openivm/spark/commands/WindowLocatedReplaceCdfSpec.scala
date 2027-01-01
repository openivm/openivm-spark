package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart, SparkListenerTaskEnd}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.commands.DeletionVectorUtils
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.util.concurrent.atomic.AtomicLong

import scala.util.Random

/** Window refreshes that replace the stored rows of affected partitions, or of new winners, at the positions they read
  * them from.
  */
class WindowLocatedReplaceCdfSpec extends IvmParitySpecBase("window-located-replace") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey            -> "false",
    FeatureGate.ProfileRefreshKey                   -> "true",
    "spark.databricks.delta.stats.collect"          -> "true",
    "spark.databricks.delta.history.metricsEnabled" -> "true",
    "spark.sql.shuffle.partitions"                  -> "3",
    "spark.sql.adaptive.enabled"                    -> "true",
    "spark.openivm.delta.enableDeletionVectors"     -> "true"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  private final class Refreshed(
      val steps: Map[String, String],
      val read: Long,
      val jobs: Long,
      val tasks: Long,
      val before: Long,
      val after: Long,
      val cost: String
  ) {
    def located: Boolean = steps.contains("window_located_replace")
  }

  private def ranked(p: String): String =
    s"""SELECT k, account, LOWER(TRIM(place)) AS place,
       |  ROW_NUMBER() OVER (PARTITION BY k ORDER BY started DESC, account DESC, place DESC) AS rn
       |FROM ${p}_registry WHERE region = 'r00'""".stripMargin

  private def latest(p: String): String =
    s"""WITH v AS (
       |  SELECT k, account, started, place,
       |    ROW_NUMBER() OVER (PARTITION BY k ORDER BY started DESC, id DESC, account DESC, place DESC) AS rn
       |  FROM ${p}_registry WHERE region = 'r00')
       |SELECT k, account, started, COALESCE(NULLIF(TRIM(place), ''), 'none') AS place FROM v WHERE rn = 1""".stripMargin

  private def create(p: String, keys: Int): Unit = {
    sql(
      s"CREATE TABLE ${p}_registry (id BIGINT, k STRING, account INT, place STRING, started INT, region STRING) USING DELTA"
    )
    // Three versions of each key, one key without a name, and as many rows again in a region the views leave out.
    sql(
      s"""INSERT INTO ${p}_registry
         |SELECT id, IF(id % $keys = 5, NULL, concat('k', id % $keys)), CAST(id % 11 AS INT), concat(' P', id % 7),
         |  CAST(id % 1000 AS INT), IF(id < ${3 * keys}, 'r00', 'r01')
         |FROM range(${6 * keys})""".stripMargin
    )
    // Exact duplicates of stored rows.
    sql(s"INSERT INTO ${p}_registry SELECT * FROM ${p}_registry WHERE id % 97 = 0")
    Seq("ranked" -> ranked(p), "latest" -> latest(p)).foreach { case (kind, body) =>
      sql(
        s"CREATE MATERIALIZED VIEW ${p}_$kind TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $body"
      )
      sql(s"CREATE MATERIALIZED VIEW ${p}_${kind}_places AS ${places(p, kind)}")
    }
  }

  private def places(p: String, kind: String): String =
    s"SELECT place, COUNT(*) AS n, SUM(account) AS accounts FROM ${p}_$kind GROUP BY place"

  private def bagDiff(a: DataFrame, b: DataFrame): Long = a.exceptAll(b).count() + b.exceptAll(a).count()

  private val tasksRun = new AtomicLong()

  private def measured[A](run: => A): (A, Long, Long, Long) = {
    val read = new AtomicLong()
    val jobs = new AtomicLong()
    tasksRun.set(0L)
    val tasks = new SparkListener {
      override def onJobStart(start: SparkListenerJobStart): Unit = { jobs.incrementAndGet(); () }
      override def onTaskEnd(end: SparkListenerTaskEnd): Unit = {
        tasksRun.incrementAndGet()
        Option(end.taskMetrics).foreach(m => read.addAndGet(m.inputMetrics.recordsRead))
      }
    }
    val sc = spark.sparkContext
    OpenIvmCostCountBus.drain(sc)
    sc.addSparkListener(tasks)
    val start = System.nanoTime()
    try {
      val value = run
      OpenIvmCostCountBus.drain(sc)
      (value, read.get(), jobs.get(), (System.nanoTime() - start) / 1000000L)
    } finally sc.removeSparkListener(tasks)
  }

  /** Refreshes the view and the view that reads its feed. Checks both against a recompute, and the feed against the rows
    * before and after.
    */
  private def refresh(p: String, kind: String, changedKeys: Option[String] = None): Refreshed = {
    val (view, body) = (s"${p}_$kind", if (kind == "ranked") ranked(p) else latest(p))
    val before       = mvDataVersion(view)
    val (receipt, read, jobs, elapsed) = measured {
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    }
    val tasks = tasksRun.get()
    val (full, ctasRead, ctasMs) = changedKeys match {
      case Some(_) =>
        val full                = s"${view}_full"
        val (_, records, _, ms) = measured(sql(s"CREATE TABLE $full USING DELTA AS $body").collect())
        (spark.table(full), records, ms)
      case None => (sql(body), 0L, 0L)
    }
    Set("incremental_executed", "no_pending_deltas") should contain(receipt.getAs[String]("outcome"))
    val after = mvDataVersion(view)
    after should be <= before + 1
    withClue("recompute: ")(bagDiff(spark.table(view), full) shouldBe 0L)
    if (after > before) {
      val columns                             = spark.table(view).columns.map(c => s"`$c`").toSeq
      val path                                = mvDataLocation(view)
      def rows(version: Long)                 = spark.read.format("delta").option("versionAsOf", version).load(path)
      def pick(frame: DataFrame)              = frame.selectExpr(columns: _*)
      val feed                                = spark.read.format("delta").option("readChangeFeed", "true")
      val changes                             = feed.option("startingVersion", after).load(path)
      def side(first: String, second: String) = pick(changes.where(s"_change_type IN ('$first', '$second')"))
      withClue("feed: ") {
        bagDiff(
          pick(rows(before)).unionAll(side("insert", "update_postimage")),
          pick(rows(after)).unionAll(side("delete", "update_preimage"))
        ) shouldBe 0L
      }
      changedKeys.foreach { predicate =>
        bagDiff(pick(rows(before)).where(predicate), side("delete", "update_preimage")) shouldBe 0L
        bagDiff(full.where(predicate), side("insert", "update_postimage")) shouldBe 0L
      }
    }
    sql(s"REFRESH MATERIALIZED VIEW ${view}_places")
    withClue("downstream: ")(bagDiff(spark.table(s"${view}_places"), sql(places(p, kind))) shouldBe 0L)
    val steps = RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.refreshId == receipt.getAs[String]("refresh_id"))
      .map(s => s.stepName -> s.detail)
      .toMap
    new Refreshed(
      steps,
      read,
      jobs,
      tasks,
      before,
      after,
      s"refresh=$read records/$jobs jobs/$tasks tasks/$elapsed ms; CTAS=$ctasRead records/$ctasMs ms"
    )
  }

  it("reads the source and the view once each") {
    val keys = 40000
    create("wlr", keys)
    // More keys than a literal predicate holds: new versions, new keys and the key without a name.
    sql(
      s"INSERT INTO wlr_registry SELECT 900000 + id, IF(id = 5, NULL, concat('k', id * 7)), 3, ' New ', 5000, 'r00' FROM range(1500)"
    )
    val source = spark.table("wlr_registry").count()
    Seq("ranked", "latest").foreach { kind =>
      val stored = spark.table(s"wlr_$kind").count()
      val done   = refresh("wlr", kind)
      withClue(s"$kind ${done.steps}: ") {
        done.located shouldBe true
        // One scan of the view and, where the partitions are recomputed, one of the source. The rest are reads of the
        // batch and of rows the refresh staged.
        val once = stored + (if (kind == "ranked") source else 0L)
        done.read should be < once + stored / 2
      }
    }
  }

  it("replaces the partitions of a few changed keys at their positions") {
    create("wlq", 4000)
    // Few enough keys for a literal predicate: new versions, a new key and the key without a name.
    sql(
      "INSERT INTO wlq_registry SELECT 900000 + id, IF(id = 5, NULL, concat('k', id * 7)), 3, ' New ', 5000, 'r00' FROM range(8)"
    )
    val done = refresh("wlq", "ranked", Some("k IS NULL OR k IN ('k0', 'k7', 'k14', 'k21', 'k28', 'k42', 'k49')"))
    info(done.cost)
    withClue(s"${done.cost} ${done.steps}: ") {
      done.after shouldBe done.before + 1L
      done.located shouldBe true
      done.jobs should be < 30L
    }
    // A change that leaves a key without rows removes its partition.
    sql("DELETE FROM wlq_registry WHERE k = 'k7'")
    sql("DROP TABLE wlq_ranked_full")
    val emptied = refresh("wlq", "ranked", Some("k = 'k7'"))
    info(emptied.cost)
    withClue(s"${emptied.cost} ${emptied.steps}: ")(emptied.located shouldBe true)
    spark.table("wlq_ranked").where("k = 'k7'").count() shouldBe 0L
  }

  it("runs a few tasks for a few changed keys at the default shuffle width") {
    restartSpark(extraSparkConf + ("spark.sql.shuffle.partitions" -> "200"))
    try {
      create("wlw", 4000)
      sql(
        "INSERT INTO wlw_registry SELECT 900000 + id, IF(id = 5, NULL, concat('k', id * 7)), 3, ' New ', 5000, 'r00' FROM range(8)"
      )
      val done = refresh("wlw", "ranked", Some("k IS NULL OR k IN ('k0', 'k7', 'k14', 'k21', 'k28', 'k42', 'k49')"))
      info(done.cost)
      withClue(s"${done.cost} ${done.steps}: ") {
        done.located shouldBe true
        // No stage of the refresh is as wide as the 200 shuffle partitions.
        done.tasks should be < 200L
      }
    } finally restartSpark(extraSparkConf)
  }

  it("reuses located deletes while rewriting mixed files without deletion vectors") {
    val keys    = 20000
    val enable  = "spark.openivm.delta.enableDeletionVectors"
    val vectors = "spark.databricks.delta.merge.deletionVectors.persistent"
    restartSpark(extraSparkConf ++ Map(enable -> "false", vectors -> "false"))
    create("wlp", keys)
    sql(
      "INSERT INTO wlp_registry SELECT 900000 + id, IF(id=5,NULL,concat('k',id*4)), 3, ' New ', 5000, 'r00' FROM range(1800)"
    )
    try
      Seq("ranked", "latest").foreach { kind =>
        val path = mvDataLocation(s"wlp_$kind")
        val head = DeltaLog.forTable(spark, new Path(path)).update()
        DeletionVectorUtils.deletionVectorsWritable(head) shouldBe false
        val done = refresh(
          "wlp",
          kind,
          Some("k IS NULL OR (substring(k,2) % 4 = 0 AND CAST(substring(k,2) AS INT) < 7200 AND k <> 'k20')")
        )
        withClue(s"$kind ${done.cost}: ") {
          done.after shouldBe done.before + 1L
          done.located shouldBe (kind == "ranked")
          if (kind == "ranked") {
            done.steps.keySet should contain("window_single_file_count")
            done.jobs should be < (if (spark.version.startsWith("3.")) 25L else 19L)
            val metrics = sql(s"DESCRIBE HISTORY delta.`$path`").head().getAs[Map[String, String]]("operationMetrics")
            metrics("numTargetRowsCopied").toLong should be > 0L
          }
        }
      }
    finally restartSpark(extraSparkConf)
  }

  it("matches a recompute over random batches of several commits, and so does a view that reads the feed") {
    val random = new Random(20261227)
    val keys   = 3000
    create("wlx", keys)
    def n(bound: Int) = random.nextInt(bound)
    var id            = 1000000L
    def insert(count: Int, key: String, region: String): String = {
      id += count
      s"INSERT INTO wlx_registry SELECT $id + id, $key, CAST(id % 13 AS INT), concat(' p', id % ${1 + n(9)}), " +
        s"${n(1500)} + CAST(id % 3 AS INT), '$region' FROM range($count)"
    }
    val appends: Seq[() => String] = Seq(
      () => insert(1200 + n(1500), s"concat('k', id * ${1 + n(3)})", "r00"),
      () => insert(1200 + n(500), s"concat('new', ${n(9)}, '-', id)", "r00"),
      () => insert(1200 + n(300), "concat('k', id)", "r01"),
      () => insert(1 + n(4), "NULL", "r00"),
      () => s"INSERT INTO wlx_registry SELECT * FROM wlx_registry WHERE id % 89 = ${n(89)}"
    )
    val changes: Seq[() => String] = Seq(
      () => s"DELETE FROM wlx_registry WHERE id % 5 = ${n(5)} AND started % 3 = ${n(3)}",
      () => s"DELETE FROM wlx_registry WHERE k IS NULL OR k LIKE 'k1${n(9)}%'",
      () => s"UPDATE wlx_registry SET region = IF(region = 'r00', 'r01', 'r00') WHERE id % 7 = ${n(7)}",
      () => s"UPDATE wlx_registry SET k = IF(id % 2 = 0, NULL, concat('k', id % 50)) WHERE id % 61 = ${n(61)}",
      () => s"UPDATE wlx_registry SET started = started + ${n(900)}, place = ' Up ' WHERE id % 3 = ${n(3)}"
    )
    val located = scala.collection.mutable.Map("ranked" -> 0, "latest" -> 0)
    (1 to 14).foreach { batch =>
      // Batches of appends only, which the rank-one view compares with its stored winners, and mixed ones.
      val from    = if (batch % 3 == 0) appends ++ changes else appends
      val applied = if (batch == 7) Nil else Seq.fill(1 + n(3))(from(n(from.size))())
      withClue(s"batch $batch: ${applied.mkString("; ")}: ") {
        applied.foreach(sql(_))
        Seq("ranked", "latest").foreach { kind =>
          withClue(s"$kind: ")(if (refresh("wlx", kind).located) located(kind) += 1)
        }
      }
    }
    withClue(located)(located.values.min should be > 3)
  }
}
