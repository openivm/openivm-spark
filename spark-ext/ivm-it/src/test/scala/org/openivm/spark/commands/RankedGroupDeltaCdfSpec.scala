package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageCompleted}
import org.apache.spark.sql.DataFrame
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Groups over the latest row of each partition, numbered globally: a refresh moves the changed winners between the
  * stored totals instead of reading every row of the changed months again.
  */
class RankedGroupDeltaCdfSpec extends IvmParitySpecBase("ranked-group-delta") with CdfMode {
  override protected def compiledProgramOnly: Boolean = true

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                               -> "true",
    "spark.openivm.refresh.groupProjectionAffectedKeys.enabled" -> "true",
    "spark.buffer.pageSize"                                     -> "1m",
    "spark.sql.autoBroadcastJoinThreshold"                      -> "10485760"
  )

  private def define(source: String, size: String = "SUM(capacity)", tier: String = "tier"): String =
    s"""WITH latest AS (
       |  SELECT at, who, plan, tier, active, capacity, month,
       |    ROW_NUMBER() OVER (PARTITION BY who, month ORDER BY at DESC, plan DESC, tier DESC, active DESC,
       |      capacity DESC) AS rn
       |  FROM (
       |    SELECT at, who, plan, $tier AS tier, active, capacity,
       |      TRY_CAST(YEAR(CAST(at AS DATE)) * 10000 + MONTH(CAST(at AS DATE)) * 100 + 1 AS INT) AS month
       |    FROM $source
       |  )
       |  WHERE at >= TRY_CAST('2024-12-31' AS DATE) + INTERVAL '-365' DAY
       |), deduped AS (
       |  SELECT at, who, plan, tier, active, capacity, month FROM latest WHERE rn = 1
       |), agg AS (
       |  SELECT month, plan, tier, SUM(CASE WHEN active = TRUE THEN 1 ELSE 0 END) AS active_count,
       |    COUNT(DISTINCT who) AS total_count, $size AS capacity_count
       |  FROM deduped GROUP BY month, plan, tier
       |)
       |SELECT TRY_CAST(ROW_NUMBER() OVER (
       |    ORDER BY month NULLS FIRST, plan NULLS FIRST, tier NULLS FIRST) AS INT) AS id,
       |  month, plan, tier, TRY_CAST(active_count AS INT) AS active_count,
       |  TRY_CAST(total_count AS INT) AS total_count, TRY_CAST(capacity_count AS INT) AS capacity_count
       |FROM agg WHERE total_count > 0""".stripMargin

  private def create(name: String, query: String => String = define(_)): Unit = {
    sql(
      s"""CREATE TABLE ${name}_events(at TIMESTAMP, who STRING, plan INT, tier STRING, active BOOLEAN, capacity INT,
         |  note STRING) USING DELTA""".stripMargin
    )
    sql(
      s"""INSERT INTO ${name}_events VALUES
         |  (TIMESTAMP'2024-01-03 10:00:00','ann',1,'a',true,10,''), (TIMESTAMP'2024-01-09 10:00:00','ann',2,'a',true,20,''),
         |  (TIMESTAMP'2024-01-04 10:00:00','bob',2,'a',false,5,''), (TIMESTAMP'2024-01-04 10:00:00','bob',2,'a',false,5,''),
         |  (TIMESTAMP'2024-01-05 10:00:00','cy',NULL,NULL,NULL,1,''), (TIMESTAMP'2024-02-01 10:00:00','ann',2,NULL,true,20,''),
         |  (TIMESTAMP'2024-02-02 10:00:00','bob',NULL,'b',true,0,''), (TIMESTAMP'2024-02-02 10:00:00','dee',3,'b',true,7,''),
         |  (TIMESTAMP'2024-03-01 00:00:00','eve',1,'c',false,-4,''), (TIMESTAMP'2023-12-31 23:59:59','ann',9,'z',true,99,''),
         |  (NULL,'ann',9,'z',true,99,'')""".stripMargin
    )
    sql(s"CREATE MATERIALIZED VIEW ${name}_view REFRESH POLICY INCREMENTAL STRICT AS ${query(s"${name}_events")}")
  }

  private def steps(view: String, step: String): Int =
    RefreshProfileCatalog.scanAll(spark).count(r => r.viewName.endsWith(view) && r.stepName == step)

  private def rows(frame: DataFrame): Seq[String] = frame.collect().map(_.toString).sorted.toSeq

  /** Refreshes the view and compares every row, with its number, to a recompute. `moved` says whether the refresh
    * moved the changed winners between the stored groups.
    */
  private def refreshed(name: String, moved: Boolean, query: String => String = define(_)): Unit = {
    val view    = s"${name}_view"
    val repairs = steps(view, "ordinal_suffix_repair")
    val deltas  = steps(view, "ordinal_group_delta")
    refreshMv(view)
    recomputed(name, query)
    steps(view, "ordinal_suffix_repair") shouldBe repairs + 1
    withClue("moved the changed winners between the stored groups: ") {
      steps(view, "ordinal_group_delta") shouldBe deltas + (if (moved) 1 else 0)
    }
  }

  private def recomputed(name: String, query: String => String = define(_)): Unit = {
    val expected = spark.sql(query(s"${name}_events"))
    rows(spark.table(s"${name}_view").selectExpr(expected.columns.toSeq: _*)) shouldBe rows(expected)
  }

  it("moves the changed winners between the stored groups") {
    create("moves")
    def change(statements: String*): Unit = {
      statements.foreach(s => sql(s.replace("events", "moves_events")))
      refreshed("moves", moved = true)
    }
    withClue("a later row moves its owner to a new group and empties the old one: ") {
      change("INSERT INTO events VALUES (TIMESTAMP'2024-03-02 00:00:00','eve',4,'d',true,6,'')")
    }
    withClue("a later row moves its owner to an existing group, and an earlier one changes nothing: ") {
      change(
        "INSERT INTO events VALUES (TIMESTAMP'2024-02-03 00:00:00','dee',NULL,'b',true,3,''), (TIMESTAMP'2024-01-01 00:00:00','bob',7,'q',true,3,'')"
      )
    }
    withClue("a new owner enters the group with NULL keys: ") {
      change("INSERT INTO events VALUES (TIMESTAMP'2024-01-31 00:00:00','fay',NULL,NULL,true,8,'')")
    }
    withClue("rows that tie on every column are one winner, whichever copies leave: ") {
      change("INSERT INTO events VALUES (TIMESTAMP'2024-01-04 10:00:00','bob',2,'a',false,5,'copy')")
      change("DELETE FROM events WHERE who = 'bob' AND note = 'copy'")
    }
    withClue("a tie in time is broken by the next sort key: ") {
      change("INSERT INTO events VALUES (TIMESTAMP'2024-02-02 10:00:00','bob',1,'b',false,2,'')")
    }
    withClue("a deleted winner gives way to the row before it: ") {
      change("DELETE FROM events WHERE who = 'ann' AND at = TIMESTAMP'2024-01-09 10:00:00'")
    }
    withClue("an update moves a row to another owner, another month and out of the range: ") {
      change("UPDATE events SET who = 'gus' WHERE who = 'dee'")
      change("UPDATE events SET at = TIMESTAMP'2024-05-05 05:05:05' WHERE who = 'cy'")
      change("UPDATE events SET at = TIMESTAMP'2023-05-05 05:05:05' WHERE who = 'cy'")
    }
    withClue("a row that comes and goes within one batch, next to a changed total: ") {
      change(
        "INSERT INTO events VALUES (TIMESTAMP'2024-02-28 00:00:00','ann',8,'x',true,1,'brief')",
        "UPDATE events SET capacity = capacity + 1 WHERE who = 'ann'",
        "DELETE FROM events WHERE note = 'brief'"
      )
    }
    withClue("a month without rows leaves: ") {
      change("DELETE FROM events WHERE at >= TIMESTAMP'2024-01-01' AND at < TIMESTAMP'2024-02-01'")
    }
    withClue("the last row leaves and rows come back: ") {
      change("DELETE FROM events WHERE at IS NOT NULL")
      change("INSERT INTO events VALUES (TIMESTAMP'2024-01-03 10:00:00','ann',1,'a',true,10,'')")
    }
  }

  it("equals a recompute after random changes") {
    create("random")
    val random = new scala.util.Random(11)
    def value() = {
      def nullable(v: String) = if (random.nextInt(6) == 0) "NULL" else v
      s"(TIMESTAMP'2024-0${1 + random.nextInt(3)}-0${1 + random.nextInt(4)} 00:00:00', 'p${random.nextInt(12)}', " +
        s"${nullable(random.nextInt(3).toString)}, ${nullable(s"'t${random.nextInt(2)}'")}, " +
        s"${nullable(random.nextBoolean().toString)}, ${random.nextInt(9) - 4}, '${random.nextInt(4)}')"
    }
    sql(s"INSERT INTO random_events VALUES ${Seq.fill(60)(value()).mkString(", ")}")
    refreshed("random", moved = true)
    (1 to 8).foreach { round =>
      withClue(s"round $round: ") {
        sql(s"INSERT INTO random_events VALUES ${Seq.fill(1 + random.nextInt(8))(value()).mkString(", ")}")
        random.nextInt(3) match {
          case 0 =>
            sql(s"DELETE FROM random_events WHERE who = 'p${random.nextInt(12)}' AND note <> '${random.nextInt(4)}'")
          case 1 =>
            sql(s"UPDATE random_events SET plan = ${random.nextInt(3)} WHERE who = 'p${random.nextInt(12)}'")
          case _ =>
            sql(s"UPDATE random_events SET who = 'p${random.nextInt(12)}' WHERE who = 'p${random.nextInt(12)}'")
        }
        refreshed("random", moved = true)
      }
    }
  }

  it("recomputes the changed months when the stored totals do not determine the new ones") {
    // A group of only unknown owners is not stored, and the sum of a group cannot tell NULL from zero.
    create("unknown")
    sql("INSERT INTO unknown_events VALUES (TIMESTAMP'2024-01-20 00:00:00',NULL,2,'a',true,100,'')")
    refreshed("unknown", moved = false)
    sql("INSERT INTO unknown_events VALUES (TIMESTAMP'2024-01-21 00:00:00','hal',2,'a',true,1,'')")
    refreshed("unknown", moved = false)
    sql("UPDATE unknown_events SET who = 'ian', capacity = NULL WHERE who IS NULL")
    refreshed("unknown", moved = false)
    sql("UPDATE unknown_events SET capacity = 4 WHERE who = 'ian'")
    refreshed("unknown", moved = false)
    sql("UPDATE unknown_events SET capacity = 5 WHERE who = 'ian'")
    refreshed("unknown", moved = true)
    // A sum beyond INT is stored as NULL.
    sql("INSERT INTO unknown_events VALUES (TIMESTAMP'2024-01-22 00:00:00','joe',2,'a',true,2147483647,'')")
    refreshed("unknown", moved = true)
    spark.table("unknown_view").where("capacity_count IS NULL").count() shouldBe 1L
    sql("DELETE FROM unknown_events WHERE who = 'joe'")
    refreshed("unknown", moved = false)
    // Without a broadcast the changed partitions cannot restrict the input cheaply.
    val threshold = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
    try {
      spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
      sql("INSERT INTO unknown_events VALUES (TIMESTAMP'2024-01-24 00:00:00','kim',2,'a',true,1,'')")
      refreshed("unknown", moved = false)
    } finally spark.conf.set("spark.sql.autoBroadcastJoinThreshold", threshold)
  }

  it("reads the winners of the changed partitions from a maintained view without shuffling its other rows") {
    val owners = 20000
    sql(
      "CREATE TABLE stream_base(at TIMESTAMP, who STRING, plan_name STRING, active BOOLEAN, capacity INT) USING DELTA"
    )
    sql("CREATE TABLE stream_plans(name STRING, plan INT) USING DELTA")
    sql("INSERT INTO stream_plans VALUES ('p0',0), ('p1',1), ('p2',2), ('p3',3)")
    sql(
      s"""INSERT INTO stream_base SELECT TIMESTAMP'2024-01-01 00:00:00' + make_dt_interval(CAST(id % 90 AS INT)),
         |  concat('o', id % 7000), concat('p', id % 5), id % 2 = 0, CAST(id % 11 AS INT) FROM range($owners)""".stripMargin
    )
    sql(
      """CREATE MATERIALIZED VIEW stream_events REFRESH POLICY INCREMENTAL STRICT AS
        |SELECT b.at, b.who, COALESCE(p.plan, -1) AS plan, CAST(NULL AS STRING) AS tier,
        |  COALESCE(b.active, FALSE) AS active, COALESCE(b.capacity, 0) AS capacity
        |FROM stream_base AS b LEFT JOIN stream_plans AS p ON b.plan_name = p.name""".stripMargin
    )
    sql(s"CREATE MATERIALIZED VIEW stream_view REFRESH POLICY INCREMENTAL STRICT AS ${define("stream_events")}")
    def change(statements: String*): Long = {
      statements.foreach(sql(_))
      refreshMv("stream_events")
      val written = new java.util.concurrent.atomic.AtomicLong()
      // The upstream view can publish a rewrite of its rows, so count only what the scans of the whole view shuffle.
      val scans = new SparkListener {
        override def onStageCompleted(end: SparkListenerStageCompleted): Unit = {
          val metrics = end.stageInfo.taskMetrics
          if (metrics.inputMetrics.recordsRead >= owners) written.addAndGet(metrics.shuffleWriteMetrics.recordsWritten)
        }
      }
      OpenIvmCostCountBus.drain(spark.sparkContext)
      spark.sparkContext.addSparkListener(scans)
      try refreshMv("stream_view")
      finally {
        OpenIvmCostCountBus.drain(spark.sparkContext)
        spark.sparkContext.removeSparkListener(scans)
      }
      steps("stream_view", "ordinal_group_delta_declined") shouldBe 0
      recomputed("stream")
      written.get()
    }
    // The first refresh proves the stored baseline. Measure the next batch against that proven cut.
    change("INSERT INTO stream_base VALUES (TIMESTAMP'2024-04-01','warm','p0',true,1)")
    val priorDeltas = steps("stream_view", "ordinal_group_delta")
    val priorProofs = steps("stream_view", "stored_rows_proof")
    val shuffled = change(
      "INSERT INTO stream_base VALUES (TIMESTAMP'2024-03-31 01:00:00','o1','p3',true,5), (TIMESTAMP'2024-02-01 00:00:00','new','p9',true,5)",
      "DELETE FROM stream_base WHERE who = 'o2' AND at >= TIMESTAMP'2024-02-01 00:00:00'"
    )
    withClue(s"shuffled $shuffled of $owners rows: ")(shuffled should be < owners / 100L)
    steps("stream_view", "stored_rows_proof") shouldBe priorProofs
    steps("stream_view", "ordinal_group_delta") shouldBe priorDeltas + 1
    // A changed lookup row moves many winners at once.
    change("UPDATE stream_plans SET plan = 7 WHERE name = 'p2'")
    steps("stream_view", "ordinal_group_delta") shouldBe priorDeltas + 2
  }

  it("keeps a malformed winner key distinct from the replacement character for text and numeric group keys") {
    val sized: String => String = define(_, tier = "LENGTH(tier)")
    Seq[(String, String => String)](("texts", define(_)), ("sizes", sized)).foreach { case (name, query) =>
      withClue(s"$name: ") {
        create(name, query)
        sql(s"INSERT INTO ${name}_events VALUES (TIMESTAMP'2024-01-24',CAST(X'41EFBFBD' AS STRING),2,'a',true,7,'')")
        refreshMv(s"${name}_view")
        val malformed = "(TIMESTAMP'2024-01-23',CAST(X'41FF' AS STRING),2,'a',true,1,'')"
        sql(s"INSERT INTO ${name}_events VALUES $malformed")
        refreshed(name, moved = true, query)
        sql(s"DELETE FROM ${name}_events WHERE hex(who) = '41FF'")
        refreshed(name, moved = true, query)
      }
    }
  }

  it("keeps the repair by month for a total whose column does not hold its exact value") {
    val rounded: String => String = define(_, size = "SUM(CAST(capacity AS DECIMAL(10,2)) / 3)")
    create("rounded", rounded)
    sql("INSERT INTO rounded_events VALUES (TIMESTAMP'2024-02-20 00:00:00','ann',2,'a',true,100,'')")
    refreshed("rounded", moved = false, rounded)
  }
}
