package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, V2WriteCommand}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.execution.{LogicalRDD, QueryExecution}
import org.apache.spark.sql.execution.datasources.SaveIntoDataSourceCommand
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.util.QueryExecutionListener
import org.openivm.spark.common.DeltaTableVersion
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.util.concurrent.atomic.AtomicLong
import scala.collection.mutable

/** A writer may run a replaceWhere's input more than once: Fabric's checks the predicate over every row, then writes
  * them. A slice overwrite hands it rows evaluated once, and evaluates once each CTE its definition reads repeatedly.
  */
class SliceOverwriteCdfSpec extends IvmParitySpecBase("slice-overwrite-cdf") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map("spark.sql.shuffle.partitions" -> "4")

  /** The inputs of the writes `body` runs. */
  private def written(body: => Unit): Seq[LogicalPlan] = {
    val plans = mutable.ArrayBuffer.empty[LogicalPlan]
    val listener = new QueryExecutionListener {
      override def onSuccess(funcName: String, qe: QueryExecution, durationNs: Long): Unit = plans.synchronized {
        plans ++= qe.analyzed.collect {
          case save: SaveIntoDataSourceCommand => save.query
          case write: V2WriteCommand           => write.query
        }
      }
      override def onFailure(funcName: String, qe: QueryExecution, exception: Exception): Unit = ()
    }
    spark.listenerManager.register(listener)
    try {
      body
      OpenIvmCostCountBus.drain(spark.sparkContext)
      plans.synchronized(plans.toList)
    } finally spark.listenerManager.unregister(listener)
  }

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

  private def staged(plans: Seq[LogicalPlan]): Boolean =
    plans.nonEmpty && plans.forall(_.collectLeaves().forall(_.isInstanceOf[LogicalRDD]))

  private def sameBag(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  private def source(name: String): Unit =
    spark.sql(
      s"CREATE TABLE $name USING DELTA AS " +
        "SELECT CAST(id % 7 AS INT) AS d, id AS k, CAST(id AS STRING) AS v FROM range(2000)"
    )

  private def path(table: String): String = DeltaTableVersion.deltaLogOption(spark, table).get.dataPath.toString

  private def overwrite(target: String, rows: DataFrame, filter: String): Seq[LogicalPlan] = {
    val option = DeltaSQLConf.REPLACEWHERE_DATACOLUMNS_WITH_CDF_ENABLED.key
    spark.conf.set(option, "true")
    try written(CompactCdfWrite.overwrite(rows, path(target), filter))
    finally spark.conf.unset(option)
  }

  it("writes a data-column slice of a change-feed table from rows evaluated once") {
    source("sov_src")
    spark.sql(
      "CREATE TABLE sov_t (d INT, k BIGINT, v STRING) USING DELTA " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    spark.sql("INSERT INTO sov_t SELECT d, k, 'old' FROM sov_src WHERE k < 40")
    val version = DeltaTableVersion.deltaLogOption(spark, "sov_t").get.update().version
    staged(overwrite("sov_t", spark.table("sov_src").where("d = 3"), "d = 3")) shouldBe true
    val kept = spark.sql("SELECT d, k, 'old' AS v FROM sov_src WHERE k < 40")
    val next = spark.sql("SELECT d, k, v FROM sov_src WHERE d = 3")
    sameBag(spark.table("sov_t"), kept.where("d <> 3").unionByName(next))
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .table("sov_t")
    sameBag(changes.where("_change_type = 'delete'").select("d", "k", "v"), kept.where("d = 3"))
    sameBag(changes.where("_change_type = 'insert'").select("d", "k", "v"), next)
  }

  it("writes a partition slice from rows evaluated once and leaves a whole overwrite to the writer") {
    source("sop_src")
    spark.sql("CREATE TABLE sop_t (d INT, k BIGINT, v STRING) USING DELTA PARTITIONED BY (d)")
    spark.sql("INSERT INTO sop_t SELECT d, k, 'old' FROM sop_src WHERE k < 40")
    staged(overwrite("sop_t", spark.table("sop_src").where("d = 5"), "d = 5")) shouldBe true
    val kept = spark.sql("SELECT d, k, 'old' AS v FROM sop_src WHERE k < 40 AND d <> 5")
    sameBag(spark.table("sop_t"), kept.unionByName(spark.sql("SELECT d, k, v FROM sop_src WHERE d = 5")))
    val whole = overwrite("sop_t", spark.table("sop_src"), "true")
    whole should not be empty
    staged(whole) shouldBe false
    sameBag(spark.table("sop_t"), spark.table("sop_src").select("d", "k", "v"))
  }

  it(
    "runs a keyed INSERT ... REPLACE WHERE over rows evaluated once, leaving REPLACE WHERE true and the clock to the writer"
  ) {
    source("sor_src")
    spark.sql(
      "CREATE TABLE sor_t (d INT, k BIGINT, v STRING) USING DELTA " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
    )
    spark.sql("INSERT INTO sor_t SELECT d, k, 'old' FROM sor_src WHERE k < 40")
    val target = s"delta.`${DeltaTableVersion.deltaLogOption(spark, "sor_t").get.dataPath}`"
    val option = DeltaSQLConf.REPLACEWHERE_DATACOLUMNS_WITH_CDF_ENABLED.key
    spark.conf.set(option, "true")
    try {
      val keyed = s"INSERT INTO $target REPLACE WHERE d = 3 SELECT d, k, v FROM sor_src WHERE d = 3"
      var ran   = Option.empty[DataFrame]
      staged(written { ran = StagedReplaceWhere.run(spark, keyed) }) shouldBe true
      ran should not be empty
      StagedReplaceWhere.run(spark, s"INSERT INTO $target REPLACE WHERE true SELECT d, k, v FROM sor_src") shouldBe None
      val clocked =
        s"INSERT INTO $target REPLACE WHERE d = 3 SELECT d, k, CAST(now() AS STRING) FROM sor_src WHERE d = 3"
      StagedReplaceWhere.run(spark, clocked) shouldBe None
    } finally spark.conf.unset(option)
    val kept = spark.sql("SELECT d, k, 'old' AS v FROM sor_src WHERE k < 40 AND d <> 3")
    sameBag(spark.table("sor_t"), kept.unionByName(spark.sql("SELECT d, k, v FROM sor_src WHERE d = 3")))
  }

  it("evaluates once each grouped or joined CTE the slice reads repeatedly, keeping its duplicate rows") {
    spark.sql(
      "CREATE TABLE soc_src USING DELTA AS " +
        "SELECT CAST(id % 50 AS INT) AS g, CAST(id % 3 AS INT) AS d FROM range(6000)"
    )
    spark.sql("CREATE TABLE soc_t (g INT, n BIGINT, d INT) USING DELTA")
    val query =
      """WITH counted AS (SELECT g, d, count(*) AS n FROM soc_src GROUP BY g, d),
        |paired AS (SELECT a.g, a.d, a.n + b.n AS n FROM counted a JOIN counted b ON a.g = b.g + 1 AND a.d = b.d),
        |parts AS (SELECT g, n, d FROM paired WHERE g < 25 UNION ALL SELECT g, n, d FROM paired WHERE g >= 10)
        |SELECT p.g, p.n, p.d FROM parts p JOIN paired c ON p.g = c.g AND p.d = c.d""".stripMargin
    val read = rowsRead(overwrite("soc_t", spark.sql(query).where("d = 1"), "d = 1"))
    withClue(s"rows read: $read; ")(read should be < 12000L)
    sameBag(spark.table("soc_t"), spark.sql(query).where("d = 1"))
    spark.table("soc_t").count() shouldBe 64L
  }

  it("evaluates only the columns the readers of a shared CTE read") {
    spark.sql(
      "CREATE TABLE sou_src USING DELTA AS SELECT id AS k, concat('v', CAST(id AS STRING)) AS v FROM range(100)"
    )
    spark.sql("CREATE TABLE sou_t (k BIGINT, v STRING) USING DELTA")
    val query =
      """WITH joined AS (SELECT a.k, a.v, CAST(a.v AS INT) AS unused FROM sou_src a JOIN sou_src b ON a.k = b.k)
        |SELECT k, v FROM joined WHERE k < 50 UNION ALL SELECT k, v FROM joined WHERE k >= 50""".stripMargin
    val ansi = SQLConf.ANSI_ENABLED.key
    spark.conf.set(ansi, "true")
    try overwrite("sou_t", spark.sql(query), "true")
    finally spark.conf.unset(ansi)
    sameBag(spark.table("sou_t"), spark.sql(query))
  }
  it("evaluates a shared CTE column only on the branches that demand it") {
    spark.sql("CREATE TABLE sob_src (k INT, v STRING) USING DELTA")
    spark.sql("INSERT INTO sob_src VALUES (1, '7'), (2, 'bad'), (2, 'bad')")
    MvCommandHelper.withSessionConf(spark, Map(SQLConf.ANSI_ENABLED.key -> "true")) {
      val joined = "SELECT a.k, CAST(a.v AS INT) AS n FROM sob_src a JOIN sob_src b ON a.k = b.k"
      for (definitions <- Seq(s"j AS ($joined)", s"base AS ($joined), j AS (SELECT k AS k, n AS n FROM base)")) {
        val query = spark.sql(
          s"WITH $definitions SELECT k, n FROM j WHERE k = 1 UNION ALL SELECT k, 0 AS n FROM j WHERE k = 2"
        )
        val expected = Seq((1, 7), (2, 0), (2, 0), (2, 0), (2, 0))
        def bag(rows: DataFrame): Seq[(Int, Int)] =
          rows.collect().toSeq.map(r => (r.getInt(0), r.getInt(1))).sorted
        bag(query) shouldBe expected
        SharedCtes.withShared(query)(bag) shouldBe expected
      }
    }
  }

  it("propagates a calculation error that a reader of an inlined CTE actually demands") {
    spark.sql("CREATE TABLE soerr_src (k INT, v STRING) USING DELTA")
    spark.sql("INSERT INTO soerr_src VALUES (1, '7'), (2, 'bad')")
    MvCommandHelper.withSessionConf(spark, Map(SQLConf.ANSI_ENABLED.key -> "true")) {
      val query = spark.sql(
        """WITH j AS (SELECT a.k, CAST(a.v AS INT) AS n FROM soerr_src a JOIN soerr_src b ON a.k = b.k)
          |SELECT n FROM j WHERE k = 2 UNION ALL SELECT 0 AS n FROM j WHERE k = 1""".stripMargin
      )
      var calls = 0
      val error = intercept[Exception] {
        SharedCtes.withShared(query) { rows =>
          calls += 1
          rows.collect()
        }
      }
      val conditions = Iterator
        .iterate[Throwable](error)(_.getCause)
        .takeWhile(_ != null)
        .collect { case e: org.apache.spark.SparkThrowable =>
          SparkCommandCompat.errorCondition(e)
        }
        .flatten
        .toSet
      conditions should contain("CAST_INVALID_INPUT")
      calls shouldBe 1
    }
  }

  it("evaluates only the columns that readers of nested shared CTEs read") {
    spark.sql(
      "CREATE TABLE son_src USING DELTA AS SELECT id AS k, concat('v', CAST(id AS STRING)) AS v FROM range(100)"
    )
    spark.sql("CREATE TABLE son_t (k BIGINT) USING DELTA")
    val query =
      """WITH a AS (SELECT x.k, x.v, CAST(x.v AS INT) AS bad FROM son_src x JOIN son_src y ON x.k = y.k),
        |b AS (SELECT p.k, p.bad FROM a p JOIN a q ON p.k = q.k),
        |c AS (SELECT p.k, p.bad FROM a p JOIN a q ON p.k = q.k + 1)
        |SELECT k FROM b WHERE k < 50 UNION ALL SELECT k FROM b WHERE k >= 50
        |UNION ALL SELECT c.k FROM c JOIN c d ON c.k = d.k""".stripMargin
    val ansi = SQLConf.ANSI_ENABLED.key
    spark.conf.set(ansi, "true")
    try overwrite("son_t", spark.sql(query), "true")
    finally spark.conf.unset(ansi)
    sameBag(spark.table("son_t"), spark.sql(query))
  }
  it("keeps a shared CTE's column that can't be NULL not NULL where its readers only test whether it is") {
    spark.sql("CREATE TABLE sonn_src USING DELTA AS SELECT CAST(id % 3 AS INT) AS k, id AS v FROM range(30)")
    spark.sql("CREATE TABLE sonn_t (what STRING, value BIGINT) USING DELTA")
    val query =
      """WITH g AS (SELECT k, COUNT(*) AS n, SUM(v) AS s FROM sonn_src GROUP BY k)
        |SELECT 'groups' AS what, COUNT(n) AS value FROM g
        |UNION ALL SELECT 'sum', SUM(s) FROM g
        |UNION ALL SELECT 'kept', COUNT(*) FROM g WHERE n IS NOT NULL
        |UNION ALL SELECT 'missing', SUM(CASE WHEN n IS NULL THEN 1 ELSE 0 END) FROM g""".stripMargin
    overwrite("sonn_t", spark.sql(query), "true")
    sameBag(spark.table("sonn_t"), spark.sql(query))
    spark.table("sonn_t").where("what = 'groups'").head().getLong(1) shouldBe 3L
  }
  it("keeps repeated zero-width groups distributed above the local row budget") {
    val rows = spark.sql(
      """WITH g AS (SELECT id FROM range(2048) GROUP BY id)
        |SELECT COUNT(*) AS n FROM g UNION ALL SELECT COUNT(*) AS n FROM g""".stripMargin
    )
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.autoBroadcastJoinThreshold" -> "1024")) {
      SharedCtes.withShared(rows) { shared =>
        val leaves = shared.queryExecution.analyzed.collectLeaves()
        withClue("a zero-width group stage must not collect all its rows on the driver") {
          leaves.exists {
            case r: LogicalRDD => r.output.isEmpty
            case _             => false
          } shouldBe true
        }
        sameBag(shared, spark.sql("SELECT 2048L AS n UNION ALL SELECT 2048L AS n"))
      }
    }
  }

  it("reads each partition a shared CTE's readers select once, not once per reader") {
    spark.sql(
      "CREATE TABLE sok_src USING DELTA PARTITIONED BY (d) AS " +
        "SELECT id AS k, CAST(id % 6 AS INT) AS d FROM range(6000)"
    )
    spark.sql("CREATE TABLE sok_t (d INT, b BIGINT, n BIGINT) USING DELTA")
    val query =
      """WITH counted AS (SELECT d, k % 10 AS b, count(*) AS n FROM sok_src GROUP BY d, k % 10)
        |SELECT d, b, n FROM counted WHERE d = 1 UNION ALL SELECT d, b, n FROM counted WHERE d = 1 AND b < 5
        |UNION ALL SELECT d, b, n FROM counted WHERE d = 2""".stripMargin
    val read = rowsRead(overwrite("sok_t", spark.sql(query), "true"))
    withClue(s"rows read: $read; ")(read should be < 2500L)
    sameBag(spark.table("sok_t"), spark.sql(query))
  }
}
