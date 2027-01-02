package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerTaskEnd}
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, Window, WithCTE}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.lang.management.ManagementFactory
import java.util.concurrent.ConcurrentLinkedQueue

class CalendarSharingClusterSpec extends IvmParitySpecBase("calendar-sharing-cluster") with CdfMode {
  override protected def sparkMaster: String = "local-cluster[1,2,1024]"

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone" -> "UTC",
    "spark.executor.extraClassPath" -> sys.props("java.class.path"),
    "spark.executor.extraJavaOptions" -> ManagementFactory.getRuntimeMXBean.getInputArguments.toArray
      .map(_.toString)
      .filter(a => a.startsWith("--add-opens") || a.startsWith("--add-exports"))
      .mkString(" "),
    "spark.executorEnv.JAVA_HOME" -> sys.props("java.home"),
    "spark.executorEnv.SPARK_SCALA_VERSION" -> scala.util.Properties.versionNumberString
      .split('.')
      .take(2)
      .mkString("."),
    "spark.executorEnv.SPARK_SQL_TESTING" -> "1"
  )

  override protected def stopSpark(): Unit = {
    val app = Option(spark).map(_.sparkContext.applicationId)
    try super.stopSpark()
    finally app.foreach(id => deleteDir(new File("work", id)))
  }

  private def shape(calendar: String, repeated: Boolean = true): WithCTE =
    sql(
      s"WITH periods AS ($calendar) SELECT * FROM periods" +
        (if (repeated) " UNION ALL SELECT * FROM periods" else "")
    ).queryExecution.analyzed.asInstanceOf[WithCTE]

  private def rows(tree: WithCTE): DataFrame = StreamingDatasetAccess.ofRows(spark, tree)

  private def same(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  private def materialize(tree: WithCTE): WithCTE =
    CalendarHistory.shareCalendar(spark, tree, tree.cteDefs.head.id) {
      StreamingDatasetAccess.ofRows(spark, tree.cteDefs.head.child)
    }

  it("materializes repeated extrema on separate executors without losing duplicate or NULL rows") {
    val calendar = """SELECT day, day = 2 AS active, date_add(DATE '2020-01-01', day) AS date_key,
      |CAST(date_add(DATE '2020-01-01', day) AS TIMESTAMP) AS stamp,
      |MIN(day) OVER () AS first, MAX(day) OVER () AS last
      |FROM (SELECT CAST(IF(id = 3, NULL, greatest(1, id)) AS INT) AS day FROM range(0, 4, 1, 2))""".stripMargin
    val tree = shape(calendar)
    spark.sparkContext.isLocal shouldBe false
    tree.exists(_.isInstanceOf[Window]) shouldBe true
    val executors = new ConcurrentLinkedQueue[String]()
    val listener = new SparkListener {
      override def onTaskEnd(end: SparkListenerTaskEnd): Unit = {
        executors.add(end.taskInfo.executorId)
        ()
      }
    }
    val context = spark.sparkContext
    val persisted = context.getPersistentRDDs.keySet
    OpenIvmCostCountBus.drain(context)
    context.addSparkListener(listener)
    val shared = try {
      val result = materialize(tree)
      OpenIvmCostCountBus.drain(context)
      result
    } finally context.removeSparkListener(listener)
    executors.isEmpty shouldBe false
    executors.contains("driver") shouldBe false
    shared.cteDefs.head.child.isInstanceOf[LocalRelation] shouldBe true
    shared.cteDefs.head.output shouldBe tree.cteDefs.head.output
    shared.exists(_.isInstanceOf[Window]) shouldBe false
    same(rows(shared), rows(tree))
    context.getPersistentRDDs.keySet shouldBe persisted
  }

  it("materializes old and fresh pinned calendars independently even after the live source advances") {
    sql("CREATE TABLE csc_pinned(day INT) USING DELTA")
    sql("INSERT INTO csc_pinned VALUES (1), (2), (2), (NULL)")
    val calendar = "SELECT day, MAX(day) OVER () AS last FROM csc_pinned"
    val tree = shape(calendar)
    val sources = Seq("default.csc_pinned")
    val schemas = Map(sources.head -> spark.table(sources.head).schema)
    def capture() = CdfCreateSnapshots.capture(spark, sources, schemas, Nil, tree)
    val before = capture()
    sql("UPDATE csc_pinned SET day = 3 WHERE day = 2")
    sql("INSERT INTO csc_pinned VALUES (4)")
    val pinned = capture()
    sql("INSERT INTO csc_pinned VALUES (99)")
    def share(cut: CdfCreateSnapshots.Captured): WithCTE =
      materialize(cut.bind(spark, tree, (_, _) => ()).asInstanceOf[WithCTE])
    val old = share(before)
    val fresh = share(pinned)
    old.cteDefs.head.id shouldBe fresh.cteDefs.head.id
    old.cteDefs.head.child.isInstanceOf[LocalRelation] shouldBe true
    fresh.cteDefs.head.child.isInstanceOf[LocalRelation] shouldBe true
    def expected(values: String): DataFrame =
      rows(shape(s"SELECT day, MAX(day) OVER () AS last FROM VALUES $values AS dates(day)"))
    same(rows(old), expected("(1), (2), (2), (NULL)"))
    same(rows(fresh), expected("(1), (3), (3), (NULL), (4)"))
    same(rows(old), expected("(1), (2), (2), (NULL)"))
  }

  it("keeps unsupported and over-budget calendars lazy until a bounded read is permitted") {
    val calendar = "SELECT day, MAX(day) OVER () AS last FROM VALUES (1), (2), (2), (NULL) AS dates(day)"
    val tree = shape(calendar)
    val unsupported = Seq(
      shape(calendar.replace("SELECT day", "SELECT CAST(day AS STRING) AS day")),
      shape(calendar.replace("SELECT day", "SELECT array(day) AS day")),
      shape(calendar.replace("MAX(day) OVER ()", "row_number() OVER (ORDER BY day)")),
      shape(calendar.replace("MAX(day) OVER ()", "MAX(day) OVER (PARTITION BY day)")),
      shape(calendar.replace("MAX(day) OVER ()", "MAX(day) OVER (ORDER BY day)")),
      shape(calendar.replace("MAX(day) OVER ()", "day")),
      shape(calendar, repeated = false)
    )
    unsupported.foreach { other =>
      val kept = CalendarHistory.shareCalendar(spark, other, other.cteDefs.head.id)(fail("unexpected calendar read"))
      (kept eq other) shouldBe true
    }
    Seq("spark.sql.files.openCostInBytes", "spark.sql.files.maxPartitionBytes").foreach { key =>
      val initial = spark.conf.getOption(key)
      try {
        spark.conf.set(key, "1")
        val kept = CalendarHistory.shareCalendar(spark, tree, tree.cteDefs.head.id)(fail("unexpected calendar read"))
        (kept eq tree) shouldBe true
        // Four rows, two consumers, two columns plus the null bitmap need 192 bytes.
        spark.conf.set(key, "144")
        var reads = 0
        val overflow = CalendarHistory.shareCalendar(spark, tree, tree.cteDefs.head.id) {
          reads += 1
          sql(calendar)
        }
        reads shouldBe 1
        (overflow eq tree) shouldBe true
        spark.conf.set(key, "192")
        val shared = materialize(tree)
        shared.cteDefs.head.child.isInstanceOf[LocalRelation] shouldBe true
        same(rows(shared), rows(tree))
      } finally initial.fold(spark.conf.unset(key))(spark.conf.set(key, _))
    }
    val empty = shape(calendar + " WHERE day > 2")
    val sharedEmpty = materialize(empty)
    sharedEmpty.cteDefs.head.child.isInstanceOf[LocalRelation] shouldBe true
    same(rows(sharedEmpty), rows(empty))
  }
}
