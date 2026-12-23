package org.openivm.spark.streaming

import org.apache.hadoop.fs.{FileUtil, Path}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.streaming.{StreamingQuery, StreamingQueryException}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

import java.io.File

/** A running stream checks its target around each batch it writes, as resume does (#252). */
abstract class StreamingRunningTargetCases extends IvmParitySpecBase("stream-running-target") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StreamingCheckpointArchiveUriKey -> new File(warehouseDir, "archive").toURI.toString)

  override def afterAll(): Unit =
    try if (spark != null) spark.streams.active.foreach(_.stop())
    finally super.afterAll()

  private def declare(target: String, source: String, trigger: String = "", input: String = ""): String =
    s"CREATE STREAMING TABLE $target $trigger TBLPROPERTIES ('delta.enableChangeDataFeed'='true') " +
      s"AS SELECT id FROM STREAM $source$input"

  private def start(ddl: String): StreamingQuery = {
    val id = sql(ddl).head().getAs[String]("query_id")
    Option(spark.streams.get(id)).getOrElse(fail("The stream did not start"))
  }

  private def location(table: String): String =
    spark.sql(s"DESCRIBE DETAIL $table").head().getAs[String]("location")

  private def log(table: String): DeltaLog = DeltaLog.forTable(spark, new Path(location(table)))

  private def ids(table: String): Seq[Int] = spark.table(table).select("id").collect().map(_.getInt(0)).sorted.toSeq

  private def refused(statement: String): Unit =
    intercept[Exception](sql(statement).collect()).getMessage should include("cannot prove target continuity")

  private def copy(from: String, to: String): Unit = {
    val conf = spark.sessionState.newHadoopConf()
    val fs   = new Path(from).getFileSystem(conf)
    if (fs.exists(new Path(to))) assert(fs.delete(new Path(to), true))
    assert(FileUtil.copy(fs, new Path(from), fs, new Path(to), false, conf))
    DeltaLog.clearCache()
  }

  private def append(query: StreamingQuery, source: String, rows: String): Unit = {
    sql(s"INSERT INTO $source VALUES $rows").collect()
    query.processAllAvailable()
  }

  private def vacuum(table: String): Unit = {
    val maintenance = spark.newSession()
    maintenance.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    maintenance.sql(s"VACUUM $table RETAIN 0 HOURS").collect()
  }

  // The next batch fails before it writes and leaves the target as it was.
  private def stopsAtNextBatch(query: StreamingQuery, source: String, target: String): Unit = {
    val before = log(target).update()
    sql(s"INSERT INTO $source VALUES (4)").collect()
    intercept[StreamingQueryException](query.processAllAvailable()).getMessage should include(
      "cannot prove target continuity"
    )
    intercept[StreamingQueryException](query.awaitTermination())
    val after = log(target).update()
    after.version shouldBe before.version
    after.transactions shouldBe before.transactions
  }

  it("stops a running stream at its next batch after RESTORE TABLE and resumes it from a storage copy") {
    val (source, target) = (s"strw_${modeLabel}_restore_src", s"strw_${modeLabel}_restore_st")
    sql(s"CREATE TABLE $source (id INT) USING DELTA").collect()
    val ddl     = declare(target, source)
    val initial = start(ddl)
    append(initial, source, "(1)")
    val first = log(target).update().version
    Seq("(2)", "(3)").foreach(append(initial, source, _))
    sql(s"ALTER STREAMING TABLE $target STOP").collect()
    val saved = new File(warehouseDir, s"$target-saved").toURI.toString
    copy(location(target), saved)

    val running = start(ddl)
    sql(s"RESTORE TABLE $target TO VERSION AS OF $first").collect()
    stopsAtNextBatch(running, source, target)
    ids(target) shouldBe Seq(1)

    copy(saved, location(target))
    val resumed = start(ddl)
    resumed.processAllAvailable()
    ids(target) shouldBe Seq(1, 2, 3, 4)
    resumed.stop()
  }

  it("stops a running stream at its next batch after another writer's INSERT until DROP and CREATE rebuild it") {
    val (source, target) = (s"strw_${modeLabel}_insert_src", s"strw_${modeLabel}_insert_st")
    sql(s"CREATE TABLE $source (id INT) USING DELTA").collect()
    val ddl     = declare(target, source)
    val running = start(ddl)
    Seq("(1)", "(2)", "(3)").foreach(append(running, source, _))
    sql(s"INSERT INTO $target VALUES (99)").collect()
    stopsAtNextBatch(running, source, target)
    ids(target) shouldBe Seq(1, 2, 3, 99)

    sql(s"DROP STREAMING TABLE $target").collect()
    val rebuilt = start(ddl)
    rebuilt.processAllAvailable()
    ids(target) shouldBe Seq(1, 2, 3, 4)
    rebuilt.stop()
  }

  it("keeps a running stream exact through OPTIMIZE and VACUUM between batches") {
    val (source, target) = (s"strw_${modeLabel}_maint_src", s"strw_${modeLabel}_maint_st")
    sql(s"CREATE TABLE $source (id INT) USING DELTA").collect()
    val running = start(declare(target, source))
    Seq("(1)", "(2)", "(3)").foreach(append(running, source, _))
    val batches = log(target).update().transactions(running.id.toString)
    compactAndVacuum(target)
    append(running, source, "(4)")
    running.isActive shouldBe true
    log(target).update().transactions(running.id.toString) shouldBe batches + 1L
    ids(target) shouldBe Seq(1, 2, 3, 4)
    running.stop()
  }

  it("checks each batch of one availableNow run, and refuses the replayed batch after a restart") {
    val (source, target) = (s"strw_${modeLabel}_now_src", s"strw_${modeLabel}_now_st")
    val view             = s"strw_${modeLabel}_now_mv"
    sql(s"CREATE TABLE $source (id INT) USING DELTA").collect()
    val ddl = declare(target, source, "OPTIONS ('trigger'='availableNow')", " WITH ('maxFilesPerTrigger' = '1')")
    // The run can end before `sql` returns, so wait for the first query termination since the reset.
    def run(): Unit = {
      spark.streams.resetTerminated()
      sql(ddl).collect()
      spark.streams.awaitAnyTermination()
    }
    sql(s"INSERT INTO $source VALUES (1)").collect()
    run()
    val query = log(target).update().transactions.keys.head

    // Each INSERT is one source file, so each run below writes two batches. The hook runs before the second writes.
    def during(action: => Unit): Unit = {
      val second = log(target).update().transactions(query) + 2L
      StreamingDeltaReset.beforeBatchWriteForTesting = batch => if (batch == second) action
    }
    try {
      Seq("(2)", "(3)").foreach(rows => sql(s"INSERT INTO $source VALUES $rows").collect())
      during {
        sql(s"OPTIMIZE $target").collect()
        vacuum(target)
      }
      run()
      ids(target) shouldBe Seq(1, 2, 3)
      val compacted = log(target).update().version
      sql(s"CREATE MATERIALIZED VIEW $view AS SELECT id FROM $target").collect()

      Seq("(4)", "(5)").foreach(rows => sql(s"INSERT INTO $source VALUES $rows").collect())
      during(sql(s"RESTORE TABLE $target TO VERSION AS OF $compacted").collect())
      intercept[StreamingQueryException](run()).getMessage should include("cannot prove target continuity")
    } finally StreamingDeltaReset.beforeBatchWriteForTesting = (_: Long) => ()
    val restored = log(target).update()
    ids(target) shouldBe Seq(1, 2, 3, 5)
    // The RESTORE precedes the stopped batch's commit, so readers wait as well.
    refused(s"REFRESH MATERIALIZED VIEW $view")
    ids(view) shouldBe Seq(1, 2, 3)

    intercept[StreamingQueryException](run()).getMessage should include("cannot prove target continuity")
    log(target).update().version shouldBe restored.version
    ids(target) shouldBe Seq(1, 2, 3, 5)
  }

  it("keeps a running stream, its reader and its resume exact through Fabric's adaptive OPTIMIZE") {
    val (source, target) = (s"strw_${modeLabel}_fabric_src", s"strw_${modeLabel}_fabric_st")
    val view             = s"strw_${modeLabel}_fabric_mv"
    sql(s"CREATE TABLE $source (id INT) USING DELTA").collect()
    val ddl     = declare(target, source)
    val running = start(ddl)
    Seq("(1)", "(2)").foreach(append(running, source, _))
    sql(s"CREATE MATERIALIZED VIEW $view AS SELECT id FROM $target").collect()
    val batches = log(target).update().transactions(running.id.toString)

    // Fabric first sets its adaptive file size in a metadata-only commit, then compacts and vacuums. OSS Delta accepts
    // Fabric's property key only with arbitrary properties enabled.
    val fabric = spark.newSession()
    fabric.conf.set("spark.databricks.delta.allowArbitraryProperties.enabled", "true")
    fabric.sql(s"ALTER TABLE $target SET TBLPROPERTIES ('delta.targetFileSize.adaptive'='256m')").collect()
    compactAndVacuum(target)

    append(running, source, "(3)")
    running.isActive shouldBe true
    log(target).update().transactions(running.id.toString) shouldBe batches + 1L
    sql(s"REFRESH MATERIALIZED VIEW $view").collect()
    assertMvCorrect(view, "SELECT * FROM VALUES (1), (2), (3) AS t(id)")

    running.stop()
    val resumed = start(ddl)
    resumed.id shouldBe running.id
    append(resumed, source, "(4)")
    ids(target) shouldBe Seq(1, 2, 3, 4)
    sql(s"REFRESH MATERIALIZED VIEW $view").collect()
    assertMvCorrect(view, "SELECT * FROM VALUES (1), (2), (3), (4) AS t(id)")
    log(target).update().metadata.configuration.get("delta.targetFileSize.adaptive") shouldBe Some("256m")
    resumed.stop()
  }
}

class StreamingRunningTargetSpec extends StreamingRunningTargetCases with InterceptMode

class StreamingRunningTargetCdfSpec extends StreamingRunningTargetCases with CdfMode
