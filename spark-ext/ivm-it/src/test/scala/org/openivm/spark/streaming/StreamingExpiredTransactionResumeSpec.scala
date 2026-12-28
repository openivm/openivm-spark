package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.scalatest.funspec.AnyFunSpec

import java.lang.management.ManagementFactory
import java.nio.file.{Files, Paths}
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters._

private[streaming] object ExpiredTransactionDriver {
  def main(args: Array[String]): Unit = {
    val root = Paths.get(args(0))
    val spark = SparkSession
      .builder()
      .master("local[1]")
      .appName(s"expired-writer-${args(1)}")
      .config(
        "spark.sql.extensions",
        "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions"
      )
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.catalogImplementation", "hive")
      .config("spark.hadoop.javax.jdo.option.ConnectionURL", s"jdbc:derby:;databaseName=$root/metastore;create=true")
      .config("spark.sql.warehouse.dir", root.resolve("warehouse").toString)
      .config("spark.openivm.enabled", "true")
      .config("spark.sql.shuffle.partitions", "1")
      .config("spark.ui.enabled", "false")
      .getOrCreate()
    val source = "stxexp_driver_src"
    val target = "stxexp_driver_dst"
    val ddl    = s"CREATE STREAMING TABLE $target OPTIONS ('trigger'='availableNow') AS SELECT id FROM STREAM $source"
    val retention = "spark.databricks.delta.properties.defaults.setTransactionRetentionDuration"
    def run(): String = {
      spark.streams.resetTerminated()
      val status = spark.sql(ddl).head()
      require(spark.streams.awaitAnyTermination(120000L), "AvailableNow did not finish")
      status.getAs[String]("query_id")
    }
    try {
      if (args(1) == "write") {
        spark.conf.set(retention, "interval 2 seconds")
        spark.sql(s"CREATE TABLE $source (id INT) USING DELTA").collect()
        spark.sql(s"INSERT INTO $source VALUES (1), (1)").collect()
        val query = run()
        spark.sql(s"INSERT INTO $source VALUES (2)").collect()
        require(run() == query)
      } else {
        require(spark.conf.getOption(retention).isEmpty)
        val table    = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(target), requireTableIdMarker = true)
        val log      = DeltaLog.forTable(spark, new Path(table.dataPath))
        val snapshot = log.update()
        require(snapshot.metadata.configuration("delta.setTransactionRetentionDuration") == "interval 2 seconds")
        require(snapshot.transactions.isEmpty, "the writer has not expired")
        val checkpoint = new Path(table.checkpointLocation)
        def writer(epoch: Long): String =
          StreamingSinkProof.Receipt.decode(StreamingSinkProof.readReceipt(spark, checkpoint, epoch).get).get.query
        val query = writer(1L)
        spark.sql(s"INSERT INTO $source VALUES (3)").collect()
        require(run() == query && writer(2L) == query)
        val version = log.update().version
        require(run() == query && log.update().version == version, "idle retry wrote another batch")
      }
      val actual   = spark.table(target)
      val expected = spark.table(source)
      require(actual.exceptAll(expected).isEmpty && expected.exceptAll(actual).isEmpty, "stream rows differ")
    } finally spark.stop()
  }
}

class StreamingExpiredTransactionResumeSpec extends AnyFunSpec with StreamingRestoreTestSupport {

  private def ddl(source: String, target: String): String =
    s"""CREATE STREAMING TABLE $target
       |TBLPROPERTIES ('delta.setTransactionRetentionDuration' = 'interval 1 seconds')
       |OPTIONS ('trigger' = 'availableNow')
       |AS SELECT * FROM STREAM $source""".stripMargin

  private def expireWriter(target: String): DeltaLog = {
    Thread.sleep(1500L)
    DeltaLog.clearCache()
    val log = DeltaLog.forTable(spark, new Path(targetPath(target)))
    log.update().transactions shouldBe empty
    log
  }

  describe("resume after Delta expires the writer transaction") {
    it("resumes the same writer in a fresh driver after session-default retention expires") {
      val root = Files.createDirectories(Paths.get(scratchPath("expired-writer")))
      val modules = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
        .filter(arg => arg.startsWith("--add-opens=") || arg.startsWith("--add-exports="))
      val javaBin = Paths.get(System.getProperty("java.home"), "bin", "java").toString
      def driver(phase: String): Unit = {
        val log = root.resolve(s"$phase.log")
        val command = Seq(javaBin, "-Xmx2g") ++ modules ++ Seq(
          "-cp",
          System.getProperty("java.class.path"),
          "org.openivm.spark.streaming.ExpiredTransactionDriver",
          root.toString,
          phase
        )
        val process = new ProcessBuilder(command: _*).redirectErrorStream(true).redirectOutput(log.toFile).start()
        try {
          withClue(s"$phase driver timed out: ") { process.waitFor(300, TimeUnit.SECONDS) shouldBe true }
          if (process.exitValue() != 0) fail(s"$phase driver failed: ${Files.readString(log).takeRight(3000)}")
        } finally if (process.isAlive) process.destroyForcibly()
      }
      driver("write")
      Thread.sleep(2500L)
      driver("resume")
    }

    it("rebuilds a pre-proof writer from retained input under a new retention policy, without an explicit DROP") {
      val source   = "stxexp_upgrade_src"
      val target   = "stxexp_upgrade_dst"
      val original = restoreDdl(source, target)
      createDeltaSource(source, "id INT")
      insertRows(source, "(1), (1)")
      val first =
        withConf("spark.databricks.delta.properties.defaults.setTransactionRetentionDuration", "interval 1 seconds") {
          createStreamingSqlToCompletion(original).status
        }
      stripProofs(new Saved(targetPath(target), first.checkpointLocation))
      val log      = expireWriter(target)
      val before   = checkpointSnapshot(first.checkpointLocation)
      val snapshot = log.update()
      insertRows(source, "(2)")
      intercept[AnalysisException](createStreamingSql(original)).getMessage should include(
        "cannot prove that Delta query epoch"
      )
      checkpointSnapshot(first.checkpointLocation) shouldBe before
      log.update().version shouldBe snapshot.version

      val replacement = s"""CREATE STREAMING TABLE $target
         |TBLPROPERTIES ('delta.setTransactionRetentionDuration' = 'interval 30 days')
         |OPTIONS ('trigger' = 'availableNow', 'onQueryChange' = 'rebuild')
         |AS SELECT * FROM STREAM $source""".stripMargin
      val rebuilt = createStreamingSqlToCompletion(replacement)
      rebuilt.status.queryId should not be first.queryId
      deltaTableId(target) should not be snapshot.metadata.id
      receiptExists(rebuilt.status.checkpointLocation, 0L) shouldBe true
      assertFramesBagEqual(spark.table(target), spark.table(source))
      insertRows(source, "(3)")
      val next = createStreamingSqlToCompletion(replacement)
      next.status.queryId shouldBe rebuilt.status.queryId
      next.inputRows shouldBe 1L
      assertFramesBagEqual(spark.table(target), spark.table(source))
    }

    it("resumes a fully committed stream from the identical declaration") {
      val source = "stxexp_done_src"
      val target = "stxexp_done_dst"
      createDeltaSource(source, "id INT")
      insertRows(source, "(1), (1)")
      val first = createStreamingSqlToCompletion(ddl(source, target)).status
      expireWriter(target)
      insertRows(source, "(2)")
      createStreamingSqlToCompletion(ddl(source, target)).status.queryId shouldBe first.queryId
      assertFramesBagEqual(spark.table(target), spark.table(source))
    }

    it("refuses a written pending batch that the native sink would write again") {
      val source = "stxexp_pending_src"
      val target = "stxexp_pending_dst"
      createDeltaSource(source, "id INT")
      insertRows(source, "(1)")
      val first = createStreamingSqlToCompletion(ddl(source, target)).status
      insertRows(source, "(2)")
      createStreamingSqlToCompletion(ddl(source, target))
      val commit = new Path(first.checkpointLocation, "commits/1")
      assert(commit.getFileSystem(spark.sessionState.newHadoopConf()).delete(commit, false))
      val log    = expireWriter(target)
      val before = checkpointSnapshot(first.checkpointLocation)
      val sink   = log.update()
      intercept[AnalysisException](createStreamingSql(ddl(source, target))).getMessage should include(
        "expired the writer transaction of written pending batch 1"
      )
      checkpointSnapshot(first.checkpointLocation) shouldBe before
      log.update().version shouldBe sink.version
      assertFramesBagEqual(spark.table(target), spark.table(source))
    }

    it("resumes when a session default sets retention and a Delta checkpoint follows expiry") {
      val source   = "stxexp_default_src"
      val target   = "stxexp_default_dst"
      val defaults = "spark.databricks.delta.properties.defaults."
      val ddl = s"CREATE STREAMING TABLE $target OPTIONS ('trigger' = 'availableNow') AS SELECT * FROM STREAM $source"
      createDeltaSource(source, "id INT")
      insertRows(source, "(1), (1)")
      spark.conf.set(defaults + "setTransactionRetentionDuration", "interval 1 seconds")
      spark.conf.set(defaults + "checkpointInterval", "1")
      try {
        val first = createStreamingSqlToCompletion(ddl).status
        insertRows(source, "(2)")
        createStreamingSqlToCompletion(ddl).status.queryId shouldBe first.queryId
        val log = expireWriter(target)
        log.update().metadata.configuration.get("delta.setTransactionRetentionDuration") shouldBe
          Some("interval 1 seconds")
        log.startTransaction(None, None).commit(Nil, DeltaOperations.ManualUpdate)
        val version = log.update().version
        val logDir  = new Path(targetPath(target), "_delta_log")
        val names   = logDir.getFileSystem(spark.sessionState.newHadoopConf()).listStatus(logDir).map(_.getPath.getName)
        names.exists(_.startsWith(f"$version%020d.checkpoint")) shouldBe true
        insertRows(source, "(3)")
        createStreamingSqlToCompletion(ddl).status.queryId shouldBe first.queryId
        assertFramesBagEqual(spark.table(target), spark.table(source))
      } finally
        Seq("setTransactionRetentionDuration", "checkpointInterval").foreach(key => spark.conf.unset(defaults + key))
    }
  }
}
