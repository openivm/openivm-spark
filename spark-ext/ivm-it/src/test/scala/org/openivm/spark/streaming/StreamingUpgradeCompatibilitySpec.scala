package org.openivm.spark.streaming

import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.scalatest.funspec.AnyFunSpec

import java.io.File
import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.TimeUnit

import scala.jdk.CollectionConverters._

/** Streaming tables that an earlier OpenIVM assembly created, with every OpenIVM location named in another lakehouse,
  * resume in this build once those settings are dropped for the derived ones, and again after one more run of that
  * assembly on a state-sync root both share, as after a rollback. An earlier assembly may predate range proofs,
  * requiring one explicit adoption per stream. Opt-in: set `OPENIVM_UPGRADE_ASSEMBLY` to the earlier assembly built
  * for this Spark line.
  */
class StreamingUpgradeCompatibilitySpec extends AnyFunSpec with StreamingSqlTestSupport {
  private val earlier = sys.env.get("OPENIVM_UPGRADE_ASSEMBLY").map(new File(_)).filter(_.isFile)

  // This build's own classes, which an application of the earlier assembly must not load.
  private val ownModule = """[/\\]ivm-(common|compiler|extension|executor)[/\\]target[/\\]""".r

  /** Runs one Spark application and returns its exit code and log. */
  private def launch(root: Path, phase: String, classpath: Seq[String], settings: Map[String, String])(
      statements: String*
  ): (Int, String) = {
    val conf   = root.resolve(s"$phase.conf")
    val script = root.resolve(s"$phase.sql")
    val log    = root.resolve(s"$phase.log")
    Files.write(
      conf,
      settings.map { case (key, value) => s"$key=$value" }.mkString("\n").getBytes(StandardCharsets.UTF_8)
    )
    Files.write(script, statements.mkString("\n;\n").getBytes(StandardCharsets.UTF_8))
    val modules = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .filter(arg => arg.startsWith("--add-opens=") || arg.startsWith("--add-exports="))
    val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    val command = Seq(java, "-Xmx2g") ++ modules ++ Seq(
      "-cp",
      classpath.mkString(File.pathSeparator),
      "org.openivm.spark.streaming.StreamingUpgradeDriver",
      conf.toString,
      script.toString
    )
    val process = new ProcessBuilder(command: _*).redirectErrorStream(true).redirectOutput(log.toFile).start()
    try {
      withClue(s"$phase timed out: ")(process.waitFor(300, TimeUnit.SECONDS) shouldBe true)
      process.exitValue() -> new String(Files.readAllBytes(log), StandardCharsets.UTF_8)
    } finally if (process.isAlive) process.destroyForcibly()
  }

  private def run(root: Path, phase: String, classpath: Seq[String], settings: Map[String, String])(
      statements: String*
  ): Unit = {
    val (exit, text) = launch(root, phase, classpath, settings)(statements: _*)
    if (exit != 0) {
      val causes = text.linesIterator.filter(line => !line.trim.startsWith("at ") && line.contains("Exception"))
      fail(s"$phase failed:\n${causes.take(12).mkString("\n")}")
    }
  }

  private def files(dir: Path): Map[String, Long] =
    if (!Files.isDirectory(dir)) Map.empty
    else {
      val walk = Files.walk(dir)
      try
        walk
          .iterator()
          .asScala
          .filter(Files.isRegularFile(_))
          .map(f => dir.relativize(f).toString -> f.toFile.length)
          .toMap
      finally walk.close()
    }

  private def tablePath(root: Path, name: String): String = {
    val walk = Files.walk(root)
    val found =
      try
        walk
          .iterator()
          .asScala
          .filter(p => p.getFileName.toString == name && Files.isDirectory(p.resolve("_delta_log")))
          .toVector
      finally walk.close()
    found should have size 1
    found.head.toString
  }

  private def tableId(root: Path, name: String): String =
    DeltaLog.forTable(spark, tablePath(root, name)).update().metadata.id

  private def checkResumeWithoutAdoption(
      root: Path,
      name: String,
      phase: String,
      classpath: Seq[String],
      settings: Map[String, String],
      statement: String
  ): Unit = {
    val log      = DeltaLog.forTable(spark, tablePath(root, name))
    val snapshot = log.update()
    val latest = snapshot.setTransactions.iterator
      .map(_.appId)
      .flatMap(StreamingSinkProof.latestOwned(log, _, snapshot.version))
      .toVector
      .sortBy(_.version)
      .lastOption
      .getOrElse(fail(s"$name has no retained writer commit"))
    val (exit, output) = launch(root, phase, classpath, settings)(statement)
    withClue(s"$phase: ") {
      output should not include "incomplete local state"
      if (latest.tag.nonEmpty) exit shouldBe 0
      else {
        exit should not be 0
        output should include("set spark.openivm.streaming.resume.adoptLegacyCheckpoints=true")
      }
    }
  }

  /** Delta log cleanup that removes the writer commit, keeping the writer transaction and every version a reader of
    * the table has yet to read.
    */
  private def cleanUp(table: String): Unit = {
    val log     = DeltaLog.forTable(spark, table)
    val written = log.update().version
    (1 to 2).foreach(_ => log.startTransaction(None, None).commit(Nil, DeltaOperations.ManualUpdate))
    log.checkpoint(log.update())
    val fs = log.logPath.getFileSystem(spark.sessionState.newHadoopConf())
    fs.listStatus(log.logPath).map(_.getPath).foreach { file =>
      val digits = file.getName.takeWhile(_.isDigit)
      if (
        digits.nonEmpty && digits.toLong <= written &&
        (file.getName.endsWith(".json") || file.getName.contains(".checkpoint."))
      ) assert(fs.delete(file, false))
    }
    DeltaLog.clearCache()
    DeltaLog.forTable(spark, table).update().setTransactions should not be empty
  }

  private def column(root: Path, name: String, field: String): Seq[String] =
    spark.read.format("delta").load(tablePath(root, name)).select(field).collect().map(_.get(0).toString).toSeq.sorted

  private def sha256(text: String): String =
    java.security.MessageDigest
      .getInstance("SHA-256")
      .digest(text.getBytes(StandardCharsets.UTF_8))
      .map("%02x".format(_))
      .mkString

  /** The settings every application of a scenario under `root` shares, whichever assembly it runs. */
  private def baseSettings(root: Path): Map[String, String] = Map(
    "spark.ui.enabled"             -> "false",
    "spark.sql.shuffle.partitions" -> "1",
    "spark.sql.session.timeZone"   -> "UTC",
    "spark.sql.extensions" -> "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions",
    "spark.sql.catalog.spark_catalog"                   -> "org.apache.spark.sql.delta.catalog.DeltaCatalog",
    "spark.openivm.enabled"                             -> "true",
    "spark.sql.catalogImplementation"                   -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL"       -> s"jdbc:derby:;databaseName=$root/metastore;create=true",
    "spark.sql.warehouse.dir"                           -> s"$root/environment-warehouse",
    "spark.openivm.stateSync.async.enabled"             -> "false",
    "spark.sql.streaming.fileSource.cleaner.numThreads" -> "0",
    "spark.sql.streaming.stateStore.providerClass" ->
      "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
  )

  describe("an upgrade from an earlier OpenIVM assembly") {
    it("resumes its streams exactly when the named locations give way to derived ones") {
      assume(earlier.nonEmpty, "set OPENIVM_UPGRADE_ASSEMBLY to the earlier assembly of this Spark line")
      val root   = Files.createDirectories(Paths.get(scratchPath("upgrade")))
      val shared = s"file:$root/lh_shared"
      val home   = s"file:$root/lh_home"
      val inbox  = Files.createDirectories(root.resolve("inbox"))
      val events = scala.collection.mutable.LinkedHashMap.empty[String, String]
      def deliver(file: String, eventType: String): Unit = {
        val event =
          s"""{"eventTime":"2026-11-16T00:00:0${events.size}Z","eventType":"$eventType",""" +
            s""""job":{"namespace":"ns","name":"job$file"},"run":{"runId":"run$file"}}"""
        events(event) = eventType
        Files.write(inbox.resolve(s"$file.json"), s"$event\n".getBytes(StandardCharsets.UTF_8))
      }
      deliver("01", "START")

      val common = baseSettings(root)
      // The earlier deployment named every OpenIVM location in a lakehouse other than the streams' own.
      val named = common ++ Map(
        "spark.openivm.statePath"                       -> s"$root/driver-earlier",
        "spark.openivm.stateSync.uri"                   -> s"$shared/Files/_openivm-state-sync",
        "spark.openivm.streaming.checkpointArchive.uri" -> s"$shared/Files/_openivm-archive",
        "spark.openivm.managedTablesRoot"               -> s"$shared/Tables",
        "spark.openivm.telemetry.oneLakeDir"            -> s"$shared/Files/_openivm-telemetry"
      )
      def derived(driver: String) = common + ("spark.openivm.statePath" -> s"$root/$driver")

      // The shape a dbt streaming-table model renders: a text inbox read once and archived, then a parsed child.
      val parent =
        s"""RUN CREATE STREAMING TABLE upg_dbo.upg_raw
           |USING DELTA
           |PARTITIONED BY (event_year_month)
           |TBLPROPERTIES ('displayName' = 'model.upgrade.upg_raw', 'onQueryChange' = 'fail',
           |  'outputMode' = 'append', 'trigger' = 'availableNow')
           |AS SELECT value AS request_body, COALESCE(DATE_FORMAT(TRY_CAST(GET_JSON_OBJECT(value, '$$.eventTime')
           |  AS TIMESTAMP), 'yyyyMM'), '000000') AS event_year_month
           |FROM STREAM(text.`$inbox`) WITH ('pathGlobFilter' = '*.json', 'cleanSource' = 'archive',
           |  'sourceArchiveDir' = '${root.resolve("inbox-archive")}')""".stripMargin
      val child =
        """RUN CREATE STREAMING TABLE upg_dbo.upg_event
          |USING DELTA
          |PARTITIONED BY (event_year_month)
          |TBLPROPERTIES ('displayName' = 'model.upgrade.upg_event', 'onQueryChange' = 'rebuild',
          |  'outputMode' = 'append', 'trigger' = 'availableNow')
          |AS WITH parsed AS (SELECT request_body, FROM_JSON(request_body, 'STRUCT<`eventTime`: STRING,
          |  `eventType`: STRING, `job`: STRUCT<`name`: STRING, `namespace`: STRING>, `run`: STRUCT<`runId`: STRING>>')
          |  AS event FROM STREAM(`upg_dbo`.upg_raw))
          |SELECT SHA2(parsed.request_body, 256) AS event_id, parsed.event.eventtype AS event_type,
          |  COALESCE(DATE_FORMAT(TRY_CAST(parsed.event.eventtime AS TIMESTAMP), 'yyyyMM'), '000000') AS event_year_month,
          |  parsed.event.run.runid AS run_id,
          |  XXHASH64(CONCAT(COALESCE(parsed.event.job.namespace, ''), ':', COALESCE(parsed.event.job.name, ''))) AS job_key
          |FROM parsed WHERE parsed.event.eventtype IN ('START', 'RUNNING', 'COMPLETE', 'FAIL', 'OTHER')""".stripMargin
      // A stateful stream: its RocksDB state must hold the version the next batch loads.
      val counts =
        """RUN CREATE STREAMING TABLE upg_dbo.upg_counts
          |USING DELTA
          |TBLPROPERTIES ('displayName' = 'model.upgrade.upg_counts', 'onQueryChange' = 'rebuild',
          |  'outputMode' = 'complete', 'trigger' = 'availableNow')
          |AS SELECT event_type, COUNT(*) AS events FROM STREAM(`upg_dbo`.upg_event) GROUP BY event_type""".stripMargin

      val classpath        = System.getProperty("java.class.path").split(File.pathSeparator).toSeq
      val earlierClasspath = earlier.get.getPath +: classpath.filterNot(ownModule.findFirstIn(_).nonEmpty)
      run(root, "earlier", earlierClasspath, named)(
        s"CREATE DATABASE upg_dbo LOCATION '$home/Tables/upg_dbo'",
        parent,
        child,
        counts
      )
      // A second batch archives the files the first batch consumed.
      deliver("02", "OTHERWISE")
      run(
        root,
        "earlier-again",
        earlierClasspath,
        named + ("spark.openivm.statePath" -> s"$root/driver-earlier-again")
      )(
        parent,
        child,
        counts
      )
      val earlierRoot = files(root.resolve("lh_shared/Files/_openivm-state-sync"))
      earlierRoot should not be empty
      val streams = Seq("upg_raw", "upg_event", "upg_counts")
      val tables  = streams.map(name => name -> tableId(root, name)).toMap
      Files.exists(inbox.resolve("01.json")) shouldBe false
      files(root.resolve("inbox-archive")).keys.exists(_.endsWith("01.json")) shouldBe true
      Files.isDirectory(Paths.get(tablePath(root, "upg_counts"), "_openivm-checkpoint", "state")) shouldBe true
      // The stateful stream's writer commit leaves the log; no stream reads that table.
      cleanUp(tablePath(root, "upg_counts"))

      // Without the attestation, this build refuses each epoch the earlier assembly wrote, and names the setting.
      val adopt          = "spark.openivm.streaming.resume.adoptLegacyCheckpoints"
      val (exit, output) = launch(root, "refused", classpath, derived("driver-refused"))(parent)
      exit should not be 0
      output should include(s"set $adopt=true")
      // A dbt run creates its views over the streams after them, in the same application.
      val view = "CREATE MATERIALIZED VIEW upg_dbo.upg_event_view AS SELECT event_id, event_type FROM upg_dbo.upg_event"
      val refresh = "REFRESH MATERIALIZED VIEW upg_dbo.upg_event_view"
      run(root, "adopted", classpath, derived("driver-adopted") + (adopt -> "true"))(parent, child, counts, view)

      deliver("03", "COMPLETE")
      run(root, "upgraded", classpath, derived("driver-upgraded"))(parent, child, counts, refresh)
      deliver("04", "FAIL")
      val copy = root.resolve("view-copy")
      run(root, "upgraded-again", classpath, derived("driver-upgraded-again"))(
        parent,
        child,
        counts,
        refresh,
        s"CREATE TABLE upg_view_copy USING DELTA LOCATION '$copy' AS SELECT * FROM upg_dbo.upg_event_view"
      )

      // Each stream resumed in its own table, not a rebuilt one, and read every event exactly once.
      tables.foreach { case (name, id) => tableId(root, name) shouldBe id }
      column(root, "upg_raw", "request_body") shouldBe events.keys.toSeq.sorted
      val kept = events.collect { case (event, kind) if kind != "OTHERWISE" => event -> kind }
      column(root, "upg_event", "event_id") shouldBe kept.keys.map(sha256).toSeq.sorted
      spark.read
        .format("delta")
        .load(copy.toString)
        .select("event_id")
        .collect()
        .map(_.getString(0))
        .toSeq
        .sorted shouldBe
        kept.keys.map(sha256).toSeq.sorted
      spark.read
        .format("delta")
        .load(tablePath(root, "upg_counts"))
        .collect()
        .map { row =>
          row.getString(0) -> row.getLong(1)
        }
        .toMap shouldBe kept.values.groupBy(identity).map { case (kind, all) => kind -> all.size.toLong }
      files(root.resolve("lh_shared/Files/_openivm-state-sync")) shouldBe earlierRoot
      Option(root.resolve("lh_home/Files/_openivm-state-sync/.openivm-state-sync/commits").toFile.list())
        .exists(_.exists(_.endsWith(".commit"))) shouldBe true
    }

    it("upgrades again after one run of the earlier assembly on the state-sync root both share") {
      assume(earlier.nonEmpty, "set OPENIVM_UPGRADE_ASSEMBLY to the earlier assembly of this Spark line")
      val root = Files.createDirectories(Paths.get(scratchPath("rollback")))
      val home = s"file:$root/lh_home"
      // The earlier deployment named the location this build derives from the streams' lakehouse, so both releases
      // write one root, and a rollback to the earlier release commits to the stores this build sealed.
      def earlierRun(driver: String) = baseSettings(root) ++ Map(
        "spark.openivm.statePath"     -> s"$root/$driver",
        "spark.openivm.stateSync.uri" -> s"$home/Files/_openivm-state-sync"
      )
      def derived(driver: String) = baseSettings(root) + ("spark.openivm.statePath" -> s"$root/$driver")
      val adopt                   = "spark.openivm.streaming.resume.adoptLegacyCheckpoints"
      val classpath               = System.getProperty("java.class.path").split(File.pathSeparator).toSeq
      val earlierClasspath        = earlier.get.getPath +: classpath.filterNot(ownModule.findFirstIn(_).nonEmpty)
      val options                 = "TBLPROPERTIES ('outputMode' = 'append', 'trigger' = 'availableNow')"
      val parent = s"RUN CREATE STREAMING TABLE rb_dbo.rb_parent $options AS SELECT id FROM STREAM(rb_dbo.rb_src)"
      val child = s"RUN CREATE STREAMING TABLE rb_dbo.rb_child $options " +
        "AS SELECT id, id * 10 AS tens FROM STREAM(rb_dbo.rb_parent)"
      // The earlier release created one view and refreshes it in the rollback too; this build created the other.
      val views                 = Seq("rb_earlier_view", "rb_view")
      def create(view: String)  = s"CREATE MATERIALIZED VIEW rb_dbo.$view AS SELECT id, tens FROM rb_dbo.rb_child"
      def refresh(view: String) = s"REFRESH MATERIALIZED VIEW rb_dbo.$view"
      def insert(id: Int)       = s"INSERT INTO rb_dbo.rb_src VALUES ($id)"
      def copy(view: String)    = root.resolve(s"$view-copy")
      def copyOf(view: String) =
        s"CREATE TABLE ${view}_copy USING DELTA LOCATION '${copy(view)}' AS SELECT * FROM rb_dbo.$view"

      run(root, "rb-earlier", earlierClasspath, earlierRun("driver-1"))(
        s"CREATE DATABASE rb_dbo LOCATION '$home/Tables/rb_dbo'",
        "CREATE TABLE rb_dbo.rb_src (id INT) USING DELTA",
        insert(1),
        parent,
        child,
        create("rb_earlier_view")
      )
      run(root, "rb-adopted", classpath, derived("driver-2") + (adopt -> "true"))(
        insert(2),
        parent,
        child,
        refresh("rb_earlier_view"),
        create("rb_view")
      )
      run(root, "rb-upgraded", classpath, derived("driver-3"))(Seq(insert(3), parent, child) ++ views.map(refresh): _*)
      val tables = Seq("rb_parent", "rb_child").map(name => name -> tableId(root, name)).toMap

      // One run of the earlier release on the root this build sealed, as a rollback is.
      run(root, "rb-rolled-back", earlierClasspath, earlierRun("driver-4"))(
        insert(4),
        parent,
        child,
        refresh("rb_earlier_view")
      )

      checkResumeWithoutAdoption(root, "rb_parent", "rb-check-resume", classpath, derived("driver-5"), parent)
      run(root, "rb-upgraded-again", classpath, derived("driver-6") + (adopt -> "true"))(
        Seq(insert(5), parent, child) ++ views.map(refresh): _*
      )
      run(root, "rb-after", classpath, derived("driver-7"))(
        Seq(insert(6), parent, child) ++ views.map(refresh) ++ views.map(copyOf): _*
      )

      tables.foreach { case (name, id) => tableId(root, name) shouldBe id }
      column(root, "rb_parent", "id") shouldBe (1 to 6).map(_.toString)
      column(root, "rb_child", "id") shouldBe (1 to 6).map(_.toString)
      views.foreach { view =>
        withClue(s"$view: ") {
          spark.read
            .format("delta")
            .load(copy(view).toString)
            .select("id", "tens")
            .collect()
            .map(row => row.getInt(0) -> row.getInt(1))
            .toSeq
            .sorted shouldBe (1 to 6).map(id => id -> id * 10)
        }
      }
    }
  }
}
