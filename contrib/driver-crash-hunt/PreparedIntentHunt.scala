package org.openivm.spark.commands

import java.io.IOException
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths, StandardOpenOption}
import java.security.MessageDigest
import java.time.Instant
import java.util.concurrent.{CountDownLatch, Executors, TimeUnit, TimeoutException}
import java.util.concurrent.atomic.AtomicReference
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.functions.{col, hex}
import org.apache.spark.sql.types.StringType
import org.openivm.spark.common.{MvCatalog, RefreshProfileCatalog, RetainedDeltaRows}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync
import com.fasterxml.jackson.databind.ObjectMapper

object PreparedIntentHunt {
  private val json = new ObjectMapper()
  private var report: Path = _
  private var compilerRecorded = false
  private def record(kind: String, fields: (String, String)*): Unit = synchronized {
    val node = json.createObjectNode().put("kind", kind)
    fields.foreach { case (k, v) => node.put(k, v) }
    Files.write(report, (node.toString + "\n").getBytes(UTF_8), StandardOpenOption.CREATE, StandardOpenOption.APPEND)
  }
  private def sql(s: SparkSession, query: String): Array[org.apache.spark.sql.Row] = {
    record("sql", "text" -> query)
    val result = s.sql(query).collect()
    record("receipt", "text" -> query, "rows" -> result.mkString("[", ",", "]"))
    val asset = Paths.get(s"/tmp/openivm-assets-${s.sparkContext.applicationId}/openivm.duckdb_extension")
    if (!compilerRecorded && Files.isRegularFile(asset)) {
      val sha = MessageDigest.getInstance("SHA-256").digest(Files.readAllBytes(asset)).map(b => f"${b & 0xff}%02x").mkString
      record("compiler", "applicationId" -> s.sparkContext.applicationId, "sha256" -> sha)
      compilerRecorded = true
    }
    result
  }
  private def encoded(df: DataFrame): DataFrame = df.select(df.schema.fields.map(f =>
    if (f.dataType == StringType) hex(col(f.name)).as(f.name) else col(f.name)
  ): _*)
  private def check(s: SparkSession, label: String, name: String, expectedSql: String): Unit = {
    val a = encoded(s.table(name))
    val b = encoded(s.sql(expectedSql))
    record("compare", "label" -> label, "view" -> name,
      "actual" -> a.collect().map(_.toString).sorted.mkString("[", ",", "]"),
      "expected" -> b.collect().map(_.toString).sorted.mkString("[", ",", "]"),
      "extra" -> a.exceptAll(b).collect().map(_.toString).sorted.mkString("[", ",", "]"),
      "missing" -> b.exceptAll(a).collect().map(_.toString).sorted.mkString("[", ",", "]"))
  }
  private def intent(s: SparkSession, label: String): Unit = {
    val meta = MvCatalog.lookup(s, TableIdentifier("p_parent", Some("default"))).get
    record("intent", "label" -> label, "pending" -> RetainedDeltaRows.pending(s, "default.p_parent").getOrElse("none"),
      "version" -> meta.lastVersion.toString, "properties" -> meta.properties.toString)
    if (s.conf.getOption("spark.openivm.profile.refresh").contains("true")) {
      val evidence = RefreshProfileCatalog.latestEvidence(s, "default.p_parent")
      record("refresh_evidence", "label" -> label, "detail" -> evidence.map(_.detail).getOrElse("none"))
    }
  }
  def main(args: Array[String]): Unit = {
    val root = Paths.get(args(0))
    val phase = args(1)
    val policy = args(2)
    val route = args(3)
    val clock = args(4) == "clock"
    val epoch = args(5)
    val recoveryFault = if (args.length > 6 && phase != "resume") args(6) else "none"
    Files.createDirectories(root)
    report = root.resolve(s"report-$epoch.jsonl")
    val s = SparkSession.builder().master("local[4]").appName("prepared-intent-hunt")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.catalogImplementation", "hive")
      .config("spark.hadoop.javax.jdo.option.ConnectionURL", s"jdbc:derby:;databaseName=$root/metastore;create=true")
      .config("spark.sql.warehouse.dir", root.resolve("warehouse").toString)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "1")
      .config("spark.databricks.delta.snapshotPartitions", "1")
      .config("spark.sql.session.timeZone", "UTC")
      .config("spark.openivm.enabled", "true")
      .config("spark.openivm.changeFeed.mode", "cdf")
      .config("spark.openivm.catalog.backend", "rocksdb")
      .config("spark.openivm.statePath", root.resolve(s"state-$epoch").toString)
      .config("spark.openivm.stateSync.uri", root.resolve("sync").toString)
      .config("spark.openivm.stateSync.async.enabled", "false")
      .config("spark.openivm.stateSync.incremental.enabled", "false")
      .config("spark.openivm.profile.refresh", args.length > 7 && args(7) == "true")
      .config("spark.openivm.stateSync.writerLease.ttl", "2s")
      .config("spark.openivm.stateSync.writerLease.wait", "10s")
      .getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    record("runtime", "applicationId" -> s.sparkContext.applicationId,
      "spark" -> s.version, "phase" -> phase)
    val src = s"delta.`${root.resolve("source")}`"
    val filter = if (clock) " WHERE d >= date_sub(current_date(),7)" else ""
    val parent = s"SELECT id,v,d FROM $src WITH ('changeFeedMode'='log','skipChangeCommits'='true')$filter"
    val peer = s"SELECT id,v,d FROM $src$filter"
    val child = "SELECT a.id,a.v,b.v AS peer_v FROM default.p_parent a JOIN default.p_peer b ON a.id=b.id"
    val t0 = Instant.parse("2026-03-08T23:59:00Z")
    val t1 = if (clock) Instant.parse("2026-03-09T00:01:00Z") else t0
    try {
      OpenIvmStateSync.maybeRestore(s)
      MvCatalog.ensureTables(s)
      if (phase == "warm" || phase == "crash") {
        sql(s, s"CREATE TABLE $src(id INT,v STRING,d DATE) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
        sql(s, s"INSERT INTO $src VALUES (1,'seed',DATE '2026-03-01'),(1,'seed',DATE '2026-03-01')")
        EvaluationClock.withFixedClock(t0) {
          sql(s, s"CREATE MATERIALIZED VIEW default.p_parent REFRESH POLICY $policy AS $parent")
          sql(s, s"CREATE MATERIALIZED VIEW default.p_peer REFRESH POLICY $policy AS $peer")
          sql(s, s"CREATE MATERIALIZED VIEW default.p_child REFRESH POLICY AUTO AS $child")
          sql(s, "REFRESH MATERIALIZED VIEW default.p_parent")
        }
        sql(s, s"INSERT INTO $src VALUES (2,'A',DATE '2026-03-08')")
        val reached = new CountDownLatch(1)
        val release = new CountDownLatch(1)
        val failed = new AtomicReference[Throwable]()
        val worker = new Thread(new Runnable {
          override def run(): Unit = {
            SparkSession.setActiveSession(s)
            try EvaluationClock.withFixedClock(t0) {
              CommandConcurrencyInjection.withBeforeRefreshFinalize {
                if (Thread.currentThread().getName == "interrupted-refresh") {
                  record("barrier", "point" -> "target_committed")
                  reached.countDown()
                  release.await()
                  throw new IOException("Injected stop after target commit")
                }
              } { sql(s, "REFRESH MATERIALIZED VIEW default.p_parent") }
            } catch {
              case t: Throwable => failed.set(t); record("interrupted", "error" -> t.toString)
            }
          }
        }, "interrupted-refresh")
        worker.start()
        require(reached.await(90, TimeUnit.SECONDS), "Post-write boundary was not reached")
        if (route == "natural") {
          val pool = Executors.newSingleThreadExecutor()
          val sibling = pool.submit(new java.util.concurrent.Callable[Unit] {
            override def call(): Unit = {
              val session = s.newSession()
              SparkSession.setActiveSession(session)
              sql(session, "REFRESH MATERIALIZED VIEW default.p_peer")
              record("sibling_published", "while_parent_paused" -> (release.getCount > 0).toString)
            }
          })
          try sibling.get(25, TimeUnit.SECONDS)
          catch { case _: TimeoutException => record("sibling_waited", "seconds" -> "25") }
          if (sibling.isDone) {
            record("kill_ready", "route" -> "natural-active")
            while (true) Thread.sleep(1000)
          }
          release.countDown()
          worker.join(90000)
          sibling.get(90, TimeUnit.SECONDS)
          pool.shutdown()
        } else {
          release.countDown()
          worker.join(90000)
        }
        require(!worker.isAlive && failed.get() != null, "Interrupted refresh did not fail")
        intent(s, "after_stop")
        if (route == "publish") {
          sql(s, "REFRESH MATERIALIZED VIEW default.p_peer")
          intent(s, "after_sibling_publication")
        }
        if (phase == "crash") {
          record("kill_ready", "route" -> route)
          while (true) Thread.sleep(1000)
        }
      }
      intent(s, "before_B")
      if (phase != "resume") sql(s, s"INSERT INTO $src VALUES (3,'B',DATE '2026-03-09')")
      val expectedParent = peer.replace("current_date()", if (clock) "DATE '2026-03-09'" else "DATE '2026-03-08'")
      val expectedChild = s"SELECT a.id,a.v,b.v AS peer_v FROM ($expectedParent) a JOIN ($expectedParent) b ON a.id=b.id"
      EvaluationClock.withFixedClock(t1) {
        def refresh(): Unit = { sql(s, "REFRESH MATERIALIZED VIEW default.p_parent"); () }
        if (recoveryFault == "none") refresh()
        else {
          var captures = 0
          var injected = false
          def fail(point: String): Unit = {
            injected = true
            record("second_pass_fault", "point" -> point)
            throw new IOException(s"Injected second-pass $point")
          }
          try {
            CommandConcurrencyInjection.withBeforeRefreshCapture {
              if (Thread.currentThread().getName != "interpass-sibling") {
                captures += 1
                if (captures == 2) {
                  intent(s, "between_passes")
                  if (recoveryFault == "capture-fail") fail("capture")
                  if (recoveryFault.startsWith("interpass")) {
                    val error = new AtomicReference[Throwable]()
                    val sibling = new Thread(new Runnable {
                      override def run(): Unit = {
                        val session = s.newSession()
                        SparkSession.setActiveSession(session)
                        try sql(session, "REFRESH MATERIALIZED VIEW default.p_peer")
                        catch { case t: Throwable => error.set(t) }
                      }
                    }, "interpass-sibling")
                    sibling.start()
                    sibling.join(90000)
                    require(!sibling.isAlive, "Interpass sibling did not finish")
                    if (error.get() != null) throw error.get()
                    record("interpass_published", "captured_pass" -> captures.toString)
                    if (recoveryFault == "interpass-kill") {
                      record("kill_ready", "route" -> "interpass-kill")
                      while (true) Thread.sleep(1000)
                    }
                  }
                }
              }
            } {
              CommandConcurrencyInjection.withBeforeRefreshFinalize {
                if (recoveryFault == "write-fail" && captures == 2) fail("write")
              } { refresh() }
            }
            require(recoveryFault == "interpass-publish" && captures == 2,
              "The requested second-pass failure was not observed")
          } catch {
            case e: IOException if injected && e.getMessage.startsWith("Injected second-pass") =>
              record("second_pass_failed", "error" -> e.getMessage)
              intent(s, "after_second_pass_failure")
              refresh()
          }
        }
        intent(s, "after_first")
        check(s, "after_first", "default.p_parent", expectedParent)
        sql(s, "REFRESH MATERIALIZED VIEW default.p_peer")
        check(s, "same_run_peer", "default.p_peer", expectedParent)
        sql(s, "REFRESH MATERIALIZED VIEW default.p_child")
        check(s, "same_run_child", "default.p_child", expectedChild)
        sql(s, "REFRESH MATERIALIZED VIEW default.p_parent")
        intent(s, "after_second")
        check(s, "after_second", "default.p_parent", expectedParent)
      }
      record("done", "phase" -> phase)
    } catch {
      case t: Throwable => record("fatal", "error" -> t.toString); t.printStackTrace(); System.exit(1)
    }
    s.stop()
  }
}
