package org.openivm.spark.commands

import java.io.IOException
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths, StandardOpenOption}
import java.security.MessageDigest
import java.util.concurrent.{Callable, Executors, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicReference}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, hex}
import org.apache.spark.sql.types.StringType
import org.openivm.spark.common.{DeltaTableVersion, MvCatalog}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync

object DriverHunt {
  private var events: Path = _
  private var faultPoint = "none"
  private var faultOrdinal = 1
  private var replacePublication = false
  private[commands] var productionProbe = false
  private[commands] val hashProperty = "dbt.fabricspark.materialized_view.query_hash"
  private val faultVisits = new AtomicInteger()
  private val faultInjected = new AtomicBoolean()
  private def failAt(point: String): Unit = {
    if (point == faultPoint && faultVisits.incrementAndGet() == faultOrdinal &&
        faultInjected.compareAndSet(false, true)) {
      event("ordinary_fault", s"$point ordinal=$faultOrdinal thread=${Thread.currentThread().getName}")
      throw new IOException(s"Injected ordinary failure: $point")
    }
  }
  private def quote(s: String): String =
    "\"" + s.flatMap {
      case '\\' => "\\\\"
      case '"' => "\\\""
      case '\n' => "\\n"
      case '\r' => "\\r"
      case '\t' => "\\t"
      case c if c < ' ' => "?"
      case c => c.toString
    } + "\""
  def event(kind: String, detail: String): Unit = synchronized {
    val line = s"""{"at":${System.currentTimeMillis()},"kind":${quote(kind)},"detail":${quote(detail)}}""" + "\n"
    Files.write(events, line.getBytes(UTF_8), StandardOpenOption.CREATE, StandardOpenOption.APPEND)
  }
  private[commands] def sql(s: SparkSession, q: String): Unit = {
    event("sql_begin", q)
    s.sql(q).collect()
    event("sql_end", q)
  }
  private[commands] def queryHash(query: String): String =
    MessageDigest.getInstance("MD5").digest(query.getBytes(UTF_8)).map(b => f"${b & 0xff}%02x").mkString
  private[commands] def probe(s: SparkSession, name: String, query: String, phase: String): String = {
    val q = s"SHOW OPENIVM REFRESH ELIGIBILITY $name EXPECT QUERY HASH '${queryHash(query)}'"
    event("sql_begin", q)
    val frame = s.sql(q)
    val rows = frame.collect()
    event("sql_end", q)
    require(rows.length == 1, s"Unexpected probe row count for $name: ${rows.length}")
    val row = rows.head
    val fields = frame.schema.fieldNames.zip(row.toSeq).map { case (key, value) =>
      s"${quote(key)}:${if (value == null) "null" else quote(value.toString)}"
    }.mkString("{", ",", "}")
    event("probe", s"""{"phase":${quote(phase)},"view":${quote(name)},"result":$fields}""")
    val id = s.sessionState.sqlParser.parseTableIdentifier(name)
    val registered = MvCatalog.lookupReadOnly(s, id).nonEmpty
    val publicPresent = s.sessionState.catalog.tableExists(id)
    event("probe_observed_state",
      s"$phase $name registered=$registered public_present=$publicPresent")
    Option(row.getAs[String]("reason")).getOrElse("eligible")
  }
  private[commands] def ensureDeclaration(
      s: SparkSession, name: String, query: String, ddl: String, phase: String): Unit = {
    if (!productionProbe) sql(s, ddl)
    else {
      val reason = probe(s, name, query, phase)
      if (Set("registration_missing", "public_relation_missing").contains(reason)) sql(s, ddl)
      else if (reason == "state_lost") {
        event("production_refusal", s"$name reason=state_lost")
        throw new IllegalStateException(s"PRODUCTION_STATE_LOST $name")
      }
      val q = s"SHOW TBLPROPERTIES $name ('$hashProperty')"
      event("sql_begin", q)
      val rows = s.sql(q).collect()
      event("sql_end", q)
      val actual = if (rows.length == 1) Option(rows.head.getString(1)) else None
      event("query_hash_check", s"$name expected=${queryHash(query)} actual=$actual")
      require(actual.contains(queryHash(query)), s"PRODUCTION_QUERY_HASH_MISMATCH $name")
    }
  }
  private def pause(point: String): Unit = {
    event("barrier", point)
    while (true) Thread.sleep(1000)
  }
  private def encoded(df: DataFrame): DataFrame =
    df.select(df.schema.fields.map(f =>
      if (f.dataType == StringType) hex(col(s"`${f.name}`")).as(f.name) else col(s"`${f.name}`")
    ): _*)
  private[commands] def compare(s: SparkSession, name: String, query: String): Unit = {
    val expected = encoded(s.sql(query)).cache()
    val actual = encoded(s.table(name).select(expected.columns.map(col): _*)).cache()
    val extra = actual.exceptAll(expected).collect()
    val missing = expected.exceptAll(actual).collect()
    event("compare", s"$name extra=${extra.toSeq} missing=${missing.toSeq}")
    actual.unpersist()
    expected.unpersist()
    require(extra.isEmpty && missing.isEmpty, s"EXACT_ROW_MISMATCH $name")
  }
  def main(args: Array[String]): Unit = {
    val root = Paths.get(args(0))
    val epoch = args(1)
    val mode = args(2)
    val seed = args(3).toLong
    val format = args(4)
    val count = if (args.length > 5) args(5).toInt else 30
    val threads = if (args.length > 6) args(6).toInt else 8
    faultPoint = if (args.length > 7) args(7) else "none"
    faultOrdinal = 1 + Math.floorMod(seed, math.min(3, math.max(1, count / 9)).toLong).toInt
    val endWithKill = args.length > 8 && args(8) == "kill"
    replacePublication = args.length > 9 && args(9) == "replace"
    productionProbe = args.length > 10 && args(10) == "probe"
    Files.createDirectories(root)
    events = root.resolve(s"events-$epoch.jsonl")
    System.setProperty("hunt.sync", root.resolve("sync").toString)
    System.setProperty("hunt.faultReceipt", root.resolve(s"fault-$epoch.txt").toString)
    System.setProperty("hunt.armed", (System.getProperty("hunt.fault", "") == "restore-kill").toString)
    event("starting", s"$mode seed=$seed format=$format views=$count")
    event("recovery_route", if (productionProbe) "production-probe" else "always-create-control")
    val s = SparkSession.builder().master(s"local[$threads]").appName("driver-crash-hunt")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.catalogImplementation", "hive")
      .config("spark.hadoop.javax.jdo.option.ConnectionURL", s"jdbc:derby:;databaseName=$root/metastore;create=true")
      .config("spark.hadoop.fs.file.impl", "org.openivm.spark.hunt.FaultLocalFs")
      .config("spark.hadoop.fs.file.impl.disable.cache", "true")
      .config("spark.hadoop.fs.AbstractFileSystem.file.impl", "org.apache.hadoop.fs.local.FaultCheckpointFs")
      .config("fs.AbstractFileSystem.file.impl", "org.apache.hadoop.fs.local.FaultCheckpointFs")
      .config("spark.sql.warehouse.dir", root.resolve("warehouse").toString)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.default.parallelism", "2")
      .config("spark.databricks.delta.snapshotPartitions", "2")
      .config("spark.openivm.enabled", "true")
      .config("spark.openivm.changeFeed.mode", "cdf")
      .config("spark.openivm.deltaInputs.skipChangeCommits.databases", "hunt_inputs")
      .config("spark.openivm.catalog.backend", "rocksdb")
      .config("spark.openivm.statePath", root.resolve(s"state-$epoch").toString)
      .config("spark.openivm.stateSync.uri", root.resolve("sync").toString)
      .config("spark.openivm.stateSync.async.enabled", "false")
      .config("spark.openivm.profile.refresh", "true")
      .config("spark.openivm.stateSync.incremental.enabled", (format == "v3").toString)
      .config("spark.openivm.stateSync.writerLease.ttl", "2s")
      .config("spark.openivm.stateSync.writerLease.wait", "10s")
      .config("spark.openivm.streaming.checkpointArchive.uri", root.resolve("archive").toUri.toString)
      .getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    event("runtime", s"${s.version} ${s.sparkContext.applicationId}")
    try {
      event("restore_begin", epoch)
      OpenIvmStateSync.maybeRestore(s)
      if (!productionProbe) MvCatalog.ensureTables(s)
      event("restore_end", epoch)
      if (mode.startsWith("publisher")) {
        PublisherRecoveryHunt.run(s, root, mode, faultPoint)
        if (mode == "publisher-partial" && endWithKill) pause("publisher_run_finished")
      } else if (mode.startsWith("stream")) {
        StreamingErrorHunt.run(s, root, mode, seed, faultPoint)
        if (mode == "stream-partial" && endWithKill) pause("stream_run_finished")
      } else if (mode.startsWith("precommit")) {
        val source = "hunt_inputs.precommit_source"
        val name = "default.precommit_mv"
        val query = s"SELECT v FROM $source WHERE ok"
        val policySql = if (faultPoint == "STRICT") "INCREMENTAL STRICT" else "AUTO"
        val ddl = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $name " +
          s"TBLPROPERTIES ('$hashProperty'='${queryHash(query)}') " +
          s"REFRESH POLICY $policySql AS $query"
        if (mode == "precommit-seed") {
          sql(s, s"CREATE DATABASE hunt_inputs LOCATION '${root.resolve("inputs")}'")
          sql(s, s"CREATE TABLE $source (v INT, ok BOOLEAN) USING DELTA " +
            "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
          sql(s, s"INSERT INTO $source VALUES (7,true),(7,true),(8,false)")
          OpenIvmStateSync.backupNow(s)
        } else if (mode == "precommit-write") {
          System.setProperty("hunt.createTarget",
            root.resolve("warehouse/_ivm/views/default/precommit_mv").toString)
          System.setProperty("hunt.armed", "true")
          if (System.getProperty("hunt.fault") == "create-committed-kill") {
            CommandConcurrencyInjection.withAfterCreateDataWrite(pause("committed_create_control")) {
              ensureDeclaration(s, name, query, ddl, "materialization")
            }
          } else ensureDeclaration(s, name, query, ddl, "materialization")
          compare(s, name, query)
        } else {
          probe(s, name, query, "cold_initial_before_model_commands")
          def attempt(label: String)(body: => Unit): Unit = {
            try {
              body
              event("recovery_attempt", s"$label succeeded")
            } catch {
              case e: org.apache.spark.sql.AnalysisException =>
                event("recovery_attempt", s"$label refused: ${e.getMessage}")
              case e: IllegalArgumentException =>
                event("recovery_attempt", s"$label refused: ${e.getMessage}")
            }
          }
          attempt("production_cine") {
            ensureDeclaration(s, name, query, ddl, "materialization")
            sql(s, s"REFRESH MATERIALIZED VIEW $name")
            compare(s, name, query)
          }
          attempt("direct_refresh") { sql(s, s"REFRESH MATERIALIZED VIEW $name") }
          attempt("drop_if_exists") { sql(s, s"DROP MATERIALIZED VIEW IF EXISTS $name") }
          attempt("production_after_drop") {
            ensureDeclaration(s, name, query, ddl, "after_drop")
            sql(s, s"REFRESH MATERIALIZED VIEW $name")
            compare(s, name, query)
          }
          attempt("create_or_replace") {
            sql(s, ddl.replace("CREATE MATERIALIZED VIEW IF NOT EXISTS", "CREATE OR REPLACE MATERIALIZED VIEW"))
            compare(s, name, query)
          }
        }
        event("success", mode)
      } else if (mode.startsWith("control")) {
        val source = s"delta.`${root.resolve("source")}`"
        val query = s"SELECT v FROM $source WHERE ok"
        val ddl = s"CREATE MATERIALIZED VIEW IF NOT EXISTS default.control_mv REFRESH POLICY INCREMENTAL STRICT AS $query"
        if (mode == "control-create") {
          sql(s, s"CREATE TABLE $source (v INT, ok BOOLEAN) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
          sql(s, s"INSERT INTO $source VALUES (7,true),(7,true),(8,false)")
          OpenIvmStateSync.backupNow(s)
          CommandConcurrencyInjection.withAfterCreateDataWrite(pause("create_data_committed")) {
            sql(s, ddl)
          }
        } else {
          sql(s, ddl)
          compare(s, "default.control_mv", query)
          event("success", mode)
        }
      } else {
        if (mode == "create-stop") {
          CommandConcurrencyInjection.withAfterCreateDataWrite {
            if (faultVisits.incrementAndGet() == faultOrdinal)
              pause(s"first_create_data_written ordinal=$faultOrdinal")
          } { runBuild(s, root, "build", seed, count, threads) }
        } else if (mode == "partial") {
          CommandConcurrencyInjection.withAfterCreateDataWrite(failAt("create-after-write")) {
            CommandConcurrencyInjection.withBeforeRefreshFinalize(failAt("refresh-after-write")) {
              CommandConcurrencyInjection.withBeforeRefreshPublication(failAt("refresh-before-publication")) {
                CommandConcurrencyInjection.withAfterRetainedRetire(failAt("after-retained-retire")) {
                  runBuild(s, root, mode, seed, count, threads)
                }
              }
            }
          }
          require(faultInjected.get(), s"Requested fault was not reached: $faultPoint")
          event("partial_done", faultPoint)
          if (endWithKill) pause("partial_run_finished")
        } else if (mode == "refresh-stop") {
          CommandConcurrencyInjection.withBeforeRefreshFinalize(pause("refresh_delta_committed")) {
            runBuild(s, root, mode, seed, count, threads)
          }
        } else runBuild(s, root, mode, seed, count, threads)
      }
    } catch {
      case t: Throwable =>
        event("failure", t.toString)
        t.printStackTrace()
        System.exit(1)
    }
    s.stop()
  }
  private def runBuild(s: SparkSession, root: Path, mode: String, seed: Long, count: Int, threads: Int): Unit = {
    val src = "hunt_inputs.source"
    val parents = math.max(1, count / 3)
    case class View(i: Int, query: String, oracle: String, published: Boolean) {
      val name = s"default.hunt_mv_$i"
      val output = s"default.hunt_out_$i"
      val file = root.resolve(s"ddl-$i.sql")
      def ddl: String = new String(Files.readAllBytes(file), UTF_8)
      def hash: String = queryHash(query)
    }
    val top = (0 until parents).map { i =>
      val q = if (i % 2 == 0) s"SELECT id,k,v,s FROM $src WHERE k >= ${i % 3}"
        else s"SELECT k,COUNT(*) AS n,SUM(v) AS total FROM $src GROUP BY k"
      View(i, q, q, i % 3 == 0)
    }
    val children = (parents until count).map { i =>
      val p = top((i - parents) % parents)
      View(i, s"SELECT * FROM ${p.name} WHERE k >= ${i % 3}", s"SELECT * FROM (${p.oracle}) WHERE k >= ${i % 3}", false)
    }
    val views = top ++ children
    if (!Files.exists(root.resolve("initialized"))) {
      sql(s, s"CREATE DATABASE IF NOT EXISTS hunt_inputs LOCATION '${root.resolve("inputs")}'")
      sql(s, s"CREATE TABLE IF NOT EXISTS $src (id INT,k INT,v INT,s STRING) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      if (s.sql(s"SELECT * FROM $src").isEmpty) {
        sql(s, s"INSERT INTO $src VALUES (1,1,10,'a'),(1,1,10,'a'),(2,2,20,cast(unhex('c3a9') AS STRING)),(3,0,30,''),(4,2,40,NULL)")
      }
      views.foreach { v =>
        if (!Files.exists(v.file)) {
          val publicationProps = if (v.published) {
            sql(s, s"CREATE TABLE IF NOT EXISTS ${v.output} USING DELTA AS ${v.query}")
            val snap = DeltaTableVersion.registeredDeltaLogOption(s, v.output).get.update()
            val guard = if (replacePublication) "'openivm.publish.replace'='true'"
              else s"'openivm.publish.takeover'='${snap.metadata.id}@${snap.version}'"
            s",'openivm.publish.table'='hunt_out_${v.i}',$guard"
          } else ""
          val props = s"TBLPROPERTIES ('$hashProperty'='${v.hash}'$publicationProps)"
          val ddl = s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${v.name} $props REFRESH POLICY INCREMENTAL STRICT AS ${v.query}"
          Files.write(v.file, ddl.getBytes(UTF_8))
        }
      }
      OpenIvmStateSync.backupNow(s)
      Files.write(root.resolve("initialized"), Array[Byte](1))
    }
    if (mode == "seed") {
      event("success", "source_and_outputs_seeded")
      return
    }
    if (mode == "recover" && productionProbe)
      views.foreach(v => probe(s, v.name, v.query, "cold_initial_before_model_commands"))
    val recoveryFloor = DeltaTableVersion.registeredDeltaLogOption(s, src).get.update().version
    event("input_floor", s"$src@$recoveryFloor")
    if (mode == "partial" && faultPoint != "create-after-write") {
      val id = 500000 + Math.floorMod(seed, 100000L).toInt
      sql(s, s"INSERT INTO $src VALUES ($id,1,91,'before-run'),($id,1,91,'before-run')")
    }
    event("ready", mode)
    System.setProperty("hunt.armed", "true")
    val pool = Executors.newFixedThreadPool(threads)
    val failedViews = java.util.concurrent.ConcurrentHashMap.newKeySet[String]()
    def batch(vs: Seq[View], refresh: Boolean): Unit = {
      val tasks = vs.filterNot(v => failedViews.contains(v.name)).map(v => pool.submit(new Callable[Unit] {
        override def call(): Unit = {
          val session = s.newSession()
          SparkSession.setActiveSession(session)
          try {
            CommandConcurrencyInjection.withPublicationPoint { committed =>
              failAt(if (committed) "publication-after-commit" else "publication-before-commit")
            } {
              ensureDeclaration(session, v.name, v.query, v.ddl, "materialization")
              if (v.i < parents) {
                val meta = MvCatalog.lookup(session, session.sessionState.sqlParser.parseTableIdentifier(v.name)).get
                val inputs = meta.properties.getOrElse("_ivm_delta_inputs_v1", "")
                require(inputs.contains("\"skip_change_commits\":true"), s"Source is not skip-listed: ${v.name}")
                event("skip_input_verified", v.name)
              }
              if (refresh) sql(session, s"REFRESH MATERIALIZED VIEW ${v.name}")
            }
          } catch {
            case t: Throwable if mode == "partial" =>
              failedViews.add(v.name)
              event("model_failure", s"${v.name}: $t")
          }
        }
      }))
      tasks.foreach(_.get(25, TimeUnit.MINUTES))
    }
    // Existing tables must be admitted while their takeover snapshot still matches.
    if (!productionProbe) batch(top.filter(_.published), refresh = false)
    val writing = new AtomicBoolean(mode == "build" || mode == "partial")
    val sourceError = new AtomicReference[Throwable]()
    val mutation = new Thread(new Runnable {
      override def run(): Unit = {
        val session = s.newSession()
        SparkSession.setActiveSession(session)
        var n = 0
        while (writing.get() && n < 8) {
          val id = 100 + (seed % 100000).toInt * 10 + n
          try {
            sql(session, s"INSERT INTO $src VALUES ($id,${n % 3},${n + 1},'batch'),($id,${n % 3},${n + 1},'batch')")
            n += 1
            Thread.sleep(2000)
          } catch {
            case t: Throwable => event("source_failure", t.toString); sourceError.set(t); writing.set(false)
          }
        }
      }
    }, "source-mutator")
    mutation.start()
    try {
      if (mode != "recover") {
        batch(top, refresh = true)
        batch(children, refresh = true)
      }
      writing.set(false)
      mutation.join()
      if (sourceError.get() != null) throw sourceError.get()
      event("source_frozen", seed.toString)
      if (mode == "partial") {
        require(faultInjected.get(), s"No ordinary fault fired: $faultPoint")
        val id = 700000 + Math.floorMod(seed, 100000L).toInt
        sql(s, s"INSERT INTO $src VALUES ($id,2,93,'after-failure'),($id,2,93,'after-failure')")
        val sibling = top.reverse.find(v => !failedViews.contains(v.name)).getOrElse(
          throw new IllegalStateException("No independent successful view remains to publish"))
        sql(s, s"REFRESH MATERIALIZED VIEW ${sibling.name}")
        event("sibling_published_after_failure", sibling.name)
        event("failed_models", failedViews.toString)
        return
      }
      batch(top, refresh = true)
      batch(children, refresh = true)
      val floor = if (mode == "recover") recoveryFloor
        else DeltaTableVersion.registeredDeltaLogOption(s, src).get.update().version
      if (mode == "recover")
        require(DeltaTableVersion.registeredDeltaLogOption(s, src).get.update().version == floor,
          "Source changed during the recovery oracle")
      views.foreach { v =>
        val oracle = v.oracle.replace(src, s"$src VERSION AS OF $floor")
        compare(s, v.name, oracle)
        if (v.published) compare(s, v.output, oracle)
      }
      OpenIvmStateSync.backupNow(s)
      event("success", s"$mode views=${views.size} published=${views.count(_.published)}")
    } finally {
      writing.set(false)
      pool.shutdownNow()
    }
  }
}
