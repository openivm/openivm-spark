package org.openivm.spark.commands

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths, StandardOpenOption}
import java.util.concurrent.{Callable, Executors, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicReference}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, hex}
import org.apache.spark.sql.types.StringType
import org.openivm.spark.common.{DeltaTableVersion, MvCatalog}
import org.openivm.spark.common.rocksdb.OpenIvmStateSync

object DriverHunt {
  private var events: Path = _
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
  private def sql(s: SparkSession, q: String): Unit = {
    event("sql_begin", q)
    s.sql(q).collect()
    event("sql_end", q)
  }
  private def pause(point: String): Unit = {
    event("barrier", point)
    while (true) Thread.sleep(1000)
  }
  private def encoded(df: DataFrame): DataFrame =
    df.select(df.schema.fields.map(f =>
      if (f.dataType == StringType) hex(col(s"`${f.name}`")).as(f.name) else col(s"`${f.name}`")
    ): _*)
  private def compare(s: SparkSession, name: String, query: String): Unit = {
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
    Files.createDirectories(root)
    events = root.resolve(s"events-$epoch.jsonl")
    System.setProperty("hunt.sync", root.resolve("sync").toString)
    System.setProperty("hunt.faultReceipt", root.resolve(s"fault-$epoch.txt").toString)
    System.setProperty("hunt.armed", (System.getProperty("hunt.fault", "") == "restore-kill").toString)
    event("starting", s"$mode seed=$seed format=$format views=$count")
    val s = SparkSession.builder().master(s"local[$threads]").appName("driver-crash-hunt")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension,org.openivm.spark.OpenIvmSparkExtensions")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .config("spark.sql.catalogImplementation", "hive")
      .config("spark.hadoop.javax.jdo.option.ConnectionURL", s"jdbc:derby:;databaseName=$root/metastore;create=true")
      .config("spark.hadoop.fs.file.impl", "org.openivm.spark.hunt.FaultLocalFs")
      .config("spark.hadoop.fs.file.impl.disable.cache", "true")
      .config("spark.sql.warehouse.dir", root.resolve("warehouse").toString)
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "2")
      .config("spark.default.parallelism", "2")
      .config("spark.databricks.delta.snapshotPartitions", "2")
      .config("spark.openivm.enabled", "true")
      .config("spark.openivm.changeFeed.mode", "cdf")
      .config("spark.openivm.catalog.backend", "rocksdb")
      .config("spark.openivm.statePath", root.resolve(s"state-$epoch").toString)
      .config("spark.openivm.stateSync.uri", root.resolve("sync").toString)
      .config("spark.openivm.stateSync.async.enabled", "false")
      .config("spark.openivm.stateSync.incremental.enabled", (format == "v3").toString)
      .config("spark.openivm.stateSync.writerLease.ttl", "2s")
      .config("spark.openivm.stateSync.writerLease.wait", "10s")
      .config("spark.openivm.streaming.checkpointArchive.uri", root.resolve("archive").toUri.toString)
      .getOrCreate()
    s.sparkContext.setLogLevel("ERROR")
    try {
      event("restore_begin", epoch)
      OpenIvmStateSync.maybeRestore(s)
      MvCatalog.ensureTables(s)
      event("restore_end", epoch)
      if (mode.startsWith("control")) {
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
        if (mode == "refresh-stop") {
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
    val src = s"delta.`${root.resolve("source")}`"
    val parents = math.max(1, count / 3)
    case class View(i: Int, query: String, oracle: String, published: Boolean) {
      val name = s"default.hunt_mv_$i"
      val output = s"default.hunt_out_$i"
      val file = root.resolve(s"ddl-$i.sql")
      def ddl: String = new String(Files.readAllBytes(file), UTF_8)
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
      sql(s, s"CREATE TABLE IF NOT EXISTS $src (id INT,k INT,v INT,s STRING) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      if (s.sql(s"SELECT * FROM $src").isEmpty) {
        sql(s, s"INSERT INTO $src VALUES (1,1,10,'a'),(1,1,10,'a'),(2,2,20,cast(unhex('c3a9') AS STRING)),(3,0,30,''),(4,2,40,NULL)")
      }
      views.foreach { v =>
        if (!Files.exists(v.file)) {
          val props = if (v.published) {
            sql(s, s"CREATE TABLE IF NOT EXISTS ${v.output} USING DELTA AS ${v.query}")
            val snap = DeltaTableVersion.registeredDeltaLogOption(s, v.output).get.update()
            s"TBLPROPERTIES ('openivm.publish.table'='hunt_out_${v.i}','openivm.publish.takeover'='${snap.metadata.id}@${snap.version}')"
          } else ""
          val ddl = s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${v.name} $props REFRESH POLICY INCREMENTAL STRICT AS ${v.query}"
          Files.write(v.file, ddl.getBytes(UTF_8))
        }
      }
      OpenIvmStateSync.backupNow(s)
      Files.write(root.resolve("initialized"), Array[Byte](1))
    }
    event("ready", mode)
    System.setProperty("hunt.armed", "true")
    val pool = Executors.newFixedThreadPool(threads)
    def batch(vs: Seq[View], refresh: Boolean): Unit = {
      val tasks = vs.map(v => pool.submit(new Callable[Unit] {
        override def call(): Unit = {
          val session = s.newSession()
          SparkSession.setActiveSession(session)
          sql(session, v.ddl)
          if (refresh) sql(session, s"REFRESH MATERIALIZED VIEW ${v.name}")
        }
      }))
      tasks.foreach(_.get(25, TimeUnit.MINUTES))
    }
    // Existing tables must be admitted while their takeover snapshot still matches.
    batch(top.filter(_.published), refresh = false)
    val writing = new AtomicBoolean(mode != "recover")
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
      batch(top, refresh = true)
      batch(children, refresh = true)
      writing.set(false)
      mutation.join()
      if (sourceError.get() != null) throw sourceError.get()
      event("source_frozen", seed.toString)
      batch(top, refresh = true)
      batch(children, refresh = true)
      views.foreach { v =>
        compare(s, v.name, v.oracle)
        if (v.published) compare(s, v.output, v.oracle)
      }
      OpenIvmStateSync.backupNow(s)
      event("success", s"$mode views=${views.size} published=${views.count(_.published)}")
    } finally {
      writing.set(false)
      pool.shutdownNow()
    }
  }
}
