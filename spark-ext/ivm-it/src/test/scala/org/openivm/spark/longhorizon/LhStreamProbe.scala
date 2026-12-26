package org.openivm.spark.longhorizon

import java.nio.file.Path
import java.sql.{Date, Timestamp}
import java.time.Instant
import java.util.concurrent.{ConcurrentHashMap, CountDownLatch, TimeUnit}

import org.apache.hadoop.fs.{Path => HPath}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.streaming.StreamingQueryListener

import scala.util.Random
import scala.util.control.NonFatal

/** Streaming tables across builds, in one state tree: each phase is one application with the classpath of the build
  * under test, and every OpenIVM application restores its state from state sync into an empty local root, as each
  * product run does.
  *
  * `root=<dir> phase=seed|ingest|run [cycle=<n>] [async=true|false] [views=on|off] [profile=full|legacy]`. `ingest`
  * maintains every target (OPTIMIZE, VACUUM 168 hours) and then writes cycle `n`'s source changes and the ledger of
  * the rows each stream must emit. `run` declares every streaming table as dbt does (an identical availableNow
  * CREATE, then waits until its run stops), creates and refreshes every materialized view when `views=on`, and prints
  * `LH_STREAM <table> cycle=<n> PASS|FAIL|ERROR` against the ledgers. `profile=legacy` declares only the shapes a
  * December build supports. `raw.st_feed` changes its definition at cycles 5 and 15 (`onQueryChange=rebuild`) and is
  * dropped and declared again at cycle 8, which archives its checkpoint each time.
  */
object LhStreamProbe {
  private val T0          = Instant.parse("2027-01-10T02:00:00Z")
  private val RebuildAt   = Seq(5, 15)
  private val RedeclareAt = 8

  private final case class Stream(name: String, declaration: Int => String, oracle: Int => String, legacy: Boolean)
  private final case class View(name: String, query: String, oracle: String)

  private def options(extra: String = ""): String =
    s"TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true') OPTIONS ('trigger' = 'availableNow'$extra)"

  private def create(name: String, extra: String = ""): String =
    s"CREATE STREAMING TABLE IF NOT EXISTS $name ${options(extra)} AS "

  /** `raw.st_feed`'s columns after each rebuild. */
  private def feed(c: Int): String = RebuildAt.count(_ <= c) match {
    case 0 => "id, v"
    case 1 => "id, v, v * 2 AS v2"
    case _ => "id, v, v * 2 AS v2, v + 1 AS v3"
  }

  private val Streams = Seq(
    Stream(
      "raw.st_icm",
      _ => create("raw.st_icm") + "SELECT id, ts, svc, sev FROM STREAM landing.icm AS s",
      _ => "SELECT id, ts, svc, sev FROM landing.icm",
      legacy = true
    ),
    // Stateful, as production's largest streams are: Spark keeps every key it has seen in its RocksDB state store.
    Stream(
      "raw.st_dedup",
      _ => create("raw.st_dedup") + "SELECT DISTINCT id, svc FROM STREAM landing.dup AS s",
      _ => "SELECT DISTINCT id, svc FROM landing.dup",
      legacy = true
    ),
    Stream(
      "raw.st_ado",
      _ =>
        create("raw.st_ado") + "SELECT id, rev, area, state FROM STREAM landing.ado WITH ('skipChangeCommits' = 'true') AS s",
      _ => "SELECT id, rev, area, state FROM ledger.ado",
      legacy = true
    ),
    Stream(
      "raw.st_ado_cdf",
      _ =>
        create("raw.st_ado_cdf") + "SELECT id, rev, area, state " +
          "FROM STREAM landing.ado WITH ('changeFeedMode' = 'cdf', 'skipChangeCommits' = 'true') AS s",
      _ => "SELECT id, rev, area, state FROM ledger.ado",
      legacy = false
    ),
    // A static lookup read at each run's snapshot, as a December build reads it.
    Stream(
      "raw.st_lookup",
      _ =>
        create("raw.st_lookup") + "SELECT e.id, e.svc, d.label FROM STREAM landing.events AS e " +
          "JOIN landing.labels AS d ON e.svc = d.svc",
      _ => "SELECT id, svc, label FROM ledger.lookup",
      legacy = true
    ),
    Stream(
      "raw.st_enriched",
      _ =>
        create("raw.st_enriched") + "SELECT e.id, e.svc, d.label FROM STREAM landing.events AS e " +
          "JOIN landing.labels WITH ('changeFeedMode' = 'cdf', 'skipChangeCommits' = 'true') AS d ON e.svc = d.svc",
      _ => "SELECT e.id, e.svc, d.label FROM landing.events e JOIN ledger.labels d ON e.svc = d.svc",
      legacy = false
    ),
    Stream(
      "dataops.st_lineage",
      _ =>
        "CREATE STREAMING TABLE IF NOT EXISTS dataops.st_lineage PARTITIONED BY (event_date) " +
          s"${options()} AS SELECT id, event_date, kind FROM STREAM landing.lineage AS s",
      _ => "SELECT id, event_date, kind FROM landing.lineage",
      legacy = true
    ),
    Stream(
      "raw.st_feed",
      c => create("raw.st_feed", ", 'onQueryChange' = 'rebuild'") + s"SELECT ${feed(c)} FROM STREAM landing.feed AS s",
      c => s"SELECT ${feed(c)} FROM landing.feed",
      legacy = true
    )
  )

  private val Views = Seq(
    View(
      "raw.mv_icm_svc",
      "SELECT svc, COUNT(*) AS n, MAX(ts) AS last_ts FROM raw.st_icm GROUP BY svc",
      "SELECT svc, COUNT(*) AS n, MAX(ts) AS last_ts FROM landing.icm GROUP BY svc"
    ),
    View(
      "raw.mv_dedup_svc",
      "SELECT svc, COUNT(*) AS n FROM raw.st_dedup GROUP BY svc",
      "SELECT svc, COUNT(*) AS n FROM (SELECT DISTINCT id, svc FROM landing.dup) GROUP BY svc"
    ),
    View(
      "raw.mv_lookup",
      "SELECT label, COUNT(*) AS n FROM raw.st_lookup GROUP BY label",
      "SELECT label, COUNT(*) AS n FROM ledger.lookup GROUP BY label"
    ),
    View(
      "dataops.mv_lineage",
      "SELECT kind, event_date, COUNT(*) AS n FROM dataops.st_lineage GROUP BY kind, event_date",
      "SELECT kind, event_date, COUNT(*) AS n FROM landing.lineage GROUP BY kind, event_date"
    )
  )

  def main(args: Array[String]): Unit = {
    val a       = LhArgs.parse(args)
    val phase   = a("phase")
    val cycle   = a.get("cycle").map(_.toInt).getOrElse(0)
    val openivm = phase == "run"
    val local   = a.root.resolve("local-state")
    if (openivm) LhSession.wipe(local.toFile)
    val extra =
      if (!openivm) Map.empty[String, String]
      else
        Map(
          "spark.openivm.enabled"                                -> "true",
          "spark.openivm.changeFeed.mode"                        -> "cdf",
          "spark.openivm.statePath"                              -> local.toString,
          "spark.openivm.stateSync.uri"                          -> ("file:" + a.root.resolve("sync").toString),
          "spark.openivm.stateSync.async.enabled"                -> a.get("async").getOrElse("false"),
          "spark.openivm.streaming.checkpointArchive.uri"        -> ("file:" + a.root.resolve("archive").toString),
          "spark.openivm.deltaInputs.skipChangeCommits.databases" -> "landing",
          "spark.sql.streaming.stateStore.providerClass" ->
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
        )
    val legacy = a.get("profile").contains("legacy")
    val views  = !a.get("views").contains("off")
    val spark  = LhSession.build(a.root, s"lh-stream-$phase", openivm, extra)
    var exit   = 0
    try phase match {
      case "seed"   => seed(spark)
      case "ingest" => if (cycle > 1) maintain(spark); ingest(spark, cycle)
      case "run"    => exit = run(spark, a.root, cycle, Streams.filter(s => s.legacy || !legacy), views)
      case other    => throw new IllegalArgumentException(s"unknown phase $other")
    } catch {
      case error: Throwable =>
        println(s"LH_STREAM all $phase cycle=$cycle ERROR ${LhSession.describe(error).take(700)}")
        exit = 1
    } finally spark.stop()
    sys.exit(exit)
  }

  private def run(spark: SparkSession, root: Path, cycle: Int, streams: Seq[Stream], views: Boolean): Int = {
    var exit     = 0
    val listener = new Terminations
    spark.streams.addListener(listener)
    try streams.foreach { stream =>
      try {
        if (cycle == RedeclareAt && stream.name == "raw.st_feed") {
          spark.sql("DROP STREAMING TABLE IF EXISTS raw.st_feed").collect()
          println(s"LH_STREAM raw.st_feed cycle=$cycle DROPPED")
        }
        val row     = spark.sql(stream.declaration(cycle)).collect().head
        val runId   = row.getAs[String]("run_id")
        val failure = listener.await(row.getAs[String]("query_id"), runId, TimeUnit.MINUTES.toMillis(10))
        val state   = shown(spark, stream.name, runId)
        if (failure.nonEmpty || !state.matches("(stopped|completed)/active=false/failure=none")) {
          println(
            s"LH_STREAM ${stream.name} cycle=$cycle UNCLEAN status=$state " +
              s"terminated=${failure.map(_.take(400)).getOrElse("ok")}"
          )
          exit = 1
        }
      } catch {
        case NonFatal(error) =>
          println(s"LH_STREAM ${stream.name} cycle=$cycle ERROR ${LhSession.describe(error).take(700)}")
          exit = 1
      }
      exit = math.max(exit, compare(spark, stream.name, stream.oracle(cycle), stream.name, cycle))
    } finally spark.streams.removeListener(listener)
    if (views) Views.foreach { view =>
      try {
        spark
          .sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${view.name} REFRESH POLICY INCREMENTAL STRICT AS ${view.query}")
          .collect()
        spark.sql(s"REFRESH MATERIALIZED VIEW ${view.name}").collect()
      } catch {
        case NonFatal(error) =>
          println(s"LH_STREAM ${view.name} cycle=$cycle ERROR ${LhSession.describe(error).take(700)}")
          exit = 1
      }
      exit = math.max(exit, compare(spark, view.name, view.oracle, view.name, cycle))
    }
    val archived = archives(spark, root)
    println(s"LH_STREAM archive cycle=$cycle checkpoints=${archived.mkString(",")}")
    exit
  }

  /** Prints PASS when `table` holds exactly the rows of `oracle`, as a bag, over the oracle's columns. */
  private[longhorizon] def compare(spark: SparkSession, table: String, oracle: String, label: String, cycle: Int): Int =
    try {
      val expected = spark.sql(oracle)
      val columns  = expected.columns.map(c => s"`$c`").mkString(", ")
      val actual   = spark.sql(s"SELECT $columns FROM $table")
      val missing  = expected.exceptAll(actual).count()
      val extra    = actual.exceptAll(expected).count()
      val verdict  = if (missing == 0L && extra == 0L) "PASS" else "FAIL"
      println(s"LH_STREAM $label cycle=$cycle $verdict missing=$missing extra=$extra rows=${actual.count()}")
      if (verdict == "PASS") 0 else 3
    } catch {
      case NonFatal(error) =>
        println(s"LH_STREAM $label cycle=$cycle ERROR oracle ${LhSession.describe(error).take(500)}")
        1
    }

  /** The archived checkpoints under the archive root, per table directory. */
  private def archives(spark: SparkSession, root: Path): Seq[String] =
    archivesUnder(spark, root.resolve("archive").toAbsolutePath.toString)

  private[longhorizon] def archivesUnder(spark: SparkSession, base: String): Seq[String] = {
    val glob = new HPath(s"file:$base/*/*/*/_openivm-checkpoint-*")
    val fs   = glob.getFileSystem(spark.sessionState.newHadoopConf())
    val found = Option(fs.globStatus(glob)).map(_.toSeq).getOrElse(Seq.empty).map(_.getPath.getParent.getName)
    val counts = found.groupBy(identity).map { case (t, n) => s"$t=${n.size}" }.toSeq.sorted
    if (counts.isEmpty) Seq("none") else counts
  }

  /** Polls dbt's SHOW for `runId` until the run is inactive, and returns `status/active/failure`. */
  private[longhorizon] def shown(spark: SparkSession, name: String, runId: String): String = {
    val parts       = name.split('.')
    val (db, table) = (parts(0), parts(1))
    val deadline    = System.nanoTime() + TimeUnit.SECONDS.toNanos(60)
    var last        = "missing"
    var settled     = false
    while (!settled && System.nanoTime() < deadline) {
      spark.sql(s"SHOW STREAMING TABLES IN $db LIKE '$table'").collect().find(_.getAs[String]("run_id") == runId) match {
        case Some(r) =>
          val failure = Option(r.getAs[String]("last_failure")).filter(_.nonEmpty).map(_.take(300)).getOrElse("none")
          last = s"${r.getAs[String]("status")}/active=${r.getAs[Boolean]("is_active")}/failure=$failure"
          settled = !r.getAs[Boolean]("is_active") && r.getAs[String]("status") != "running"
        case None => ()
      }
      if (!settled) Thread.sleep(1000)
    }
    last
  }

  /** Waits for the termination event of one run and returns its exception, if any. */
  private[longhorizon] final class Terminations extends StreamingQueryListener {
    private val done = new ConcurrentHashMap[String, (CountDownLatch, Array[Option[String]])]()

    private def slot(key: String) =
      done.computeIfAbsent(key, _ => (new CountDownLatch(1), Array[Option[String]](None)))

    override def onQueryStarted(event: StreamingQueryListener.QueryStartedEvent): Unit = ()
    private val rows = new ConcurrentHashMap[String, java.lang.Long]()

    override def onQueryProgress(event: StreamingQueryListener.QueryProgressEvent): Unit =
      event.progress.stateOperators.headOption.foreach { op =>
        rows.put(s"${event.progress.id}/${event.progress.runId}", java.lang.Long.valueOf(op.numRowsTotal))
      }
    override def onQueryTerminated(event: StreamingQueryListener.QueryTerminatedEvent): Unit = {
      val (latch, failure) = slot(s"${event.id}/${event.runId}")
      failure(0) = event.exception
      latch.countDown()
    }

    /** The state rows the run's last progress reported for its first stateful operator, if it has one. */
    def stateRows(queryId: String, runId: String): Option[Long] = Option(rows.get(s"$queryId/$runId")).map(_.longValue)

    def await(queryId: String, runId: String, millis: Long): Option[String] = {
      val (latch, failure) = slot(s"$queryId/$runId")
      if (!latch.await(millis, TimeUnit.MILLISECONDS)) Some(s"no termination within ${millis / 1000}s")
      else failure(0)
    }
  }

  private def day(cycle: Int): Instant = T0.plusSeconds(cycle * 86400L)

  private def seed(spark: SparkSession): Unit = {
    def sql(text: String): Unit = { spark.sql(text).collect(); () }
    Seq("landing", "ledger", "raw", "dataops").foreach(db => sql(s"CREATE DATABASE IF NOT EXISTS $db"))
    sql("CREATE TABLE landing.icm (id BIGINT, ts TIMESTAMP, svc STRING, sev INT) USING DELTA")
    sql("CREATE TABLE landing.dup (id BIGINT, svc STRING) USING DELTA")
    Seq("landing.ado", "ledger.ado").foreach { t =>
      sql(s"CREATE TABLE $t (id BIGINT, rev INT, area STRING, state STRING) USING DELTA")
    }
    sql("CREATE TABLE landing.events (id BIGINT, svc STRING, ts TIMESTAMP) USING DELTA")
    Seq("landing.labels", "ledger.labels").foreach(t => sql(s"CREATE TABLE $t (svc STRING, label STRING) USING DELTA"))
    sql("CREATE TABLE ledger.lookup (id BIGINT, svc STRING, label STRING) USING DELTA")
    sql("CREATE TABLE landing.lineage (id BIGINT, event_date DATE, kind STRING) USING DELTA")
    sql("CREATE TABLE landing.feed (id BIGINT, v INT) USING DELTA")
    val labels = (0 until 4).map(i => s"('svc$i', 'label$i')").mkString(", ")
    Seq("landing.labels", "ledger.labels").foreach(t => sql(s"INSERT INTO $t VALUES $labels"))
    val ado = (0 until 12).map(i => s"($i, 1, 'area${i % 3}', 'New')").mkString(", ")
    Seq("landing.ado", "ledger.ado").foreach(t => sql(s"INSERT INTO $t VALUES $ado"))
    sql(s"INSERT INTO landing.icm VALUES ${(0 until 5).map(i => s"($i, ${ts(day(0), i)}, 'svc${i % 4}', ${i % 4})").mkString(", ")}")
  }

  private def ts(at: Instant, offset: Int): String = s"TIMESTAMP'${Timestamp.from(at.plusSeconds(offset * 61L))}'"

  /** Cycle `c`'s source changes: appends that flow, changes a skipping stream skips, and the ledgers of what flows. */
  private def ingest(spark: SparkSession, c: Int): Unit = {
    def sql(text: String): Unit = { spark.sql(text).collect(); () }
    val rng  = new Random(1000L + c)
    val at   = day(c)
    val date = Date.valueOf(at.toString.take(10))
    sql(
      "INSERT INTO landing.icm VALUES " +
        (0 until 20).map(i => s"(${c * 1000L + i}, ${ts(at, i)}, 'svc${rng.nextInt(4)}', ${rng.nextInt(4)})").mkString(", ")
    )
    // An at-least-once feed: new keys, some twice in one commit, and keys of earlier cycles delivered again.
    val again = if (c > 1) (0 until 6).map(i => s"(${(c - 1 - rng.nextInt(c - 1)) * 1000L + i}, 'svc${i % 4}')") else Nil
    val keys0 = (0 until 12).map(i => s"(${c * 1000L + i}, 'svc${i % 4}')")
    sql(s"INSERT INTO landing.dup VALUES ${(keys0 ++ keys0.take(3) ++ again).mkString(", ")}")
    // ADO: appends and insert-only MERGEs flow; UPDATE, DELETE and mixed MERGE commits are skipped whole.
    val appended = (0 until 10).map(i => s"(${c * 1000L + i}, 1, 'area${rng.nextInt(3)}', 'New')").mkString(", ")
    Seq("landing.ado", "ledger.ado").foreach(t => sql(s"INSERT INTO $t VALUES $appended"))
    val ids = spark.sql("SELECT id FROM landing.ado").collect().map(_.getLong(0)).toVector
    // A stream's first run reads its source's snapshot, so the changes it skips start after cycle 1.
    if (c > 1) {
      rng.shuffle(ids).take(3).foreach(id => sql(s"UPDATE landing.ado SET state = 'Active', rev = rev + 1 WHERE id = $id"))
      sql(s"DELETE FROM landing.ado WHERE id IN (${rng.shuffle(ids).take(2).mkString(", ")})")
    }
    if (c % 3 == 0) {
      val mixed = (rng.shuffle(ids).take(2).map(id => s"($id, 9, 'area0', 'Closed')") ++
        (0 until 2).map(i => s"(${c * 1000L + 500 + i}, 1, 'area1', 'New')")).mkString(", ")
      sql(s"""MERGE INTO landing.ado t USING (SELECT * FROM VALUES $mixed AS m(id, rev, area, state)) m ON t.id = m.id
             |WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *""".stripMargin)
    }
    if (c % 4 == 0) {
      val fresh = (0 until 3).map(i => s"(${c * 1000L + 700 + i}, 1, 'area2', 'New')").mkString(", ")
      sql(s"""MERGE INTO landing.ado t USING (SELECT * FROM VALUES $fresh AS m(id, rev, area, state)) m ON t.id = m.id
             |WHEN NOT MATCHED THEN INSERT *""".stripMargin)
      sql(s"INSERT INTO ledger.ado VALUES $fresh")
    }
    // Lookup: new keys flow; label updates and key deletes are skipped, so the retained lookup keeps them.
    if (c % 2 == 0) Seq("landing.labels", "ledger.labels").foreach(t => sql(s"INSERT INTO $t VALUES ('svc_c$c', 'label_c$c')"))
    val keys = spark.sql("SELECT svc FROM ledger.labels").collect().map(_.getString(0)).toVector
    if (c % 3 == 0) sql(s"UPDATE landing.labels SET label = 'relabel$c' WHERE svc = '${keys(rng.nextInt(keys.size))}'")
    if (c % 5 == 0) sql(s"DELETE FROM landing.labels WHERE svc = '${keys(rng.nextInt(keys.size))}'")
    sql(
      "INSERT INTO landing.events VALUES " +
        (0 until 15).map(i => s"(${c * 1000L + i}, '${keys(rng.nextInt(keys.size))}', ${ts(at, i)})").mkString(", ")
    )
    // The run after this ingest joins this cycle's events with the lookup as it stands now.
    sql(
      "INSERT INTO ledger.lookup SELECT e.id, e.svc, d.label FROM landing.events e JOIN landing.labels d " +
        s"ON e.svc = d.svc WHERE e.id >= ${c * 1000L} AND e.id < ${c * 1000L + 1000}"
    )
    sql(
      "INSERT INTO landing.lineage VALUES " +
        (0 until 12).map(i => s"(${c * 1000L + i}, DATE'$date', 'kind${rng.nextInt(3)}')").mkString(", ")
    )
    sql("INSERT INTO landing.feed VALUES " + (0 until 8).map(i => s"(${c * 1000L + i}, ${rng.nextInt(100)})").mkString(", "))
  }

  /** OPTIMIZE and VACUUM every target, as the product does between runs. */
  private def maintain(spark: SparkSession): Unit =
    Seq("raw", "dataops").foreach { db =>
      spark.catalog.listTables(db).collect().foreach { table =>
        Seq(s"OPTIMIZE $db.${table.name}", s"VACUUM $db.${table.name} RETAIN 168 HOURS").foreach { statement =>
          try spark.sql(statement).collect()
          catch { case NonFatal(_) => () }
        }
      }
    }
}
