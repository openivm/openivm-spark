package org.openivm.spark.longhorizon

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.security.MessageDigest
import java.time.Instant
import java.util.concurrent.{ConcurrentLinkedQueue, Executors, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.spark.sql.{Row, SparkSession}

import scala.collection.mutable
import scala.util.control.NonFatal

/** Concurrent dbt-style refreshes on one driver under synchronous state sync (#581). A publication waits at the capture
  * barrier for every in-flight state mutation, so one slow refresh can hold the acknowledgement of every refresh that
  * runs beside it, and with it the client thread that issued each one.
  *
  * Each phase is one application. `seed` creates the sources: `bsrc.s0` to `bsrc.s7`, small, and `bsrc.big`, `rows`
  * rows in 64 partitions. `ingest` appends cycle `n`'s rows to every source, touching every partition of `bsrc.big`.
  * `run` restores state from state sync, then `threads` client threads take the views from one queue, the slow one
  * first, and issue dbt's CREATE IF NOT EXISTS and a guarded REFRESH for each, every statement under its own
  * `openivm.request_id` and `openivm.node_id`, as dbt does. The slow view, `bv.slow`, recomputes every partition of a
  * window over `bsrc.big` with a MERGE that Delta's auto-compaction follows. `run` then prints `LH_BARRIER` lines from
  * its own statement timings and the engine's execution spans, writes them under `metrics/`, and checks every view
  * against its query.
  *
  * Ordering cells halt the driver while the slow refresh runs: `kill=ack:<k>` the moment the k-th state-changing
  * REFRESH of another view is acknowledged, `kill=commit` right after a generation commits, `kill=capture` as a capture
  * begins, `kill=mid` 15 seconds in (`delay=<s>`). `verify` is the next application: it restores, checks with
  * VERIFY ... AT REFRESH that every acknowledged state-changing refresh had its evidence published with its change,
  * refreshes every view once with no new rows, where an acknowledged view must need nothing more than an incremental
  * refresh, and checks every view against its query.
  *
  * `root=<dir> phase=seed|ingest|run|verify [cycle=<n>] [threads=<n>] [views=<n>] [rows=<n>] [cores=<n>]
  * [slow=on|off] [async=true|false] [kill=ack:<k>|commit|capture|mid] [check=on|off] [conf.<key>=<value>]`.
  */
object LhBarrierProbe {
  private val HashKey    = "dbt.fabricspark.materialized_view.query_hash"
  private val Sources    = 8
  private val Partitions = 64
  private val SlowQuery  = "SELECT p, k, v, ROW_NUMBER() OVER (PARTITION BY p ORDER BY v DESC, k) AS rn FROM bsrc.big"

  private final case class View(name: String, query: String, slow: Boolean) {
    // A query hash as dbt's client computes one from its compiled SQL.
    val hash: String = MessageDigest.getInstance("MD5").digest(query.getBytes(UTF_8)).map("%02x".format(_)).mkString
  }

  /** One client statement, as its thread saw it. */
  private final case class Stmt(
      view: String,
      kind: String,
      request: String,
      thread: String,
      start: Long,
      end: Long,
      outcome: String,
      refreshId: String,
      error: String
  )

  private final case class Span(
      request: String,
      operation: String,
      start: Long,
      end: Long,
      durationMs: Long,
      waitMs: Long
  )
  private final case class Phase(op: String, start: Long, durationMs: Double)
  private final case class Publication(id: String, start: Long, durationMs: Double, requests: Int, phases: Seq[Phase])

  def main(args: Array[String]): Unit = {
    val a       = LhArgs.parse(args)
    val phase   = a("phase")
    val cycle   = a.get("cycle").fold(0)(_.toInt)
    val openivm = phase == "run" || phase == "verify"
    val local   = a.root.resolve("local-state")
    if (openivm) LhSession.wipe(local.toFile)
    val cores     = a.get("cores").getOrElse("16")
    val telemetry = a.root.resolve("telemetry").resolve(f"$phase-c$cycle%03d")
    val base = Map(
      "spark.master"                                  -> s"local[$cores]",
      "spark.sql.shuffle.partitions"                  -> cores,
      "spark.databricks.delta.autoCompact.minNumFiles" -> "16"
    )
    val engine =
      if (!openivm) Map.empty[String, String]
      else
        Map(
          "spark.openivm.enabled"                 -> "true",
          "spark.openivm.changeFeed.mode"         -> "cdf",
          "spark.openivm.statePath"               -> local.toString,
          "spark.openivm.stateSync.uri"           -> ("file:" + a.root.resolve("sync").toString),
          "spark.openivm.stateSync.async.enabled" -> a.get("async").getOrElse("false"),
          "spark.openivm.profile.refresh"         -> "true",
          "spark.openivm.telemetry.oneLakeDir"    -> ("file:" + telemetry.toString)
        )
    val overrides = a.values.collect { case (k, v) if k.startsWith("conf.") => k.stripPrefix("conf.") -> v }
    val spark     = LhSession.build(a.root, s"lh-barrier-$phase", openivm, base ++ engine ++ overrides)
    var exit  = 0
    try phase match {
      case "seed"   => seed(spark, a.get("rows").fold(4000000L)(_.toLong))
      case "ingest" => ingest(spark, cycle, a.get("rows").fold(4000000L)(_.toLong))
      case "run"    => exit = run(spark, a, cycle, telemetry)
      case "verify" => exit = verify(spark, a, cycle)
      case other    => throw new IllegalArgumentException(s"unknown phase $other")
    } catch {
      case error: Throwable =>
        println(s"LH_BARRIER all $phase cycle=$cycle ERROR ${LhSession.describe(error).take(700)}")
        exit = 1
    } finally spark.stop()
    sys.exit(exit)
  }

  /** The slow view first, then `views` fast ones over the small sources: aggregates and filtered projections. */
  private def views(a: LhArgs): Seq[View] = {
    val fast = (0 until a.get("views").fold(48)(_.toInt)).map { i =>
      val source = s"bsrc.s${i % Sources}"
      if (i % 2 == 0) View(f"bv.f$i%03d", s"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM $source GROUP BY g", false)
      else View(f"bv.f$i%03d", s"SELECT k, v, g FROM $source WHERE v % 3 = ${i % 3}", false)
    }
    (if (a.get("slow").contains("off")) Nil else Seq(View("bv.slow", SlowQuery, slow = true))) ++ fast
  }

  private def seed(spark: SparkSession, rows: Long): Unit = {
    def sql(text: String): Unit = { spark.sql(text).collect(); () }
    Seq("bsrc", "bv").foreach(db => sql(s"CREATE DATABASE IF NOT EXISTS $db"))
    (0 until Sources).foreach(i => sql(s"CREATE TABLE bsrc.s$i (k BIGINT, v BIGINT, g INT) USING DELTA"))
    sql("CREATE TABLE bsrc.big (p INT, k BIGINT, v BIGINT) USING DELTA PARTITIONED BY (p)")
    spark
      .range(rows)
      .selectExpr(s"CAST(id % $Partitions AS INT) AS p", "id AS k", "(id * 7919) % 1000003 AS v")
      .write
      .insertInto("bsrc.big")
    ingest(spark, 0, rows)
    println(s"LH_BARRIER all seed rows=$rows sources=$Sources")
  }

  /** Cycle `c`'s new rows: a thousand in each small source and twenty in every partition of the big one. */
  private def ingest(spark: SparkSession, c: Int, rows: Long): Unit = {
    (0 until Sources).foreach { i =>
      spark
        .range(1000)
        .selectExpr(
          s"CAST($c AS BIGINT) * 1000000 + ${i * 10000} + id AS k",
          s"(id * 31 + $c) % 997 AS v",
          "CAST(id % 20 AS INT) AS g"
        )
        .write
        .insertInto(s"bsrc.s$i")
    }
    if (c > 0)
      spark
        .range(Partitions * 20L)
        .selectExpr(
          s"CAST(id % $Partitions AS INT) AS p",
          s"$rows + CAST($c AS BIGINT) * 1000000 + id AS k",
          s"(id * 104729 + $c) % 1000003 AS v"
        )
        .write
        .insertInto("bsrc.big")
  }

  private def run(spark: SparkSession, a: LhArgs, cycle: Int, telemetry: Path): Int = {
    val all        = views(a)
    val threads    = a.get("threads").fold(24)(_.toInt)
    val guarded    = !a.get("async").contains("true")
    val kill       = a.get("kill").getOrElse("none")
    val ackFile    = a.root.resolve(f"acks-c$cycle%03d.tsv")
    val slowOn     = new AtomicBoolean(false)
    val slowDone   = new AtomicBoolean(false)
    val stateAcks  = new AtomicInteger(0)
    val inFlight   = () => slowOn.get && !slowDone.get
    kill match {
      case "commit" =>
        install("setAfterSnapshotCommitHookForTesting", () => if (inFlight()) halt("after a generation commit"))
      case "capture" =>
        install("setBeforeCaptureHookForTesting", () => if (inFlight()) halt("as a capture began"))
      case "mid" =>
        val delay = a.get("delay").fold(15L)(_.toLong) * 1000L
        val timer = new Thread(new Runnable {
          def run(): Unit = {
            while (!slowOn.get) Thread.sleep(50L)
            Thread.sleep(delay)
            if (!slowDone.get) halt(s"${delay / 1000L} s into the slow refresh")
          }
        })
        timer.setDaemon(true)
        timer.start()
      case _ => ()
    }
    val ackAt   = if (kill.startsWith("ack:")) kill.stripPrefix("ack:").toInt else Int.MaxValue
    val queue   = new ConcurrentLinkedQueue[View]()
    all.foreach(queue.add)
    val records = new ConcurrentLinkedQueue[Stmt]()
    val pool    = Executors.newFixedThreadPool(threads)
    val began   = System.currentTimeMillis()
    (0 until threads).foreach { _ =>
      pool.submit(new Runnable {
        def run(): Unit = {
          var view = queue.poll()
          while (view != null) {
            records.add(statement(spark, view, "create", cycle, create(view)))
            if (view.slow) slowOn.set(true)
            val done = statement(spark, view, "refresh", cycle, refresh(view, guarded))
            if (view.slow) slowDone.set(true)
            records.add(done)
            if (done.error.isEmpty && done.refreshId.nonEmpty && changed(done.outcome)) {
              val line = Seq(done.view, done.refreshId, done.outcome, done.end.toString).mkString("\t")
              LhSession.appendLine(ackFile, line)
              if (!view.slow && inFlight() && stateAcks.incrementAndGet() == ackAt)
                halt(s"after acknowledging ${done.view} refresh ${done.refreshId} (${done.outcome})")
            }
            view = queue.poll()
          }
        }
      })
    }
    pool.shutdown()
    pool.awaitTermination(12L, TimeUnit.HOURS)
    val ended = System.currentTimeMillis()
    Thread.sleep(2000L)
    val stmts = records.toArray(Array.empty[Stmt]).toSeq.sortBy(_.start)
    stmts.filter(_.error.nonEmpty).foreach { st =>
      println(s"LH_BARRIER ${st.view} cycle=$cycle ${st.kind} ERROR ${st.error.take(500)}")
    }
    report(a.root, cycle, threads, all, stmts, telemetry, began, ended)
    val oracle = if (a.get("check").contains("off")) 0 else check(spark, all, cycle)
    if (stmts.exists(_.error.nonEmpty)) math.max(oracle, 1) else oracle
  }

  /** A refresh outcome that changed the view's state, so its evidence is published with that change. */
  private def changed(outcome: String): Boolean =
    outcome.nonEmpty && outcome != "no_pending_deltas" && outcome != "absent"

  private def create(v: View): String =
    s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${v.name} TBLPROPERTIES ('$HashKey' = '${v.hash}') " +
      (if (v.slow) "PARTITIONED BY (p) " else "") + s"REFRESH POLICY INCREMENTAL STRICT AS ${v.query}"

  private def refresh(v: View, guarded: Boolean): String =
    if (guarded) s"REFRESH MATERIALIZED VIEW ${v.name} EXPECT QUERY HASH '${v.hash}' IF EXISTS"
    else s"REFRESH MATERIALIZED VIEW ${v.name}"

  /** One statement under its own request and node identity, as dbt issues it. */
  private def statement(spark: SparkSession, view: View, kind: String, cycle: Int, text: String): Stmt = {
    val context = spark.sparkContext
    val request = f"lhb-c$cycle%03d-${view.name}-$kind"
    context.setLocalProperty("openivm.request_id", request)
    context.setLocalProperty("openivm.node_id", s"model.lhb.${view.name}")
    val start = System.currentTimeMillis()
    try {
      val rows = spark.sql(text).collect()
      val row  = rows.headOption
      def field(name: String): String =
        row.flatMap(r => if (r.schema.fieldNames.contains(name)) Option(r.getAs[Any](name)).map(_.toString) else None)
          .getOrElse("")
      Stmt(view.name, kind, request, Thread.currentThread.getName, start, System.currentTimeMillis(), field("outcome"),
        field("refresh_id"), "")
    } catch {
      case NonFatal(error) =>
        Stmt(view.name, kind, request, Thread.currentThread.getName, start, System.currentTimeMillis(), "", "",
          LhSession.describe(error))
    } finally {
      context.setLocalProperty("openivm.request_id", null)
      context.setLocalProperty("openivm.node_id", null)
    }
  }

  private def install(setter: String, body: () => Unit): Unit = {
    val sync = Class.forName("org.openivm.spark.common.rocksdb.OpenIvmStateSync$").getField("MODULE$").get(null)
    sync.getClass.getMethods.find(m => m.getName == setter && m.getParameterCount == 1) match {
      case Some(method) => method.invoke(sync, body); ()
      case None         => println(s"LH_BARRIER all hook $setter MISSING")
    }
  }

  private def halt(why: String): Unit = {
    println(s"LH_BARRIER all KILLED $why at=${Instant.now()}")
    System.out.flush()
    Runtime.getRuntime.halt(137)
  }

  private def ms(text: String): Long = if (text.isEmpty) -1L else Instant.parse(text).toEpochMilli

  private def elements(node: JsonNode): Seq[JsonNode] =
    if (node == null || !node.isArray) Nil else (0 until node.size()).map(i => node.get(i))

  /** The engine's execution spans this run mirrored, its publications by id, and each request's outcome. */
  private def spans(dir: Path): (Seq[Span], Seq[Publication], Seq[String]) = {
    val mapper = new ObjectMapper()
    val files =
      if (!Files.isDirectory(dir)) Nil
      else {
        val walk = Files.walk(dir)
        try walk.toArray.toSeq.map(_.asInstanceOf[Path]).filter(p => Files.isRegularFile(p))
        finally walk.close()
      }
    val found    = mutable.ArrayBuffer.empty[Span]
    val pubs     = mutable.LinkedHashMap.empty[String, Publication]
    val outcomes = mutable.ArrayBuffer.empty[String]
    files.foreach { file =>
      new String(Files.readAllBytes(file), UTF_8).split("\n").foreach { line =>
        val at = line.indexOf('{')
        if (at >= 0) {
          val node = mapper.readTree(line.substring(at))
          found += Span(
            node.path("request_id").asText(""),
            node.path("operation").asText(""),
            ms(node.path("engine_started_at").asText("")),
            ms(node.path("engine_completed_at").asText("")),
            node.path("duration_ms").asLong(0L),
            node.path("rocksdb_backup_ms").asLong(0L)
          )
          elements(node.path("state_sync").path("requests")).foreach(r => outcomes += r.path("outcome").asText("none"))
          elements(node.path("state_sync").path("publications")).foreach { p =>
            val phases = elements(p.path("phases")).map { ph =>
              val start = ms(ph.path("start_utc").asText(""))
              Phase(ph.path("operation").asText(""), start, ph.path("duration_ns").asLong(0L) / 1e6)
            }
            val id = p.path("publication_id").asText("")
            pubs(id) = Publication(id, ms(p.path("start_utc").asText("")), p.path("duration_ns").asLong(0L) / 1e6,
              p.path("request_ids").size(), phases)
          }
        }
      }
    }
    (found.toSeq, pubs.values.toSeq, outcomes.toSeq)
  }

  private def pct(xs: Seq[Double], q: Double): Double =
    if (xs.isEmpty) 0.0 else xs.sorted.apply(math.min(xs.size - 1, math.max(0, math.ceil(q * xs.size).toInt - 1)))

  private def s(millis: Double): String = f"${millis / 1000.0}%.2f"

  /** Prints and writes the run's measurements: the issue's table, the barrier's hold on the client threads, and every
    * statement's timing.
    */
  private def report(
      root: Path,
      cycle: Int,
      threads: Int,
      all: Seq[View],
      stmts: Seq[Stmt],
      telemetry: Path,
      began: Long,
      ended: Long
  ): Unit = {
    val (found, pubs, outcomes) = spans(telemetry)
    val byRequest = found.map(span => span.request -> span).toMap
    val refreshes = found.filter(_.operation == "refresh")
    val window    = if (found.isEmpty) 0L else found.map(_.end).max - found.map(_.start).min
    val pubSum    = pubs.map(_.durationMs).sum
    val waits     = refreshes.map(_.waitMs.toDouble)
    val barriers  = pubs.flatMap(_.phases.filter(_.op.endsWith("barrier_wait")))
    val long      = barriers.filter(_.durationMs >= 1000.0)
    val longest   = if (barriers.isEmpty) None else Some(barriers.maxBy(_.durationMs))
    // A model starts with its CREATE IF NOT EXISTS; it is pending until then.
    val firstStart = stmts.groupBy(_.view).map { case (_, group) => group.map(_.start).min }.toSeq
    def pending(t: Long): Int = firstStart.count(_ > t)
    def inLong(t: Long): Boolean = long.exists(b => t >= b.start && t <= b.start + b.durationMs.toLong)
    val startsInLong             = stmts.count(st => inLong(st.start))
    // Each statement waits for a covering publication from the end of its own work to its return.
    val waiting = stmts.flatMap { st =>
      byRequest.get(st.request).filter(_.waitMs > 0L).map(sp => (st.end - sp.waitMs, st.end))
    }
    val events = (waiting.map(w => (w._1, 1)) ++ waiting.map(w => (w._2, -1))).sortBy(e => (e._1, e._2))
    var level  = 0
    var last   = 0L
    var stall  = 0L
    events.foreach { case (t, d) =>
      if (level >= threads && pending(last) > 0) stall += t - last
      level += d
      last = t
    }
    val slow = stmts.find(st => st.view == "bv.slow" && st.kind == "refresh")
    val slowSpan = slow.flatMap(st => byRequest.get(st.request))
    val fields = Seq[(String, Any)](
      "cycle"                    -> cycle,
      "threads"                  -> threads,
      "views"                    -> all.size,
      "statements"               -> stmts.size,
      "client_window_s"          -> s((ended - began).toDouble),
      "engine_window_s"          -> s(window.toDouble),
      "refreshes"                -> refreshes.size,
      "publications"             -> pubs.size,
      "publication_sum_s"        -> s(pubSum),
      "publication_share"        -> f"${if (window > 0L) pubSum / window else 0.0}%.3f",
      "publication_p50_s"        -> s(pct(pubs.map(_.durationMs), 0.5)),
      "publication_p90_s"        -> s(pct(pubs.map(_.durationMs), 0.9)),
      "wait_p50_s"               -> s(pct(waits, 0.5)),
      "wait_p90_s"               -> s(pct(waits, 0.9)),
      "wait_max_s"               -> s(if (waits.isEmpty) 0.0 else waits.max),
      "wait_sum_s"               -> s(waits.sum),
      "refresh_sum_s"            -> s(refreshes.map(_.durationMs.toDouble).sum),
      "barrier_sum_s"            -> s(barriers.map(_.durationMs).sum),
      "barrier_max_s"            -> s(longest.fold(0.0)(_.durationMs)),
      "barriers_ge_1s"           -> long.size,
      "starts_in_long_barriers"  -> startsInLong,
      "pending_at_longest"       -> longest.fold(0)(b => pending(b.start)),
      "all_threads_waiting_s"    -> s(stall.toDouble),
      "slow_work_s"              -> s(slowSpan.fold(0.0)(sp => (sp.durationMs - sp.waitMs).toDouble)),
      "slow_wait_s"              -> s(slowSpan.fold(0.0)(_.waitMs.toDouble)),
      "spans"                    -> found.size
    )
    println(s"LH_BARRIER c$cycle " + fields.map { case (k, v) => s"$k=$v" }.mkString(" "))
    val histogram = outcomes.groupBy(identity).map { case (k, v) => s"$k=${v.size}" }.toSeq.sorted.mkString(" ")
    println(s"LH_BARRIER c$cycle outcomes $histogram")
    val dir = root.resolve("metrics")
    Files.createDirectories(dir)
    Files.write(dir.resolve(f"c$cycle%03d.json"), (LhSession.json(fields) + "\n").getBytes(UTF_8))
    val header = "view\tkind\tthread\tstart_ms\tend_ms\twait_ms\toutcome\trefresh_id\terror"
    val lines = stmts.map { st =>
      val wait  = byRequest.get(st.request).fold(-1L)(_.waitMs)
      val error = st.error.take(200).replace('\t', ' ')
      Seq(st.view, st.kind, st.thread, st.start, st.end, wait, st.outcome, st.refreshId, error).mkString("\t")
    }
    Files.write(dir.resolve(f"c$cycle%03d-statements.tsv"), (header +: lines).mkString("", "\n", "\n").getBytes(UTF_8))
    val phases = pubs.flatMap(_.phases).groupBy(_.op).toSeq.sortBy(_._1).map { case (op, ps) =>
      s"${op.stripPrefix("spark.backup.")}=${s(pct(ps.map(_.durationMs), 0.5))}/${s(ps.map(_.durationMs).sum)}"
    }
    println(s"LH_BARRIER c$cycle phases_p50_sum ${phases.mkString(" ")}")
  }

  /** Every view against its query over the sources: both directions of EXCEPT ALL. */
  private def check(spark: SparkSession, all: Seq[View], cycle: Int): Int = {
    var failed = 0
    all.foreach { view =>
      try {
        val expected = spark.sql(view.query)
        val actual   = spark.sql(s"SELECT ${expected.columns.map(c => s"`$c`").mkString(", ")} FROM ${view.name}")
        val (m, e)   = (expected.exceptAll(actual).count(), actual.exceptAll(expected).count())
        if (m != 0L || e != 0L) {
          failed += 1
          println(s"LH_BARRIER ${view.name} cycle=$cycle FAIL missing=$m extra=$e")
        }
      } catch {
        case NonFatal(error) =>
          failed += 1
          println(s"LH_BARRIER ${view.name} cycle=$cycle ERROR oracle ${LhSession.describe(error).take(400)}")
      }
    }
    println(s"LH_BARRIER c$cycle oracle ${if (failed == 0) "PASS" else "FAIL"} views=${all.size} failed=$failed")
    if (failed == 0) 0 else 3
  }

  private def typed(error: String): Boolean = error.contains("[OPENIVM_") || error.contains("[MATERIALIZED_VIEW_")

  /** After a driver loss: every acknowledged state change must be in the restored state, with its evidence. */
  private def verify(spark: SparkSession, a: LhArgs, cycle: Int): Int = {
    val all     = views(a)
    val ackFile = a.root.resolve(f"acks-c$cycle%03d.tsv")
    val acks =
      if (!Files.exists(ackFile)) Nil
      else
        new String(Files.readAllBytes(ackFile), UTF_8).split("\n").toSeq.filter(_.nonEmpty).map(_.split("\t")).collect {
          case Array(view, id, outcome, _*) => (view, id, outcome)
        }
    val acked        = acks.map(_._1).toSet
    var evidenceLost = 0
    acks.foreach { case (view, id, outcome) =>
      val verdict =
        try {
          val row: Row = spark.sql(s"VERIFY MATERIALIZED VIEW $view AT REFRESH '$id'").collect().head
          s"${row.getAs[String]("status")} reason=${Option(row.getAs[String]("reason")).getOrElse("")}"
        } catch { case NonFatal(error) => s"ERROR ${LhSession.describe(error).take(300)}" }
      if (!verdict.startsWith("PASS")) evidenceLost += 1
      println(s"LH_BARRIER $view cycle=$cycle evidence refresh=$id was=$outcome verify=$verdict")
    }
    var behind  = 0
    var untyped = 0
    all.foreach { view =>
      val st = statement(spark, view, "create", cycle, create(view))
      val rf = if (st.error.isEmpty) statement(spark, view, "refresh", cycle, refresh(view, guarded = true)) else st
      val ack = acked(view.name)
      val ok  = rf.error.isEmpty && (!ack || rf.outcome == "no_pending_deltas" || rf.outcome == "incremental_executed")
      if (!ok && ack) behind += 1
      if (rf.error.nonEmpty && !typed(rf.error)) untyped += 1
      val shown = if (rf.error.isEmpty) s"outcome=${rf.outcome}" else s"ERROR ${rf.error.take(300)}"
      println(s"LH_BARRIER ${view.name} cycle=$cycle restored acked=$ack ${if (ok || !ack) "OK" else "BEHIND"} $shown")
    }
    val oracle  = check(spark, all, cycle)
    val broken  = evidenceLost > 0 || behind > 0
    val verdict = if (broken) "ORDER_BROKEN" else "ORDER_OK"
    println(
      s"LH_BARRIER c$cycle verify $verdict acked=${acks.size} evidence_lost=$evidenceLost acked_behind=$behind " +
        s"untyped=$untyped oracle=${if (oracle == 0) "PASS" else "FAIL"}"
    )
    if (broken || untyped > 0) 3 else oracle
  }
}
