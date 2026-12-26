package org.openivm.spark.longhorizon

import java.io.File
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.time.Instant
import java.util.concurrent.{ConcurrentHashMap, ExecutorCompletionService, Executors}
import java.util.concurrent.atomic.AtomicLong

import scala.collection.mutable
import scala.util.Random
import scala.util.control.NonFatal

import org.apache.hadoop.fs.{FileSystem, Path => HPath}
import org.apache.spark.sql.{Row, SparkSession}

/** One Fabric run for one simulated day: a fresh application that restores state from state sync, issues
  * dbt's CREATE MATERIALIZED VIEW IF NOT EXISTS and REFRESH for every model, then checks every view.
  */
object LhDbt {
  import LhModel.Project

  final case class Outcome(
      view: String,
      status: String,
      statement: String,
      error: Option[String],
      retries: Int,
      millis: Long
  )

  def main(args: Array[String]): Unit = {
    val a     = LhArgs.parse(args)
    val lane  = a.lane
    // Every product run's driver uses the same empty local state root; OpenIVM binds a view's scope to that path.
    val local = a.root.resolve("local-state")
    LhSession.wipe(local.toFile)
    val extra = Map(
      "spark.openivm.enabled"                    -> "true",
      "spark.openivm.changeFeed.mode"            -> "cdf",
      "spark.openivm.statePath"                  -> local.toString,
      "spark.openivm.stateSync.uri"              -> ("file:" + a.root.resolve("sync").toString),
      "spark.openivm.stateSync.async.enabled"    -> "false",
      "spark.openivm.profile.refresh"            -> "true",
      "spark.openivm.stateSync.writerLease.ttl"  -> "8s",
      "spark.openivm.gc.orphanGracePeriod"       -> "5m",
      "spark.openivm.gc.orphanSweepInterval"     -> "1m"
    ) ++ (if (lane.skip) Map("spark.openivm.deltaInputs.skipChangeCommits.databases" -> LhModel.Bronze) else Map.empty) ++
      a.values.collect { case (key, value) if key.startsWith("conf.") => key.stripPrefix("conf.") -> value }
    val results = a.root.resolve("results").resolve(f"cycle-${a.cycle}%04d.jsonl")
    val markers = a.root.resolve("markers")
    Files.createDirectories(markers)
    Files.createDirectories(local.getParent)
    val spark = LhSession.build(a.root, s"lh-dbt-${lane.name}-${a.cycle}", openivm = true, extra)
    var exit  = 0
    try {
      LhSession.appendLine(markers.resolve(f"cycle-${a.cycle}%04d.dbt-start"), Instant.now().toString)
      val hooks    = new LhHooks(a, markers)
      val outcomes = hooks.around(LhClock.fixed(LhModel.simInstant(a.cycle))(runModels(spark, a, results)))
      LhSession.appendLine(markers.resolve(f"cycle-${a.cycle}%04d.dbt-done"), Instant.now().toString)
      check(spark, a, outcomes, results)
      LhSession.appendLine(markers.resolve(f"cycle-${a.cycle}%04d.checked"), Instant.now().toString)
    } catch {
      case error: Throwable =>
        System.err.println(s"LH_DBT_FAILED ${LhSession.describe(error)}")
        error.printStackTrace()
        exit = 1
    } finally {
      try spark.stop()
      catch { case NonFatal(error) => System.err.println(s"LH_STOP_FAILED ${LhSession.describe(error)}") }
    }
    sys.exit(exit)
  }

  private val Retryable = Seq(
    "Injected transient",
    "503",
    "Server Busy",
    "timed out",
    "Connection reset",
    "SocketTimeoutException",
    "UnknownHostException",
    "FetchFailed"
  )

  private def retryable(error: Throwable): Boolean =
    LhSession.chain(error).exists(e => Retryable.exists(m => String.valueOf(e.getMessage).contains(m)))

  /** dbt's DAG: each model's CREATE IF NOT EXISTS and REFRESH, children after parents, up to the lane's threads.
    * Models that `pause=<v1|v2>@<from>-<to>` excludes in this cycle are left alone, as `dbt run --exclude` does.
    */
  private def runModels(spark: SparkSession, a: LhArgs, results: Path): Map[String, Outcome] = {
    val lane     = a.lane
    val views    = lane.views
    val byName   = views.map(v => v.name -> v).toMap
    val excluded = a.get("pause").toVector.flatMap { spec =>
      val Array(names, range) = spec.split("@")
      val Array(lo, hi)       = range.split("-").map(_.toInt)
      if (a.cycle >= lo && a.cycle <= hi) names.split("\\|").toVector else Vector.empty
    }.toSet
    val state    = new ConcurrentHashMap[String, Outcome]()
    val pool     = Executors.newFixedThreadPool(lane.threads)
    val service  = new ExecutorCompletionService[Outcome](pool)
    val pending  = mutable.LinkedHashSet(views.map(_.name): _*)
    var running  = 0
    def usable(outcome: Outcome): Boolean = outcome.status == "ok" || outcome.status == "excluded"
    try {
      excluded.filter(pending.contains).foreach { name =>
        val outcome = Outcome(name, "excluded", "none", None, 0, 0L)
        state.put(name, outcome)
        record(results, a, outcome)
        pending -= name
      }
      var progress = true
      while (pending.nonEmpty || running > 0) {
        progress = false
        pending.toVector.foreach { name =>
          val deps = byName(name).deps
          if (deps.exists(d => Option(state.get(d)).exists(o => !usable(o)))) {
            val skipped = Outcome(name, "skipped", "none", Some("upstream failed"), 0, 0L)
            state.put(name, skipped)
            record(results, a, skipped)
            pending -= name
            progress = true
          } else if (deps.forall(d => Option(state.get(d)).exists(usable))) {
            pending -= name
            running += 1
            progress = true
            service.submit(() => runModel(spark, byName(name), a.get("served").contains("true")))
          }
        }
        if (running > 0) {
          val done = service.take().get()
          running -= 1
          state.put(done.view, done)
          record(results, a, done)
        } else if (!progress && pending.nonEmpty)
          throw new IllegalStateException(s"dependency cycle among ${pending.mkString(", ")}")
      }
    } finally pool.shutdownNow()
    views.map(v => v.name -> state.get(v.name)).toMap
  }

  private def runModel(spark: SparkSession, view: LhView, served: Boolean): Outcome = {
    val started = System.nanoTime()
    val name    = s"$Project.${view.name}"
    var retries = 0
    def attempt(statement: String, text: String): Option[String] = {
      var result: Option[Option[String]] = None
      while (result.isEmpty)
        try {
          spark.sql(text).collect()
          result = Some(None)
        } catch {
          case NonFatal(error) if retryable(error) && retries < 3 =>
            retries += 1
            Thread.sleep(1000L)
          case NonFatal(error) => result = Some(Some(s"$statement: ${LhSession.describe(error)}"))
        }
      result.get
    }
    // A served table beside the view, as a dbt model config would declare it.
    val properties = if (served) s" TBLPROPERTIES ('openivm.servedTable'='${view.name}_served')" else ""
    val create =
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS $name$properties REFRESH POLICY ${view.policy} AS " +
        LhModel.definitionSql(view)
    val failure = attempt("create", create).orElse(attempt("refresh", s"REFRESH MATERIALIZED VIEW $name"))
    val millis  = (System.nanoTime() - started) / 1000000L
    failure match {
      case None        => Outcome(view.name, "ok", "refresh", None, retries, millis)
      case Some(error) => Outcome(view.name, "failed", error.takeWhile(_ != ':'), Some(error), retries, millis)
    }
  }

  private def record(results: Path, a: LhArgs, outcome: Outcome): Unit =
    LhSession.appendLine(
      results,
      LhSession.json(
        Seq(
          "kind"      -> "model",
          "lane"      -> a.lane.name,
          "cycle"     -> a.cycle,
          "jar"       -> a.jar,
          "crash"     -> a.crash,
          "view"      -> outcome.view,
          "status"    -> outcome.status,
          "statement" -> outcome.statement,
          "retries"   -> outcome.retries,
          "millis"    -> outcome.millis,
          "error"     -> outcome.error
        )
      )
    )

  /** The oracle and VERIFY for every view refreshed in this run. */
  private def check(spark: SparkSession, a: LhArgs, outcomes: Map[String, Outcome], results: Path): Unit = {
    val divergence = a.root.resolve("divergence")
    a.lane.views.foreach { view =>
      val name     = s"$Project.${view.name}"
      val refreshed = outcomes.get(view.name).exists(_.status == "ok")
      val fields = mutable.ArrayBuffer[(String, Any)](
        "kind"      -> "check",
        "lane"      -> a.lane.name,
        "cycle"     -> a.cycle,
        "jar"       -> a.jar,
        "view"      -> view.name,
        "refreshed" -> refreshed
      )
      if (refreshed) {
        try {
          val expected = spark.sql(LhModel.oracleSql(view, a.lane, a.cycle))
          val columns  = expected.columns.map(c => s"`$c`").mkString(", ")
          val actual   = spark.sql(s"SELECT $columns FROM $name")
          val missing  = expected.exceptAll(actual).cache()
          val extra    = actual.exceptAll(expected).cache()
          val (m, e)   = (missing.count(), extra.count())
          fields += ("oracle" -> (if (m == 0L && e == 0L) "pass" else "fail"))
          fields += ("missing" -> m)
          fields += ("extra" -> e)
          fields += ("rows" -> actual.count())
          if (m != 0L || e != 0L) {
            Files.createDirectories(divergence)
            val sample =
              (missing.limit(25).collect().map(r => s"MISSING $r") ++ extra.limit(25).collect().map(r => s"EXTRA $r"))
                .mkString("\n")
            Files.write(
              divergence.resolve(f"cycle-${a.cycle}%04d-${view.name}.txt"),
              s"oracle: ${LhModel.oracleSql(view, a.lane, a.cycle)}\n$sample\n".getBytes(UTF_8)
            )
          }
          missing.unpersist()
          extra.unpersist()
        } catch {
          case NonFatal(error) => fields += ("oracle" -> "error") += ("oracle_error" -> LhSession.describe(error))
        }
      } else fields += ("oracle" -> "skipped")
      if (a.get("served").contains("true")) {
        val error = outcomes.get(view.name).flatMap(_.error).getOrElse("")
        if (refreshed) served(spark, a, view, divergence, fields)
        else if (error.contains("MATERIALIZED_VIEW_SERVED_TABLE_LAGGING")) fields += ("served" -> "lagging")
        else fields += ("served" -> "skipped")
      }
      try {
        val row: Row = spark.sql(s"VERIFY MATERIALIZED VIEW $name").head()
        def text(column: String): String =
          if (row.schema.fieldNames.contains(column) && !row.isNullAt(row.fieldIndex(column)))
            String.valueOf(row.get(row.fieldIndex(column)))
          else null
        fields += ("verify" -> text("status"))
        fields += ("verify_reason" -> text("reason"))
        fields += ("verify_missing" -> text("missing_rows"))
        fields += ("verify_extra" -> text("extra_rows"))
        fields += ("verify_target_version" -> text("target_version"))
        fields += ("verify_message" -> Option(text("message")).map(_.take(400)).orNull)
      } catch {
        case NonFatal(error) => fields += ("verify" -> "error") += ("verify_error" -> LhSession.describe(error))
      }
      try {
        val history = spark.sql(s"DESCRIBE HISTORY $name LIMIT 1").head()
        fields += ("mv_version" -> history.getLong(0))
      } catch { case NonFatal(_) => fields += ("mv_version" -> null) }
      LhSession.appendLine(results, LhSession.json(fields.toVector))
    }
  }

  /** A served table holds exactly its view's public rows once the view's refresh returned, and keeps the Delta table
    * ID it first had across every later run.
    */
  private def served(
      spark: SparkSession,
      a: LhArgs,
      view: LhView,
      divergence: Path,
      fields: mutable.ArrayBuffer[(String, Any)]
  ): Unit = {
    val table = s"$Project.${view.name}_served"
    try {
      if (!spark.catalog.tableExists(table)) fields += ("served" -> "missing")
      else {
        val stored  = spark.table(table)
        val columns = stored.columns.map(c => s"`$c`").mkString(", ")
        val public  = spark.sql(s"SELECT $columns FROM $Project.${view.name}")
        val missing = public.exceptAll(stored).cache()
        val extra   = stored.exceptAll(public).cache()
        val (m, e)  = (missing.count(), extra.count())
        val id      = spark.sql(s"DESCRIBE DETAIL $table").select("id").head().getString(0)
        val first   = a.root.resolve("served-ids").resolve(s"${view.name}.txt")
        if (!Files.exists(first)) {
          Files.createDirectories(first.getParent)
          Files.write(first, id.getBytes(UTF_8))
        }
        fields += ("served" -> (if (m == 0L && e == 0L) "pass" else "fail"))
        fields += ("served_missing" -> m) += ("served_extra" -> e) += ("served_table_id" -> id)
        fields += ("served_id_changed" -> (new String(Files.readAllBytes(first), UTF_8) != id))
        if (m != 0L || e != 0L) {
          Files.createDirectories(divergence)
          val sample =
            (missing.limit(25).collect().map(r => s"MISSING $r") ++ extra.limit(25).collect().map(r => s"EXTRA $r"))
              .mkString("\n")
          Files.write(divergence.resolve(f"cycle-${a.cycle}%04d-${view.name}-served.txt"), s"$sample\n".getBytes(UTF_8))
        }
        missing.unpersist()
        extra.unpersist()
      }
    } catch {
      case NonFatal(error) => fields += ("served" -> "error") += ("served_error" -> LhSession.describe(error))
    }
  }
}

/** The statement clock of OpenIVM CREATE and REFRESH, fixed at the simulated run's instant. */
object LhClock {
  def fixed[A](instant: Instant)(body: => A): A = {
    val clock = Class.forName("org.openivm.spark.commands.EvaluationClock$").getField("MODULE$").get(null)
    val method = clock.getClass.getMethods
      .find(m => m.getName == "withFixedClock" && m.getParameterCount == 2)
      .getOrElse(throw new IllegalStateException("this build has no EvaluationClock.withFixedClock"))
    val thunk: () => A = () => body
    method.invoke(clock, instant, thunk).asInstanceOf[A]
  }
}

/** Crash and failure injection at OpenIVM's test hooks: `halt:<point>:<n>` stops the JVM as a lost driver does at
  * the n-th time the point is reached; `ioerr:<point>:<p>` fails it with a transient storage error with probability p.
  */
final class LhHooks(a: LhArgs, markers: Path) {
  private val counter = new AtomicLong(0L)
  private val rng     = new Random(a.seed * 7919L + a.cycle)
  private val parts   = a.crash.split(":").toVector
  private val mode    = parts.headOption.getOrElse("none")
  private val point   = if (parts.size > 1) parts(1) else ""
  private val arg     = if (parts.size > 2) parts(2) else "1"

  private def module(name: String): AnyRef = Class.forName(name + "$").getField("MODULE$").get(null)

  private def call(target: AnyRef, method: String, args: AnyRef*): AnyRef = {
    val m = target.getClass.getMethods
      .find(m => m.getName == method && m.getParameterCount == args.size)
      .getOrElse(throw new NoSuchMethodException(s"${target.getClass.getName}.$method"))
    m.invoke(target, args: _*)
  }

  private def halt(where: String): Unit = {
    val stack = Thread.currentThread().getStackTrace.take(60).mkString("\n")
    Files.write(
      markers.resolve(f"cycle-${a.cycle}%04d.halt"),
      s"$where #${counter.get()}\n$stack\n".getBytes(UTF_8)
    )
    Runtime.getRuntime.halt(77)
  }

  private def fire(where: String): Unit = mode match {
    case "halt" if counter.incrementAndGet() == arg.toLong => halt(where)
    case "ioerr" if rng.synchronized(rng.nextDouble()) < arg.toDouble =>
      counter.incrementAndGet()
      throw new java.io.IOException(s"Injected transient storage failure at $where")
    case _ => ()
  }

  private val stateSync = "org.openivm.spark.common.rocksdb.OpenIvmStateSync"
  private val commands  = "org.openivm.spark.commands.CommandConcurrencyInjection"

  def around[A](body: => A): A = {
    if (mode != "halt" && mode != "ioerr") return body
    val hook: () => Unit = () => fire(point)
    point match {
      case "ss.beforeCapture"  => call(module(stateSync), "setBeforeCaptureHookForTesting", hook); body
      case "ss.afterCandidate" => call(module(stateSync), "setAfterCandidatePublicationHookForTesting", hook); body
      case "ss.beforeCommit"   => call(module(stateSync), "setBeforeSnapshotCommitHookForTesting", hook); body
      case "ss.afterCommit"    => call(module(stateSync), "setAfterSnapshotCommitHookForTesting", hook); body
      case "ss.upload" =>
        val copy: (FileSystem, File, HPath) => Unit = (fs, file, target) => {
          if (mode == "halt" && counter.incrementAndGet() == arg.toLong) {
            val bytes = Files.readAllBytes(file.toPath)
            val out   = fs.create(target, true)
            try out.write(bytes, 0, bytes.length / 2)
            finally out.close()
            halt("ss.upload")
          }
          if (mode == "ioerr") fire("ss.upload")
          fs.copyFromLocalFile(false, true, new HPath(file.getAbsolutePath), target)
        }
        call(module(stateSync), "setCopyLocalFileHookForTesting", copy)
        body
      case scoped if scoped.startsWith("cmd.") =>
        val method = "with" + scoped.stripPrefix("cmd.").capitalize
        val thunk: () => A = () => body
        call(module(commands), method, hook, thunk).asInstanceOf[A]
      case other => throw new IllegalArgumentException(s"unknown hook point $other")
    }
  }
}
