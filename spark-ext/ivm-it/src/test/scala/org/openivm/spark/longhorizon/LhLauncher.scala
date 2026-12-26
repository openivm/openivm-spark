package org.openivm.spark.longhorizon

import java.io.File
import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.concurrent.TimeUnit

import scala.jdk.CollectionConverters._
import scala.util.Random

/** Runs one lane for a range of simulated days: per day a plain ingestion/maintenance JVM, then a fresh OpenIVM
  * application that runs the dbt models and checks them, with the lane's crash profile.
  *
  * Arguments (key=value): root, lane, from, to, seed, profile (none|kill|hooks|ioerr|mixed), xmx, and optionally
  * jars=`0-59:jar25,60-119:jar26` with a classpath per label in `<root>/cp-<label>.txt` (default: this JVM's).
  */
object LhLauncher {
  private val HookPoints = Vector(
    "ss.beforeCapture",
    "ss.afterCandidate",
    "ss.beforeCommit",
    "ss.afterCommit",
    "ss.upload",
    "cmd.beforeRefreshPublication",
    "cmd.beforeRefreshFinalize",
    "cmd.beforeLaterTargetWrite",
    "cmd.afterRefreshCollect",
    "cmd.beforeRefreshApply",
    "cmd.beforeRefreshCapture"
  )

  def main(args: Array[String]): Unit = {
    val a       = LhArgs.parse(args)
    val root    = a.root
    val lane    = a.lane
    val from    = a("from").toInt
    val to      = a("to").toInt
    val profile = a.get("profile").getOrElse("none")
    val xmx     = a.get("xmx").getOrElse("3g")
    val rng     = new Random(a.seed * 31L + from)
    Files.createDirectories(root.resolve("logs"))
    writeLog4j(root)
    val schedule = a.get("jars").toVector.flatMap(_.split(",").toVector).map { entry =>
      val Array(range, label) = entry.split(":")
      val Array(lo, hi)       = range.split("-").map(_.toInt)
      (lo, hi, label)
    }
    def jarFor(cycle: Int): String =
      schedule.find { case (lo, hi, _) => cycle >= lo && cycle <= hi }.map(_._3).getOrElse("current")
    def classpath(label: String): String =
      if (label == "current") System.getProperty("java.class.path")
      else {
        // `lh.sh cp-for` writes one classpath per build beside the lanes; a lane may hold its own.
        val own  = root.resolve(s"cp-$label.txt")
        val file = if (Files.exists(own)) own else root.getParent.resolve(s"cp-$label.txt")
        new String(Files.readAllBytes(file), UTF_8).trim
      }
    var dbtSeconds = Vector.empty[Double]
    (from to to).foreach { cycle =>
      val jar = jarFor(cycle)
      LhSession.appendLine(root.resolve("clock.csv"), s"$cycle,${System.currentTimeMillis()}")
      val common = Seq(s"root=$root", s"lane=${lane.name}", s"cycle=$cycle", s"seed=${a.seed}", s"jar=$jar") ++
        a.get("pause").map(p => s"pause=$p").toSeq ++ a.get("served").map(s => s"served=$s").toSeq ++
        // Spark settings for the dbt application, from cycle `conffrom` on: `conf.<key>=<value>`.
        (if (cycle < a.get("conffrom").fold(0)(_.toInt)) Seq.empty
         else a.values.toSeq.sorted.collect { case (key, value) if key.startsWith("conf.") => s"$key=$value" })
      val ingest = run(root, classpath(jar), xmx, "LhIngest", common, f"cycle-$cycle%04d-ingest", None, rng)
      if (ingest._1 != 0) {
        log(root, s"cycle=$cycle ingest exit=${ingest._1}; retrying once")
        val retry = run(root, classpath(jar), xmx, "LhIngest", common, f"cycle-$cycle%04d-ingest-retry", None, rng)
        if (retry._1 != 0) {
          log(root, s"cycle=$cycle ingest failed twice; stopping the lane")
          sys.exit(2)
        }
      }
      val crash = plan(profile, cycle, lane, rng)
      val kill =
        if (crash == "kill") Some(5.0 + rng.nextDouble() * math.max(30.0, 1.3 * average(dbtSeconds)))
        else None
      val (exit, seconds, killed) =
        run(root, classpath(jar), xmx, "LhDbt", common :+ s"crash=$crash", f"cycle-$cycle%04d-dbt", kill, rng)
      if (exit == 0) dbtSeconds = (dbtSeconds :+ seconds).takeRight(10)
      deleteStates(root, cycle)
      val results = root.resolve("results").resolve(f"cycle-$cycle%04d.jsonl")
      val lines =
        if (Files.exists(results)) Files.readAllLines(results, UTF_8).asScala.toVector else Vector.empty[String]
      def count(token: String): Int = lines.count(_.contains(token))
      val summary = Seq(
        cycle,
        jar,
        crash,
        exit,
        killed,
        f"$seconds%.1f",
        count("\"status\":\"ok\""),
        count("\"status\":\"failed\""),
        count("\"status\":\"skipped\""),
        count("\"oracle\":\"pass\""),
        count("\"oracle\":\"fail\""),
        count("\"oracle\":\"error\""),
        count("\"verify\":\"PASS\""),
        count("\"verify\":\"FAIL\""),
        count("\"verify\":\"UNAVAILABLE\""),
        count("\"served\":\"pass\""),
        count("\"served\":\"fail\""),
        count("\"served_id_changed\":true")
      ).mkString(",")
      LhSession.appendLine(root.resolve("summary.csv"), summary)
      log(root, s"cycle=$cycle summary=$summary")
    }
  }

  private def average(values: Vector[Double]): Double = if (values.isEmpty) 120.0 else values.sum / values.size

  private def plan(profile: String, cycle: Int, lane: LhLane, rng: Random): String = {
    val calls = math.max(2, lane.views.size * 2)
    def hook: String =
      s"halt:${HookPoints(rng.nextInt(HookPoints.size))}:${1 + rng.nextInt(calls)}"
    def ioerr: String = s"ioerr:${if (rng.nextBoolean()) "ss.upload" else "ss.beforeCommit"}:0.08"
    if (cycle < 2) "none"
    else
      profile match {
        case "none"  => "none"
        case "kill"  => if (rng.nextInt(3) == 0) "kill" else "none"
        case "hooks" => if (cycle % 2 == 1) hook else "none"
        case "ioerr" => ioerr
        case "mixed" =>
          rng.nextInt(6) match {
            case 0 => "kill"
            case 1 => hook
            case 2 => ioerr
            case _ => "none"
          }
        case other => throw new IllegalArgumentException(s"unknown profile $other")
      }
  }

  /** Runs one cycle JVM; with `killAfter`, kills it that many seconds after its dbt phase starts, as a lost driver. */
  private def run(
      root: Path,
      cp: String,
      xmx: String,
      main: String,
      args: Seq[String],
      logName: String,
      killAfter: Option[Double],
      rng: Random
  ): (Int, Double, Boolean) = {
    val java = Paths.get(System.getProperty("java.home"), "bin", "java").toString
    val modules = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala.toVector
      .filter(arg => arg.startsWith("--add-opens") || arg.startsWith("--add-exports"))
    val command = Vector(java, s"-Xmx$xmx") ++ modules ++ Vector(
      s"-Dlog4j2.configurationFile=file:${root.resolve("log4j2.properties")}",
      s"-Dderby.stream.error.file=${root.resolve("derby.log")}",
      "-cp",
      cp,
      s"org.openivm.spark.longhorizon.$main"
    ) ++ args
    val logFile = root.resolve("logs").resolve(s"$logName.log").toFile
    val started = System.nanoTime()
    val process = new ProcessBuilder(command: _*)
      .redirectErrorStream(true)
      .redirectOutput(logFile)
      .directory(root.toFile)
      .start()
    var killed = false
    killAfter.foreach { delay =>
      val cycle  = args.find(_.startsWith("cycle=")).map(_.stripPrefix("cycle=").toInt).getOrElse(-1)
      val marker = root.resolve("markers").resolve(f"cycle-$cycle%04d.dbt-start")
      while (process.isAlive && !Files.exists(marker)) Thread.sleep(200L)
      val deadline = System.nanoTime() + (delay * 1e9).toLong
      while (process.isAlive && System.nanoTime() < deadline) Thread.sleep(100L)
      if (process.isAlive) {
        process.destroyForcibly()
        killed = true
        log(root, f"$logName killed after $delay%.1fs (jitter ${rng.nextInt(1000)})")
      }
    }
    val finished = process.waitFor(120, TimeUnit.MINUTES)
    if (!finished) {
      process.destroyForcibly()
      process.waitFor()
      log(root, s"$logName timed out")
    }
    (process.exitValue(), (System.nanoTime() - started) / 1e9, killed)
  }

  private def deleteStates(root: Path, cycle: Int): Unit = {
    LhSession.wipe(root.resolve("local-state").toFile)
    val states = root.resolve("state").toFile
    Option(states.listFiles()).toVector.flatten.filter(_.getName.startsWith(f"cycle-$cycle%04d-")).foreach(delete)
  }

  private def delete(file: File): Unit = {
    if (file.isDirectory) Option(file.listFiles()).toVector.flatten.foreach(delete)
    file.delete()
    ()
  }

  private def log(root: Path, line: String): Unit = {
    val stamped = s"${java.time.Instant.now()} $line"
    println(stamped)
    LhSession.appendLine(root.resolve("launcher.log"), stamped)
  }

  private def writeLog4j(root: Path): Unit = {
    val text =
      """rootLogger.level = warn
        |rootLogger.appenderRef.stdout.ref = console
        |appender.console.type = Console
        |appender.console.name = console
        |appender.console.target = SYSTEM_ERR
        |appender.console.layout.type = PatternLayout
        |appender.console.layout.pattern = %d{HH:mm:ss.SSS} %p [%t] %c{1}: %m%n
        |logger.openivm.name = org.openivm
        |logger.openivm.level = info
        |""".stripMargin
    Files.write(root.resolve("log4j2.properties"), text.getBytes(UTF_8))
    ()
  }
}
