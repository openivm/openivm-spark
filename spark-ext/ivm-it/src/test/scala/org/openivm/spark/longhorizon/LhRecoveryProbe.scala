package org.openivm.spark.longhorizon

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.time.Instant
import java.time.format.DateTimeFormatter
import java.time.temporal.ChronoUnit

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaSourcePolicy, MvCatalog}

import scala.util.control.NonFatal

/** Stopped refreshes across builds: each phase is one application, run with the classpath of the build under test,
  * that restores OpenIVM state from state sync into an empty local root, as each product run does.
  *
  * `root=<dir> phase=seed|mutate|run|lose|loseretry|maint [day=<n>]`. `run` issues dbt's CREATE IF NOT EXISTS and
  * REFRESH for every view at day `n` after T0 and prints `LH_RECOVERY <view> run PASS|FAIL|ERROR` against its
  * definition there, over the accepted rows. `lose` refreshes every view at day `n` and fails each synchronous
  * publication after the view's write. `loseretry` does the same, then retries each view in the same application as
  * dbt retries a failed model, and checks it there. `maint` runs OPTIMIZE and VACUUM on every table of the views'
  * database, as the product does between runs.
  *
  * Re-cuts: `resume` issues ALTER MATERIALIZED VIEW ... RESUME INPUTS FROM CURRENT SNAPSHOT instead of REFRESH and
  * checks it the same way. `policy=AUTO|INCREMENTAL|STRICT` sets each view's refresh policy. `foreign` duplicates each
  * view's rows in a commit no refresh wrote, so its next refresh finds history it cannot prove (`state_lag`). Options:
  * `views=<a+b>` selects views; `copy=true` adds `rp_wincopy`, rp_win over a retained copy of its input;
  * `hours=<h>` moves the clock past day `n`; `behind=<h>` evaluates each view `h` hours behind the highest floor
  * below which its inputs keep no rows (negative: past it), where a refusal as too far behind that floor that moved
  * neither the view's table nor its input record is the passing outcome (`guard=true` judges a run at day `n` so);
  * `cine=false` skips dbt's CREATE IF NOT EXISTS before the statement.
  */
object LhRecoveryProbe {
  // `t0=<instant>` moves day 0; days before the actual time let a refresh raise a retained floor, which a clock
  // ahead of the actual time never does.
  @volatile private var T0 = Instant.parse("2027-01-10T02:00:00Z")

  private def ago(days: Int): String = At.format(T0.minusSeconds(days * 86400L))
  private val At = DateTimeFormatter.ofPattern("yyyy-MM-dd").withZone(java.time.ZoneOffset.UTC)
  private val Ts = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(java.time.ZoneOffset.UTC)

  /** How a body reads the clock: the live functions in a view, or literals at one instant in its oracle. */
  private final case class Clock(ts: String, date: String)

  /** A view's definition over its inputs and over the rows they accepted, at a clock, and the settings its statements
    * run under.
    */
  private final case class Probe(
      name: String,
      query: Clock => String,
      oracle: Clock => String,
      conf: Map[String, String] = Map.empty
  )

  private val RetainedCopyKey = "spark.openivm.deltaInputs.retainedCopy.enabled"
  private val Policies        = Map("AUTO" -> "AUTO", "INCREMENTAL" -> "INCREMENTAL", "STRICT" -> "INCREMENTAL STRICT")

  // A rising bound on one skipping input: a refresh keeps only the rows at or above the floor its clock allows.
  private def window(table: String): Clock => String =
    c => s"SELECT k, v, d FROM $table WHERE d >= date_sub(${c.date}, 7)"

  // A staging view over feeds, which reads its skipping inputs from their snapshots plus the net of their skipped
  // commits, as a clock-window recompute: text timestamps, month partitions and an hour window from DATE_TRUNC.
  private def recompute(tables: Seq[String], c: Clock): String = {
    val months = s"s.event_month BETWEEN date_format(CAST(date_sub(to_date(${c.ts}), 9) AS TIMESTAMP), 'yyyyMM') " +
      s"AND date_format(${c.ts}, 'yyyyMM')"
    val branches = tables.zipWithIndex.map { case (t, i) =>
      s"""SELECT 'f$i' AS feed_name, CAST(s.k AS STRING) AS message_id, s.v,
         |  TRY_CAST(s.logged_at AS TIMESTAMP) AS event_time
         |FROM $t AS s WHERE $months""".stripMargin
    }
    s"""WITH source_rows AS (
       |${branches.mkString("\nUNION ALL\n")}
       |), staged AS (
       |  SELECT r.feed_name, r.message_id, r.v, r.event_time FROM source_rows AS r
       |  WHERE r.event_time >= DATE_TRUNC('HOUR', ${c.ts}) - INTERVAL 197 HOURS AND r.event_time <= ${c.ts}
       |)
       |SELECT r.feed_name, r.message_id, r.v, r.event_time,
       |  CASE WHEN d.feed_name IS NULL THEN 'unmatched_feed' ELSE 'staged' END AS outcome
       |FROM staged AS r LEFT JOIN bronze.dim AS d ON r.feed_name = d.feed_name""".stripMargin
  }

  // Inputs in `landing` skip change commits; `ledger` holds the rows they accepted; `bronze` is read exactly.
  private val Probes = Seq(
    Probe("rp_proj", _ => "SELECT k, v FROM landing.s1", _ => "SELECT k, v FROM ledger.s1"),
    Probe("rp_win", window("landing.s1"), window("ledger.s1")),
    Probe(
      "rp_recomp",
      c => recompute(Seq("landing.s1", "landing.s2"), c),
      c => recompute(Seq("ledger.s1", "ledger.s2"), c)
    ),
    Probe(
      "rp_exact",
      _ => "SELECT k, COUNT(*) AS n, SUM(v) AS s FROM bronze.e1 GROUP BY k",
      _ => "SELECT k, COUNT(*) AS n, SUM(v) AS s FROM bronze.e1 GROUP BY k"
    ),
    Probe(
      "rp_reader",
      _ => "SELECT COUNT(*) AS groups, SUM(n) AS total FROM proj.rp_exact",
      _ => "SELECT COUNT(DISTINCT k) AS groups, COUNT(*) AS total FROM bronze.e1"
    )
  )

  // `copy=true`: rp_win over a retained copy of its input, whose floor a refresh raises as the clock advances.
  private val CopyProbe =
    Probe("rp_wincopy", window("landing.s1"), window("ledger.s1"), Map(RetainedCopyKey -> "true"))

  def main(args: Array[String]): Unit = {
    val a       = LhArgs.parse(args)
    val phase   = a("phase")
    val day     = a.get("day").map(_.toLong).getOrElse(0L)
    a.get("t0").foreach(v => T0 = Instant.parse(v))
    val at      = T0.plusSeconds(day * 86400L + a.get("hours").fold(0L)(_.toLong) * 3600L)
    val only    = a.get("views").map(_.split('+').toSet)
    val probes  =
      (Probes ++ (if (a.get("copy").contains("true")) Seq(CopyProbe) else Nil)).filter(p => only.forall(_(p.name)))
    val openivm = Set("run", "lose", "loseretry", "maint", "resume", "policy", "foreign")(phase)
    // Each product run's driver uses the same empty local state root; OpenIVM binds a view's scope to that path.
    val local = a.root.resolve("local-state")
    if (openivm) LhSession.wipe(local.toFile)
    val extra =
      if (!openivm) Map.empty[String, String]
      else
        Map(
          "spark.openivm.enabled"                                -> "true",
          "spark.openivm.changeFeed.mode"                        -> "cdf",
          "spark.openivm.statePath"                              -> local.toString,
          "spark.openivm.stateSync.uri"                          -> ("file:" + a.root.resolve("sync").toString),
          "spark.openivm.stateSync.async.enabled"                -> "false",
          "spark.openivm.deltaInputs.skipChangeCommits.databases" -> "landing",
          "spark.databricks.delta.vacuum.logging.enabled"        -> "true"
        ) ++ a.values.collect { case (k, v) if k.startsWith("conf.") => k.stripPrefix("conf.") -> v }
    val spark = LhSession.build(a.root, s"lh-recovery-$phase", openivm, extra)
    var exit  = 0
    try phase match {
      case "seed"   => seed(spark)
      case "mutate" => mutate(spark, a.root.resolve("mutations"), a.get("days"))
      case "vacuum" =>
        Seq("landing.s1", "landing.s2").foreach(t => spark.sql(s"VACUUM $t RETAIN 0 HOURS").collect())
        println(s"LH_RECOVERY all vacuum day=$day sources vacuumed")
      case "maint"  => maintain(spark)
      case "foreign" => probes.foreach(probe => foreign(spark, probe.name))
      case "policy" =>
        val policy = Policies(a("policy"))
        probes.foreach { probe =>
          spark.sql(s"ALTER MATERIALIZED VIEW proj.${probe.name} SET REFRESH POLICY $policy").collect()
          println(s"LH_RECOVERY ${probe.name} policy day=$day $policy")
        }
      case _ =>
        val cine = !a.get("cine").contains("false")
        probes.foreach { probe =>
          val clock = a.get("behind").map(_.toLong) match {
            case None        => Some(at)
            case Some(hours) => highestFloor(spark, s"proj.${probe.name}").map(_.minusSeconds(hours * 3600L))
          }
          clock match {
            case None => println(s"LH_RECOVERY ${probe.name} $phase day=$day NOFLOOR")
            case Some(when) =>
              val guard = a.get("behind").nonEmpty || a.get("guard").contains("true")
              exit = math.max(exit, evaluate(spark, phase, day, probe, when, cine, guard))
          }
        }
    } catch {
      case error: Throwable =>
        println(s"LH_RECOVERY all $phase day=$day ERROR ${LhSession.describe(error).take(700)}")
        exit = 1
    } finally spark.stop()
    sys.exit(exit)
  }

  /** Runs `phase`'s statement for one view at `at`, after dbt's CREATE IF NOT EXISTS unless `cine` is off, and checks
    * the view against its definition there. With `guard`, a refusal as too far behind a retained floor that moved
    * neither the view's table nor its input record passes; anything that succeeds must be exact.
    */
  private def evaluate(
      spark: SparkSession,
      phase: String,
      day: Long,
      probe: Probe,
      at: Instant,
      cine: Boolean,
      guard: Boolean
  ): Int = {
    val view    = s"proj.${probe.name}"
    val live    = Clock("current_timestamp()", "current_date()")
    val frozen  = Clock(s"TIMESTAMP'${Ts.format(at)}'", s"DATE'${At.format(at)}'")
    val create  =
      s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY INCREMENTAL STRICT AS " + probe.query(live)
    val before  = position(spark, view)
    var failure = Option.empty[Throwable]
    probe.conf.foreach { case (key, value) => spark.conf.set(key, value) }
    try
      LhClock.fixed(at) {
        try {
          if (cine) spark.sql(create).collect()
          phase match {
            case "resume" =>
              val row = spark.sql(s"ALTER MATERIALIZED VIEW $view RESUME INPUTS FROM CURRENT SNAPSHOT").collect()
              println(s"LH_RECOVERY ${probe.name} resume day=$day result=${row.headOption.fold("none")(_.toString)}")
            case "lose" | "loseretry" => lose(spark, view)
            case _                    => spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
          }
          if (phase == "loseretry") {
            spark.sql(create).collect()
            spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
          }
        } catch {
          case NonFatal(error) =>
            failure = Some(error)
            println(s"LH_RECOVERY ${probe.name} $phase day=$day ERROR ${LhSession.describe(error).take(700)}")
        }
      }
    finally probe.conf.keys.foreach(spark.conf.unset)
    println(s"LH_RECOVERY ${probe.name} $phase day=$day floor=${floorNotes(spark, view)}")
    val after = position(spark, view)
    val moved = after != before
    println(s"LH_RECOVERY ${probe.name} $phase day=$day at=$at moved=$moved version=${before._1}->${after._1}")
    val typed = failure.exists { f =>
      LhSession.chain(f).exists { e =>
        val message = String.valueOf(e.getMessage)
        message.contains("RETAINED_FLOOR_CLOCK_REGRESSION") || message.contains("too far behind the floor")
      }
    }
    if (guard && failure.nonEmpty) {
      val refused = typed && !moved
      val verdict = if (refused) "REFUSED" else "FAIL"
      println(s"LH_RECOVERY ${probe.name} $phase day=$day $verdict typed=$typed moved=$moved")
      if (refused) 0 else 3
    } else {
      var exit = if (failure.nonEmpty) 1 else 0
      if (phase == "run" || phase == "loseretry" || phase == "resume") {
        val expected = spark.sql(probe.oracle(frozen))
        val columns  = expected.columns.map(c => s"`$c`").mkString(", ")
        val actual   = spark.sql(s"SELECT $columns FROM $view")
        val (m, e)   = (expected.exceptAll(actual).count(), actual.exceptAll(expected).count())
        println(
          s"LH_RECOVERY ${probe.name} $phase day=$day ${if (m == 0L && e == 0L) "PASS" else "FAIL"} " +
            s"missing=$m extra=$e"
        )
        if (m != 0L || e != 0L) exit = math.max(exit, 3)
      }
      exit
    }
  }

  /** The view's catalog record of its Delta inputs: their sources, with each one's retained-floor notes. */
  private def sourcesOf(spark: SparkSession, view: String): com.fasterxml.jackson.databind.JsonNode = {
    val parts  = view.split('.')
    val record = MvCatalog
      .lookup(spark, TableIdentifier(parts(1), Some(parts(0))))
      .flatMap(_.properties.get(DeltaSourcePolicy.Property))
      .getOrElse("")
    new com.fasterxml.jackson.databind.ObjectMapper().readTree(if (record.isEmpty) "{}" else record).path("sources")
  }

  /** The newest version of the view's table and its Delta-input record: a refusal must leave both where they were. */
  private def position(spark: SparkSession, view: String): (Long, String) =
    try {
      val parts   = view.split('.')
      val meta    = MvCatalog.lookup(spark, TableIdentifier(parts(1), Some(parts(0))))
      val version = meta.fold(-1L) { m =>
        spark.sql(s"DESCRIBE HISTORY delta.`${m.location}` LIMIT 1").head().getAs[Long]("version")
      }
      (version, meta.flatMap(_.properties.get(DeltaSourcePolicy.Property)).getOrElse(""))
    } catch { case NonFatal(error) => (-2L, error.getClass.getSimpleName) }

  /** The highest floor below which the view's inputs keep no rows: a copy's retained floor, as its capture froze it or
    * a refresh raised it, or the floor its compensation dropped rows under.
    */
  private def highestFloor(spark: SparkSession, view: String): Option[Instant] =
    try {
      val sources = sourcesOf(spark, view)
      val micros = (0 until sources.size()).flatMap { i =>
        val entry = sources.get(i)
        val copy = Option(entry.get("retained_floor"))
          .flatMap(floor => Option(floor.get("instant")))
          .map(instant => ChronoUnit.MICROS.between(Instant.EPOCH, Instant.parse(instant.asText())))
        copy.toSeq ++ Option(entry.get("compensation_floor_micros")).map(_.asLong()).toSeq
      }
      if (micros.isEmpty) None else Some(Instant.EPOCH.plus(micros.max, ChronoUnit.MICROS))
    } catch { case NonFatal(_) => None }

  /** Duplicates the view's rows in a commit no refresh wrote, so its next refresh finds history it cannot prove
    * (`state_lag`) until a re-cut: RESUME INPUTS FROM CURRENT SNAPSHOT, or a rebuild under AUTO.
    */
  private def foreign(spark: SparkSession, name: String): Unit =
    MvCatalog.lookup(spark, TableIdentifier(name, Some("proj"))).map(_.location) match {
      case Some(location) =>
        spark.sql(s"INSERT INTO delta.`$location` SELECT * FROM delta.`$location`").collect()
        println(s"LH_RECOVERY $name foreign WROTE")
      case None => println(s"LH_RECOVERY $name foreign MISSING")
    }

  // The view's write commits, then its synchronous state publication fails, as when the driver is lost there.
  private def lose(spark: SparkSession, view: String): Unit = {
    val sync  = Class.forName("org.openivm.spark.common.rocksdb.OpenIvmStateSync$").getField("MODULE$").get(null)
    val setter = sync.getClass.getMethods.find(_.getName == "setBeforeSnapshotCommitHookForTesting").get
    val hook: () => Unit = () => throw new java.io.IOException("injected publication failure")
    setter.invoke(sync, hook)
    try {
      spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
      println(s"LH_RECOVERY ${view.stripPrefix("proj.")} lose PUBLISHED")
    } catch {
      case NonFatal(error) =>
        val lost = LhSession.chain(error).exists(e => String.valueOf(e.getMessage).contains("injected publication"))
        println(s"LH_RECOVERY ${view.stripPrefix("proj.")} lose ${if (lost) "LOST" else "ERROR " + LhSession.describe(error).take(500)}")
    } finally setter.invoke(sync, Array[AnyRef](null): _*)
  }

  /** The retained-floor notes of a view's live Delta-input record, from its catalog entry (the table property holds
    * only the CREATE-time copy): each `retained_floor*` key, with the fields of the raised, released and counted ones,
    * the retained floor's instant, and the floor a compensation dropped rows under.
    */
  private def floorNotes(spark: SparkSession, view: String): String =
    try {
      val sources = sourcesOf(spark, view)
      val notes = (0 until sources.size()).flatMap { i =>
        val entry = sources.get(i)
        val keys  = entry.fieldNames()
        val found = Seq.newBuilder[String]
        while (keys.hasNext) {
          val key = keys.next()
          if (key == "retained_floor")
            found += key + Option(entry.get(key).get("instant")).fold("")(instant => "@" + instant.asText())
          else if (key.startsWith("retained_floor") || key == "compensation_floor_micros")
            found += key + entry.get(key).toString.replace("\"", "").take(200)
        }
        found.result()
      }.distinct
      if (notes.isEmpty) "none" else notes.mkString("+")
    } catch { case NonFatal(error) => s"unreadable:${error.getClass.getSimpleName}" }

  // A skipping input's row: its date, the text timestamp and month partition a staging view reads.
  private def row(k: Int, v: Int, day: String): String =
    s"($k, $v, DATE'$day', '$day 12:00:00', '${day.take(7).replace("-", "")}')"

  private def seed(spark: SparkSession): Unit = {
    def sql(text: String): Unit = { spark.sql(text).collect(); () }
    Seq("landing", "ledger", "bronze", "proj").foreach(db => sql(s"CREATE DATABASE IF NOT EXISTS $db"))
    Seq("landing.s1", "landing.s2", "ledger.s1", "ledger.s2").foreach { t =>
      sql(s"CREATE TABLE $t (k INT, v INT, d DATE, logged_at STRING, event_month STRING) USING DELTA")
    }
    sql("CREATE TABLE bronze.e1 (k INT, v INT, d DATE) USING DELTA")
    sql("CREATE TABLE bronze.dim (feed_name STRING) USING DELTA")
    sql("INSERT INTO bronze.dim VALUES ('f0')")
    Seq("landing.s1", "ledger.s1").foreach { t =>
      sql(s"INSERT INTO $t VALUES ${row(1, 10, ago(6))}, ${row(2, 20, ago(2))}")
    }
    Seq("landing.s2", "ledger.s2").foreach(t => sql(s"INSERT INTO $t VALUES ${row(3, 30, ago(1))}"))
    sql(s"INSERT INTO bronze.e1 VALUES (1, 10, DATE'${ago(2)}'), (2, 20, DATE'${ago(1)}')")
  }

  /** New rows in every input, a skipped DELETE in each skipping one, and a DELETE in the exact one. */
  /** New rows in every input, a skipped DELETE in each skipping one, and a DELETE in the exact one: dated by the
    * mutation count, or on each day of `days` (`lo-hi`, days after T0) so their dates follow a refresh clock.
    */
  private def mutate(spark: SparkSession, counter: java.nio.file.Path, days: Option[String]): Unit = {
    def sql(text: String): Unit = { spark.sql(text).collect(); () }
    val n = if (Files.exists(counter)) new String(Files.readAllBytes(counter), UTF_8).trim.toInt + 1 else 1
    Files.createDirectories(counter.getParent)
    Files.write(counter, n.toString.getBytes(UTF_8))
    val dated = days match {
      case Some(range) =>
        val bounds = range.split('-').map(_.toInt)
        (bounds(0) to bounds(1)).map(d => (d, 1000 * n + 10 * d))
      case None => Seq((n, 10 * n))
    }
    dated.foreach { case (d, k) =>
      val day = At.format(T0.plusSeconds(d * 86400L))
      Seq("landing.s1", "ledger.s1").foreach(t => sql(s"INSERT INTO $t VALUES ${row(k, k + 1, day)}, ${row(1, k, day)}"))
      Seq("landing.s2", "ledger.s2").foreach(t => sql(s"INSERT INTO $t VALUES ${row(k + 3, k + 4, day)}"))
      sql(s"DELETE FROM landing.s1 WHERE k = $k")
      sql(s"DELETE FROM landing.s2 WHERE k = ${k + 3}")
      sql(s"INSERT INTO bronze.e1 VALUES ($k, ${k + 5}, DATE'$day'), (1, $k, DATE'$day')")
    }
    sql(s"DELETE FROM bronze.e1 WHERE k = 2 AND v = 20")
  }

  private def maintain(spark: SparkSession): Unit =
    spark.catalog.listTables("proj").collect().foreach { table =>
      Seq(s"OPTIMIZE proj.${table.name}", s"VACUUM proj.${table.name} RETAIN 168 HOURS").foreach { statement =>
        try { spark.sql(statement).collect(); println(s"LH_RECOVERY maint $statement") }
        catch { case NonFatal(_) => () }
      }
    }
}
