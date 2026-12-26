package org.openivm.spark.longhorizon

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.time.Instant
import java.time.format.DateTimeFormatter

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

  /** A view's definition over its inputs and over the rows they accepted, at a clock. */
  private final case class Probe(name: String, query: Clock => String, oracle: Clock => String)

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
    Probe(
      "rp_win",
      c => s"SELECT k, v, d FROM landing.s1 WHERE d >= date_sub(${c.date}, 7)",
      c => s"SELECT k, v, d FROM ledger.s1 WHERE d >= date_sub(${c.date}, 7)"
    ),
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

  def main(args: Array[String]): Unit = {
    val a       = LhArgs.parse(args)
    val phase   = a("phase")
    val day     = a.get("day").map(_.toLong).getOrElse(0L)
    a.get("t0").foreach(v => T0 = Instant.parse(v))
    val at      = T0.plusSeconds(day * 86400L)
    val openivm = Set("run", "lose", "loseretry", "maint")(phase)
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
      case _ =>
        val live   = Clock("current_timestamp()", "current_date()")
        val frozen = Clock(s"TIMESTAMP'${Ts.format(at)}'", s"DATE'${At.format(at)}'")
        Probes.foreach { probe =>
          val view = s"proj.${probe.name}"
          LhClock.fixed(at) {
            val create =
              s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY INCREMENTAL STRICT AS " + probe.query(live)
            try {
              spark.sql(create).collect()
              if (phase.startsWith("lose")) lose(spark, view)
              else spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
              if (phase == "loseretry") {
                spark.sql(create).collect()
                spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
              }
            } catch {
              case NonFatal(error) =>
                println(s"LH_RECOVERY ${probe.name} $phase day=$day ERROR ${LhSession.describe(error).take(700)}")
                exit = 1
            }
          }
          println(s"LH_RECOVERY ${probe.name} $phase day=$day floor=${floorNotes(spark, view)}")
          if (phase == "run" || phase == "loseretry") {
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
        }
    } catch {
      case error: Throwable =>
        println(s"LH_RECOVERY all $phase day=$day ERROR ${LhSession.describe(error).take(700)}")
        exit = 1
    } finally spark.stop()
    sys.exit(exit)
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
    * only the CREATE-time copy): each `retained_floor*` key, with the fields of the raised, released and counted ones.
    */
  private def floorNotes(spark: SparkSession, view: String): String =
    try {
      val parts  = view.split('.')
      val record = MvCatalog
        .lookup(spark, TableIdentifier(parts(1), Some(parts(0))))
        .flatMap(_.properties.get(DeltaSourcePolicy.Property))
        .getOrElse("")
      val sources = new com.fasterxml.jackson.databind.ObjectMapper().readTree(if (record.isEmpty) "{}" else record).path("sources")
      val notes = (0 until sources.size()).flatMap { i =>
        val entry = sources.get(i)
        val keys  = entry.fieldNames()
        val found = Seq.newBuilder[String]
        while (keys.hasNext) {
          val key = keys.next()
          if (key == "retained_floor") found += key
          else if (key.startsWith("retained_floor")) found += key + entry.get(key).toString.replace("\"", "").take(200)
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
