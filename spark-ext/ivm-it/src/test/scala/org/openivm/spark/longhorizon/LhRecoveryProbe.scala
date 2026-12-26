package org.openivm.spark.longhorizon

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.time.Instant
import java.time.format.DateTimeFormatter

import org.apache.spark.sql.SparkSession

import scala.util.control.NonFatal

/** Stopped refreshes across builds: each phase is one application, run with the classpath of the build under test,
  * that restores OpenIVM state from state sync into an empty local root, as each product run does.
  *
  * `root=<dir> phase=seed|mutate|run|lose|maint [day=<n>]`. `run` issues dbt's CREATE IF NOT EXISTS and REFRESH for
  * every view at day `n` after T0 and prints `LH_RECOVERY <view> run PASS|FAIL|ERROR` against its definition there,
  * over the accepted rows. `lose` refreshes every view at day `n` and fails each synchronous publication after the
  * view's write. `maint` runs OPTIMIZE and VACUUM on every table of the views' database, as the product does between
  * runs.
  */
object LhRecoveryProbe {
  private val T0 = Instant.parse("2027-01-10T02:00:00Z")
  private val At = DateTimeFormatter.ofPattern("yyyy-MM-dd").withZone(java.time.ZoneOffset.UTC)

  /** A view's definition over its inputs and over the rows they accepted, at a date expression. */
  private final case class Probe(name: String, query: String => String, oracle: String => String)

  private def recompute(tables: Seq[String], date: String): String = {
    val branches = tables.zipWithIndex.map { case (t, i) => s"SELECT $i AS feed, k, v, d FROM $t" }
    s"""WITH source_rows AS (${branches.mkString(" UNION ALL ")}),
       |recent AS (SELECT * FROM source_rows WHERE d >= date_sub($date, 7) AND d <= $date)
       |SELECT r.feed, r.k, r.v, r.d, CASE WHEN m.k IS NULL THEN 'other' ELSE 'known' END AS kind
       |FROM recent AS r LEFT JOIN bronze.dim AS m ON r.k = m.k""".stripMargin
  }

  // Inputs in `landing` skip change commits; `ledger` holds the rows they accepted; `bronze` is read exactly.
  private val Probes = Seq(
    Probe("rp_proj", _ => "SELECT k, v FROM landing.s1", _ => "SELECT k, v FROM ledger.s1"),
    Probe(
      "rp_win",
      date => s"SELECT k, v, d FROM landing.s1 WHERE d >= date_sub($date, 7)",
      date => s"SELECT k, v, d FROM ledger.s1 WHERE d >= date_sub($date, 7)"
    ),
    Probe(
      "rp_recomp",
      date => recompute(Seq("landing.s1", "landing.s2"), date),
      date => recompute(Seq("ledger.s1", "ledger.s2"), date)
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
    val at      = T0.plusSeconds(day * 86400L)
    val openivm = Set("run", "lose", "maint")(phase)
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
        )
    val spark = LhSession.build(a.root, s"lh-recovery-$phase", openivm, extra)
    var exit  = 0
    try phase match {
      case "seed"   => seed(spark)
      case "mutate" => mutate(spark, a.root.resolve("mutations"))
      case "maint"  => maintain(spark)
      case _ =>
        val date = s"DATE'${At.format(at)}'"
        Probes.foreach { probe =>
          val view = s"proj.${probe.name}"
          LhClock.fixed(at) {
            try {
              spark
                .sql(
                  s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY INCREMENTAL STRICT AS " +
                    probe.query("current_date()")
                )
                .collect()
              if (phase == "lose") lose(spark, view) else spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
            } catch {
              case NonFatal(error) =>
                println(s"LH_RECOVERY ${probe.name} $phase day=$day ERROR ${LhSession.describe(error).take(700)}")
                exit = 1
            }
          }
          if (phase == "run") {
            val expected = spark.sql(probe.oracle(date))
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

  private def seed(spark: SparkSession): Unit = {
    def sql(text: String): Unit = { spark.sql(text).collect(); () }
    Seq("landing", "ledger", "bronze", "proj").foreach(db => sql(s"CREATE DATABASE IF NOT EXISTS $db"))
    Seq("landing.s1", "landing.s2", "ledger.s1", "ledger.s2", "bronze.e1").foreach { t =>
      sql(s"CREATE TABLE $t (k INT, v INT, d DATE) USING DELTA")
    }
    sql("CREATE TABLE bronze.dim (k INT) USING DELTA")
    sql("INSERT INTO bronze.dim VALUES (1), (3), (5)")
    Seq("landing.s1", "ledger.s1").foreach(t => sql(s"INSERT INTO $t VALUES (1, 10, DATE'2027-01-04'), (2, 20, DATE'2027-01-08')"))
    Seq("landing.s2", "ledger.s2").foreach(t => sql(s"INSERT INTO $t VALUES (3, 30, DATE'2027-01-09')"))
    sql("INSERT INTO bronze.e1 VALUES (1, 10, DATE'2027-01-08'), (2, 20, DATE'2027-01-09')")
  }

  /** New rows in every input, a skipped DELETE in each skipping one, and a DELETE in the exact one. */
  private def mutate(spark: SparkSession, counter: java.nio.file.Path): Unit = {
    def sql(text: String): Unit = { spark.sql(text).collect(); () }
    val n = if (Files.exists(counter)) new String(Files.readAllBytes(counter), UTF_8).trim.toInt + 1 else 1
    Files.createDirectories(counter.getParent)
    Files.write(counter, n.toString.getBytes(UTF_8))
    val day = At.format(T0.plusSeconds(n * 86400L))
    val k   = 10 * n
    Seq("landing.s1", "ledger.s1").foreach(t => sql(s"INSERT INTO $t VALUES ($k, ${k + 1}, DATE'$day'), (1, $n, DATE'$day')"))
    Seq("landing.s2", "ledger.s2").foreach(t => sql(s"INSERT INTO $t VALUES (${k + 3}, ${k + 4}, DATE'$day')"))
    sql(s"DELETE FROM landing.s1 WHERE k = $k")
    sql(s"DELETE FROM landing.s2 WHERE k = ${k + 3}")
    sql(s"INSERT INTO bronze.e1 VALUES ($k, ${k + 5}, DATE'$day'), (1, $n, DATE'$day')")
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
