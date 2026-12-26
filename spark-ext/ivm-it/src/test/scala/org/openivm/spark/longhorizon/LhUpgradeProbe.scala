package org.openivm.spark.longhorizon

import java.time.Instant
import java.time.format.DateTimeFormatter

import org.apache.spark.sql.SparkSession

/** A view read across a JAR upgrade: each phase is one application, run with the classpath of the build under test.
  *
  * `root=<dir> phase=seed|create|mutate|refresh [day=<n>]`. `create` and `refresh` evaluate at day `n` after T0 and
  * print `LH_PROBE <phase> PASS|FAIL missing=<m> extra=<e>` against the definition at that clock.
  */
object LhUpgradeProbe {
  private val T0 = Instant.parse("2027-01-10T02:00:00Z")
  private val At = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(java.time.ZoneOffset.UTC)

  val View = "proj.mr_shift_v"

  /** Two aggregate reads of one input: the COUNT_IF read first, then a MAX read, under a clock window. */
  val Query: String =
    """WITH a AS (SELECT team, COUNT_IF(state = 'Active') AS n_active FROM bronze.inc GROUP BY team),
      |     p AS (SELECT team, MAX(sev_score) AS peak FROM bronze.inc GROUP BY team)
      |SELECT e.id, e.team, e.ts, a.n_active, p.peak
      |FROM bronze.ev e JOIN a ON a.team = e.team JOIN p ON p.team = e.team
      |WHERE e.ts >= current_timestamp() - INTERVAL 7 DAYS""".stripMargin

  def main(args: Array[String]): Unit = {
    val a     = LhArgs.parse(args)
    val phase = a("phase")
    val day   = a.get("day").map(_.toLong).getOrElse(0L)
    val at    = T0.plusSeconds(day * 86400L)
    val openivm = phase == "create" || phase == "refresh"
    val extra =
      if (!openivm) Map.empty[String, String]
      else
        Map(
          "spark.openivm.enabled"                 -> "true",
          "spark.openivm.changeFeed.mode"         -> "cdf",
          "spark.openivm.statePath"               -> a.root.resolve(s"state-$phase-$day").toString,
          "spark.openivm.stateSync.uri"           -> ("file:" + a.root.resolve("sync").toString),
          "spark.openivm.stateSync.async.enabled" -> "false",
          "spark.openivm.profile.refresh"         -> "true"
        )
    val spark = LhSession.build(a.root, s"lh-probe-$phase", openivm, extra)
    var exit  = 0
    try phase match {
      case "seed"   => seed(spark)
      case "mutate" => mutate(spark)
      case _ =>
        LhClock.fixed(at) {
          spark.sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS $View REFRESH POLICY INCREMENTAL STRICT AS $Query").collect()
          spark.sql(s"REFRESH MATERIALIZED VIEW $View").collect()
        }
        val expected = spark.sql(Query.replace("current_timestamp()", s"TIMESTAMP'${At.format(at)}'"))
        val columns  = expected.columns.map(c => s"`$c`").mkString(", ")
        val actual   = spark.sql(s"SELECT $columns FROM $View")
        val missing  = expected.exceptAll(actual)
        val extraRows = actual.exceptAll(expected)
        val (m, e)   = (missing.count(), extraRows.count())
        println(s"LH_PROBE $phase ${if (m == 0L && e == 0L) "PASS" else "FAIL"} missing=$m extra=$e")
        missing.collect().foreach(r => println(s"LH_PROBE_MISSING $r"))
        extraRows.collect().foreach(r => println(s"LH_PROBE_EXTRA $r"))
        if (m != 0L || e != 0L) exit = 3
    } catch {
      case error: Throwable =>
        println(s"LH_PROBE $phase ERROR ${LhSession.describe(error)}")
        exit = 1
    } finally spark.stop()
    sys.exit(exit)
  }

  private def seed(spark: SparkSession): Unit = {
    def sql(text: String): Unit = { spark.sql(text).collect(); () }
    sql("CREATE DATABASE IF NOT EXISTS bronze")
    sql("CREATE DATABASE IF NOT EXISTS proj")
    sql("CREATE TABLE bronze.ev (id BIGINT, team STRING, ts TIMESTAMP) USING DELTA")
    sql("CREATE TABLE bronze.inc (team STRING, state STRING, sev_score BIGINT) USING DELTA")
    sql("""INSERT INTO bronze.ev VALUES (1, 'a', TIMESTAMP'2027-01-09 10:00:00'), (2, 'b', TIMESTAMP'2027-01-09 11:00:00'),
          |(3, 'a', TIMESTAMP'2026-12-20 10:00:00')""".stripMargin)
    sql("""INSERT INTO bronze.inc VALUES ('a', 'Active', 9), ('a', 'Closed', 4), ('b', 'Active', 2),
          |('b', 'Active', 7), ('c', 'Closed', 5)""".stripMargin)
  }

  private def mutate(spark: SparkSession): Unit = {
    spark.sql("INSERT INTO bronze.inc VALUES ('a', 'Active', 3), ('b', 'Closed', 11)").collect()
    spark.sql("INSERT INTO bronze.ev VALUES (4, 'b', TIMESTAMP'2027-01-11 09:00:00')").collect()
    ()
  }
}
