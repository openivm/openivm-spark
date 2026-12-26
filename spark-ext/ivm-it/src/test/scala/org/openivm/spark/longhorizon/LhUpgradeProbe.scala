package org.openivm.spark.longhorizon

import java.time.Instant
import java.time.format.DateTimeFormatter

import org.apache.spark.sql.SparkSession

/** A view read across a JAR upgrade: each phase is one application, run with the classpath of the build under test.
  *
  * `root=<dir> phase=seed|create|mutate|refresh [day=<n>] [variant=<name>]`. `create` and `refresh` evaluate at day `n`
  * after T0 and print `LH_PROBE <phase> PASS|FAIL missing=<m> extra=<e>` against the definition at that clock.
  */
object LhUpgradeProbe {
  private val T0 = Instant.parse("2027-01-10T02:00:00Z")
  private val At = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss").withZone(java.time.ZoneOffset.UTC)

  /** Two aggregate reads of one input under a clock window: a COUNT_IF-style read first, then another aggregate. */
  private def keyed(first: String, second: String): String =
    s"""WITH a AS (SELECT team, $first AS f FROM bronze.inc GROUP BY team),
       |     p AS (SELECT team, $second AS s FROM bronze.inc GROUP BY team)
       |SELECT e.id, e.team, e.ts, a.f, p.s
       |FROM bronze.ev e JOIN a ON a.team = e.team JOIN p ON p.team = e.team
       |WHERE e.ts >= current_timestamp() - INTERVAL 7 DAYS""".stripMargin

  val Variants: Map[String, String] = Map(
    "countif_max"  -> keyed("COUNT_IF(state = 'Active')", "MAX(sev_score)"),
    "countif_min"  -> keyed("COUNT_IF(state = 'Active')", "MIN(sev_score)"),
    "countif_cnt"  -> keyed("COUNT_IF(state = 'Active')", "COUNT(sev_score)"),
    "countif_sum"  -> keyed("COUNT_IF(state = 'Active')", "SUM(sev_score)"),
    "boolor_max"   -> keyed("BOOL_OR(state = 'Active')", "MAX(sev_score)"),
    "booland_min"  -> keyed("BOOL_AND(state = 'Closed')", "MIN(sev_score)"),
    "countif_glob" ->
      """WITH a AS (SELECT team, COUNT_IF(state = 'Active') AS f FROM bronze.inc GROUP BY team),
        |     g AS (SELECT MAX(sev_score) AS s FROM bronze.inc)
        |SELECT e.id, e.team, e.ts, a.f, g.s
        |FROM bronze.ev e JOIN a ON a.team = e.team CROSS JOIN g
        |WHERE e.ts >= current_timestamp() - INTERVAL 7 DAYS""".stripMargin
  )

  def main(args: Array[String]): Unit = {
    val a       = LhArgs.parse(args)
    val phase   = a("phase")
    val day     = a.get("day").map(_.toLong).getOrElse(0L)
    val variant = a.get("variant").getOrElse("countif_max")
    val query   = Variants(variant)
    val view    = s"proj.mr_$variant"
    val at      = T0.plusSeconds(day * 86400L)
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
          spark
            .sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY INCREMENTAL STRICT AS $query")
            .collect()
          spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
        }
        val expected  = spark.sql(query.replace("current_timestamp()", s"TIMESTAMP'${At.format(at)}'"))
        val columns   = expected.columns.map(c => s"`$c`").mkString(", ")
        val actual    = spark.sql(s"SELECT $columns FROM $view")
        val missing   = expected.exceptAll(actual)
        val extraRows = actual.exceptAll(expected)
        val (m, e)    = (missing.count(), extraRows.count())
        println(s"LH_PROBE $variant $phase ${if (m == 0L && e == 0L) "PASS" else "FAIL"} missing=$m extra=$e")
        missing.collect().foreach(r => println(s"LH_PROBE_MISSING $r"))
        extraRows.collect().foreach(r => println(s"LH_PROBE_EXTRA $r"))
        scala.util.Try {
          spark
            .sql(s"SHOW OPENIVM REFRESH PROFILE $view")
            .collect()
            .map(_.mkString(" | "))
            .filter(_.contains("maintained"))
            .takeRight(4)
            .foreach(line => println(s"LH_PROBE_PROFILE ${line.take(600)}"))
        }
        if (m != 0L || e != 0L) exit = 3
    } catch {
      case error: Throwable =>
        println(s"LH_PROBE $variant $phase ERROR ${LhSession.describe(error)}")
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
