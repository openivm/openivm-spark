package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ZonedLiteralCdfSpec extends IvmParitySpecBase("zoned-literal-cdf") with CdfMode {
  override protected def sparkMaster: String = "local[2]"
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone" -> "Europe/Amsterdam"
  )

  it("uses the same absolute microsecond boundary during CREATE and incremental refresh of ordinary Delta tables") {
    sql("CREATE TABLE ordinary_events (k INT, observed_at TIMESTAMP) USING DELTA")
    sql("INSERT INTO ordinary_events VALUES (1, TIMESTAMP '2026-01-08T00:02:00.123456Z')")
    val query = "SELECT k FROM ordinary_events WHERE observed_at < TIMESTAMP /* UTC */ '2026-01-08T00:03:00.789123Z'"
    sql(s"CREATE MATERIALIZED VIEW zone_sensitive REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect("zone_sensitive", query)
    sql("""INSERT INTO ordinary_events VALUES
          |(2, TIMESTAMP '2026-01-08T00:03:00.789122Z'),
          |(3, TIMESTAMP '2026-01-08T00:03:00.789123Z'),
          |(4, TIMESTAMP '2026-01-08T00:03:00.789124Z')""".stripMargin)
    refreshMv("zone_sensitive")
    assertMvCorrect("zone_sensitive", query)
  }

  it("keeps an explicit UTC cast inside an hourly cutoff in the session time zone") {
    sql("CREATE TABLE hourly_events (k INT, observed_at TIMESTAMP) USING DELTA")
    sql("INSERT INTO hourly_events VALUES (1, TIMESTAMP '2026-12-29T23:30:00Z')")
    val query = """SELECT k FROM hourly_events
                  |WHERE observed_at < DATE_TRUNC('HOUR', CAST('2026-12-30 00:00:00+00:00' AS TIMESTAMP))""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW hourly_cut REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect("hourly_cut", query)
    sql("""INSERT INTO hourly_events VALUES
          |(2, TIMESTAMP '2026-12-29T23:59:59.999999Z'),
          |(3, TIMESTAMP '2026-12-30T00:00:00Z')""".stripMargin)
    refreshMv("hourly_cut")
    assertMvCorrect("hourly_cut", query)
  }

  it("uses the specified offset during a repeated local hour") {
    sql("CREATE TABLE overlap_events (k INT, observed_at TIMESTAMP) USING DELTA")
    sql("INSERT INTO overlap_events VALUES (1, TIMESTAMP '2026-10-25T02:45:00+02:00')")
    val query = "SELECT k FROM overlap_events WHERE observed_at < TIMESTAMP '2026-10-25T02:30:00+01:00'"
    sql(s"CREATE MATERIALIZED VIEW zone_overlap REFRESH POLICY INCREMENTAL STRICT AS $query")
    assertMvCorrect("zone_overlap", query)
    sql("""INSERT INTO overlap_events VALUES
          |(2, TIMESTAMP '2026-10-25T02:15:00+01:00'),
          |(3, TIMESTAMP '2026-10-25T02:30:00+01:00'),
          |(4, TIMESTAMP '2026-10-25T02:45:00+01:00')""".stripMargin)
    refreshMv("zone_overlap")
    assertMvCorrect("zone_overlap", query)
  }
}
