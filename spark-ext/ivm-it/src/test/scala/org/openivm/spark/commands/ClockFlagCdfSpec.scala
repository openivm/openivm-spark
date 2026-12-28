package org.openivm.spark.commands

import java.time.Instant
import org.openivm.spark.common.MvCatalog
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ClockFlagCdfSpec extends IvmParitySpecBase("clock-flag") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map("spark.sql.session.timeZone" -> "UTC")

  it("reranks only by flags evaluated at the recorded instant even within one day") {
    sql(
      "CREATE TABLE cf_events(k STRING, id INT, seen TIMESTAMP) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors'='true')"
    )
    sql("INSERT INTO cf_events VALUES ('a',1,NULL),('a',2,TIMESTAMP'2026-02-01 09:15:00'),('b',3,NULL)")
    val query = """WITH flags AS (
                  | SELECT k,id,seen,coalesce(seen < now() - interval 1 hour, true) AS stale FROM cf_events)
                  |SELECT *, row_number() OVER(PARTITION BY k ORDER BY stale,id,seen) AS pos FROM flags""".stripMargin
    val view = "cf_flags"
    EvaluationClock.withFixedClock(Instant.parse("2026-02-01T10:00:00Z")) {
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    }
    val at   = Instant.parse("2026-02-01T10:30:00Z")
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    ClockedCdf
      .prepare(spark, meta.querySql, sql(meta.querySql).queryExecution.analyzed, meta.sourceTables, at)
      .map(_.plan.reason) shouldBe Some("calendar_flag_repair")
    EvaluationClock.withFixedClock(at)(refreshMv(view))
    assertMvCorrect(view, query.replace("now()", "TIMESTAMP'2026-02-01 10:30:00'"))
  }

  it("leaves hidden flag inputs and continuously changing integer ages out of the timestamp flag repair") {
    sql("CREATE TABLE cf_limits(k STRING, id INT, seen TIMESTAMP) USING DELTA")
    val flags = "SELECT k,id,seen,current_timestamp() > seen AS expired FROM cf_limits"
    val age =
      "SELECT k,id,seen,CAST(unix_timestamp(current_timestamp()) - unix_timestamp(seen) AS INT) AS age FROM cf_limits"
    for (
      query <- Seq(
        s"SELECT k,id,expired,row_number() OVER (PARTITION BY k ORDER BY expired,id) AS rn FROM ($flags)",
        s"SELECT *,row_number() OVER (PARTITION BY k ORDER BY age,id) AS rn FROM ($age)"
      )
    ) {
      CalendarKeyed.timestampFlag(
        spark,
        sql(query).queryExecution.analyzed,
        Seq("default.cf_limits"),
        Instant.parse("2026-02-01T10:30:00Z")
      ) shouldBe None
    }
  }
}
