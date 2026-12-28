package org.openivm.spark.commands

import java.time.Instant
import java.time.temporal.ChronoUnit

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class PinnedEvaluationClockSpec extends IvmParitySpecBase("pinned-evaluation-clock") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val pinKey = "spark.openivm.evaluationClock.instant"
  private val age    = "spark.openivm.evaluationClock.maxAgeSeconds"
  private val hash   = "3c9e5a7d1f2b4c6e8a0b1d3f5e7a9c2b"

  it("binds the same instant at CREATE and REFRESH, rejecting clock regression before changing rows") {
    val at     = Instant.now().minusSeconds(600).truncatedTo(ChronoUnit.MICROS)
    val micros = DateTimeUtils.instantToMicros(at)
    val query =
      "SELECT k, t FROM pec_events WHERE t >= current_timestamp() - INTERVAL 1 DAY AND t <= current_timestamp()"
    sql("CREATE TABLE pec_events (k INT, t TIMESTAMP) USING DELTA")
    sql(s"INSERT INTO pec_events VALUES (1, timestamp_micros($micros)), (2, timestamp_micros(${micros + 1}))")
    spark.conf.set(pinKey, at.toString)
    try {
      sql(
        s"CREATE MATERIALIZED VIEW pec_mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
      assertMvCorrect("pec_mv", query.replace("current_timestamp()", s"timestamp_micros($micros)"))
      sql(s"INSERT INTO pec_events VALUES (3, timestamp_micros($micros))")
      val receipt  = sql(s"REFRESH MATERIALIZED VIEW pec_mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
      val evidence = new ObjectMapper().readTree(RefreshEvidence.evidence(spark, "pec_mv", receipt.getString(4)))
      evidence.path("evaluation_clock").path("micros").asLong() shouldBe micros
      evidence.path("evaluation_clock").path("pinned").asBoolean() shouldBe true
      assertMvCorrect("pec_mv", query.replace("current_timestamp()", s"timestamp_micros($micros)"))
      sql("SELECT current_timestamp()").head().getTimestamp(0).toInstant.isAfter(at) shouldBe true
      val version = mvDataVersion("pec_mv")
      spark.conf.set(pinKey, at.minusSeconds(1).toString)
      val failure  = intercept[Exception](refreshMv("pec_mv"))
      val messages = Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).mkString(" ")
      Seq(pinKey, "pec_mv", at.toString, at.minusSeconds(1).toString).foreach(s => messages should include(s))
      mvDataVersion("pec_mv") shouldBe version
    } finally spark.conf.unset(pinKey)
    refreshMv("pec_mv")
    assertMvCorrect("pec_mv", "SELECT k, t FROM pec_events")
  }

  it("rejects forgotten pins at EXPLAIN and CREATE without changing Spark's session clock") {
    val ddl = "CREATE MATERIALIZED VIEW pec_old AS SELECT k FROM pec_source WHERE t <= current_timestamp()"
    sql("CREATE TABLE pec_source (k INT, t TIMESTAMP) USING DELTA")
    spark.conf.set(pinKey, Instant.now().minusSeconds(120).toString)
    spark.conf.set(age, "60")
    try {
      Seq(s"EXPLAIN $ddl", ddl).foreach { statement =>
        val failure = intercept[Exception](sql(statement).collect())
        Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).mkString(" ") should include(age)
      }
      spark.catalog.tableExists("pec_old") shouldBe false
    } finally {
      spark.conf.unset(pinKey)
      spark.conf.unset(age)
    }
  }
}
