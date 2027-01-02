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

  it("pins STRICT publications to the Spark application start until a new application starts") {
    val query = "SELECT k, DATEDIFF(CURRENT_DATE(), d) AS age, CURRENT_TIMESTAMP() AS at_time FROM pec_app_src"
    val out   = "pec_app_out"
    val start = spark.sparkContext.startTime
    spark.conf.set(pinKey, "application")
    try {
      sql("CREATE TABLE pec_app_src (k INT, d DATE) USING DELTA")
      sql("INSERT INTO pec_app_src VALUES (1,DATE '2026-01-01'),(2,NULL)")
      sql(
        s"CREATE MATERIALIZED VIEW pec_app TBLPROPERTIES ('openivm.publish.table'='$out'," +
          s"'delta.enableChangeDataFeed'='true') REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
      val expected = query
        .replace("CURRENT_TIMESTAMP()", s"timestamp_millis($start)")
        .replace("CURRENT_DATE()", s"CAST(timestamp_millis($start) AS DATE)")
      val original = spark.table(out).inputFiles.toSet
      (1 to 2).foreach { _ =>
        refreshMv("pec_app")
        assertMvCorrect(out, expected)
        spark.table(out).inputFiles.toSet shouldBe original
      }
      sql("INSERT INTO pec_app_src VALUES (3,DATE '2026-01-02')")
      refreshMv("pec_app")
      assertMvCorrect(out, expected)
      sql(s"SELECT k,age,at_time,_change_type FROM table_changes('$out',1,3)").createOrReplaceTempView("pec_app_feed")
      assertMvCorrect("pec_app_feed", s"SELECT *, 'insert' AS _change_type FROM ($expected) WHERE k=3")
      restartSpark(extraSparkConf + (pinKey -> "application"))
      val next = EvaluationClock.scoped(spark)(EvaluationClock.instant())
      next shouldBe Instant.ofEpochMilli(spark.sparkContext.startTime)
      next.isAfter(Instant.ofEpochMilli(start)) shouldBe true
    } finally spark.conf.unset(pinKey)
  }

  it("keeps the application pin two hours after startup but rejects the same explicit instant") {
    val start              = Instant.ofEpochMilli(spark.sparkContext.startTime)
    def readPin(): Instant = EvaluationClock.scopedAt(spark, start.plusSeconds(7200))(EvaluationClock.instant())
    spark.conf.set(pinKey, "application")
    try {
      readPin() shouldBe start
      spark.conf.set(pinKey, start.toString)
      intercept[IllegalArgumentException](readPin()).getMessage should include(age)
    } finally spark.conf.unset(pinKey)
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
