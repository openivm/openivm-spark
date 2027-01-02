package org.openivm.spark.commands

import java.time.Instant

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ClockWindowWindowedReadSpec extends IvmParitySpecBase("clock-window-windowed-read") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                 -> "true",
    FeatureGate.ClockWindowMaxLookupBytesKey      -> "1",
    FeatureGate.StateSyncAsyncEnabledKey          -> "false",
    "spark.sql.session.timeZone"                  -> "UTC",
    "spark.sql.catalogImplementation"             -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  it("repairs touched entity windows under a generator and retains the exact cut across recovery") {
    Seq("cwwr_l", "cwwr_r").foreach(t => sql(s"CREATE TABLE $t (kind INT, entity INT, lo INT, hi INT) USING DELTA"))
    sql("INSERT INTO cwwr_l SELECT 3, 1, CAST(id AS INT), CAST(id + 4 AS INT) FROM range(8192)")
    sql("INSERT INTO cwwr_l VALUES (1,1,1,5),(1,1,1,5),(1,1,1,3),(1,2,1,4),(2,1,6,7)")
    sql("DESCRIBE DETAIL cwwr_l").head().getAs[Long]("sizeInBytes") should be > 4096L
    sql("INSERT INTO cwwr_r VALUES (1,1,2,6),(2,1,3,5)")
    val hash = "24bc24bc24bc24bc24bc24bc24bc24bc"
    val query = """WITH versions AS (SELECT * FROM cwwr_l UNION ALL SELECT * FROM cwwr_r),
      |pieces AS (SELECT kind,lo,hi,MAX(hi) OVER (PARTITION BY kind,entity ORDER BY lo,hi
      |ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prev FROM versions),
      |deltas AS (SELECT kind,d,SUM(delta) AS net FROM pieces
      |LATERAL VIEW STACK(2,GREATEST(lo,prev),1,hi,-1) s AS d,delta WHERE GREATEST(lo,prev)<hi GROUP BY kind,d)
      |SELECT kind,d,net,p.as_of,CASE WHEN p.as_of < TIMESTAMP '2026-03-13' THEN net ELSE -net END AS balance
      |FROM deltas CROSS JOIN (SELECT current_timestamp() AS as_of) p""".stripMargin
    def create(name: String, q: String): Unit = EvaluationClock.withFixedClock(Instant.parse("2026-03-10T00:00:00Z")) {
      sql(
        s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT AS $q"
      ).collect(); ()
    }
    // STRICT completes the tied ROWS order, so this is a maintained window rather than a size-limited lookup.
    val authored = query.replace("ORDER BY lo,hi", "ORDER BY lo")
    create("cwwr_v", authored)
    assertMvCorrect("cwwr_v", query.replace("current_timestamp()", "TIMESTAMP '2026-03-10'"))
    def refresh(day: Int): String = {
      val date = f"2026-03-$day%02d"
      val read = EvaluationClock.withFixedClock(Instant.parse(s"${date}T00:00:00Z")) {
        val receipt = sql(s"REFRESH MATERIALIZED VIEW cwwr_v EXPECT QUERY HASH '$hash' IF EXISTS").head()
        new ObjectMapper()
          .readTree(RefreshEvidence.evidence(spark, "cwwr_v", receipt.getString(4)))
          .path("maintained_reads")
      }
      assertMvCorrect("cwwr_v", query.replace("current_timestamp()", s"TIMESTAMP '$date'"))
      withClue(s"maintained_reads=$read: ") {
        read.size() shouldBe 1; read.get(0).path("shape").asText() shouldBe "windowed"
      }
      read.get(0).path("outcome").asText()
    }
    refresh(11) shouldBe "rebuilt"
    sql("UPDATE cwwr_r SET entity=2, lo=0 WHERE lo=2")
    sql("DELETE FROM cwwr_l WHERE kind=2")
    refresh(12) shouldBe "updated"
    val target = mvDataLocation("cwwr_v")
    val root   = MaintainedReads.rootOf(spark, target)
    val fs     = root.getFileSystem(spark.sessionState.newHadoopConf())
    val copies = fs
      .listStatus(root)
      .filter(_.isDirectory)
      .flatMap(s => fs.listStatus(s.getPath))
      .map(_.getPath)
      .filter(_.getName.startsWith("copy-"))
    copies should not be empty
    (copies.map(_.toString).toSeq :+ target).foreach { path =>
      sql(s"OPTIMIZE delta.`$path`").collect()
      sql(s"VACUUM delta.`$path` RETAIN 168 HOURS").collect()
    }
    sql("OPTIMIZE cwwr_l").collect()
    sql("VACUUM cwwr_r RETAIN 168 HOURS").collect()
    restartSpark(extraSparkConf)
    Set("reused", "updated") should contain(refresh(13))
    sql("INSERT INTO cwwr_l VALUES (1,2,-1,10)")
    val stopped = intercept[Exception] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("cwwr_stop")) {
        refresh(14)
      }
    }
    Iterator.iterate[Throwable](stopped)(_.getCause).takeWhile(_ != null).map(_.getMessage).toList should contain(
      "cwwr_stop"
    )
    restartSpark(extraSparkConf)
    EvaluationClock.withFixedClock(Instant.parse("2026-03-14T00:00:00Z")) {
      sql("REFRESH MATERIALIZED VIEW cwwr_v").collect()
    }
    assertMvCorrect("cwwr_v", query.replace("current_timestamp()", "TIMESTAMP '2026-03-14'"))
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.ClockWindowMaintainedReadsEnabledKey -> "false")) {
      intercept[AnalysisException](create("cwwr_refused", authored)).getMessage should include(
        "CLOCK_WINDOW_LOOKUP_TOO_LARGE"
      )
    }
  }

  it("keeps the accepted history for a clock-bounded calendar when log-mode changes are skipped") {
    val table  = "cwwr_skip_history"
    val view   = "cwwr_skip_calendar"
    val source = s"$table WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    sql(s"CREATE TABLE $table (entity INT, lo INT, hi INT) USING DELTA")
    sql(s"INSERT INTO $table VALUES (1,1,4), (2,3,9)")
    val body = s"""WITH pieces AS (SELECT lo, hi, MAX(hi) OVER (PARTITION BY entity ORDER BY lo,hi
      | ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prev FROM $source),
      |deltas AS (SELECT d, SUM(v) AS net FROM pieces LATERAL VIEW STACK(2,GREATEST(lo,prev),1,hi,-1) s AS d,v
      | WHERE GREATEST(lo,prev)<hi GROUP BY d),
      |calendar AS (SELECT EXPLODE(SEQUENCE(1,DAYOFMONTH(current_date()))) AS day)
      |SELECT day,SUM(COALESCE(net,0)) OVER (ORDER BY day ROWS UNBOUNDED PRECEDING) AS running
      |FROM calendar LEFT JOIN deltas ON day=d""".stripMargin
    def at[A](day: Int)(f: => A): A = EvaluationClock.withFixedClock(Instant.parse(f"2026-03-$day%02dT00:00:00Z"))(f)
    val hash                        = "79bd79bd79bd79bd79bd79bd79bd79bd"
    at(10)(
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT AS $body"
      ).collect()
    )
    def advance(day: Int): String = at(day) {
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      val reads = new ObjectMapper()
        .readTree(RefreshEvidence.evidence(spark, view, receipt.getString(4)))
        .path("maintained_reads")
      withClue(s"maintained_reads=$reads: ") {
        reads.size() shouldBe 1; reads.get(0).path("shape").asText() shouldBe "windowed"
      }
      reads.get(0).path("outcome").asText()
    }
    advance(11) shouldBe "rebuilt"
    sql(s"UPDATE $table SET lo=8 WHERE entity=1")
    sql(s"INSERT INTO $table VALUES (1,2,6)")
    advance(12) shouldBe "updated"
    val accepted = "(SELECT * FROM VALUES (1,1,4),(2,3,9),(1,2,6) AS accepted(entity,lo,hi)) h"
    assertMvCorrect(view, body.replace(source, accepted).replace("current_date()", "DATE '2026-03-12'"))
  }
}
