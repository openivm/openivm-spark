package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.{FileUtil, Path}
import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.Instant

class ClockWindowJoinedRanksSpec extends IvmParitySpecBase("clock-window-joined-ranks") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                 -> "true",
    FeatureGate.ClockWindowMaxLookupBytesKey      -> "1",
    FeatureGate.StateSyncAsyncEnabledKey          -> "false",
    "spark.sql.session.timeZone"                  -> "UTC",
    "spark.sql.catalogImplementation"             -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  it("keeps joined pair winners by both input versions across clock ticks, driver restart and input restore") {
    sql("CREATE TABLE cwpr_f (owner INT, x INT) USING DELTA")
    sql("CREATE TABLE cwpr_d (owner INT, y INT) USING DELTA")
    sql("INSERT INTO cwpr_f VALUES (1,2),(1,7),(2,4),(2,4),(NULL,1)")
    sql("INSERT INTO cwpr_d VALUES (1,3),(1,5),(2,8),(NULL,1)")
    val query = """WITH pairs AS (SELECT f.owner, f.x, d.y FROM cwpr_f f JOIN cwpr_d d ON f.owner=d.owner),
                  |ranked AS (SELECT *, ROW_NUMBER() OVER (
                  | PARTITION BY owner ORDER BY ABS(x-y), STRUCT(*)) AS rn FROM pairs),
                  |winners AS (SELECT owner,x,y FROM ranked WHERE rn=1), p AS (SELECT current_timestamp() AS as_of)
                  |SELECT owner,x,y,p.as_of,CASE WHEN p.as_of < TIMESTAMP '2026-03-12' THEN x ELSE y END AS value
                  |FROM winners CROSS JOIN p""".stripMargin
    val hash = "491c491c491c491c491c491c491c491c"
    def create(name: String, body: String): Unit =
      EvaluationClock.withFixedClock(Instant.parse("2026-03-10T00:00:00Z")) {
        sql(
          s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
            s"REFRESH POLICY INCREMENTAL STRICT AS $body"
        ).collect()
        ()
      }
    create("cwpr_v", query)
    def refresh(day: Int): String = {
      val date = f"2026-03-$day%02d"
      val report = EvaluationClock.withFixedClock(Instant.parse(s"${date}T00:00:00Z")) {
        val receipt = sql(s"REFRESH MATERIALIZED VIEW cwpr_v EXPECT QUERY HASH '$hash' IF EXISTS").head()
        new ObjectMapper().readTree(RefreshEvidence.evidence(spark, "cwpr_v", receipt.getString(4)))
      }
      assertMvCorrect("cwpr_v", query.replace("current_timestamp()", s"TIMESTAMP '$date'"))
      val reads = report.path("maintained_reads")
      reads.size() shouldBe 1
      reads.get(0).path("shape").asText() shouldBe "joined_rank"
      reads.get(0).path("outcome").asText()
    }
    refresh(11) shouldBe "rebuilt"
    val location = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("cwpr_v")).get.location
    val root     = MaintainedReads.rootOf(spark, location)
    val conf     = spark.sessionState.newHadoopConf()
    val fs       = root.getFileSystem(conf)
    val archive  = new Path(root.getParent, "cwpr_initial_backup")
    FileUtil.copy(fs, root, fs, archive, false, conf) shouldBe true
    refresh(12) shouldBe "reused"
    sql("UPDATE cwpr_d SET y=7 WHERE y=3")
    refresh(13) shouldBe "updated"
    restartSpark(extraSparkConf)
    refresh(14) shouldBe "reused"
    sql("DELETE FROM cwpr_f WHERE x=7")
    refresh(15) shouldBe "updated"
    fs.rename(root, new Path(root.getParent, "cwpr_displaced_state")) shouldBe true
    fs.rename(archive, root) shouldBe true
    restartSpark(extraSparkConf)
    refresh(16) shouldBe "updated"
    sql("RESTORE TABLE cwpr_d TO VERSION AS OF 1")
    restartSpark(extraSparkConf)
    Set("updated", "rebuilt") should contain(refresh(17))
    intercept[AnalysisException](
      create("cwpr_refused", query.replace("PARTITION BY owner", "PARTITION BY x"))
    ).getMessage should include("CLOCK_WINDOW_LOOKUP_TOO_LARGE")
  }
}
