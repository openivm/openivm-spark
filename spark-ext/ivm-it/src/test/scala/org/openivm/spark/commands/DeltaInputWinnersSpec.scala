package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class DeltaInputWinnersSpec extends IvmParitySpecBase("delta-input-winners") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false", FeatureGate.ProfileRefreshKey -> "true")

  private val options = "WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')"
  private val hash    = "0123456789abcdef0123456789abcdef"
  private def create(mv: String, query: String): Unit = {
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()
  }
  private def incremental(mv: String): Unit = {
    sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS")
      .head()
      .getString(5) shouldBe "incremental_executed"
  }

  it("ranks appended business tombstones against retained live rows through typed UNION branches") {
    val live = "diw_live"
    val tomb = "diw_tombstones"
    val mv   = "diw_current"
    Seq(live, tomb).foreach(s =>
      sql(s"CREATE TABLE $s (id STRING, zone STRING, seq STRING, payload STRING) USING DELTA")
    )
    sql(s"INSERT INTO $live VALUES (' A ','west','7','first'),('B','east','3','kept')")
    def query(l: String, t: String): String =
      s"""WITH changes AS (
         | SELECT lower(trim(id)) AS k, try_cast(seq AS DECIMAL(38,0)) AS ordinal, seq, payload, false AS removed
         | FROM $l e WHERE zone IN ('west','east') AND true
         | UNION ALL
         | SELECT lower(trim(id)), try_cast(seq AS DECIMAL(38,0)), seq, CAST(NULL AS STRING), true
         | FROM $t d WHERE zone IN ('west','east') AND true AND lower(cast(payload AS STRING))='delete'
         |), keyed AS (
         | SELECT *, sha2(to_json(named_struct('k', k), map('timeZone','UTC','ignoreNullFields','false')),256) AS key_id
         | FROM changes
         |), winners AS (
         | SELECT *, row_number() OVER(PARTITION BY key_id ORDER BY seq DESC NULLS LAST,ordinal DESC NULLS LAST,
         | removed DESC,payload DESC NULLS LAST) AS rn FROM keyed
         |) SELECT key_id,k,ordinal,payload,removed FROM winners WHERE rn=1""".stripMargin
    create(mv, query(s"$live $options", s"$tomb $options"))
    sql(s"DELETE FROM $live WHERE id='B'")
    sql(s"INSERT INTO $tomb VALUES ('a','west','8','DELETE'),('b','east','1','delete')")
    incremental(mv)
    assertMvCorrect(mv, query(s"$live VERSION AS OF 1", tomb))
    sql(s"INSERT INTO $live VALUES ('a','west','9','returned')")
    incremental(mv)
    assertMvCorrect(
      mv,
      query(s"(SELECT * FROM $live VERSION AS OF 1 UNION ALL SELECT * FROM $live WHERE seq='9')", tomb)
    )
  }

  it("retains each repeated input once and repairs independently filtered MAX_BY winners through two left joins") {
    val raw = "diw_repeated"
    val mv  = "diw_summary"
    sql(
      s"CREATE TABLE $raw (id STRING, zone STRING, reading BIGINT, version DECIMAL(38,0), link STRING, spare STRING) USING DELTA"
    )
    sql(s"INSERT INTO $raw VALUES ('A','east',4,1,'x','unused'),('B','west',NULL,1,'','unused')")
    def query(table: String): String =
      s"""WITH events AS (SELECT lower(trim(id)) AS k, reading, version,
         | cast(nullif(lower(trim(link)),'') AS STRING) AS computed_alias FROM $table WHERE zone IN ('east','west') AND true),
         | all_events AS (SELECT k, max_by(named_struct('v',version,'n',reading),named_struct('v',version,'k',k)) AS best
         | FROM events GROUP BY k),
         | positive AS (SELECT k, max_by(named_struct('v',version,'n',reading),named_struct('v',version,'k',k)) AS best
         | FROM events WHERE coalesce(reading,0)>0 GROUP BY k),
         | linked AS (SELECT k, max_by(named_struct('v',version,'link',computed_alias),
         | named_struct('priority',reading,'rank',named_struct('v',version,'k',k))) AS best
         | FROM events WHERE nullif(trim(computed_alias),'') IS NOT NULL GROUP BY k)
         | SELECT a.k,a.best.v AS version,a.best.n AS latest,p.best.n AS positive,l.best.link AS link
         | FROM all_events a LEFT JOIN positive p ON a.k=p.k LEFT JOIN linked l ON a.k=l.k""".stripMargin
    val body = query(s"$raw $options")
    val report = new ObjectMapper().readTree(
      DeltaInputPlan.explain(spark, s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $body")
    )
    val inputs = report.get("sources")
    inputs.size() shouldBe 1
    inputs.get(0).get("retained_columns").toString should not include "spare"
    inputs.get(0).get("static_filter_sql").asText() should include(" OR ")
    inputs.get(0).get("static_filter_sql").asText() should not include "computed_alias"
    inputs.get(0).get("static_filter_sql").asText() should include("trim(link)")
    create(mv, body)
    sql(s"DELETE FROM $raw WHERE id='A'")
    sql(s"INSERT INTO $raw VALUES ('a','east',0,2,NULL,'unused'),('b','west',5,3,'second','unused')")
    incremental(mv)
    assertMvCorrect(mv, query(s"(SELECT * FROM $raw VERSION AS OF 1 UNION ALL SELECT * FROM $raw WHERE version>1)"))
  }
}
