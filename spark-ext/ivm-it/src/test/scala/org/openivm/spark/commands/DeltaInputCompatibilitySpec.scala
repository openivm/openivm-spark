package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaSourcePolicy, FeatureGate, MvCatalog, RetainedDeltaRows}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class DeltaInputCompatibilitySpec extends IvmParitySpecBase("delta-input-compatibility") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map("spark.sql.ansi.enabled" -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val exact = "WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"

  private def create(mv: String, query: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS $query").collect()

  it("evaluates an aliased filter on the final rows, not transient invalid images") {
    val raw = "dic_values"
    val mv  = "dic_counts"
    sql(s"CREATE TABLE $raw (k INT, s STRING) USING DELTA")
    def query(source: String) = s"""WITH src AS (SELECT k, CAST(s AS INT) AS x FROM $source),
      |a AS (SELECT k,count(*) n FROM src GROUP BY k),
      |p AS (SELECT k,count(*) n FROM src WHERE nullif(x,0)>0 GROUP BY k)
      |SELECT a.k,a.n,p.n AS pos FROM a LEFT JOIN p ON p.k <=> a.k""".stripMargin
    create(mv, query(s"$raw $exact"))
    sql(s"INSERT INTO $raw VALUES (1,'bad')")
    sql(s"UPDATE $raw SET s='1'")
    refreshMv(mv)
    assertMvCorrect(mv, query(raw))
    sql(s"UPDATE $raw SET s='bad'")
    sql(s"UPDATE $raw SET s='0'")
    refreshMv(mv)
    assertMvCorrect(mv, query(raw))
  }

  it("keeps the inherited owner cast above the generated guard on retained rows") {
    val raw = "dic_channels"
    val mv  = "dic_enabled"
    sql(s"CREATE TABLE $raw (k INT, s STRING, enabled BOOLEAN) USING DELTA")
    sql(s"INSERT INTO $raw VALUES (1,'bad',false),(2,'bad',NULL)")
    def query(source: String) = s"""WITH src AS (SELECT * FROM $source),
      |d AS (SELECT s,stack(2,enabled,enabled) AS keep FROM src),
      |p AS (SELECT CAST(s AS INT) id,count(*) n FROM d WHERE keep GROUP BY CAST(s AS INT)),
      |a AS (SELECT k,count(*) n FROM src GROUP BY k)
      |SELECT p.id,p.n,a.n AS total FROM p LEFT JOIN a ON p.id=a.k""".stripMargin
    create(mv, query(s"$raw WITH ('changeFeedMode'='log','skipChangeCommits'='true')"))
    sql(s"INSERT INTO $raw VALUES (1,'1',true),(2,'2',true)")
    refreshMv(mv)
    assertMvCorrect(mv, query(raw))
  }

  for (having <- Seq(true, false)) it(s"checks group predicates only on surviving keys (HAVING=$having)") {
    val raw = s"dic_keys_$having"
    val mv  = s"dic_groups_$having"
    sql(s"CREATE TABLE $raw (k STRING) USING DELTA")
    val role =
      if (having) "p AS (SELECT k,count(*) n FROM src GROUP BY k HAVING CAST(k AS INT)>0)"
      else """g AS (SELECT k,CAST(k AS INT) AS num,count(*) n FROM src GROUP BY k),
             |p AS (SELECT k,n FROM g WHERE num>0)""".stripMargin
    val join  = if (having) "a LEFT JOIN p ON p.k<=>a.k" else "p LEFT JOIN a ON a.k=p.k"
    val owner = if (having) "a.k" else "p.k"
    def query(source: String) = s"""WITH src AS (SELECT k FROM $source),
      |a AS (SELECT k,count(*) n FROM src GROUP BY k),$role
      |SELECT $owner AS k,a.n,p.n AS pos FROM $join""".stripMargin
    create(mv, query(s"$raw $exact"))
    sql(s"INSERT INTO $raw VALUES ('bad')")
    sql(s"UPDATE $raw SET k='1'")
    refreshMv(mv)
    assertMvCorrect(mv, query(raw))
    sql(s"UPDATE $raw SET k='bad'")
    sql(s"UPDATE $raw SET k='0'")
    refreshMv(mv)
    assertMvCorrect(mv, query(raw))
  }

  for (stack <- Seq(false, true)) it(s"does not move overflowing date conversions onto excluded rows (STACK=$stack)") {
    val raw   = s"dic_dates_$stack"
    val mv    = s"dic_dates_mv_$stack"
    val stamp = "TIMESTAMP '2020-01-01 00:00:00'"
    val key   = "CAST(coalesce(d,DATE '+300000-01-01') AS TIMESTAMP_LTZ)"
    sql(s"CREATE TABLE $raw (t TIMESTAMP_LTZ,d DATE,enabled BOOLEAN) USING DELTA")
    if (stack) sql(s"INSERT INTO $raw VALUES ($stamp,NULL,false),($stamp,NULL,NULL)")
    val role =
      if (stack) s"""e AS (SELECT d,stack(2,enabled,enabled) AS keep FROM src),
        |p AS (SELECT $key AS id,count(*) n FROM e WHERE keep GROUP BY $key)""".stripMargin
      else s"p AS (SELECT t AS id,count(*) n FROM src WHERE $key=t GROUP BY t)"
    def query(source: String) = s"""WITH src AS (SELECT * FROM $source),
      |a AS (SELECT t,count(*) n FROM src GROUP BY t),$role
      |SELECT a.t,a.n,p.n AS pos FROM a LEFT JOIN p ON a.t=p.id""".stripMargin
    create(mv, query(s"$raw WITH ('changeFeedMode'='cdf','skipChangeCommits'='$stack')"))
    if (stack) sql(s"INSERT INTO $raw VALUES ($stamp,DATE '2020-01-01',true)")
    else {
      sql(s"INSERT INTO $raw VALUES ($stamp,NULL,true)")
      sql(s"UPDATE $raw SET d=DATE '2020-01-01'")
    }
    refreshMv(mv)
    assertMvCorrect(mv, query(raw))
  }

  it("keeps retained CDF appends compatible with previously decoded text") {
    val raw = "dic_append_bytes"
    val mv  = "dic_append_counts"
    sql(s"CREATE TABLE $raw (k INT,s STRING) USING DELTA")
    create(
      mv,
      s"""WITH src AS (SELECT * FROM $raw WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')),
      |a AS (SELECT k,count(*) n FROM src GROUP BY k),
      |p AS (SELECT k,count(DISTINCT hex(s)) n FROM src GROUP BY k)
      |SELECT a.k,a.n,p.n AS variants FROM a LEFT JOIN p ON a.k=p.k""".stripMargin
    )
    // A legacy CDF append of X'80' persisted the UTF-8 replacement character.
    sql(s"INSERT INTO $raw VALUES (7,CAST(X'EFBFBD' AS STRING))")
    refreshMv(mv)
    sql(s"INSERT INTO $raw VALUES (7,CAST(X'80' AS STRING))")
    refreshMv(mv)
    assertMvCorrect(mv, "SELECT 7 AS k,2L AS n,1L AS variants")
  }

  private def removeDecoder(mv: String): Unit = {
    val json = new ObjectMapper()
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get
    val key  = DeltaSourcePolicy.Property
    val cut  = json.readValue(meta.properties(key), classOf[ObjectNode])
    cut.remove("cdf_text_decoder")
    MvCatalog.updateProperties(spark, meta.name, meta.properties.updated(key, json.writeValueAsString(cut)))
  }

  for (op <- Seq("update", "delete")) it(s"rejects an unversioned text retraction before $op advances the cut") {
    val raw   = s"dic_raw_$op"
    val mv    = s"dic_hex_$op"
    val query = s"SELECT id,hex(s) AS h FROM $raw"
    sql(s"CREATE TABLE $raw (id INT, s STRING) USING DELTA")
    create(mv, s"$query $exact")
    sql(s"INSERT INTO $raw VALUES (7,CAST(X'80' AS STRING))")
    refreshMv(mv)
    assertMvCorrect(mv, query)
    val id       = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    val original = MvCatalog.lookup(spark, id).get
    val name     = MvCommandHelper.metaName(original.name)
    def progress = {
      val meta = MvCatalog.lookup(spark, id).get
      (
        mvDataVersion(mv),
        meta.lastVersion,
        meta.properties,
        CdfWatermarkCatalog.getAll(spark, name, meta.sourceTables),
        RetainedDeltaRows.pending(spark, name)
      )
    }
    removeDecoder(mv)
    if (op == "update") sql(s"UPDATE $raw SET s='A'") else sql(s"DELETE FROM $raw WHERE id=7")
    val before = progress
    intercept[IllegalArgumentException](refreshMv(mv)).getMessage should include("CDF text decoder")
    progress shouldBe before
    assertMvCorrect(mv, "SELECT 7 AS id,'80' AS h")
    MvCatalog.updateProperties(spark, original.name, original.properties)
    refreshMv(mv)
    assertMvCorrect(mv, query)
  }

  it("allows an older CDF cut when the projection never reads the text column") {
    sql("CREATE TABLE dic_extra (id INT, unused STRING) USING DELTA")
    create("dic_ids", s"SELECT id FROM dic_extra $exact")
    sql("INSERT INTO dic_extra VALUES (1,CAST(X'80' AS STRING)),(2,'ok')")
    refreshMv("dic_ids")
    removeDecoder("dic_ids")
    sql("DELETE FROM dic_extra WHERE id=1")
    refreshMv("dic_ids")
    assertMvCorrect("dic_ids", "SELECT id FROM dic_extra")
  }
}
