package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{CdfWatermarkCatalog, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class ExactTextExpressionCdfSpec extends IvmParitySpecBase("exact-text-expression-cdf") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey        -> "false",
    AppendOnlyProjection.EnabledKey             -> "true",
    FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true"
  )

  private val strict = "REFRESH POLICY INCREMENTAL STRICT"

  for (
    (name, body) <- Seq(
      "projection" -> "SELECT hex(k) AS h,concat(k,'!') AS label,id FROM %s",
      "group"      -> "SELECT substr(k,1,1) AS p,count(*) AS n FROM %s GROUP BY substr(k,1,1)",
      "extrema"    -> "SELECT g,min(k) AS mn,max(k) AS mx FROM %s GROUP BY g"
    )
  ) it(s"evaluates the $name on both original CDF text images") {
    val src   = s"etx_${name}_src"
    val mv    = s"etx_${name}_mv"
    val query = body.format(src)
    sql(s"CREATE TABLE $src (k STRING, id INT,g INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (CAST(X'80' AS STRING),1,1),(CAST(X'EFBFBD' AS STRING),2,1),(NULL,3,2)")
    sql(s"CREATE MATERIALIZED VIEW $mv $strict AS $query")
    def check(dml: String): Unit = {
      sql(dml)
      refreshMv(mv)
      assertMvCorrect(mv, query)
    }
    check(s"UPDATE $src SET k=CAST(X'EFBFBD' AS STRING) WHERE id=1")
    check(s"INSERT INTO $src VALUES (CAST(X'80' AS STRING),4,1),(CAST(X'F09F9880' AS STRING),5,2)")
    check(s"DELETE FROM $src WHERE id IN (2,4)")
  }

  it("proves the hidden derived grouping key as well as the visible bag of counts") {
    val src   = "etx_counts_src"
    val mv    = "etx_counts_mv"
    val query = s"SELECT count(*) AS n FROM $src GROUP BY substr(k,1,1)"
    sql(s"CREATE TABLE $src (k STRING,id INT) USING DELTA")
    sql(s"CREATE MATERIALIZED VIEW $mv $strict AS $query")
    sql(
      s"INSERT INTO $src VALUES (CAST(X'80' AS STRING),1),(CAST(X'EFBFBD' AS STRING),2),(CAST(X'EFBFBD' AS STRING),3)"
    )
    refreshMv(mv)
    val id   = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    def meta = MvCatalog.lookup(spark, id).get
    def historical(expr: String): Unit = {
      CommandLocalState.withDmlBypass {
        sql(s"UPDATE delta.`${meta.location}` SET n=$expr WHERE n<3").collect()
      }
      MvCatalog.upsert(spark, meta.copy(lastVersion = mvDataVersion(mv)))
    }
    historical("n")
    sql(s"INSERT INTO $src VALUES ('x',4),('x',5),('x',6)")
    refreshMv(mv)
    historical("3-n")
    assertMvCorrect(mv, query)
    val before = meta
    sql(s"DELETE FROM $src WHERE id=1")
    intercept[AnalysisException](refreshMv(mv)).getMessage should include("historical CDF text cut")
    meta shouldBe before
    mvDataVersion(mv) shouldBe before.lastVersion
  }

  it("rejects an advanced ordinary hex projection with a decoded positive before progress") {
    val src = "etx_prior_src"
    val mv  = "etx_prior_mv"
    sql(s"CREATE TABLE $src (k STRING,id INT) USING DELTA")
    sql(s"CREATE MATERIALIZED VIEW $mv $strict AS SELECT hex(k) AS h,id FROM $src")
    sql(s"INSERT INTO $src VALUES (CAST(X'80' AS STRING),1)")
    refreshMv(mv)
    val id   = spark.sessionState.sqlParser.parseTableIdentifier(mv)
    def meta = MvCatalog.lookup(spark, id).get
    CommandLocalState.withDmlBypass {
      sql(s"UPDATE delta.`${meta.location}` SET h='EFBFBD' WHERE id=1").collect()
    }
    MvCatalog.upsert(spark, meta.copy(lastVersion = mvDataVersion(mv)))
    def progress = (
      meta,
      mvDataVersion(mv),
      CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(meta.name), meta.sourceTables)
    )
    val before = progress
    sql(s"DELETE FROM $src WHERE id=1")
    intercept[AnalysisException](refreshMv(mv)).getMessage should include("historical CDF text cut")
    progress shouldBe before
    assertMvCorrect(mv, "SELECT 'EFBFBD' AS h,1 AS id")
  }
}
