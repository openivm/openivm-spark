package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StrictOuterJoinCdfSpec extends IvmParitySpecBase("strict-outer-join") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  it("retracts null-extended copies on the first match of a later composite lookup") {
    val hash = "0123456789abcdef0123456789abcdef"
    val strict =
      s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"
    val view = "sjo_enriched"
    sql("CREATE TABLE sjo_facts (k STRING, t TIMESTAMP) USING DELTA")
    sql("INSERT INTO sjo_facts VALUES ('x','2024-01-01'),('x','2024-01-01'),('x','2024-01-02'),(NULL,'2024-01-01')")
    Seq("sjo_tags", "sjo_codes", "sjo_labels").foreach { table =>
      sql(s"CREATE TABLE $table (k STRING, t TIMESTAMP, v STRING) USING DELTA")
      sql(s"INSERT INTO $table VALUES ('x','2024-01-02','same'),(NULL,'2024-01-01','none')")
    }
    sql("INSERT INTO sjo_tags VALUES ('x','2024-01-01','a')")
    sql("INSERT INTO sjo_codes VALUES ('x','2024-01-01','b')")
    val body = """SELECT f.k, f.t, a.v AS tag, b.v AS code, c.v AS label
                 |FROM sjo_facts f
                 |LEFT JOIN sjo_tags a ON f.k=a.k AND f.t=a.t
                 |LEFT JOIN sjo_codes b ON f.k=b.k AND f.t=b.t
                 |LEFT JOIN `spark_catalog`.`default`.sjo_labels c ON f.k=c.k AND f.t=c.t""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    meta.refreshType shouldBe RefreshTypeCode.SimpleProjection
    assertMvCorrect(view, body)
    val before = mvDataVersion(view)
    sql("INSERT INTO sjo_labels VALUES ('x','2024-01-01','late')")
    val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(view, body)
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", before + 1)
      .load(mvDataLocation(view))
    changes.where("k IS NULL OR t <> TIMESTAMP '2024-01-01'").count() shouldBe 0L
    changes.where("_change_type = 'delete' AND label IS NULL").count() shouldBe 2L
    changes.where("_change_type = 'insert' AND label = 'late'").count() shouldBe 2L
  }
}
