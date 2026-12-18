package org.openivm.spark.commands

import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  RefreshProfileCatalog,
  RefreshTypeCode
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class StrictOuterJoinCdfSpec extends IvmParitySpecBase("strict-outer-join") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false", FeatureGate.ProfileRefreshKey -> "true")

  private val hash = "0123456789abcdef0123456789abcdef"
  private val strict =
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT"

  private def guarded(view: String) =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  it("retracts and restores null-extended copies on a qualified composite lookup without rewriting siblings") {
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

    def changesAfter(version: Long) = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", version + 1)
      .load(mvDataLocation(view))

    def check(withdrawn: Int, selected: Int): Unit = {
      val before = mvDataVersion(view)
      val row    = guarded(view)
      row.getAs[String]("outcome") shouldBe "incremental_executed"
      row.getAs[String]("reason") shouldBe "left_join_affected_keys"
      assertMvCorrect(view, body)
      val scope = RefreshProfileCatalog
        .scanAll(spark)
        .find(s => s.refreshId == row.getAs[String]("refresh_id") && s.stepName == "left_join_execution_scope")
        .get
      scope.detail should endWith(s";selected_rows=$selected")
      mvDataVersion(view) shouldBe before + 1
      val changes = changesAfter(before)
      changes.where("k IS NULL OR t <> TIMESTAMP '2024-01-01'").count() shouldBe 0L
      changes.where("_change_type='delete'").count() shouldBe withdrawn.toLong
      changes.where("_change_type='insert'").count() shouldBe selected.toLong
    }

    sql("INSERT INTO sjo_labels VALUES ('x','2024-01-01','late')")
    check(2, 2)
    sql("INSERT INTO sjo_labels VALUES ('x','2024-01-01','late'),(NULL,'2024-01-01','ignored')")
    check(2, 4)
    sql("DELETE FROM sjo_labels WHERE v='late'")
    check(4, 2)

    // A match with a NULL payload leaves the result bag unchanged but consumes the cut.
    val version = mvDataVersion(view)
    sql("INSERT INTO sjo_labels VALUES ('x','2024-01-01',NULL)")
    guarded(view).getAs[String]("outcome") shouldBe "incremental_executed"
    guarded(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
    mvDataVersion(view) shouldBe version
    assertMvCorrect(view, body)

    sql("UPDATE sjo_facts SET k='y' WHERE k='x' AND t=TIMESTAMP '2024-01-01'")
    sql("UPDATE sjo_labels SET k='y',v='moved' WHERE v IS NULL")
    check(2, 2)

    val prior = mvDataVersion(view)
    sql("INSERT INTO sjo_facts VALUES ('x','2024-01-02')")
    guarded(view).getAs[String]("outcome") shouldBe "incremental_executed"
    assertMvCorrect(view, body)
    changesAfter(prior).select("_change_type").collect().toSeq.map(_.getString(0)) shouldBe Seq("insert")
  }

  it("refuses an ahead lookup cursor and a feed gap even when strict overwrite repair is enabled") {
    val view = "sjo_guard"
    sql("CREATE TABLE sjo_left (id INT) USING DELTA")
    sql("CREATE TABLE sjo_right (id INT, v STRING) USING DELTA")
    sql("INSERT INTO sjo_left VALUES (1),(2)")
    val body = "SELECT f.id, r.v FROM sjo_left f LEFT JOIN `default`.`sjo_right` r ON f.id=r.id"
    sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body")
    def meta  = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    def state = (mvDataVersion(view), meta.changeWatermarks, CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables))
    val source = meta.sourceTables.find(_.endsWith(".sjo_right")).get
    spark.conf.set(FeatureGate.StrictRepairEnabledKey, "true")
    try {
      sql("INSERT INTO sjo_right VALUES (1,'first')")
      CdfWatermarkCatalog.put(spark, view, source, DeltaTableVersion.requireLatest(spark, source))
      val ahead = state
      intercept[IllegalStateException](guarded(view)).getMessage should include("watermark")
      state shouldBe ahead
      CdfWatermarkCatalog.removeSources(spark, view, Seq(source))
      guarded(view).getAs[String]("outcome") shouldBe "incremental_executed"
      assertMvCorrect(view, body)

      sql("ALTER TABLE sjo_right SET TBLPROPERTIES ('delta.enableChangeDataFeed'='false')")
      sql("UPDATE sjo_right SET v='unseen'")
      sql("ALTER TABLE sjo_right SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
      val gap = state
      intercept[IllegalStateException](guarded(view)).getMessage should include("INCREMENTAL STRICT")
      state shouldBe gap
    } finally spark.conf.unset(FeatureGate.StrictRepairEnabledKey)
  }
}
