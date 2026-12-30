package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaSourcePolicy, DeltaTableVersion, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class SubscriptionSchemaChangeSpec extends IvmParitySpecBase("subscription-schema-change") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")
  private val approvalKey                                    = FeatureGate.SkipAcceptSchemaChangeKey
  private val hash                                           = "5c1e0a9f3b7d4e2a8c6f1b0d9e3a7c52"

  private def refresh(view: String) = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def fixture(prefix: String, nested: Boolean): (String, String, String, String) = {
    val source = s"${prefix}_src"
    val view   = s"${prefix}_mv"
    val (narrow, wide, large) =
      if (spark.version.startsWith("3.")) ("SMALLINT", "INT", 70000L) else ("INT", "BIGINT", 3000000000L)
    val seed =
      if (nested) "SELECT * FROM VALUES (1,named_struct('a',1)), (1,named_struct('a',1)), (2,NULL) AS t(k,v)"
      else s"SELECT CAST(k AS $narrow) AS k,v FROM VALUES (1,'kept'), (1,'kept'), (2,NULL) AS t(k,v)"
    val expected =
      if (nested)
        "SELECT * FROM VALUES (1,named_struct('a',1,'extra',CAST(NULL AS STRING))), (1,named_struct('a',1,'extra',CAST(NULL AS STRING))), (2,NULL) AS t(k,v)"
      else s"SELECT CAST(k AS $wide) AS k,v FROM VALUES (1,'kept'), (1,'kept'), (2,NULL) AS t(k,v)"
    val appended =
      if (nested) "SELECT 3 AS k,named_struct('a',3,'extra','new') AS v"
      else s"SELECT CAST($large AS $wide) AS k,'new' AS v"
    spark.sql(s"CREATE TABLE $source USING DELTA AS $seed")
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS SELECT k,v FROM $source WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    ).collect()
    sql(s"DELETE FROM $source WHERE k=1")
    refresh(view)
    if (!nested) sql(s"ALTER TABLE $source SET TBLPROPERTIES ('delta.enableTypeWidening'='true')")
    spark.sql(appended).write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(source)
    (source, view, expected, appended)
  }

  private def state(view: String) = {
    val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
    (meta, mvDataVersion(view), CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables))
  }

  private def review(view: String): String = {
    val before  = state(view)
    val message = intercept[AnalysisException](refresh(view)).getMessage
    message should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
    state(view) shouldBe before
    withClue(message) { message should include(s"$approvalKey=") }
    message.split(java.util.regex.Pattern.quote(s"$approvalKey="))(1).take(64)
  }

  private def withApproval[A](digest: String)(f: => A): A = {
    spark.conf.set(approvalKey, digest)
    try f
    finally spark.conf.unset(approvalKey)
  }

  private def adopt(prefix: String, nested: Boolean): Unit = {
    val (source, view, expected, appended) = fixture(prefix, nested)
    val first                              = review(view)
    spark.sql(appended).write.format("delta").mode("append").saveAsTable(source)
    val digest = withApproval(first)(review(view))
    digest should not be first
    val before   = state(view)
    val location = mvDataLocation(view)
    val target   = DeltaLog.forTable(spark, location)
    val id       = target.update().metadata.id
    val end      = DeltaTableVersion.requireLatest(spark, source)
    if (nested) {
      val stopped = intercept[IllegalStateException] {
        CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("after schema commit")) {
          withApproval(digest)(refresh(view))
        }
      }
      stopped.getMessage shouldBe "after schema commit"
      state(view)._1 shouldBe before._1
      refresh(view)
    } else withApproval(digest)(refresh(view)).getString(5) shouldBe "incremental_executed"
    val after = state(view)
    after._2 shouldBe before._2 + 1L
    after._3 shouldBe Map(s"default.$source" -> end)
    target.update().metadata.id shouldBe id
    val entry = new ObjectMapper().readTree(after._1.properties(DeltaSourcePolicy.Property)).get("sources").get(0)
    entry.path("accepted_schema_change").path("approval").asText() shouldBe digest
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", after._2)
      .load(location)
      .selectExpr("k", "v", "_change_type")
    val inserts = spark.sql(s"SELECT k,v,'insert' AS _change_type FROM ($appended UNION ALL $appended)")
    changes.exceptAll(inserts).count() shouldBe 0L
    inserts.exceptAll(changes).count() shouldBe 0L
    assertMvCorrect(view, s"$expected UNION ALL $appended UNION ALL $appended")
    refresh(view)
    mvDataVersion(view) shouldBe after._2
    sql(s"DELETE FROM $source WHERE k=2")
    spark.sql(appended).write.format("delta").mode("append").saveAsTable(source)
    refresh(view).getString(5) shouldBe "incremental_executed"
    assertMvCorrect(view, s"$expected UNION ALL $appended UNION ALL $appended UNION ALL $appended")
  }

  it("widens a retained key for an approved append above INT_MAX on Delta 4.2 or SMALLINT_MAX on 3.2") {
    adopt("scad_key", nested = false)
  }
  it("publishes a nullable struct addition once after interruption, retaining null structs and duplicates") {
    adopt("scad_struct", nested = true)
  }
  it("leaves a projection and its cursors unchanged without approval and rejects a stale cut") {
    val (source, view, _, appended) = fixture("scad_stale", nested = true)
    val digest                      = review(view)
    spark.sql(appended).write.format("delta").mode("append").saveAsTable(source)
    withApproval(digest)(review(view)) should not be digest
    val before = state(view)
    sql(s"DELETE FROM $source WHERE k=2")
    val mixed = intercept[AnalysisException](refresh(view))
    mixed.getMessage should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
    mixed.getMessage should not include approvalKey
    state(view) shouldBe before
    assertMvCorrect(view, "SELECT * FROM VALUES (1,named_struct('a',1)), (1,named_struct('a',1)), (2,NULL) AS t(k,v)")
  }
}
