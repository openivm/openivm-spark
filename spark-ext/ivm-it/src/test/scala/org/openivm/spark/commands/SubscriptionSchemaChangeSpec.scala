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
  private def listed(body: => Unit): Unit = {
    val key = FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey
    sql("CREATE DATABASE IF NOT EXISTS scad_landing")
    spark.conf.set(key, "scad_landing")
    try body
    finally spark.conf.unset(key)
  }

  private def verifyAdoption(
      view: String,
      digest: String,
      cdf: String,
      expected: String,
      interrupt: Boolean = false
  ): Unit = {
    val before = state(view)
    val target = DeltaLog.forTable(spark, mvDataLocation(view))
    val id     = target.update().metadata.id
    if (interrupt) {
      val stopped = intercept[IllegalStateException] {
        CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("after union commit")) {
          withApproval(digest)(refresh(view))
        }
      }
      stopped.getMessage shouldBe "after union commit"
      state(view)._1 shouldBe before._1
      refresh(view)
    } else withApproval(digest)(refresh(view)).getString(5) shouldBe "incremental_executed"
    val after = state(view)
    after._2 shouldBe before._2 + 1L
    target.update().metadata.id shouldBe id
    after._3 shouldBe before._3.keys.map(k => k -> DeltaTableVersion.requireLatest(spark, k)).toMap
    after._1.properties(DeltaSourcePolicy.Property) should include(digest)
    val changes = spark.read
      .format("delta")
      .option("readChangeFeed", "true")
      .option("startingVersion", after._2)
      .load(mvDataLocation(view))
      .drop("_commit_version", "_commit_timestamp")
    val images = spark.sql(cdf)
    changes.exceptAll(images).count() shouldBe 0L
    images.exceptAll(changes).count() shouldBe 0L
    assertMvCorrect(view, expected)
    refresh(view)
    mvDataVersion(view) shouldBe after._2
  }

  it("adopts a widened UNION ALL branch and binds approval to the other retained branch too") {
    listed {
      val view = "scad_union_mv"
      val (narrow, wide, large) =
        if (spark.version.startsWith("3.")) ("SMALLINT", "INT", 70000L) else ("INT", "BIGINT", 3000000000L)
      val tables = Seq("scad_landing.scad_west", "scad_landing.scad_east")
      val day    = "date_format(current_date(),'yyyyMMdd')"
      tables.foreach { t =>
        sql(
          s"CREATE TABLE $t USING DELTA AS SELECT CAST(k AS $narrow) AS k, '$t' AS region, $day AS d FROM VALUES (1), (1), (2) AS t(k)"
        )
      }
      val query = tables
        .map(t =>
          s"SELECT k,region,d FROM $t WHERE d >= date_format(date_sub(current_date(), 7),'yyyyMMdd') AND region = '$t'"
        )
        .mkString(" UNION ALL ")
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
      tables.foreach(t => sql(s"DELETE FROM $t WHERE k=1"))
      refresh(view)
      sql("ALTER TABLE scad_landing.scad_west SET TBLPROPERTIES ('delta.enableTypeWidening'='true')")
      val appended = s"SELECT CAST($large AS $wide) AS k, 'scad_landing.scad_west' AS region, $day AS d"
      spark
        .sql(appended)
        .write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable("scad_landing.scad_west")
      val first = review(view)
      sql(s"INSERT INTO scad_landing.scad_east SELECT 3,'scad_landing.scad_east',$day")
      val digest = withApproval(first)(review(view))
      digest should not be first
      val expected = tables
        .map(t => s"SELECT CAST(k AS $wide) AS k,'$t' AS region,$day AS d FROM VALUES (1),(1),(2) AS t(k)")
        .mkString(" UNION ALL ") + s" UNION ALL $appended UNION ALL SELECT 3,'scad_landing.scad_east',$day"
      verifyAdoption(
        view,
        digest,
        s"SELECT *, 'insert' AS _change_type FROM ($appended UNION ALL SELECT 3,'scad_landing.scad_east',$day)",
        expected,
        interrupt = true
      )
      val published = state(view)
      val back      = java.time.Instant.now().minusSeconds(5L * 86400L)
      val refused   = intercept[Exception](EvaluationClock.withFixedClock(back)(refresh(view)))
      Iterator
        .iterate(refused: Throwable)(_.getCause)
        .takeWhile(_ != null)
        .map(_.getMessage)
        .mkString("\n") should include(RetainedFloor.ClockRegression)
      state(view) shouldBe published
      sql("DELETE FROM scad_landing.scad_west WHERE k=2")
      sql(s"INSERT INTO scad_landing.scad_east SELECT 4,'scad_landing.scad_east',$day")
      refresh(view)
      assertMvCorrect(view, expected + s" UNION ALL SELECT 4,'scad_landing.scad_east',$day")
    }
  }

  it("retains a deleted winner and publishes just the changed rank after STRUCT(*) evolves") {
    listed {
      val view  = "scad_rank_mv"
      val day   = "date_format(current_date(),'yyyyMMdd')"
      val table = "scad_landing.scad_rank_events"
      sql(
        s"CREATE TABLE $table USING DELTA AS SELECT k, $day AS yearmonthdate, pulled, named_struct('a',v) AS payload FROM VALUES (1,1,7),(2,1,5),(2,2,6) AS t(k,pulled,v)"
      )
      val query = s"""WITH ranked AS (SELECT k,yearmonthdate,payload.a AS v,
        |ROW_NUMBER() OVER(PARTITION BY k,yearmonthdate ORDER BY pulled DESC, STRUCT(*)) AS rn
        |FROM $table WHERE yearmonthdate >= date_format(date_sub(current_date(),7),'yyyyMMdd'))
        |SELECT k,yearmonthdate,v FROM ranked WHERE rn=1""".stripMargin
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
      sql(s"DELETE FROM $table WHERE k=1")
      refresh(view)
      val append = s"SELECT 2 AS k,$day AS yearmonthdate,3 AS pulled,named_struct('a',8,'extra','new') AS payload"
      spark.sql(append).write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(table)
      val expected = s"SELECT 1 AS k,$day AS yearmonthdate,7 AS v UNION ALL SELECT 2,$day,8"
      verifyAdoption(view, review(view), s"SELECT 2,$day,6,'delete' UNION ALL SELECT 2,$day,8,'insert'", expected)
      sql(s"DELETE FROM $table WHERE k=2")
      sql(s"INSERT INTO $table SELECT 3,$day,4,named_struct('a',9,'extra',NULL)")
      refresh(view)
      val next = expected + s" UNION ALL SELECT 3,$day,9"
      assertMvCorrect(view, next)
      val extra =
        s"SELECT 3 AS k,$day AS yearmonthdate,5 AS pulled,named_struct('a',10,'extra','ok') AS payload,'tag' AS tie"
      spark.sql(extra).write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable(table)
      verifyAdoption(
        view,
        review(view),
        s"SELECT 3,$day,9,'delete' UNION ALL SELECT 3,$day,10,'insert'",
        expected + s" UNION ALL SELECT 3,$day,10"
      )
    }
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
