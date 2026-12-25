package org.openivm.spark.parity

import io.delta.tables.DeltaTable
import org.apache.spark.sql.{AnalysisException, Encoders}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.commands.MvDryCompile
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata, RefreshPolicy, RefreshTypeCode}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

/** Integration coverage for `SHOW REFRESH SQL FOR CREATE MATERIALIZED VIEW ...`
  * (#25).
  *
  * Verifies the dry run returns the incrementally-rewritten, Spark-executable
  * refresh program as a single plain-SQL row, that it never materialises the MV
  * (the user's "without doing any actual work" requirement), and that an upstream
  * MV that was only shown still resolves for a downstream SHOW in the same session.
  *
  * All table / MV names are prefixed `srs_` to avoid Delta-warehouse collisions
  * with sibling specs running in parallel forks.
  */
class ShowMaterializedViewRefreshSqlSpec extends IvmParitySpecBase("show-refresh-sql") with InterceptMode {

  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false", FeatureGate.ExplainStandInsKey -> "true")

  private def refreshSql(sqlText: String): String = {
    val rows = spark.sql(sqlText).collect()
    rows.length shouldBe 1
    rows.head.getString(0)
  }

  private def mvExists(name: String): Boolean = {
    val id = spark.sessionState.sqlParser.parseTableIdentifier(name)
    MvCatalog.lookup(spark, id).isDefined
  }

  it("checks generated routine names without resolving or executing refresh-time tables") {
    spark.udf.register("srs_registered", (value: Int) => value)
    val scratch = "CREATE OR REPLACE TEMP VIEW srs_preflight_scratch AS SELECT id FROM range(1)"
    val write   = "INSERT INTO srs_missing_target SELECT srs_registered(id), abs(id) FROM srs_preflight_scratch"
    val name    = TableIdentifier("srs_preflight_mv")
    val lateral = "SELECT gen.item FROM srs_preflight_scratch LATERAL VIEW EXPLODE(ARRAY(id)) gen AS item"
    spark.sql(lateral.replace("srs_preflight_scratch", "range(1)")).head().getLong(0) shouldBe 0L
    MvDryCompile.validateRefreshStatements(spark, name, Seq(scratch, write, lateral))
    spark.catalog.tableExists("srs_preflight_scratch") shouldBe false

    val failure = intercept[AnalysisException] {
      MvDryCompile.validateRefreshStatements(
        spark,
        name,
        Seq(scratch, "WITH nested AS (SELECT leaked_suffix(id) FROM srs_preflight_scratch) SELECT * FROM nested")
      )
    }
    failure.getMessage should include("statement 2")
    failure.getMessage should include("leaked_suffix")

    val wrongNamespace = intercept[AnalysisException] {
      MvDryCompile.validateRefreshStatements(spark, name, Seq(lateral.replace("EXPLODE", "range")))
    }
    wrongNamespace.getMessage should include("Unresolved generator range")
  }

  describe("SHOW REFRESH SQL FOR CREATE MATERIALIZED VIEW") {
    it("emits an incremental MERGE program for an AGGREGATE_GROUP view without materialising the MV") {
      sql("CREATE TABLE srs_sales (region STRING, amount INT) USING DELTA")
      sql("INSERT INTO srs_sales VALUES ('east', 10), ('west', 20)")

      val q = "SELECT region, SUM(amount) AS total FROM srs_sales GROUP BY region"
      val program =
        refreshSql(s"SHOW REFRESH SQL FOR CREATE MATERIALIZED VIEW srs_mv_agg AS $q")

      program.trim should not be empty
      program.toUpperCase should include("MERGE INTO")
      program should include("srs_mv_agg")
      program.trim should endWith(";")

      mvExists("srs_mv_agg") shouldBe false
    }

    it("emits an incremental program targeting the Top-K backing table") {
      sql("CREATE TABLE srs_topk_src (region STRING, amount INT) USING DELTA")
      sql("INSERT INTO srs_topk_src VALUES ('east', 10), ('west', 20), ('north', 30)")

      val q = "SELECT region, amount FROM srs_topk_src ORDER BY amount DESC LIMIT 2"
      val program =
        refreshSql(s"SHOW REFRESH SQL FOR CREATE MATERIALIZED VIEW srs_mv_topk AS $q")

      program.toUpperCase should include("MERGE INTO")
      program should include("srs_mv_topk__ivm_data")
      mvExists("srs_mv_topk") shouldBe false
    }

    it("does not write refresh commits for source-free literal date and integer sequences") {
      val queries = Seq(
        """WITH dates AS (
          |  SELECT EXPLODE(SEQUENCE(DATE '2025-01-01', DATE '2025-01-03', INTERVAL 1 DAY)) AS day
          |)
          |SELECT CAST(DATE_FORMAT(day, 'yyyyMMdd') AS INT) AS id FROM dates
          |UNION ALL SELECT -1""".stripMargin,
        """WITH seconds AS (SELECT EXPLODE(SEQUENCE(0, 2)) AS s)
          |SELECT s AS id FROM seconds UNION ALL SELECT -1""".stripMargin
      )
      queries.zipWithIndex.foreach { case (query, index) =>
        val name    = s"srs_constant_generator_$index"
        val program = refreshSql(s"SHOW REFRESH SQL FOR CREATE MATERIALIZED VIEW ${name}_show AS $query")
        program should include("the view has no changing inputs")
        val hash = "0123456789abcdef0123456789abcdef"
        sql(
          s"CREATE MATERIALIZED VIEW $name TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash' = '$hash') " +
            s"REFRESH POLICY INCREMENTAL STRICT AS $query"
        )
        val id   = spark.sessionState.sqlParser.parseTableIdentifier(name)
        val meta = MvCatalog.lookup(spark, id).get
        meta.refreshTypeName shouldBe RefreshTypeCode.StaticName
        val target = DeltaTable.forPath(spark, meta.location)
        val before = target.history(1).select("version").head().getLong(0)

        assertMvCorrect(name, query)
        val eligibility = sql(s"SHOW OPENIVM REFRESH ELIGIBILITY $name EXPECT QUERY HASH '$hash'").head()
        withClue(s"Guarded eligibility reason: ${eligibility.getAs[String]("reason")}") {
          eligibility.getAs[String]("status") shouldBe "eligible"
        }
        val tableId = eligibility.getAs[String]("target_table_id")
        val receipt = sql(
          s"REFRESH MATERIALIZED VIEW $name EXPECT QUERY HASH '$hash' EXPECT TABLE ID '$tableId' IF EXISTS"
        ).head()
        receipt.getAs[String]("status") shouldBe "refreshed"
        receipt.getAs[String]("outcome") shouldBe "no_pending_deltas"
        receipt.getAs[String]("target_table_id") shouldBe tableId
        receipt.getAs[String]("refresh_id") should not be empty
        target.history(1).select("version").head().getLong(0) shouldBe before
        assertMvCorrect(name, query)
      }
    }

    it("re-evaluates source-free time-zone expressions when the SQL settings change") {
      val name     = "srs_static_timezone"
      val query    = "SELECT from_unixtime(0) AS local_time"
      val key      = "spark.sql.session.timeZone"
      val original = spark.conf.get(key)
      try {
        spark.conf.set(key, "UTC")
        sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY AUTO AS $query")
        val meta = MvCatalog.lookup(spark, TableIdentifier(name)).get
        meta.refreshTypeName shouldBe RefreshTypeCode.StaticName
        spark.conf.set(key, "America/Los_Angeles")
        refreshMv(name)
        assertMvCorrect(name, query)
        val target  = DeltaTable.forPath(spark, meta.location)
        val current = target.history(1).select("version").head().getLong(0)
        refreshMv(name)
        target.history(1).select("version").head().getLong(0) shouldBe current
      } finally spark.conf.set(key, original)
    }

    it("does not classify unseeded sampling over VALUES as STATIC") {
      val query = "SELECT * FROM (VALUES (1), (2)) TABLESAMPLE (50 PERCENT) AS sampled(id)"
      intercept[AnalysisException] {
        sql(s"CREATE MATERIALIZED VIEW srs_sample_strict REFRESH POLICY INCREMENTAL STRICT AS $query")
      }.getMessage should include("MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE")
    }

    it("rebaselines a source-free Spark expression after an out-of-band write") {
      val name  = "srs_static_rebaseline"
      val query = "SELECT SHA2(code, 256) AS digest FROM VALUES ('one'), ('two') AS codes(code)"
      sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY AUTO AS $query")
      val id   = TableIdentifier(name)
      val meta = MvCatalog.lookup(spark, id).get
      meta.refreshTypeName shouldBe RefreshTypeCode.StaticName
      sql(s"INSERT OVERWRITE delta.`${meta.location}` SELECT 'stale'")
      refreshMv(name)
      assertMvCorrect(name, query)
    }

    it("emits executable full refresh SQL for a source-free calendar using the current date") {
      val name      = "srs_clock_calendar"
      val query     = "SELECT EXPLODE(SEQUENCE(CURRENT_DATE(), DATE_ADD(CURRENT_DATE(), 2), INTERVAL 1 DAY)) AS day"
      val program   = refreshSql(s"SHOW REFRESH SQL FOR CREATE MATERIALIZED VIEW ${name}_show AS $query")
      val explained = sql(s"EXPLAIN CREATE MATERIALIZED VIEW ${name}_explain AS $query").head().getString(0)
      val verdict   = spark.read.json(spark.createDataset(Seq(explained))(Encoders.STRING)).head()
      verdict.getAs[String]("refresh_type_name") shouldBe RefreshTypeCode.FullRefreshName
      verdict.getAs[String]("reason") shouldBe "no_real_delta"
      // A dry run creates no table; the program writes the view's own.
      sql(s"CREATE TABLE ${name}_show (day DATE) USING DELTA")
      sql(program.stripSuffix(";"))
      assertMvCorrect(s"${name}_show", query)

      intercept[AnalysisException] {
        sql(s"CREATE MATERIALIZED VIEW ${name}_strict REFRESH POLICY INCREMENTAL STRICT AS $query")
      }.getMessage should include("MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE")
      sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY AUTO AS $query")
      val id   = spark.sessionState.sqlParser.parseTableIdentifier(name)
      val meta = MvCatalog.lookup(spark, id).get
      meta.refreshTypeName shouldBe RefreshTypeCode.FullRefreshName
      meta.properties.get(MvMetadata.RefreshReasonKey) shouldBe Some("no_real_delta")
      refreshMv(name)
      assertMvCorrect(name, query)
    }

    it("switches a FULL source-free moving calendar to AUTO without an incremental compile") {
      val name  = "srs_transition_calendar"
      val query = "SELECT EXPLODE(SEQUENCE(CURRENT_DATE(), DATE_ADD(CURRENT_DATE(), 2), INTERVAL 1 DAY)) AS day"
      sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY FULL AS $query")
      intercept[AnalysisException] {
        sql(s"ALTER MATERIALIZED VIEW $name SET REFRESH POLICY INCREMENTAL")
      }.getMessage should include("no_real_delta")
      sql(s"ALTER MATERIALIZED VIEW $name SET REFRESH POLICY AUTO")
      val id   = spark.sessionState.sqlParser.parseTableIdentifier(name)
      val meta = MvCatalog.lookup(spark, id).get
      meta.refreshPolicy shouldBe RefreshPolicy.Auto
      meta.refreshTypeName shouldBe RefreshTypeCode.FullRefreshName
      meta.properties.get(MvMetadata.RefreshReasonKey) shouldBe Some("no_real_delta")
      refreshMv(name)
      assertMvCorrect(name, query)
    }

    it("exposes a single refresh_sql STRING output column") {
      sql("CREATE TABLE srs_schema_src (id INT) USING DELTA")
      val df =
        spark.sql("SHOW REFRESH SQL FOR CREATE MATERIALIZED VIEW srs_mv_schema AS SELECT id FROM srs_schema_src")
      df.schema.fieldNames shouldBe Array("refresh_sql")
    }

    it("resolves an upstream MV that was only shown (cold DAG)") {
      sql("CREATE TABLE srs_cold_base (k INT, v INT) USING DELTA")
      sql("INSERT INTO srs_cold_base VALUES (1, 100), (2, 200)")

      refreshSql(
        "SHOW REFRESH SQL FOR CREATE MATERIALIZED VIEW srs_cold_up AS " +
          "SELECT k, SUM(v) AS s FROM srs_cold_base GROUP BY k"
      )
      mvExists("srs_cold_up") shouldBe false

      val down =
        refreshSql("SHOW REFRESH SQL FOR CREATE MATERIALIZED VIEW srs_cold_down AS SELECT k FROM srs_cold_up")
      down.trim should not be empty
      down should include("srs_cold_down")
      mvExists("srs_cold_down") shouldBe false
    }

    // The dry program is the documented way to inspect what a REFRESH will run,
    // so it has to carry the user's snapshot pins: a REFRESH re-attaches them to
    // openivm's live-source reads, and a dry program that omits them would
    // describe a live read of a frozen relation.
    it("re-applies a user snapshot pin to the dry refresh program") {
      sql("CREATE TABLE srs_pin_src (region STRING, amount INT) USING DELTA")
      sql("INSERT INTO srs_pin_src VALUES ('east', 10), ('west', 20)")
      val pinned = spark.sql("DESCRIBE HISTORY srs_pin_src").selectExpr("max(version)").head().getLong(0)
      sql("INSERT INTO srs_pin_src VALUES ('north', 30)")

      sql("CREATE TABLE srs_pin_fact (region STRING, qty INT) USING DELTA")
      sql("INSERT INTO srs_pin_fact VALUES ('east', 1), ('west', 2)")

      val q =
        s"SELECT d.region, f.qty FROM srs_pin_src VERSION AS OF $pinned AS d " +
          "INNER JOIN srs_pin_fact AS f ON f.region = d.region"
      val program = refreshSql(s"SHOW REFRESH SQL FOR CREATE MATERIALIZED VIEW srs_mv_pin AS $q")

      program should include(s"VERSION AS OF $pinned")
      program should not include s"`srs_pin_fact` VERSION AS OF"
      mvExists("srs_mv_pin") shouldBe false
    }
  }
}
