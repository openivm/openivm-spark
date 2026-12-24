package org.openivm.spark.parity

import java.io.File

import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  RefreshTypeCode,
  SparkRefreshRewriter,
  StagingCatalog,
  StagingDelta
}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParitySpecBase}

class CreateCompilerRegressionCdfSpec extends IvmParitySpecBase("create-compiler-regression") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map("spark.sql.ansi.enabled" -> "false")

  private def createClockView(name: String, query: String, clock: String): Unit = {
    // With clock windows off, STRICT keeps refusing these views as it did before them.
    spark.conf.set(FeatureGate.ClockWindowEnabledKey, "false")
    val error =
      try
        intercept[AnalysisException] {
          sql(s"CREATE MATERIALIZED VIEW $name REFRESH POLICY INCREMENTAL STRICT AS $query")
        }
      finally spark.conf.unset(FeatureGate.ClockWindowEnabledKey)
    error.getMessage should include(s"`$name` cannot use INCREMENTAL STRICT: NONDETERMINISTIC_EXPRESSION")
    error.getMessage should include(s"$clock in the SELECT list changes the view's rows as time passes")
    sql(s"CREATE MATERIALIZED VIEW $name AS $query")
    val id = spark.sessionState.sqlParser.parseTableIdentifier(name)
    MvCatalog.lookup(spark, id).map(_.refreshType) should contain(RefreshTypeCode.FullRefresh)
    assertMvCorrect(name, query)
  }

  it("preserves dollar signs in retained columns with live and fixed month cutoffs") {
    sql("CREATE TABLE retention_months (`payload$id` STRING, region STRING, YearMonth STRING) USING DELTA")
    sql(
      "INSERT INTO retention_months VALUES ('one', 'east', '202612'), ('two', 'east', '202605'), " +
        "('missing', 'east', NULL)"
    )
    val query = "SELECT * FROM retention_months WHERE region IN ('east', 'north') AND " +
      "TO_TIMESTAMP(YEARMONTH, 'yyyyMM') BETWEEN CURRENT_DATE() - INTERVAL 180 DAYS AND CURRENT_DATE()"
    val fixed = query.replace("CURRENT_DATE()", "DATE '2026-12-10'")
    sql(s"CREATE MATERIALIZED VIEW live_retention REFRESH POLICY INCREMENTAL STRICT AS $query")
    val id = spark.sessionState.sqlParser.parseTableIdentifier("live_retention")
    MvCatalog.lookup(spark, id).map(_.refreshType) should contain(RefreshTypeCode.SimpleProjection)
    assertMvCorrect("live_retention", query)
    sql(s"CREATE MATERIALIZED VIEW fixed_retention REFRESH POLICY INCREMENTAL STRICT AS $fixed")
    spark.table("fixed_retention").columns.toSeq shouldBe Seq("payload$id", "region", "YearMonth")
    assertMvCorrect("fixed_retention", fixed)

    sql("UPDATE retention_months SET YearMonth = '202611' WHERE `payload$id` = 'two'")
    sql("DELETE FROM retention_months WHERE `payload$id` = 'one'")
    sql("INSERT INTO retention_months SELECT 'current', 'east', DATE_FORMAT(CURRENT_DATE(), 'yyyyMM')")
    refreshMv("fixed_retention")
    assertMvCorrect("fixed_retention", fixed)
    refreshMv("live_retention")
    assertMvCorrect("live_retention", query)
  }

  it("generates a calendar from changing extrema and the session date") {
    sql("CREATE TABLE calendar_input_a (date_key INT) USING DELTA")
    sql("CREATE TABLE calendar_input_b (date_key INT) USING DELTA")
    val query =
      """WITH keys AS (
        |  SELECT date_key FROM calendar_input_a UNION SELECT date_key FROM calendar_input_b
        |), bounds AS (
        |  SELECT TO_DATE(CAST(MIN(date_key) AS STRING), 'yyyyMMdd') AS first_day,
        |         TO_DATE(CAST(MAX(date_key) AS STRING), 'yyyyMMdd') AS last_day
        |  FROM keys WHERE date_key IS NOT NULL
        |), days AS (
        |  SELECT EXPLODE(SEQUENCE(
        |    LEAST(DATE_ADD(CURRENT_DATE(), -2), COALESCE(first_day, DATE_ADD(CURRENT_DATE(), -2))),
        |    GREATEST(CURRENT_DATE(), COALESCE(last_day, CURRENT_DATE())), INTERVAL 1 DAY
        |  )) AS day FROM bounds
        |)
        |SELECT day, CAST(DATE_FORMAT(day, 'yyyyMMdd') AS INT) AS date_key FROM days""".stripMargin
    val zoneKey      = "spark.sql.session.timeZone"
    val previousZone = spark.conf.get(zoneKey)
    try {
      spark.conf.set(zoneKey, "+14:00")
      createClockView("live_calendar", query, "current_date()")
      val fixedDate = sql("SELECT CURRENT_DATE()").head().getDate(0)
      val fixed     = query.replace("CURRENT_DATE()", s"DATE '$fixedDate'")
      sql(s"CREATE MATERIALIZED VIEW fixed_calendar REFRESH POLICY INCREMENTAL STRICT AS $fixed")
      assertMvCorrect("fixed_calendar", fixed)

      sql("INSERT INTO calendar_input_a SELECT CAST(DATE_FORMAT(DATE_SUB(CURRENT_DATE(), 4), 'yyyyMMdd') AS INT)")
      sql("INSERT INTO calendar_input_b SELECT CAST(DATE_FORMAT(DATE_ADD(CURRENT_DATE(), 2), 'yyyyMMdd') AS INT)")
      refreshMv("live_calendar")
      assertMvCorrect("live_calendar", query)
      refreshMv("fixed_calendar")
      assertMvCorrect("fixed_calendar", fixed)

      sql("DELETE FROM calendar_input_b")
      refreshMv("live_calendar")
      assertMvCorrect("live_calendar", query)
      refreshMv("fixed_calendar")
      assertMvCorrect("fixed_calendar", fixed)

      spark.conf.set(zoneKey, "-12:00")
      refreshMv("live_calendar")
      assertMvCorrect("live_calendar", query)
    } finally spark.conf.set(zoneKey, previousZone)
  }

  it("stores delimited refresh columns using the backing table's committed mapping") {
    val backingPath = new File(warehouseDir, "mapped-backing").getAbsolutePath
    val columns     = Seq("payload, (item)", "O'Brien; note")
    val defaults    = "spark.databricks.delta.properties.defaults.columnMapping.mode"
    val previous    = spark.conf.getOption(defaults)
    try {
      spark.conf.set(defaults, "name")
      spark.sql(
        s"CREATE TABLE delta.`$backingPath` USING DELTA AS SELECT 1 AS `${columns.head}`, 'value' AS `${columns(1)}`"
      )
      spark.conf.set(defaults, "none")

      val missing = new File(warehouseDir, "missing-backing").getAbsolutePath
      intercept[IllegalStateException] {
        DeltaTableVersion.committedColumnMappingMode(spark, missing)
      }.getMessage should include("no committed Delta version")
      val mapping = DeltaTableVersion.committedColumnMappingMode(spark, backingPath)
      val stages  = Seq("mapped-delta-stage" -> "CREATE OR REPLACE TABLE", "mapped-recompute-stage" -> "CREATE TABLE")
      stages.foreach { case (directory, create) =>
        val stagePath = new File(warehouseDir, directory).getAbsolutePath
        val stage     = s"$create delta.`$stagePath` USING DELTA AS SELECT * FROM delta.`$backingPath`"
        val mapped    = SparkRefreshRewriter.scratchDeltaCtasWithColumnMapping(stage, _ == stagePath, mapping).get
        mapped should startWith(s"$create delta.")
        spark.sql(mapped)
        val rows = spark.read.format("delta").load(stagePath)
        rows.columns.toSeq shouldBe columns
        rows.collect().toSeq shouldBe Seq(Row(1, "value"))
      }
    } finally
      previous match {
        case Some(mode) => spark.conf.set(defaults, mode)
        case None       => spark.conf.unset(defaults)
      }
  }

  it("stages INSERT values by position through commented and inferred CTE headers") {
    val insert = "INSERT INTO openivm_delta_positional_stage (a, /* target */ b)"
    val fromCte = Seq(
      "commented" -> "WITH /* stage */ incoming (b, a) AS (SELECT 1, 2)",
      "inferred"  -> "WITH incoming AS (SELECT 1 AS b, 2 AS a)",
      "intermediate" -> ("WITH p AS (SELECT 0), /* stage */ q(x, x, X_1) AS (SELECT 1, 99, 2), " +
        "incoming AS (SELECT x, X_1 FROM q)")
    ).map { case (suffix, ctes) => suffix -> s"$ctes $insert SELECT * FROM incoming" }
    val inputs = fromCte :+ ("direct" -> s"$insert SELECT 1, 2 -- source comment")
    inputs.foreach { case (suffix, input) =>
      val path = new File(warehouseDir, s"positional-stage-$suffix").getAbsolutePath
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = input,
        mvName = TableIdentifier("positional_stage"),
        mvLocation = path,
        viewLogicalName = "positional_stage",
        sourceTempViews = Map.empty,
        viewDeltaPath = path
      )
      rewritten.statements should have size 1
      spark.sql(rewritten.statements.head)
      val rows = spark.read.format("delta").load(path)
      rows.columns.toSeq shouldBe Seq("a", "b")
      rows.collect().toSeq shouldBe Seq(Row(1, 2))
    }
  }

  it("stages CTEs with distinct case-sensitive aliases") {
    val confKey  = "spark.sql.caseSensitive"
    val previous = spark.conf.get(confKey)
    val path     = new File(warehouseDir, "case-sensitive-stage").getAbsolutePath
    val compiled = "WITH q(x, X) AS (SELECT 1, 2), incoming AS (SELECT x, X FROM q) " +
      "INSERT INTO openivm_delta_case_stage (a, b) SELECT * FROM incoming"
    try {
      spark.conf.set(confKey, "true")
      val rewritten = SparkRefreshRewriter.rewrite(
        compiledSql = compiled,
        mvName = TableIdentifier("case_stage"),
        mvLocation = path,
        viewLogicalName = "case_stage",
        sourceTempViews = Map.empty,
        viewDeltaPath = path,
        caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
      )
      rewritten.statements should have size 1
      spark.sql(rewritten.statements.head)
      val rows = spark.read.format("delta").load(path)
      rows.columns.toSeq shouldBe Seq("a", "b")
      rows.collect().toSeq shouldBe Seq(Row(1, 2))
    } finally spark.conf.set(confKey, previous)
  }

  it("uses the fallback for an invalid date in a lateral generator under ANSI mode") {
    val ansiKey      = "spark.sql.ansi.enabled"
    val previousAnsi = spark.conf.get(ansiKey)
    try {
      spark.conf.set(ansiKey, "true")
      sql("CREATE TABLE lateral_dates (raw STRING, hi DATE) USING DELTA")
      sql("INSERT INTO lateral_dates VALUES ('invalid', DATE '2026-12-03'), ('2026-12-02', DATE '2026-12-04')")
      val query =
        """SELECT v.d FROM lateral_dates t
          |LATERAL VIEW EXPLODE(SEQUENCE(
          |  DATE_ADD(COALESCE(TRY_CAST(t.raw AS DATE), DATE '2026-12-01'), 1),
          |  t.hi, INTERVAL 1 DAY)) v AS d""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW lateral_calendar REFRESH POLICY INCREMENTAL STRICT AS $query")
      assertMvCorrect("lateral_calendar", query)

      sql("UPDATE lateral_dates SET hi = DATE '2026-12-05' WHERE raw = 'invalid'")
      sql("DELETE FROM lateral_dates WHERE raw = '2026-12-02'")
      refreshMv("lateral_calendar")
      assertMvCorrect("lateral_calendar", query)
    } finally spark.conf.set(ansiKey, previousAnsi)
  }

  it("compiles reused publication aggregates with filtered composite distinct keys") {
    sql("CREATE TABLE publication_rows (publisher STRING, metric STRING, region STRING, enabled BOOLEAN) USING DELTA")
    sql(
      "INSERT INTO publication_rows VALUES ('one', 'm', 'east', true), ('one', 'm', 'east', true), " +
        "('one', 'm', NULL, true), ('one', 'n', 'east', false)"
    )
    val query =
      """WITH declared AS (SELECT * FROM VALUES ('one'), ('two') AS p(publisher)),
        |summary AS (
        |  SELECT publisher, COUNT(*) AS n,
        |    COUNT(DISTINCT metric, region) FILTER (WHERE enabled) AS scopes
        |  FROM publication_rows GROUP BY publisher
        |), duplicates AS (
        |  SELECT publisher, COUNT(*) AS duplicate_keys FROM (
        |    SELECT publisher, metric, region FROM publication_rows
        |    GROUP BY publisher, metric, region HAVING COUNT(*) > 1
        |  ) grouped GROUP BY publisher
        |)
        |SELECT p.publisher, COALESCE(s.scopes, 0) AS scopes,
        |  CASE WHEN s.n IS NULL THEN 'missing' WHEN d.duplicate_keys > 0 THEN 'duplicate'
        |       WHEN CURRENT_TIMESTAMP() >= TIMESTAMP '2000-01-01 00:00:00' THEN 'ready' ELSE 'future' END AS status
        |FROM declared p LEFT JOIN summary s ON p.publisher = s.publisher
        |LEFT JOIN duplicates d ON p.publisher = d.publisher""".stripMargin
    createClockView("publication_status", query, "current_timestamp()")
    val fixed = query.replace("CURRENT_TIMESTAMP()", "TIMESTAMP '2026-12-10 12:00:00'")
    sql(s"CREATE MATERIALIZED VIEW fixed_publication_status REFRESH POLICY INCREMENTAL STRICT AS $fixed")
    assertMvCorrect("fixed_publication_status", fixed)

    sql("UPDATE publication_rows SET region = 'west' WHERE metric = 'n'")
    sql("DELETE FROM publication_rows WHERE metric = 'm' AND region IS NOT NULL")
    sql("INSERT INTO publication_rows VALUES ('two', 'n', 'west', true)")
    refreshMv("publication_status")
    assertMvCorrect("publication_status", query)
    refreshMv("fixed_publication_status")
    assertMvCorrect("fixed_publication_status", fixed)
  }
}

class MappedFullRefreshCascadeSpec extends IvmParitySpecBase("mapped-full-refresh") with InterceptMode {
  it("publishes mapped columns from a full refresh to its downstream view") {
    sql("CREATE TABLE mapped_full_source (amount INT) USING DELTA")
    sql("INSERT INTO mapped_full_source VALUES (1), (2)")
    val query = "SELECT amount AS `a,b`, CURRENT_DATE() AS day FROM mapped_full_source"
    sql(
      s"CREATE MATERIALIZED VIEW mapped_full_root TBLPROPERTIES ('delta.columnMapping.mode'='name') " +
        s"REFRESH POLICY FULL AS $query"
    )
    sql(
      "CREATE MATERIALIZED VIEW mapped_full_leaf REFRESH POLICY INCREMENTAL STRICT AS " +
        "SELECT `a,b` AS value FROM mapped_full_root"
    )

    sql("UPDATE mapped_full_source SET amount = 3 WHERE amount = 1")
    sql("DELETE FROM mapped_full_source WHERE amount = 2")
    sql("INSERT INTO mapped_full_source VALUES (4)")
    refreshMv("mapped_full_root")

    val leaf = MvCatalog
      .lookup(spark, TableIdentifier("mapped_full_leaf"))
      .getOrElse(fail("missing mapped_full_leaf"))
    val deltas = StagingCatalog
      .collectFor(spark, "mapped_full_leaf", leaf.sourceTables, leaf.sourceWatermarks)
      .filter(_.opType == StagingDelta.OpTypes.MvViewDelta)
    deltas should have size 1
    val signed = spark.read.format("delta").load(deltas.head.stagingPath)
    signed
      .selectExpr("`a,b`", "CAST(openivm_multiplicity AS BIGINT)")
      .collect()
      .toSeq
      .sortBy(_.getInt(0)) shouldBe Seq(Row(1, -1L), Row(2, -1L), Row(3, 1L), Row(4, 1L))

    refreshMv("mapped_full_leaf")
    assertMvCorrect("mapped_full_root", query)
    assertMvCorrect("mapped_full_leaf", "SELECT amount AS value FROM mapped_full_source")
  }
}
