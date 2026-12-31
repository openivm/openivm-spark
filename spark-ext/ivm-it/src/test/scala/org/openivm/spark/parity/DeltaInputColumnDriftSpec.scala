package org.openivm.spark.parity

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{CdfWatermarkCatalog, DeltaSourceChanges, DeltaTableVersion, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A Delta input subscription depends only on the input columns its view reads (#297): a comment edit, or a
  * column it does not read being added, renamed or dropped, must not wedge it.
  */
class DeltaInputColumnDriftSpec extends IvmParitySpecBase("delta-input-column-drift") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "4c2d8e1f0a3b45968778a9b0c1d2e3f4"
  private val mapped =
    "'delta.columnMapping.mode' = 'name', 'delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5'"

  private def body(source: String): String = s"SELECT k, SUM(v) AS s FROM $source GROUP BY k"

  /** A STRICT view subscribed to a documented source in `mode`, skipping change commits or not. */
  private def subscribed(prefix: String, mode: String, skip: Boolean): (String, String) = {
    val source = s"${prefix}_src"
    val view   = s"${prefix}_mv"
    sql(s"CREATE TABLE $source (id INT, k INT, v INT, note STRING) USING DELTA TBLPROPERTIES ($mapped)")
    sql(s"INSERT INTO $source VALUES (1, 1, 10, 'a'), (2, 2, 20, 'b')")
    sql(s"ALTER TABLE $source CHANGE COLUMN v COMMENT 'amount'")
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}' = '$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS SELECT k, SUM(v) AS s FROM $source " +
        s"WITH ('changeFeedMode' = '$mode', 'skipChangeCommits' = '$skip') GROUP BY k"
    ).collect()
    (source, view)
  }

  private def refreshed(view: String, source: String): Unit = {
    val outcome =
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
    outcome shouldBe "incremental_executed"
    assertMvCorrect(view, body(source))
  }

  private def survivesColumnEdits(prefix: String, mode: String, skip: Boolean): Unit = {
    val (source, view) = subscribed(prefix, mode, skip)
    sql(s"INSERT INTO $source VALUES (3, 1, 30, 'c')")
    refreshed(view, source)
    sql(s"ALTER TABLE $source CHANGE COLUMN v COMMENT 'amount in cents'")
    sql(s"INSERT INTO $source VALUES (4, 2, 40, 'd')")
    refreshed(view, source)
    sql(s"ALTER TABLE $source ADD COLUMNS (extra INT)")
    sql(s"INSERT INTO $source VALUES (5, 3, 50, 'e', 1)")
    refreshed(view, source)
    sql(s"ALTER TABLE $source RENAME COLUMN note TO memo")
    sql(s"INSERT INTO $source VALUES (6, 1, 60, 'f', 2)")
    refreshed(view, source)
    sql(s"ALTER TABLE $source DROP COLUMN extra")
    sql(s"INSERT INTO $source VALUES (7, 2, 70, 'g')")
    refreshed(view, source)
  }

  it("keeps a log subscription that skips change commits through comment and unread column edits") {
    survivesColumnEdits("dicd_log_skip", "log", skip = true)
  }

  it("keeps a log subscription through comment and unread column edits") {
    survivesColumnEdits("dicd_log", "log", skip = false)
  }

  it("keeps a change-feed subscription through comment and unread column edits") {
    survivesColumnEdits("dicd_cdf", "cdf", skip = false)
  }

  it("keeps a change-feed subscription that skips change commits through comment and unread column edits") {
    survivesColumnEdits("dicd_cdf_skip", "cdf", skip = true)
  }

  it("refuses a subscription once a column its view reads is renamed") {
    val (source, view) = subscribed("dicd_read", "log", skip = false)
    sql(s"ALTER TABLE $source RENAME COLUMN v TO amount")
    sql(s"INSERT INTO $source VALUES (3, 1, 30, 'c')")
    val failure = intercept[DeltaSourceChanges.ReadContractChange](sql(s"REFRESH MATERIALIZED VIEW $view").collect())
    failure.changes should contain("schema: renamed `v` -> `amount`")
  }

  it("names the original mapped rename on a listed input before writing, even after a later append") {
    val source = "dicd_bronze.events"
    val view   = "dicd_retained"
    val key    = FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey
    sql("CREATE DATABASE IF NOT EXISTS dicd_bronze")
    spark.sql(s"CREATE TABLE $source (k INT, v STRING, note STRING) USING DELTA TBLPROPERTIES ($mapped)")
    sql(s"INSERT INTO $source VALUES (1,'kept','x'), (2,NULL,'y')")
    val saved = spark.conf.getOption(key)
    spark.conf.set(key, "dicd_bronze")
    try sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS SELECT k,v FROM $source").collect()
    finally saved.fold(spark.conf.unset(key))(spark.conf.set(key, _))
    sql(s"CREATE MATERIALIZED VIEW dicd_reader AS SELECT k,v FROM $view")
    sql(s"DELETE FROM $source WHERE k = 1")
    sql(s"REFRESH MATERIALIZED VIEW $view").collect()
    def state = {
      val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
      (meta, mvDataVersion(view), CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables))
    }
    val before = state
    val replace =
      intercept[AnalysisException](sql(s"CREATE OR REPLACE MATERIALIZED VIEW $view AS SELECT k FROM $source"))
    replace.getMessage should (include("dicd_reader") and include("retained-only history"))
    val drop = intercept[AnalysisException](sql(s"DROP MATERIALIZED VIEW IF EXISTS $view"))
    drop.getMessage should include("OPENIVM_DROP_RESTRICTED")
    assertMvCorrect("dicd_reader", "SELECT * FROM VALUES (1,'kept'), (2,NULL) AS t(k,v)")
    sql(s"ALTER TABLE $source RENAME COLUMN note TO memo")
    sql(s"ALTER TABLE $source RENAME COLUMN v TO payload")
    val version = DeltaTableVersion.requireLatest(spark, source)
    def refused(): Unit = {
      val error = intercept[DeltaSourceChanges.ReadContractChange](sql(s"REFRESH MATERIALIZED VIEW $view").collect())
      error.subscription shouldBe Some(view -> source)
      error.getMessage should (include("dicd_reader") and include("retained-only history"))
      error.version shouldBe version
      error.changes shouldBe Seq("schema: renamed `v` -> `payload`")
      error.getMessage should include(s"ALTER MATERIALIZED VIEW $view RESUME INPUTS FROM CURRENT SNAPSHOT")
      state shouldBe before
      assertMvCorrect(view, "SELECT * FROM VALUES (1,'kept'), (2,NULL) AS t(k,v)")
    }
    refused()
    sql(s"INSERT INTO $source VALUES (3,'later','z')")
    refused()
  }

  it("names the version and field types of a projected widening and a nested addition before any write") {
    val (small, large) = if (spark.version.startsWith("3.")) ("SMALLINT", "INT") else ("INT", "BIGINT")
    def check(prefix: String, initial: String, next: String, detail: String): Unit = {
      val source   = s"${prefix}_src"
      val view     = s"${prefix}_mv"
      val original = s"SELECT 1 AS k, $initial AS payload"
      spark.sql(s"CREATE TABLE $source USING DELTA AS $original")
      sql(
        s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS SELECT k, payload FROM $source " +
          "WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
      ).collect()
      def state = {
        val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
        (meta, mvDataVersion(view), CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables))
      }
      val before = state
      if (prefix == "dicd_wide") sql(s"ALTER TABLE $source SET TBLPROPERTIES ('delta.enableTypeWidening'='true')")
      def append(k: Int): Unit = spark
        .sql(s"SELECT $k AS k, $next AS payload")
        .write
        .format("delta")
        .mode("append")
        .option("mergeSchema", "true")
        .saveAsTable(source)
      append(2)
      val version = DeltaTableVersion.requireLatest(spark, source)
      append(3)
      val error = intercept[AnalysisException](sql(s"REFRESH MATERIALIZED VIEW $view").collect())
      error.getMessage should include("INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
      error.getMessage should not include before._1.sourceSchemaFingerprint
      if (!spark.version.startsWith("3.")) error.getSqlState shouldBe "51024"
      error.getMessage should include(s"Delta input default.$source at version $version: $detail")
      state shouldBe before
      assertMvCorrect(view, original)
    }
    check("dicd_wide", s"CAST(1 AS $small)", s"CAST(70000 AS $large)", s"`payload`: $small -> $large")
    check(
      "dicd_struct",
      "named_struct('n', 1)",
      "named_struct('n', 2, 'extra', 'x')",
      "`payload`.`extra`: <absent> -> STRING"
    )
  }
}
