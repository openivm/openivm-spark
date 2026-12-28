package org.openivm.spark.parity

import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.FeatureGate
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
    an[Exception] should be thrownBy sql(s"REFRESH MATERIALIZED VIEW $view").collect()
  }
}
