package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog, RefreshSqlLogAsyncFlusher, RefreshSqlLogCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A WINDOW_PARTITION refresh replaces changed partitions by a predicate over their keys as literals: with `REPLACE
  * WHERE`, or in one commit over the files the predicate finds. Delta picks the view's files to replace, and the input
  * files to read, by statistics that record bytes that aren't valid UTF-8 as U+FFFD, so a valid non-ASCII partition
  * must still be replaced exactly (#562 row 3).
  */
class TextWindowReplaceCdfSpec extends IvmParitySpecBase("text-window-replace") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.QueryLogEnabledKey                       -> "true",
    FeatureGate.ProfileRefreshKey                        -> "true",
    "spark.databricks.delta.stats.collect"               -> "true",
    "spark.databricks.delta.dataSkipping.numIndexedCols" -> "32",
    "spark.sql.files.openCostInBytes"                    -> "1"
  )

  private def text(hex: String): String = s"CAST(X'$hex' AS STRING)"

  // One input file holding X'80' beside 'é' and 'ü': Delta records its lowest key as U+FFFD, which sorts above both.
  private val Lowest =
    s"(1, ${text("80")}, 1), (2, ${text("C3A9")}, 1), (3, ${text("C3A9")}, 2), (4, ${text("C3BC")}, 5)"

  /** Refreshes `view` and tells whether it replaced partitions by their keys. */
  private def replaced(view: String): Boolean = {
    def located = RefreshProfileCatalog
      .scanAll(spark)
      .count(s => s.stepName == "window_located_overwrite" && s.detail.contains("outcome=replaced"))
    val before = located
    RefreshSqlLogAsyncFlusher.awaitQuiescence(30000L)
    RefreshSqlLogCatalog.removeAll(spark)
    refreshMv(view)
    RefreshSqlLogAsyncFlusher.awaitQuiescence(30000L)
    located > before || sql("SHOW OPENIVM QUERY LOG").collect().map(_.getString(9)).exists(_.contains("REPLACE WHERE"))
  }

  private def windowed(prefix: String, seed: String, filter: String = ""): (String, String) = {
    sql(s"CREATE TABLE ${prefix}_src (id INT, k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO ${prefix}_src VALUES $seed")
    val query = s"SELECT id, k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v, id) AS rn FROM ${prefix}_src$filter"
    sql(s"CREATE MATERIALIZED VIEW ${prefix}_v AS $query")
    s"${prefix}_v" -> query
  }

  it("keeps the compiled program for a non-ASCII partition in a view file whose lowest key isn't valid UTF-8") {
    val (view, query) = windowed("twr_low", Lowest)
    sql(s"INSERT INTO twr_low_src VALUES (5, ${text("C3A9")}, 0)")
    replaced(view) shouldBe false
    assertMvCorrect(view, query)
  }

  it("keeps the compiled program for a 4-byte partition in a view file whose highest key isn't valid UTF-8") {
    val grin          = text("F09F9880")
    val (view, query) = windowed("twr_high", s"(1, ${text("FF")}, 1), (2, $grin, 1), (3, $grin, 2), (4, 'a', 5)")
    sql(s"INSERT INTO twr_high_src VALUES (5, $grin, 0)")
    replaced(view) shouldBe false
    assertMvCorrect(view, query)
  }

  it("replaces a non-ASCII partition read from an input file whose lowest key isn't valid UTF-8") {
    // The view leaves out X'80', so only the input's statistics hold U+FFFD.
    val (view, query) = windowed("twr_input", Lowest, " WHERE id > 1")
    sql(s"INSERT INTO twr_input_src VALUES (5, ${text("C3A9")}, 0)")
    replaced(view) shouldBe true
    assertMvCorrect(view, query)
  }

  it("replaces an ASCII partition beside a key that isn't valid UTF-8") {
    val (view, query) = windowed("twr_ascii", s"(1, ${text("80")}, 1), (2, 'k1', 1), (3, 'k1', 2)")
    sql("INSERT INTO twr_ascii_src VALUES (4, 'k1', 0)")
    replaced(view) shouldBe true
    assertMvCorrect(view, query)
  }

  it("keeps the compiled program for a partition whose key isn't valid UTF-8") {
    val (view, query) = windowed("twr_bad", s"(1, ${text("80")}, 1), (2, ${text("C3A9")}, 1), (3, ${text("C3A9")}, 2)")
    sql(s"INSERT INTO twr_bad_src VALUES (4, ${text("80")}, 0)")
    replaced(view) shouldBe false
    assertMvCorrect(view, query)
  }
}
