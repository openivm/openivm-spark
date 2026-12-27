package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A unique key over text compares the text as bytes, so `CAST(X'80' AS STRING)` and the U+FFFD it decodes to are
  * different values. A refresh that counts only the keys it wrote still finds every stored row that repeats one: it
  * narrows the files it reads neither by text that isn't valid UTF-8 nor by text statistics that such text left
  * without bounds.
  */
class UniqueKeyTextBytesCdfSpec extends IvmParitySpecBase("unique-key-text-bytes") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey          -> "true",
    FeatureGate.StateSyncAsyncEnabledKey   -> "false",
    "spark.databricks.delta.stats.collect" -> "true"
  )

  private val hash      = "0123456789abcdef0123456789abcdef"
  private val Violation = "MATERIALIZED_VIEW_UNIQUE_KEY_VIOLATED"

  private def text(hex: String): String = s"CAST(X'$hex' AS STRING)"

  /** A view keyed on `key` over `${prefix}_src (k STRING, n INT, id BIGINT)` of 4,000 distinct ASCII keys and the row
    * `extra`, refreshed once so that a check records the rows its refreshes start from.
    */
  private def keyed(prefix: String, extra: String, key: String*): Unit = {
    sql(s"CREATE TABLE ${prefix}_src (k STRING, n INT, id BIGINT) USING DELTA")
    sql(
      s"INSERT INTO ${prefix}_src SELECT CONCAT('k', LPAD(CAST(id AS STRING), 5, '0')), CAST(id % 50 AS INT), id " +
        "FROM range(1, 4001)" + (if (extra.isEmpty) "" else s" UNION ALL SELECT $extra")
    )
    val declared = key.map(column => "\"" + column + "\"").mkString("'openivm.contract.uniqueKey'='[", ",", "]'")
    sql(
      s"CREATE MATERIALIZED VIEW ${prefix}_v TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash', " +
        s"$declared) REFRESH POLICY INCREMENTAL STRICT AS SELECT k, n, id FROM ${prefix}_src"
    )
    append(prefix, "('k04001', 1, 4001)") shouldBe "full"
  }

  /** Refreshes `view` and returns the scope of its key check. */
  private def refresh(view: String): String = {
    val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    receipt.getAs[String]("outcome") shouldBe "incremental_executed"
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.refreshId == receipt.getAs[String]("refresh_id"))
      .find(_.stepName == "unique_key_check")
      .map(_.detail.stripPrefix("scope="))
      .getOrElse(fail(s"$view recorded no unique key check"))
  }

  /** Appends `rows` to `${prefix}_src` and refreshes its view, returning the scope of the key check. */
  private def append(prefix: String, rows: String): String = {
    sql(s"INSERT INTO ${prefix}_src VALUES $rows")
    refresh(s"${prefix}_v")
  }

  /** The view's cursors and its rows, with `k` as its bytes. */
  private def published(view: String): (Long, String, Seq[String]) = {
    val name = spark.sessionState.sqlParser.parseTableIdentifier(view)
    val meta = MvCatalog.lookupStored(spark, name).getOrElse(fail(s"$view is not registered"))
    val rows = spark
      .sql(s"SELECT concat_ws(':', hex(k), CAST(n AS STRING), CAST(id AS STRING)) FROM $view")
      .collect()
      .map(_.getString(0))
      .sorted
    (meta.lastVersion, meta.changeWatermarks.toString, rows.toSeq)
  }

  /** Appends `rows`, whose refresh must refuse a repeated key without publishing a row or moving a cursor. */
  private def refusesRepeat(prefix: String, rows: String): Unit = {
    val view   = s"${prefix}_v"
    val before = published(view)
    sql(s"INSERT INTO ${prefix}_src VALUES $rows")
    intercept[AnalysisException](refresh(view)).getMessage should include(Violation)
    published(view) shouldBe before
  }

  it("refuses a written key whose bytes, which aren't valid UTF-8, repeat a stored key") {
    keyed("ukt_a", s"${text("80")}, 7, 900001", "k")
    refusesRepeat("ukt_a", s"(${text("80")}, 8, 900002)")
    sql("DELETE FROM ukt_a_src WHERE id = 900002")
    append("ukt_a", "('k04002', 2, 4002)") should startWith("written;")
    assertMvCorrect("ukt_a_v", "SELECT k, n, id FROM ukt_a_src")
  }

  it("refuses two written rows whose keys are the same bytes that aren't valid UTF-8") {
    keyed("ukt_b", "", "k")
    refusesRepeat("ukt_b", s"(${text("80")}, 1, 900001), (${text("80")}, 2, 900002)")
  }

  it("publishes a written U+FFFD beside the stored bytes that decode to it") {
    keyed("ukt_c", s"${text("80")}, 7, 900001", "k")
    append("ukt_c", s"(${text("EFBFBD")}, 7, 900002)") shouldBe "written;files=1;rows=1"
    spark.sql("SELECT hex(k) FROM ukt_c_v WHERE id > 900000").collect().map(_.getString(0)).sorted shouldBe
      Array("80", "EFBFBD")
    assertMvCorrect("ukt_c_v", "SELECT k, n, id FROM ukt_c_src")
  }

  it("refuses a two-column key whose text isn't valid UTF-8 and whose number matches a stored row") {
    keyed("ukt_d", s"${text("80")}, 7, 900001", "k", "n")
    refusesRepeat("ukt_d", s"(${text("80")}, 7, 900002)")
  }

  // Delta records a file's lowest and highest text as JSON, which turns X'80' and X'FF' into U+FFFD: a file of X'80'
  // and U+00E9 records a lowest value above U+00E9, and one of U+1F600 and X'FF' a highest value below U+1F600.
  it("refuses a valid key that repeats one stored in a file whose lowest key isn't valid UTF-8") {
    keyed("ukt_e", "", "k")
    append("ukt_e", s"(${text("80")}, 1, 900001), (${text("C3A9")}, 2, 900002)") shouldBe "written;files=1;rows=2"
    refusesRepeat("ukt_e", s"(${text("C3A9")}, 3, 900003)")
  }

  it("refuses a valid key that repeats one stored in a file whose highest key isn't valid UTF-8") {
    keyed("ukt_f", "", "k")
    append("ukt_f", s"(${text("F09F9880")}, 1, 900001), (${text("FF")}, 2, 900002)") shouldBe "written;files=1;rows=2"
    refusesRepeat("ukt_f", s"(${text("F09F9880")}, 3, 900003)")
  }
}
