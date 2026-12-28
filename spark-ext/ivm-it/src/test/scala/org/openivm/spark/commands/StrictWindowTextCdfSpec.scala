package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A STRICT window view repairs the partitions its changes touch, which it finds by hashing their keys. Delta's change
  * feed decodes text that isn't valid UTF-8 into U+FFFD, whose hash names another partition, so such a key's partition
  * must still be repaired (#562 row 18).
  */
class StrictWindowTextCdfSpec extends IvmParitySpecBase("strict-window-text") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.ProfileRefreshKey                        -> "true",
    "spark.databricks.delta.stats.collect"               -> "true",
    "spark.databricks.delta.dataSkipping.numIndexedCols" -> "32",
    "spark.sql.files.openCostInBytes"                    -> "1"
  )

  private def text(hex: String): String = s"CAST(X'$hex' AS STRING)"

  private val Malformed = s"(1, ${text("80")}, 1), (2, ${text("C3A9")}, 1), (3, ${text("C3A9")}, 2)"

  /** Refreshes `view` and tells whether it replaced the slices of the partitions it changed. */
  private def repaired(view: String): Boolean = {
    RefreshProfileCatalog.removeAll(spark)
    refreshMv(view)
    RefreshProfileCatalog
      .scanAll(spark)
      .exists(step => step.viewName.split("\\.").last == view && step.stepName == "clocked_slice_replace")
  }

  private def windowed(prefix: String, seed: String): (String, String) = {
    sql(s"CREATE TABLE ${prefix}_src (id INT, k STRING, v INT) USING DELTA")
    sql(s"INSERT INTO ${prefix}_src VALUES $seed")
    val query = s"SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM ${prefix}_src"
    sql(s"CREATE MATERIALIZED VIEW ${prefix}_v REFRESH POLICY INCREMENTAL STRICT AS $query")
    s"${prefix}_v" -> query
  }

  it("repairs the partition of an inserted row whose key isn't valid UTF-8") {
    val (view, query) = windowed("swt_add", Malformed)
    sql(s"INSERT INTO swt_add_src VALUES (4, ${text("80")}, 0)")
    repaired(view) shouldBe true
    assertMvCorrect(view, query)
  }

  it("repairs the partition of a deleted row whose key isn't valid UTF-8") {
    val (view, query) = windowed("swt_del", s"$Malformed, (4, ${text("80")}, 0)")
    sql("DELETE FROM swt_del_src WHERE id = 4")
    repaired(view) shouldBe true
    assertMvCorrect(view, query)
  }

  it("repairs a non-ASCII partition beside a key that isn't valid UTF-8") {
    val (view, query) = windowed("swt_low", s"$Malformed, (4, ${text("C3BC")}, 5)")
    sql(s"INSERT INTO swt_low_src VALUES (5, ${text("C3A9")}, 0)")
    repaired(view) shouldBe true
    assertMvCorrect(view, query)
  }
}
