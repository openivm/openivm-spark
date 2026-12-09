package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A native program that scopes a rank-one window by both partition columns deletes with a
  * composite MERGE predicate. The single-column replace and cascade-merge rewrites must leave
  * it to the native program: rewriting it on the first column would replace whole `d` groups
  * with rows recomputed only for the changed `(d, k)` partitions.
  */
class WindowCompositeDeleteCdfSpec extends IvmParitySpecBase("window-composite-delete") with CdfMode {

  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true")

  private val viewSql =
    """SELECT d, k, ts, a FROM (
      |  SELECT d, k, ts, a, ROW_NUMBER() OVER (PARTITION BY d, k ORDER BY ts DESC, a DESC) AS rn
      |  FROM wcd_src
      |) ranked WHERE rn = 1""".stripMargin
  private val downstreamSql = "SELECT d, COUNT(*) AS n, SUM(a) AS a FROM wcd_mv GROUP BY d"

  private def steps(): Seq[(String, String)] =
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.viewName.split("\\.").last == "wcd_mv")
      .map(r => r.stepName -> r.detail)

  private def refreshBoth(): Unit = {
    RefreshProfileCatalog.removeAll(spark)
    refreshMv("wcd_mv")
    assertMvCorrect("wcd_mv", viewSql)
    val recorded = steps()
    info(recorded.collect { case ("window_recompute_scope", detail) => detail }.mkString("scope=", ",", ""))
    // Older native builds do not scope by the composite key; then only the results are checked.
    if (recorded.contains("window_recompute_scope" -> "compiled_scope=composite_key"))
      recorded.map(_._1) should not contain "window_replace_delete_skipped"
    refreshMv("wcd_downstream")
    assertMvCorrect("wcd_downstream", downstreamSql)
  }

  describe("composite WINDOW_PARTITION deletes") {
    it("keep the native program and leave untouched partitions of a changed group intact") {
      sql("CREATE TABLE wcd_src(d INT, k INT, ts INT, a INT) USING DELTA")
      sql(
        "INSERT INTO wcd_src VALUES (1, 10, 1, 100), (1, 10, 2, 101), (1, 11, 1, 102), (1, 12, 5, 103), " +
          "(2, 10, 1, 104), (2, 11, 3, 105), (2, 11, 4, 106), (3, 10, 1, 107), (NULL, 10, 1, 108)"
      )
      sql(s"CREATE MATERIALIZED VIEW wcd_mv AS $viewSql")
      sql(s"CREATE MATERIALIZED VIEW wcd_downstream AS $downstreamSql")

      // Each change touches one (d, k) partition of a group that has untouched siblings.
      sql("INSERT INTO wcd_src VALUES (1, 10, 9, 200), (NULL, 10, 7, 201)")
      refreshBoth()

      sql("DELETE FROM wcd_src WHERE d = 2 AND k = 11 AND ts = 4")
      sql("UPDATE wcd_src SET a = 300 WHERE d = 1 AND k = 11")
      refreshBoth()

      sql("DELETE FROM wcd_src WHERE d = 3")
      sql("INSERT INTO wcd_src VALUES (2, 12, 1, 400)")
      refreshBoth()
    }
  }
}
