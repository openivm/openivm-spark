package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class NetProjectionCdfSpec extends IvmParitySpecBase("net-projection-cdf") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey   -> "true",
    AppendOnlyProjection.EnabledKey -> "true"
  )
  it("preserves duplicate delivery counts when updates cancel after projection or remove only some copies") {
    sql("CREATE TABLE feed(id INT, k STRING, v INT) USING DELTA")
    sql("INSERT INTO feed VALUES(1, NULL, 1), (2, NULL, 1), (3, 'a', 1), (4, 'A', 1), (5, 'b', 0)")
    val policy = "REFRESH POLICY INCREMENTAL STRICT"
    val q      = "SELECT lower(k) AS label FROM feed WHERE v>0"
    sql(s"CREATE MATERIALIZED VIEW labels $policy AS $q")
    val counts = "SELECT label, COUNT(*) AS n FROM labels GROUP BY label"
    sql(s"CREATE MATERIALIZED VIEW totals $policy AS $counts")
    def check(): Unit = {
      refreshMv("labels")
      refreshMv("totals")
      assertMvCorrect("labels", q)
      assertMvCorrect("totals", counts)
    }
    sql("UPDATE feed SET k=upper(k), v=v+1 WHERE id<>5")
    check()
    sql("UPDATE feed SET k='B' WHERE id IN (1, 3)")
    sql("UPDATE feed SET v=1 WHERE id=5")
    check()
    sql("UPDATE feed SET v=0 WHERE id IN (1, 3)")
    sql("DELETE FROM feed WHERE id=2")
    check()
    sql("UPDATE feed SET k='b' WHERE id=5")
    sql("INSERT INTO feed VALUES (6, 'b', 1), (7, 'B', 1), (8, NULL, 2)")
    check()
    RefreshProfileCatalog
      .scanAll(spark)
      .count(r => r.viewName.endsWith("labels") && r.stepName == "projection_cdf_net") shouldBe 4
  }
}
