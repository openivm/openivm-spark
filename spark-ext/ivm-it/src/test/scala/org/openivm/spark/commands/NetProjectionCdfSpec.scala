package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class NetProjectionCdfSpec extends IvmParitySpecBase("net-projection-cdf") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey   -> "true",
    AppendOnlyProjection.EnabledKey -> "true"
  )
  it("reconciles all exact rows in a changed hash bucket and keeps large change sets relational") {
    sql("CREATE TABLE names(id BIGINT, a STRING, b STRING) USING DELTA")
    // xxhash64 skips NULL inputs. Only the first tuple changes.
    sql("INSERT INTO names VALUES (1,NULL,'x'), (2,'x',NULL), (3,'x',NULL), (4,NULL,NULL)")
    sql("INSERT INTO names SELECT id+10,cast(id AS STRING),'big' FROM range(150001)")
    val q = "SELECT a,b FROM names"
    sql(s"CREATE MATERIALIZED VIEW pairs REFRESH POLICY INCREMENTAL STRICT AS $q")
    def check(): Unit = {
      refreshMv("pairs")
      assertMvCorrect("pairs", q)
    }
    sql("UPDATE names SET b='y' WHERE id=1")
    check()
    sql("DELETE FROM names WHERE id BETWEEN 10 AND 10010")
    check()
    sql("DELETE FROM names WHERE id>=10")
    check()
    val steps = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.endsWith("pairs"))
    steps.count(_.stepName == "signed_projection_replace") shouldBe 2
    steps.count(_.stepName == "projection_cdf_net") shouldBe 3
  }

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
