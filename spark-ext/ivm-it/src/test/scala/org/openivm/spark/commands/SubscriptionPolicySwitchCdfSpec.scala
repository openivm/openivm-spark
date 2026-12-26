package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A Delta subscription switches among AUTO, INCREMENTAL and INCREMENTAL STRICT in each direction (#381). The switch
  * writes nothing, and every later refresh stays incremental and exact under the new policy. FULL and ADVANCE SOURCE
  * VERSIONS refuse with a typed reason that names the remedy, and change nothing.
  */
class SubscriptionPolicySwitchCdfSpec extends IvmParitySpecBase("subscription-policy-switch") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def expected(src: String): String = s"SELECT g, COUNT(*) AS n, SUM(x) AS s FROM $src GROUP BY g"

  /** A subscription over its own source, created under `policy`, or under AUTO when it is empty. */
  private def subscription(prefix: String, policy: String = ""): (String, String) = {
    val (src, mv) = (s"${prefix}_src", s"${prefix}_mv")
    sql(s"CREATE TABLE $src (id INT, g STRING, x DECIMAL(10,2)) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 'a', 1.00), (2, 'a', 2.00), (3, 'b', 3.00)")
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') $policy AS " +
        s"SELECT g, COUNT(*) AS n, SUM(x) AS s FROM $src " +
        "WITH ('changeFeedMode'='cdf','skipChangeCommits'='false') GROUP BY g"
    )
    src -> mv
  }

  private def policy(mv: String): RefreshPolicy = MvCatalog.lookup(spark, TableIdentifier(mv)).get.refreshPolicy

  private def refresh(mv: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") -> row.getAs[String]("reason")
  }

  /** Sets `target` on `mv`, then refreshes after an insert, an update and a delete: each stays incremental and exact. */
  private def switches(src: String, mv: String, target: RefreshPolicy, round: Int): Unit = {
    val version = mvDataVersion(mv)
    sql(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY ${target.sql}")
    policy(mv) shouldBe target
    mvDataVersion(mv) shouldBe version
    Seq(
      s"INSERT INTO $src VALUES (${10 * round}, 'c', $round.25)",
      s"UPDATE $src SET x = x + 1 WHERE id = 1",
      s"DELETE FROM $src WHERE id = ${10 * round}"
    ).foreach { write =>
      sql(write)
      withClue(s"${target.sql} after $write: ")(refresh(mv)._1 shouldBe "incremental_executed")
      assertMvCorrect(mv, expected(src))
    }
  }

  it("switches an AUTO subscription to INCREMENTAL and keeps it incremental and exact") {
    val (src, mv) = subscription("sps_ai")
    switches(src, mv, RefreshPolicy.Incremental, 1)
  }

  it("switches an AUTO subscription to INCREMENTAL STRICT and keeps it incremental and exact") {
    val (src, mv) = subscription("sps_as")
    switches(src, mv, RefreshPolicy.IncrementalStrict, 1)
  }

  it("switches INCREMENTAL STRICT and INCREMENTAL subscriptions back to AUTO, to each other and back again") {
    val (strictSrc, strict) = subscription("sps_sa", "REFRESH POLICY INCREMENTAL STRICT")
    switches(strictSrc, strict, RefreshPolicy.Auto, 1)
    switches(strictSrc, strict, RefreshPolicy.IncrementalStrict, 2)
    val (src, mv) = subscription("sps_ia", "REFRESH POLICY INCREMENTAL")
    switches(src, mv, RefreshPolicy.Auto, 1)
    switches(src, mv, RefreshPolicy.IncrementalStrict, 2)
    switches(src, mv, RefreshPolicy.Incremental, 3)
  }

  it("refuses FULL, REFRESH ... FULL and ADVANCE SOURCE VERSIONS with a typed reason that names the remedy") {
    val (src, mv) = subscription("sps_full", "REFRESH POLICY INCREMENTAL STRICT")
    val version   = mvDataVersion(mv)
    val full      = intercept[AnalysisException](sql(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY FULL"))
    Seq(
      RefreshPolicyTransition.SubscriptionErrorClass,
      s"$mv` SET REFRESH POLICY AUTO",
      "REFRESH POLICY FULL and no WITH options"
    ).foreach(text => full.getMessage should include(text))
    // REFRESH ... FULL sets no policy, so its refusal names only DROP and CREATE.
    val recompute = intercept[AnalysisException](sql(s"REFRESH MATERIALIZED VIEW $mv FULL"))
    Seq(RefreshPolicyTransition.SubscriptionErrorClass, s"$mv` FULL cannot recompute", s"$mv` and CREATE it again")
      .foreach(text => recompute.getMessage should include(text))
    recompute.getMessage should not include "SET REFRESH POLICY"
    val advance =
      intercept[AnalysisException](sql(s"ALTER MATERIALIZED VIEW $mv ADVANCE SOURCE VERSIONS ($src = 1)"))
    Seq(RefreshPolicyTransition.SubscriptionErrorClass, "VERSION AS OF", "REFRESH MATERIALIZED VIEW", s"$mv`")
      .foreach(text => advance.getMessage should include(text))
    policy(mv) shouldBe RefreshPolicy.IncrementalStrict
    mvDataVersion(mv) shouldBe version
    assertMvCorrect(mv, expected(src))
    sql(s"INSERT INTO $src VALUES (9, 'z', 9.00)")
    refresh(mv)._1 shouldBe "incremental_executed"
    assertMvCorrect(mv, expected(src))
  }
}
