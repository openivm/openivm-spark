package org.openivm.spark.commands

import org.openivm.spark.parity.base.InterceptMode

class VerifyMaterializedViewInterceptSpec extends VerifyMaterializedViewSpecBase("verify-mv-int") with InterceptMode {

  it("refuses refreshes that recorded no source version and passes a pinned policy initialization") {
    sql("CREATE TABLE vmi_src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO vmi_src VALUES (1, 10), (2, 20)")
    sql("CREATE MATERIALIZED VIEW vmi_agg AS SELECT k, SUM(v) AS total, COUNT(*) AS n FROM vmi_src GROUP BY k")
    val created = verify("vmi_agg")
    outcome(created) shouldBe (("UNAVAILABLE", "INPUT_NOT_PINNED"))
    versions(created) shouldBe Map("default.vmi_src" -> null)
    sql("INSERT INTO vmi_src VALUES (1, 5)")
    refreshMv("vmi_agg")
    outcome(verify("vmi_agg")) shouldBe (("UNAVAILABLE", "INPUT_NOT_PINNED"))

    sql("ALTER MATERIALIZED VIEW vmi_agg SET REFRESH POLICY FULL").collect()
    sql("INSERT INTO vmi_src VALUES (3, 30)")
    sql("ALTER MATERIALIZED VIEW vmi_agg SET REFRESH POLICY INCREMENTAL STRICT").collect()
    val pinned = verify("vmi_agg")
    outcome(pinned) shouldBe (("PASS", null))
    versions(pinned) shouldBe Map("default.vmi_src" -> 3L)
  }
}
