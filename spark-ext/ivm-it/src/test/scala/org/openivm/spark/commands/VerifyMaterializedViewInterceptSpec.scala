package org.openivm.spark.commands

import org.openivm.spark.parity.base.InterceptMode

class VerifyMaterializedViewInterceptSpec extends VerifyMaterializedViewSpecBase("verify-mv-int") with InterceptMode {

  it("passes CREATE, an incremental refresh and a pinned policy initialization at the versions they read") {
    sql("CREATE TABLE vmi_src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO vmi_src VALUES (1, 10), (2, 20)")
    sql("CREATE MATERIALIZED VIEW vmi_agg AS SELECT k, SUM(v) AS total, COUNT(*) AS n FROM vmi_src GROUP BY k")
    val created = verify("vmi_agg")
    outcome(created) shouldBe (("PASS", null))
    versions(created) shouldBe Map("default.vmi_src" -> 1L)
    sql("INSERT INTO vmi_src VALUES (1, 5)")
    refreshMv("vmi_agg")
    val refreshed = verify("vmi_agg")
    outcome(refreshed) shouldBe (("PASS", null))
    versions(refreshed) shouldBe Map("default.vmi_src" -> 2L)

    sql("ALTER MATERIALIZED VIEW vmi_agg SET REFRESH POLICY FULL").collect()
    sql("INSERT INTO vmi_src VALUES (3, 30)")
    sql("ALTER MATERIALIZED VIEW vmi_agg SET REFRESH POLICY INCREMENTAL STRICT").collect()
    val pinned = verify("vmi_agg")
    outcome(pinned) shouldBe (("PASS", null))
    versions(pinned) shouldBe Map("default.vmi_src" -> 3L)
  }
}
