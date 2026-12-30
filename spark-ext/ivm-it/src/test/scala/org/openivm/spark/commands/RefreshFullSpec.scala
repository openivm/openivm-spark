package org.openivm.spark.commands

import org.openivm.spark.parity.base.InterceptMode

class RefreshFullSpec extends RefreshFullScenarios with InterceptMode {
  it("keeps an intercepted view's Delta inputs bound across a one-shot full and an incremental refresh") {
    val src     = "rfa_decl_intercept_src"
    val mv      = "rfa_decl_intercept_mv"
    val query   = s"SELECT g, COUNT(*) AS n FROM $src GROUP BY g"
    val declare = s"CREATE OR REFRESH MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT"
    sql(s"CREATE TABLE $src (g STRING) USING DELTA")
    sql(s"INSERT INTO $src VALUES ('a'), ('a')")
    sql(s"$declare AS $query")
    val v = mvDataVersion(mv)
    sql(s"$declare FULL AS $query")
    mvDataVersion(mv) shouldBe v + 1
    sql(s"INSERT INTO $src VALUES ('a'), ('b')")
    sql(s"$declare AS $query")
    assertMvCorrect(mv, query)
  }
}
