package org.openivm.spark.parity

import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class ViewDeltaNameCollisionReproSpec extends IvmParitySpecBase("view-delta-name-collision") with InterceptMode {
  it("keeps a pending cascade when dropping a different view with the same flattened name") {
    sql("CREATE DATABASE vd_a_b")
    sql("CREATE DATABASE vd_a")
    sql("CREATE TABLE vd_a_b.src(id INT, v INT) USING DELTA")
    sql("INSERT INTO vd_a_b.src VALUES (1, 10)")
    sql("CREATE MATERIALIZED VIEW vd_a_b.c AS SELECT id, v FROM vd_a_b.src")
    val downstream = "SELECT id, SUM(v) AS total FROM vd_a_b.c GROUP BY id"
    sql(s"CREATE MATERIALIZED VIEW vd_a_b.d AS $downstream")
    sql("CREATE TABLE vd_a.src2(id INT) USING DELTA")
    sql("INSERT INTO vd_a.src2 VALUES (7)")
    sql("CREATE MATERIALIZED VIEW vd_a.b_c AS SELECT id FROM vd_a.src2")

    sql("INSERT INTO vd_a_b.src VALUES (2, 20)")
    refreshMv("vd_a_b.c")
    sql("DROP MATERIALIZED VIEW vd_a.b_c")
    refreshMv("vd_a_b.d")
    assertMvCorrect("vd_a_b.d", downstream)
    sql("INSERT INTO vd_a_b.src VALUES (3, 30)")
    refreshMv("vd_a_b.c")
    refreshMv("vd_a_b.d")
    assertMvCorrect("vd_a_b.d", downstream)
  }
}
