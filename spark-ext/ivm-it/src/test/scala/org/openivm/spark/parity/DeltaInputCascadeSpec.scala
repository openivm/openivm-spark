package org.openivm.spark.parity

import org.openivm.spark.common.StagingCatalog
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class DeltaInputCascadeSpec extends IvmParitySpecBase("delta-input-cascade") with InterceptMode {
  it("keeps a raw log subscription out of DML staging while publishing signed changes to a legacy child") {
    val src    = "dic_raw"
    val parent = "dic_parent"
    val child  = "dic_child"
    sql(s"CREATE TABLE $src (id INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1),(1),(2)")
    sql(
      s"CREATE MATERIALIZED VIEW $parent REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT id FROM $src WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    )
    sql(
      s"CREATE MATERIALIZED VIEW $child REFRESH POLICY INCREMENTAL STRICT AS SELECT id, COUNT(*) AS n FROM $parent GROUP BY id"
    )
    sql(s"DELETE FROM $src WHERE id=1")
    sql(s"INSERT INTO $src VALUES (2)")
    refreshMv(parent)
    refreshMv(child)
    assertMvCorrect(child, "SELECT * FROM VALUES (1,2L),(2,2L) AS t(id,n)")
    sql(s"INSERT OVERWRITE TABLE $src VALUES (3),(3)")
    refreshMv(parent)
    refreshMv(child)
    assertMvCorrect(child, "SELECT 3 AS id, 2L AS n")
    StagingCatalog.ledger(spark, s"default.$src") shouldBe None
  }
}
