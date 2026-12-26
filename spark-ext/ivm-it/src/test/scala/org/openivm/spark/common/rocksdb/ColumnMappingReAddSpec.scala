package org.openivm.spark.common.rocksdb

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.CdfMode

class ColumnMappingReAddSpec extends ColumnMappingReAddScenarios("column-mapping-readd") with CdfMode {
  override protected def rebuildReason: String = "cdf_rebaseline"

  private val strictFragments = Seq(
    "cdf_rebaseline",
    "source_column_identity_changed",
    "columns c changed physical identity",
    "Recompute it in place with REFRESH MATERIALIZED VIEW"
  )

  it("R1 recomputes views over a column re-added with its type and refuses it under STRICT") {
    val src = "cmra_r1"
    prepare(src)
    reAdd(src)
    assertRecomputedOrRefused(src, strictFragments: _*)
    val (strict, query) = strictView(src)
    run(s"ALTER MATERIALIZED VIEW $strict SET REFRESH POLICY INCREMENTAL")
    assertRefresh(strict, query, "full_refresh_executed", Some(rebuildReason))
    assertIncrementalAfterInsert(src, views(src))
  }

  it("R2 recomputes or refuses the same way in a driver restored from state sync") {
    val src = "cmra_r2"
    prepare(src)
    reAdd(src)
    restoreFromStateSync()
    assertRecomputedOrRefused(src, strictFragments: _*)
    val (strict, query) = strictView(src)
    spark.conf.set(FeatureGate.StrictRepairEnabledKey, "true")
    try
      assertRefresh(strict, query, "correctness_repair_executed", Some("strict_repair:source_column_identity_changed"))
    finally spark.conf.unset(FeatureGate.StrictRepairEnabledKey)
    assertIncrementalAfterInsert(src, views(src))
  }

  it("R3 recomputes the AUTO views and refuses the STRICT one when the column comes back with another type") {
    val src = "cmra_r3"
    prepare(src)
    reAdd(src, "BIGINT")
    views(src).init.foreach { case (mv, query) =>
      assertRefresh(mv, query, "full_refresh_executed", Some("source_schema_changed"))
    }
    assertRefused(strictView(src)._1, "INCOMPATIBLE_VIEW_SCHEMA_CHANGE")
  }

  it("keeps maintenance and the re-add of a column no view reads incremental") {
    val src = "cmra_ok"
    mappedSource(src, "k INT, c INT, u INT")
    run(s"INSERT INTO $src VALUES (1, 100, 7)")
    run(s"INSERT INTO $src VALUES (2, 200, 8)")
    views(src).foreach { case (mv, query) => createView(mv, query, policy(mv)) }
    run(s"OPTIMIZE $src")
    run(s"ALTER TABLE $src SET TBLPROPERTIES ('note' = 'kept')")
    run(s"INSERT INTO $src VALUES (3, 300, 9)")
    views(src).foreach { case (mv, query) => assertRefresh(mv, query, "incremental_executed") }
    run(s"ALTER TABLE $src DROP COLUMN u")
    run(s"ALTER TABLE $src ADD COLUMNS (u INT)")
    run(s"INSERT INTO $src VALUES (4, 400, 10)")
    views(src).foreach { case (mv, query) => assertRefresh(mv, query, "incremental_executed") }
  }

  it("recomputes a view over a nested field that was dropped and re-added") {
    val src = "cmra_nested"
    mappedSource(src, "k INT, s STRUCT<y: INT, x: INT>")
    run(s"INSERT INTO $src VALUES (1, named_struct('y', 1, 'x', 100)), (2, named_struct('y', 2, 'x', 200))")
    val (mv, query) = (s"${src}_mv", s"SELECT k, s.x AS sx FROM $src")
    createView(mv, query)
    run(s"ALTER TABLE $src DROP COLUMN s.x")
    run(s"ALTER TABLE $src ADD COLUMNS (s.x INT)")
    assertRefresh(mv, query, "full_refresh_executed", Some(rebuildReason))
  }

  it("advances pinned source versions across a re-added column to the exact pinned rows") {
    val src = "cmra_pin"
    mappedSource(src, "k INT, c INT")
    run(s"INSERT INTO $src VALUES (1, 100), (2, 200)")
    def latest: Long = spark.sql(s"DESCRIBE HISTORY $src").selectExpr("max(version)").head().getLong(0)
    run(s"CREATE MATERIALIZED VIEW ${src}_mv AS SELECT k, c FROM $src VERSION AS OF $latest")
    reAdd(src)
    val target = latest
    run(s"ALTER MATERIALIZED VIEW ${src}_mv ADVANCE SOURCE VERSIONS ($src = $target)")
    assertMvCorrect(s"${src}_mv", s"SELECT k, c FROM $src VERSION AS OF $target")
  }
}
