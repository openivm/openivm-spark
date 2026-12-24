package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.functions.lit
import org.openivm.spark.common.RefreshProfileCatalog
import org.openivm.spark.parity.base.CdfMode

class VerifyMaterializedViewCdfSpec extends VerifyMaterializedViewSpecBase("verify-mv-cdf") with CdfMode {

  /** Appends a copy of the view's stored rows matching `where`, with `v` set to `value`, as the view's own commit. */
  private def corrupt(mv: String, where: String, value: Int): Unit = {
    val location = mvDataLocation(mv)
    spark.read
      .format("delta")
      .load(location)
      .where(where)
      .withColumn("v", lit(value))
      .write
      .format("delta")
      .mode("append")
      .save(location)
    acknowledgeTarget(mv)
  }

  it("passes CREATE and an incremental refresh at the source versions each recorded") {
    sql("CREATE TABLE vmv_src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO vmv_src VALUES (1, 10), (2, 20)")
    sql("CREATE MATERIALIZED VIEW vmv_agg AS SELECT k, SUM(v) AS total, COUNT(*) AS n FROM vmv_src GROUP BY k")
    val created = verify("vmv_agg")
    outcome(created) shouldBe (("PASS", null))
    created.getAs[String]("refresh_id") shouldBe RefreshEvidence.createRefreshId(spark, "vmv_agg")
    versions(created) shouldBe Map("default.vmv_src" -> 1L)
    counts(created) shouldBe ((true, 0L, 0L, "exact"))

    sql("INSERT INTO vmv_src VALUES (1, 5), (3, 30)")
    refreshMv("vmv_agg")
    val refreshed = verify("vmv_agg")
    outcome(refreshed) shouldBe (("PASS", null))
    versions(refreshed) shouldBe Map("default.vmv_src" -> 2L)
    refreshed.getAs[Long]("target_version") should be > created.getAs[Long]("target_version")
    outcome(verify("vmv_agg", Some(created.getAs[String]("refresh_id")))) shouldBe (("PASS", null))
    val unknown = verify("vmv_agg", Some("vmv_agg_unknown"))
    outcome(unknown) shouldBe (("UNAVAILABLE", "REFRESH_EVIDENCE_NOT_FOUND"))
    unknown.getAs[String]("refresh_id") shouldBe "vmv_agg_unknown"
    an[AnalysisException] should be thrownBy sql("VERIFY MATERIALIZED VIEW vmv_src").collect()
  }

  it("fails a committed version that holds a row the query does not return") {
    sql("CREATE TABLE vmv_bad_src (id INT, v INT) USING DELTA")
    sql("INSERT INTO vmv_bad_src VALUES (1, 10), (2, 20)")
    sql("CREATE MATERIALIZED VIEW vmv_bad AS SELECT id, v FROM vmv_bad_src WHERE v > 0")
    outcome(verify("vmv_bad")) shouldBe (("PASS", null))
    corrupt("vmv_bad", "id = 1", 990)
    outcome(verify("vmv_bad")) shouldBe (("UNAVAILABLE", "REFRESH_EVIDENCE_NOT_FOUND"))
    refreshMv("vmv_bad")
    val failed = verify("vmv_bad")
    outcome(failed) shouldBe (("FAIL", "ROWS_DIFFER"))
    counts(failed) shouldBe ((true, 0L, 1L, "exact"))

    // Evidence that marks the query tie-dependent turns a difference VERIFY cannot attribute into UNAVAILABLE.
    val json     = new ObjectMapper()
    val recorded = RefreshProfileCatalog.scanAll(spark).filter(_.refreshId == failed.getAs[String]("refresh_id"))
    val evidence = recorded.find(_.stepName == RefreshEvidence.StepName).getOrElse(fail("no evidence"))
    val tied     = json.readTree(evidence.detail).asInstanceOf[ObjectNode]
    tied.put("refresh_id", s"${evidence.refreshId}_tied").put("tie_dependent", true)
    RefreshProfileCatalog.record(
      spark,
      Seq(evidence.copy(refreshId = s"${evidence.refreshId}_tied", detail = json.writeValueAsString(tied)))
    )
    val unsupported = verify("vmv_bad", Some(s"${evidence.refreshId}_tied"))
    outcome(unsupported) shouldBe (("UNAVAILABLE", "TIE_DEPENDENT_SHAPE_UNSUPPORTED"))
    counts(unsupported) shouldBe ((true, 0L, 1L, "exact"))
  }

  it("compares tied latest rows on their partition and order columns") {
    sql("CREATE TABLE vmv_tie_src (k INT, ts INT, v INT) USING DELTA")
    sql("INSERT INTO vmv_tie_src VALUES (1, 4, 10), (1, 5, 20), (2, 1, 7)")
    sql(
      "CREATE MATERIALIZED VIEW vmv_tie AS WITH ranked AS (" +
        "SELECT k, ts, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) AS rn FROM vmv_tie_src) " +
        "SELECT k, ts, v FROM ranked WHERE rn = 1"
    )
    counts(verify("vmv_tie")) shouldBe ((true, 0L, 0L, "exact"))
    sql("INSERT INTO vmv_tie_src VALUES (1, 5, 30), (1, 5, 40)")
    refreshMv("vmv_tie")
    val tied = verify("vmv_tie")
    outcome(tied) shouldBe (("PASS", null))
    counts(tied) shouldBe ((true, 0L, 0L, "tie_aware"))

    corrupt("vmv_tie", "k = 1", 99)
    refreshMv("vmv_tie")
    val wrong = verify("vmv_tie")
    outcome(wrong) shouldBe (("FAIL", "ROWS_DIFFER"))
    counts(wrong) shouldBe ((true, 0L, 1L, "tie_aware"))
  }

  it("reports UNAVAILABLE once VACUUM deleted files of the recorded source version") {
    sql("CREATE TABLE vmv_vac_src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO vmv_vac_src VALUES (1, 10)")
    sql("INSERT INTO vmv_vac_src VALUES (2, 20)")
    sql("CREATE MATERIALIZED VIEW vmv_vac AS SELECT k, SUM(v) AS total FROM vmv_vac_src GROUP BY k")
    outcome(verify("vmv_vac")) shouldBe (("PASS", null))
    compactAndVacuum("vmv_vac_src")
    val vacuumed = verify("vmv_vac")
    outcome(vacuumed) shouldBe (("UNAVAILABLE", "INPUT_FILES_UNAVAILABLE"))
    versions(vacuumed) shouldBe Map("default.vmv_vac_src" -> 2L)
    counts(vacuumed) shouldBe ((null, null, null, null))
    sql("INSERT INTO vmv_vac_src VALUES (3, 30)")
    refreshMv("vmv_vac")
    outcome(verify("vmv_vac")) shouldBe (("PASS", null))
  }

  it("refuses a skipChangeCommits input, which it replays from retained rows rather than a Delta version") {
    sql("CREATE TABLE vmv_skip_src (id INT, g STRING) USING DELTA")
    sql("INSERT INTO vmv_skip_src VALUES (1, 'a')")
    sql(
      "CREATE MATERIALIZED VIEW vmv_skip REFRESH POLICY INCREMENTAL STRICT AS SELECT id, g FROM vmv_skip_src " +
        "WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')"
    )
    outcome(verify("vmv_skip")) shouldBe (("UNAVAILABLE", "INPUT_BINDING_LOGICAL"))
  }

  it("verifies a view named by its Fabric internal database") {
    val internal = FabricLakehouseCatalog.schema(spark, "vmv_fab")
    sql("CREATE TABLE vmv_fab.src (k INT, v INT) USING DELTA")
    sql("INSERT INTO vmv_fab.src VALUES (1, 10), (2, 20)")
    sql("CREATE MATERIALIZED VIEW vmv_fab.mv AS SELECT k, SUM(v) AS total FROM vmv_fab.src GROUP BY k")
    sql("INSERT INTO vmv_fab.src VALUES (1, 5)")
    refreshMv(s"$internal.mv")
    val row = verify(s"$internal.mv")
    outcome(row) shouldBe (("PASS", null))
    row.getAs[String]("target") shouldBe s"`$internal`.`mv`"
    outcome(verify("vmv_fab.mv")) shouldBe (("PASS", null))
  }
}
