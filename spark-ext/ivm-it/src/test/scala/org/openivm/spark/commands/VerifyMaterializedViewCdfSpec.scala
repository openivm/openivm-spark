package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.functions.lit
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.CdfMode

class VerifyMaterializedViewCdfSpec extends VerifyMaterializedViewSpecBase("verify-mv-cdf") with CdfMode {

  private val json = new ObjectMapper()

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

  /** Records a copy of the evidence of refresh `refreshId`, changed by `edit`, as refresh `<refreshId>_<suffix>`. */
  private def rerecord(refreshId: String, suffix: String)(edit: ObjectNode => Unit): String = {
    val evidence = RefreshProfileCatalog
      .scanAll(spark)
      .find(row => row.refreshId == refreshId && row.stepName == RefreshEvidence.StepName)
      .getOrElse(fail(s"No evidence of refresh $refreshId"))
    val copied = s"${refreshId}_$suffix"
    val node   = json.readTree(evidence.detail).asInstanceOf[ObjectNode].put("refresh_id", copied)
    edit(node)
    RefreshProfileCatalog.record(spark, Seq(evidence.copy(refreshId = copied, detail = json.writeValueAsString(node))))
    copied
  }

  /** Retypes `column` of the view's public schema to BIGINT, as a later change to its public view would. */
  private def retypePublic(mv: String, column: String): Unit = {
    val desc = spark.sessionState.catalog.getTableMetadata(spark.sessionState.sqlParser.parseTableIdentifier(mv))
    val text = desc.viewText.getOrElse(fail(s"$mv has no public view"))
    val columns = desc.schema.fieldNames.map { name =>
      if (name.equalsIgnoreCase(column)) s"CAST(`$name` AS BIGINT) AS `$name`" else s"`$name`"
    }
    sql(s"ALTER VIEW $mv AS SELECT ${columns.mkString(", ")} FROM ($text) AS public_rows")
    ()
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
    val tied        = rerecord(failed.getAs[String]("refresh_id"), "tied")(_.put("tie_dependent", true))
    val unsupported = verify("vmv_bad", Some(tied))
    outcome(unsupported) shouldBe (("UNAVAILABLE", "TIE_DEPENDENT_SHAPE_UNSUPPORTED"))
    counts(unsupported) shouldBe ((true, 0L, 1L, "exact"))
  }

  it("refuses a recorded clock the replay cannot bind, building the answer or the tied first rows") {
    sql("CREATE TABLE vmv_clk_src (k INT, ts INT, v INT) USING DELTA")
    sql("INSERT INTO vmv_clk_src VALUES (1, 5, 20), (1, 5, 30), (2, 1, 7)")
    sql("CREATE MATERIALIZED VIEW vmv_clk AS SELECT k, ts, v FROM vmv_clk_src WHERE v > 0")
    sql(
      "CREATE MATERIALIZED VIEW vmv_clk_tie AS WITH ranked AS (" +
        "SELECT k, ts, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC) AS rn FROM vmv_clk_src) " +
        "SELECT k, ts, v FROM ranked WHERE rn = 1"
    )
    Seq("vmv_clk" -> "exact", "vmv_clk_tie" -> "tie_aware").foreach { case (mv, handling) =>
      withClue(s"$mv: ") {
        val created = verify(mv)
        outcome(created) shouldBe (("PASS", null))
        counts(created) shouldBe ((true, 0L, 0L, handling))
        // The query reads no clock, so a clock recorded for it cannot be bound into its replay.
        val clocked = rerecord(created.getAs[String]("refresh_id"), "clocked") { evidence =>
          evidence.putObject("evaluation_clock").put("micros", 1700000000000000L).put("instant", "2023-11-14T22:13:20Z")
          evidence.put("clock_binding", EvaluationClock.Bound)
        }
        val refused = verify(mv, Some(clocked))
        outcome(refused) shouldBe (("UNAVAILABLE", "CLOCK_NOT_REPLAYABLE"))
        counts(refused) shouldBe ((null, null, null, null))
        refused.getAs[String]("message") should include("Cannot bind the recorded clock")
      }
    }
  }

  it("reports schema_equal once it compared the schemas, and counts only once it compared rows") {
    sql("CREATE TABLE vmv_shape_src (k INT, v INT) USING DELTA")
    sql("INSERT INTO vmv_shape_src VALUES (1, 10), (2, 20)")
    sql("CREATE MATERIALIZED VIEW vmv_shape REFRESH POLICY FULL AS SELECT k, v FROM vmv_shape_src WHERE v > 0")
    sql("CREATE MATERIALIZED VIEW vmv_map REFRESH POLICY FULL AS SELECT k, map('v', v) AS m FROM vmv_shape_src")
    counts(verify("vmv_shape")) shouldBe ((true, 0L, 0L, "exact"))
    val uncomparable = verify("vmv_map")
    outcome(uncomparable) shouldBe (("UNAVAILABLE", "UNCOMPARABLE_COLUMN_TYPE"))
    counts(uncomparable) shouldBe ((true, null, null, null))

    // A public schema that no longer matches the query fails before any column is checked for grouping.
    Seq("vmv_shape" -> "v", "vmv_map" -> "k").foreach { case (mv, column) =>
      withClue(s"$mv: ") {
        retypePublic(mv, column)
        val mismatch = verify(mv)
        outcome(mismatch) shouldBe (("FAIL", "SCHEMA_MISMATCH"))
        counts(mismatch) shouldBe ((false, null, null, null))
      }
    }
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

  it("refuses a skipChangeCommits input that keeps a copy of its rows, which it reads rather than a Delta version") {
    sql("CREATE TABLE vmv_skip_src (id INT, g STRING) USING DELTA")
    sql("INSERT INTO vmv_skip_src VALUES (1, 'a')")
    spark.conf.set(FeatureGate.RetainedCopyEnabledKey, "true")
    try
      sql(
        "CREATE MATERIALIZED VIEW vmv_skip REFRESH POLICY INCREMENTAL STRICT AS SELECT id, g FROM vmv_skip_src " +
          "WITH ('changeFeedMode'='cdf','skipChangeCommits'='true')"
      )
    finally spark.conf.unset(FeatureGate.RetainedCopyEnabledKey)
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
