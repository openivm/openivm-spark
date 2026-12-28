package org.openivm.spark.commands

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.CdfMode

import scala.jdk.CollectionConverters._

/** VERIFY replays a skipChangeCommits input that its view reads from its snapshot as the refresh read it: that snapshot
  * at the recorded version, corrected by the generations of skipped-change compensation the refresh's cut names (#580).
  * It checks those generations before it reads them, and refuses, typed, once one is gone or changed.
  */
class VerifySkippedInputCdfSpec extends VerifyMaterializedViewSpecBase("verify-skipped-input") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = super.extraSparkConf ++ Map(
    FeatureGate.DeltaAutoCompactKey                      -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> "vsk_landing"
  )

  private val json = new ObjectMapper()

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.sql("CREATE DATABASE IF NOT EXISTS vsk_landing")
    ()
  }

  /** Creates the skip-listed input `vsk_landing.<name>` with `rows` rows and the STRICT view `<name>_mv` of `query`
    * over it, and returns the input.
    */
  private def viewOver(name: String, rows: Int)(query: String => String): String = {
    val input = s"vsk_landing.$name"
    sql(s"CREATE TABLE $input (k INT, v STRING) USING DELTA")
    sql(s"INSERT INTO $input VALUES ${(1 to rows).map(i => s"($i, 'v$i')").mkString(", ")}")
    sql(s"CREATE MATERIALIZED VIEW ${name}_mv REFRESH POLICY INCREMENTAL STRICT AS ${query(input)}").collect()
    input
  }

  /** The cut entry of the one skipping input of `view`. */
  private def entry(view: String): JsonNode = {
    val cut = json.readTree(MvCatalog.lookup(spark, TableIdentifier(view)).get.properties(DeltaSourcePolicy.Property))
    val skipping = cut.get("sources").elements().asScala.filter(_.get("skip_change_commits").asBoolean()).toVector
    skipping should have size 1
    skipping.head
  }

  /** The paths of the compensation generations the cut of `view` names, oldest first. */
  private def generations(view: String): Seq[String] = {
    val compensation = entry(view).path("compensation")
    if (compensation.isMissingNode) Nil
    else if (!compensation.has("generations")) Seq(compensation.get("path").asText())
    else compensation.get("generations").elements().asScala.map(_.get("path").asText()).toVector
  }

  private def generation(view: String): String = {
    generations(view) should have size 1
    generations(view).head
  }

  private def passes(view: String): Unit = {
    val row = verify(view)
    withClue(s"$view: ${row.getAs[String]("message")}: ") {
      outcome(row) shouldBe (("PASS", null))
      counts(row) shouldBe ((true, 0L, 0L, "exact"))
    }
  }

  it("passes a snapshot input before any skipped commit, and after skipped DELETEs in one and in layered generations") {
    val input = viewOver("vsk_plus", 8)(table => s"SELECT k, v FROM $table")
    DeltaInputs.SnapshotSources should contain(entry("vsk_plus_mv").get("accepted_source").asText())
    generations("vsk_plus_mv") shouldBe empty
    passes("vsk_plus_mv")

    // The view keeps the rows a skipped DELETE removed, which the input's snapshot no longer holds.
    sql(s"DELETE FROM $input WHERE k IN (1, 2)")
    sql(s"INSERT INTO $input VALUES (9, 'v9')")
    refreshMv("vsk_plus_mv")
    generation("vsk_plus_mv")
    passes("vsk_plus_mv")

    sql(s"DELETE FROM $input WHERE k = 3")
    sql(s"INSERT INTO $input VALUES (10, 'v10')")
    refreshMv("vsk_plus_mv")
    generations("vsk_plus_mv") should have size 2
    passes("vsk_plus_mv")
  }

  it("passes a view that never sees the rows a skipped UPDATE wrote") {
    val input = viewOver("vsk_minus", 6)(table => s"SELECT k, v FROM $table")
    sql(s"UPDATE $input SET v = 'rewritten' WHERE k IN (2, 4)")
    sql(s"INSERT INTO $input VALUES (7, 'v7')")
    refreshMv("vsk_minus_mv")
    // The compensation also takes out rows of the input's snapshot: those the UPDATE wrote.
    generation("vsk_minus_mv")
    entry("vsk_minus_mv").get("compensation").get("minus").asLong() should be > 0L
    passes("vsk_minus_mv")
  }

  it("refuses a generation that is gone, replaced by another table or changed by a commit that writes rows") {
    val input = "vsk_landing.vsk_gone"
    sql(s"CREATE TABLE $input (k INT, v STRING) USING DELTA")
    sql(s"INSERT INTO $input VALUES ${(1 to 6).map(i => s"($i, 'v$i')").mkString(", ")}")
    val views = Seq("vsk_gone_deleted", "vsk_gone_replaced", "vsk_gone_changed")
    views.foreach { view =>
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS SELECT k, v FROM $input").collect()
    }
    sql(s"DELETE FROM $input WHERE k IN (1, 2)")
    sql(s"INSERT INTO $input VALUES (7, 'v7')")
    views.foreach(refreshMv)
    views.foreach(passes)
    val paths = views.map(view => view -> generation(view)).toMap

    val fs = new Path(paths("vsk_gone_deleted")).getFileSystem(spark.sessionState.newHadoopConf())
    fs.delete(new Path(paths("vsk_gone_deleted")), true)
    val replaced = new Path(paths("vsk_gone_replaced"))
    fs.delete(replaced, true)
    DeltaLog.invalidateCache(spark, replaced)
    spark.range(1).toDF("k").write.format("delta").save(replaced.toString)
    val changed = paths("vsk_gone_changed")
    sql(s"INSERT INTO delta.`$changed` SELECT * FROM delta.`$changed` LIMIT 1")

    Seq(
      "vsk_gone_deleted"  -> None,
      "vsk_gone_replaced" -> Some("is now another table"),
      "vsk_gone_changed"  -> Some("was changed after OpenIVM wrote it")
    ).foreach { case (view, detail) =>
      withClue(s"$view: ") {
        val refused = verify(view)
        outcome(refused) shouldBe (("UNAVAILABLE", "INPUT_COMPENSATION_UNAVAILABLE"))
        counts(refused) shouldBe ((null, null, null, null))
        refused.getAs[String]("message") should include(paths(view))
        detail.foreach(expected => refused.getAs[String]("message") should include(expected))
      }
    }
  }

  it("passes a generation that OPTIMIZE compacted after the refresh wrote it") {
    // One row per file leaves OPTIMIZE files to compact. The refresh and VERIFY run under the same settings.
    spark.conf.set("spark.sql.files.maxRecordsPerFile", "1")
    try {
      val input = viewOver("vsk_opt", 6)(table => s"SELECT k, v FROM $table")
      sql(s"DELETE FROM $input WHERE k IN (1, 2, 3)")
      sql(s"INSERT INTO $input VALUES (7, 'v7')")
      refreshMv("vsk_opt_mv")
      val compacted = generation("vsk_opt_mv")
      sql(s"OPTIMIZE delta.`$compacted`").collect()
      DeltaLog.forTable(spark, compacted).update().version shouldBe 1L
      passes("vsk_opt_mv")
    } finally spark.conf.unset("spark.sql.files.maxRecordsPerFile")
  }

  it("refuses once VACUUM deleted files of the input version the refresh read") {
    val input = viewOver("vsk_vac", 6)(table => s"SELECT k, v FROM $table")
    sql(s"DELETE FROM $input WHERE k = 1")
    sql(s"INSERT INTO $input VALUES (7, 'v7')")
    refreshMv("vsk_vac_mv")
    generation("vsk_vac_mv")
    passes("vsk_vac_mv")
    compactAndVacuum(input)
    val vacuumed = verify("vsk_vac_mv")
    outcome(vacuumed) shouldBe (("UNAVAILABLE", "INPUT_FILES_UNAVAILABLE"))
    counts(vacuumed) shouldBe ((null, null, null, null))
  }
}
