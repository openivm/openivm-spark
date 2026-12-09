package org.openivm.spark.parity

import org.openivm.spark.common.{
  DeltaCommitClassifier,
  FeatureGate,
  MvCatalog,
  RefreshProfileCatalog,
  StagingCatalog,
  StagingDelta
}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.TableIdentifier

import java.sql.Timestamp
import java.util.UUID

class RuntimeEmptyDeltaSkipSpec extends IvmParitySpecBase("runtime-empty-delta-skip") with InterceptMode {

  override protected def extraSparkConf: Map[String, String] =
    Map(
      FeatureGate.RuntimeEmptyDeltaSkipEnabledKey       -> "true",
      FeatureGate.ProfileRefreshKey                     -> "true",
      "spark.openivm.refresh.stagedRowPresence.enabled" -> "true",
      "spark.databricks.delta.stats.collect"            -> "true"
    )

  describe("runtime empty-delta refresh skip") {
    it("consumes an actually empty staging batch without writing a new MV version") {
      sql("CREATE TABLE IF NOT EXISTS rteds_users(id INT, name STRING) USING DELTA")
      sql("INSERT INTO rteds_users VALUES (1, 'Alice'), (2, 'Bob')")
      sql("CREATE MATERIALIZED VIEW rteds_mv AS SELECT id, name FROM rteds_users")

      val meta = MvCatalog
        .lookup(spark, TableIdentifier("rteds_mv"))
        .getOrElse(fail("rteds_mv metadata missing"))
      val source          = meta.sourceTables.head
      val beforeRows      = mvRows()
      val beforeMvVersion = DeltaCommitClassifier.latestVersion(spark, meta.location)

      recordEmptyStage(source, evolved = false)
      StagingCatalog.collectFor(spark, "rteds_mv", Seq(source)).nonEmpty shouldBe true

      refreshMv("rteds_mv")

      mvRows() shouldBe beforeRows
      assertMvCorrect("rteds_mv", "SELECT id, name FROM rteds_users")
      DeltaCommitClassifier.latestVersion(spark, meta.location) shouldBe beforeMvVersion
      StagingCatalog.collectFor(spark, "rteds_mv", Seq(source)).isEmpty shouldBe true
      presenceSteps("rteds_mv") shouldBe Seq("staged_delta_row_presence")

      recordEmptyStage(source, evolved = true)
      refreshMv("rteds_mv")
      DeltaCommitClassifier.latestVersion(spark, meta.location) shouldBe beforeMvVersion
      StagingCatalog.collectFor(spark, "rteds_mv", Seq(source)).isEmpty shouldBe true
      presenceSteps("rteds_mv").toSet shouldBe Set("staged_delta_row_presence", "source_delta_presence_scan")

      sql("INSERT INTO rteds_users VALUES (3, 'Carol')")
      refreshMv("rteds_mv")
      assertMvCorrect("rteds_mv", "SELECT id, name FROM rteds_users")
    }

    it("avoids a Spark scan on an unresolved source when a later committed stage has rows") {
      sql("CREATE TABLE rteds_left (id INT) USING DELTA")
      sql("CREATE TABLE rteds_right (id INT) USING DELTA")
      sql("INSERT INTO rteds_left VALUES (1)")
      sql("INSERT INTO rteds_right VALUES (2)")
      val query = "SELECT id FROM rteds_left UNION ALL SELECT id FROM rteds_right"
      sql(s"CREATE MATERIALIZED VIEW rteds_union REFRESH POLICY INCREMENTAL STRICT AS $query")
      val sources = MvCatalog
        .lookup(spark, TableIdentifier("rteds_union"))
        .getOrElse(fail("rteds_union metadata missing"))
        .sourceTables
      sources.size shouldBe 2
      recordEmptyStage(sources.head, evolved = true)
      sql(s"INSERT INTO ${sources.last} VALUES (3)")

      refreshMv("rteds_union")
      assertMvCorrect("rteds_union", query)
      presenceSteps("rteds_union") shouldBe Seq("staged_delta_row_presence")
    }
  }

  private def recordEmptyStage(source: String, evolved: Boolean): Unit = {
    val path = s"$warehouseDir/rteds-empty-stage-${UUID.randomUUID()}"
    spark.table(source).limit(0).write.format("delta").mode("overwrite").save(path)
    if (evolved) sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('delta.appendOnly' = 'true')")
    StagingCatalog.record(
      spark,
      StagingDelta(
        baseTable = source,
        opType = StagingDelta.OpTypes.Insert,
        stagingPath = path,
        txnTs = new Timestamp(System.currentTimeMillis()),
        consumedBy = Seq.empty
      )
    )
  }

  private def presenceSteps(view: String): Seq[String] =
    RefreshProfileCatalog
      .scanAll(spark)
      .collect {
        case row
            if row.viewName.split("\\.").last == view &&
              Set("staged_delta_row_presence", "source_delta_presence_scan").contains(row.stepName) =>
          row.stepName
      }
      .toSeq

  private def mvRows(): Seq[Row] =
    spark.table("rteds_mv").select("id", "name").orderBy("id").collect().toSeq
}
