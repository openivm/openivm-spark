package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.openivm.spark.common.{CdfWatermarkCatalog, ChangeWatermark, FeatureGate, MvCatalog, RetainedDeltaRows}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class DeltaInputMaintenanceSpec extends IvmParitySpecBase("delta-input-maintenance") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.DeltaAutoCompactKey -> "false")

  private final class Input(label: String, mode: String) {
    val src = s"dimnt_${label}_src"
    val mv  = s"dimnt_${label}_mv"
    spark.sql(s"CREATE TABLE $src (id INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='${mode == "cdf"}')")
    sql(s"INSERT INTO $src VALUES (1)")
    sql(
      s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY INCREMENTAL STRICT AS SELECT id FROM $src " +
        s"WITH ('changeFeedMode'='$mode','skipChangeCommits'='true')"
    )
    sql(s"INSERT INTO $src VALUES (2)")
    refreshMv(mv)
    val base   = MvCatalog.lookup(spark, TableIdentifier(mv)).get
    val target = s"delta.`${base.location}`"
    sql(s"INSERT INTO $src VALUES (3),(3)")

    def compact(): Unit = {
      spark.newSession().sql(s"OPTIMIZE $target").collect()
      mvDataVersion(mv) shouldBe base.lastVersion + 1L
    }

    def checkCut(version: Long, targetVersion: Long): Unit = {
      val current = MvCatalog.lookup(spark, base.name).get
      val source  = base.sourceTables.head
      current.lastVersion shouldBe targetVersion
      current.changeWatermarks(source) shouldBe ChangeWatermark.DeltaVersion(version)
      CdfWatermarkCatalog.get(spark, mv, source) shouldBe Some(version)
      assertMvCorrect(mv, s"SELECT id FROM $src VERSION AS OF $version")
    }

    def retry(through: Long): Unit = {
      checkCut(2L, base.lastVersion)
      refreshMv(mv)
      checkCut(through, mvDataVersion(mv))
      RetainedDeltaRows.pending(spark, mv) shouldBe None
      sql(s"INSERT INTO $src VALUES (3),(4)")
      refreshMv(mv)
      val end = mvDataVersion(mv)
      checkCut(through + 1L, end)
      refreshMv(mv)
      mvDataVersion(mv) shouldBe end
    }

    // Interrupt planning the Delta write, leaving the real prepared cut without a target commit.
    def interruptWrite(): Unit = {
      val saved = spark.experimental.extraOptimizations
      spark.experimental.extraOptimizations = saved :+ new Rule[LogicalPlan] {
        override def apply(plan: LogicalPlan): LogicalPlan = {
          if (SparkSession.active.conf.getOption("spark.databricks.delta.write.txnAppId").nonEmpty)
            throw new IllegalStateException("interrupted before Delta commit")
          plan
        }
      }
      try intercept[IllegalStateException](refreshMv(mv)).getMessage should include("interrupted before Delta commit")
      finally spark.experimental.extraOptimizations = saved
      mvDataVersion(mv) shouldBe base.lastVersion
      RetainedDeltaRows.pending(spark, mv) should not be empty
    }
  }

  it("retries a marked CDF append after OPTIMIZE wins the prewrite race without leaving an intent") {
    val input = new Input("race", "cdf")
    val failure = intercept[IllegalArgumentException] {
      CommandConcurrencyInjection.withAfterRefreshCollect(input.compact())(refreshMv(input.mv))
    }
    failure.getMessage should include("Delta subscription target changed before write")
    RetainedDeltaRows.pending(spark, input.mv) shouldBe None
    input.retry(3L)
  }

  it("recollects an unwritten marked log append across OPTIMIZE instead of publishing the prepared cut") {
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.StrictRepairEnabledKey -> "true")) {
      val input = new Input("pending", "log")
      input.interruptWrite()
      input.compact()
      sql(s"INSERT INTO ${input.src} VALUES (3)")
      input.retry(4L)
    }
  }

  Seq("cdf", "log").foreach { mode =>
    it(s"retries an unwritten $mode cut after interruption between segment reclaim and intent cleanup") {
      // Only a copy of the input has segments to reclaim.
      MvCommandHelper.withSessionConf(spark, Map(FeatureGate.RetainedCopyEnabledKey -> "true")) {
        val input = new Input(s"reclaim_$mode", mode)
        input.interruptWrite()
        input.compact()
        val json   = new ObjectMapper()
        val intent = RetainedDeltaRows.pending(spark, input.mv).get
        val cut    = json.readTree(json.readTree(intent).get("cut").asText())
        val staged = cut.get("sources").get(0).get("history_id").asText()
        RetainedDeltaRows.discard(spark, input.mv, staged)
        RetainedDeltaRows.pending(spark, input.mv) shouldBe Some(intent)
        sql(s"INSERT INTO ${input.src} VALUES (3)")
        input.retry(4L)
      }
    }
  }

  it("refuses to abandon an intent across OPTIMIZE mixed with a metadata change") {
    val input = new Input("mixed", "cdf")
    input.interruptWrite()
    input.compact()
    sql(s"ALTER TABLE ${input.target} SET TBLPROPERTIES ('maintenance.test'='1')").collect()
    val intent = RetainedDeltaRows.pending(spark, input.mv)
    intercept[IllegalArgumentException](refreshMv(input.mv)).getMessage should include(
      "Unproven Delta input publication"
    )
    RetainedDeltaRows.pending(spark, input.mv) shouldBe intent
    input.checkCut(2L, input.base.lastVersion)
  }
}
