package org.openivm.spark.parity

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParitySpecBase}

abstract class AppendOnlyProjectionScenarios extends IvmParitySpecBase("append-only-projection") {
  self: org.openivm.spark.parity.base.IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.refresh.appendOnlyProjection.enabled" -> "true",
    FeatureGate.ProfileRefreshKey                        -> "true"
  )

  it("appends duplicate projected rows, cascades them, and keeps normal retraction handling") {
    sql("CREATE TABLE observations (id INT, label STRING, active BOOLEAN) USING DELTA")
    sql("INSERT INTO observations VALUES (1, 'a', true), (2, 'b', false), (3, NULL, true)")
    val projection = "SELECT UPPER(o.label) AS label FROM observations AS o WHERE o.active"
    val consumer   = "SELECT label FROM projected_observations WHERE label IS NOT NULL"
    sql(s"CREATE MATERIALIZED VIEW projected_observations REFRESH POLICY INCREMENTAL STRICT AS $projection")
    sql(s"CREATE MATERIALIZED VIEW projected_consumer REFRESH POLICY INCREMENTAL STRICT AS $consumer")
    sql("INSERT INTO observations VALUES (4, 'a', true), (5, 'a', true), (6, 'c', false), (7, NULL, true)")
    refreshMv("projected_observations")
    refreshMv("projected_consumer")
    assertMvCorrect("projected_observations", projection)
    assertMvCorrect(
      "projected_consumer",
      "SELECT UPPER(label) AS label FROM observations WHERE active AND label IS NOT NULL"
    )

    val appendStep = if (modeLabel == "cdf") "direct_cdf_projection_append" else "append_only_projection"
    val fastAppends = sql("SHOW OPENIVM REFRESH PROFILE").collect().filter { row =>
      row.getAs[String]("step_name") == appendStep
    }
    fastAppends
      .map(_.getAs[String]("view_name").split("\\.").last.stripPrefix("`").stripSuffix("`"))
      .toSeq
      .sorted shouldBe
      Seq("projected_consumer", "projected_observations")

    sql("DELETE FROM observations WHERE id = 4")
    refreshMv("projected_observations")
    refreshMv("projected_consumer")
    assertMvCorrect("projected_observations", projection)
    assertMvCorrect(
      "projected_consumer",
      "SELECT UPPER(label) AS label FROM observations WHERE active AND label IS NOT NULL"
    )
  }
}

class AppendOnlyProjectionSpec    extends AppendOnlyProjectionScenarios with InterceptMode
class AppendOnlyProjectionCdfSpec extends AppendOnlyProjectionScenarios with CdfMode
