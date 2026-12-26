package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

/** Under DML interception a consumed view delta writes the target, and holds every partition the native program
  * recomputed. Replacing the changed (entity, day) partitions alone must write only their rows from it.
  */
class WindowTupleSliceSpec extends IvmParitySpecBase("window-tuple-slice-intercept") with InterceptMode {
  override protected def compiledProgramOnly: Boolean = true

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey                   -> "true",
    "spark.databricks.delta.history.metricsEnabled" -> "true"
  )

  private val Base = "2026-12-20 00:00:00"

  private val latest =
    s"""WITH ranked AS (
       |  SELECT *, ROW_NUMBER() OVER (
       |    PARTITION BY entity, usage_date ORDER BY delivery_time DESC, quantity DESC, meter, STRUCT(*)) AS rn
       |  FROM wtsi_src)
       |SELECT entity, usage_date AS event_day, delivery_time, quantity, meter FROM ranked WHERE rn = 1""".stripMargin

  /** The rows `mv`'s table deletes and inserts while it refreshes, by the metrics of its MERGE commits. */
  private def rewritten(mv: String): (Long, Long) = {
    val before = mvDataVersion(mv)
    RefreshProfileCatalog.removeAll(spark)
    refreshMv(mv)
    val row = spark
      .sql(s"DESCRIBE HISTORY delta.`${mvDataLocation(mv)}`")
      .where(s"version > $before AND operation = 'MERGE'")
      .selectExpr(
        "COALESCE(SUM(CAST(operationMetrics['numTargetRowsDeleted'] AS BIGINT)), 0)",
        "COALESCE(SUM(CAST(operationMetrics['numTargetRowsInserted'] AS BIGINT)), 0)"
      )
      .head()
    row.getLong(0) -> row.getLong(1)
  }

  it("writes the changed partitions alone from the view delta a consumer reads") {
    sql(
      "CREATE TABLE wtsi_src (entity STRING, usage_date STRING, delivery_time TIMESTAMP, quantity DECIMAL(18,1), " +
        "meter STRING) USING DELTA"
    )
    sql(
      s"""INSERT INTO wtsi_src SELECT CONCAT('e', CAST(id DIV 10 AS STRING)),
         |  DATE_FORMAT(DATE_SUB(DATE '2026-12-20', CAST(id % 10 AS INT)), 'yyyyMMdd'),
         |  TIMESTAMP '$Base', CAST(id % 7 AS DECIMAL(18,1)), CONCAT('m', CAST(id % 5 AS STRING))
         |FROM range(300)""".stripMargin
    )
    sql(s"CREATE MATERIALIZED VIEW wtsi_mv AS $latest")
    val consumer = "SELECT event_day, COUNT(*) AS n, SUM(quantity) AS quantity FROM wtsi_mv GROUP BY event_day"
    sql(s"CREATE MATERIALIZED VIEW wtsi_fact AS $consumer")

    // Four cells across four entities and four days get new winners, and one loses its only delivery.
    sql(
      s"""INSERT INTO wtsi_src VALUES ('e1', '20261219', TIMESTAMP '$Base' + INTERVAL 1 HOURS, 50.0, 'm1'),
         |  ('e7', '20261215', TIMESTAMP '$Base' + INTERVAL 1 HOURS, 51.0, 'm2'),
         |  ('e12', '20261212', TIMESTAMP '$Base' + INTERVAL 1 HOURS, 52.0, 'm3'),
         |  ('e29', '20261211', TIMESTAMP '$Base' + INTERVAL 1 HOURS, 53.0, 'm4')""".stripMargin
    )
    sql("DELETE FROM wtsi_src WHERE entity = 'e20' AND usage_date = '20261220'")
    val rows = rewritten("wtsi_mv")
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.viewName.split("\\.").last == "wtsi_mv")
      .map(r => r.stepName -> r.detail) should contain("window_tuple_slice" -> "write=cascade;by=merge")
    rows shouldBe ((5L, 4L))
    assertMvCorrect("wtsi_mv", latest)
    refreshMv("wtsi_fact")
    assertMvCorrect("wtsi_fact", consumer)
  }
}
