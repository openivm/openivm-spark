package org.openivm.spark.parity

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class WindowRankOneWritesSpec extends IvmParitySpecBase("window-rank-one-writes") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.QueryLogEnabledKey -> "true", "spark.databricks.delta.history.metricsEnabled" -> "true")

  it("writes only changed rank-one rows by partition key") {
    val flag = FeatureGate.WindowKeyedMergeEnabledKey
    spark.conf.set(flag, "true")
    try {
      sql("CREATE TABLE wrow_events (id STRING, part STRING, seq INT, off INT, notification STRING) USING DELTA")
      sql("CREATE TABLE wrow_deletes (id STRING, part STRING, seq INT, off INT, notification STRING) USING DELTA")
      sql(
        """INSERT INTO wrow_events VALUES ('a', '1', 1, 1, 'a-old'), ('b', '1', 4, 4, 'b-winner'),
          |('removed', '1', 1, 1, 'gone'), (NULL, '1', 1, 1, 'null-old')""".stripMargin
      )
      val query =
        """WITH inputs AS (
          |  SELECT * FROM wrow_events UNION ALL SELECT * FROM wrow_deletes
          |), keyed AS (
          |  SELECT sha2(id, 256) AS observation_id, part, seq, off, notification FROM inputs
          |), ranked AS (
          |  SELECT *, ROW_NUMBER() OVER (PARTITION BY observation_id ORDER BY
          |    part DESC NULLS LAST, seq DESC NULLS LAST, off DESC NULLS LAST, notification DESC NULLS LAST) AS rn
          |  FROM keyed
          |)
          |SELECT observation_id, part, seq, off, notification FROM ranked WHERE rn = 1""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW wrow_mv REFRESH POLICY INCREMENTAL STRICT AS $query")
      sql("INSERT INTO wrow_events VALUES ('a', '1', 2, 2, 'a-new'), ('b', NULL, 0, 0, 'b-loser')")
      sql("INSERT INTO wrow_deletes VALUES ('c', '1', 1, 1, 'inserted'), (NULL, '1', 2, 2, 'null-new')")
      sql("DELETE FROM wrow_events WHERE id = 'removed'")
      refreshMv("wrow_mv")
      assertMvCorrect("wrow_mv", query)

      val writes = sql("SHOW OPENIVM QUERY LOG")
        .collect()
        .filter { row =>
          row.getAs[String]("view_name").split("\\.").last == "wrow_mv" &&
          row.getAs[String]("category") == "rewritten_stmt"
        }
        .map(_.getAs[String]("sql_text"))
        .toSeq
      writes.count(_.startsWith("MERGE INTO")) shouldBe 1
      writes.mkString("\n") should include("v.`observation_id` <=> d.__openivm_rank_one_key")
      writes.mkString("\n") should not include "/_ivm/view_deltas/"
      val metrics = sql("DESCRIBE HISTORY wrow_mv")
        .where("operation = 'MERGE'")
        .orderBy(org.apache.spark.sql.functions.desc("version"))
        .head()
        .getAs[Map[String, String]]("operationMetrics")
      metrics("numTargetRowsUpdated") shouldBe "2"
      metrics("numTargetRowsInserted") shouldBe "1"
      metrics("numTargetRowsDeleted") shouldBe "1"
    } finally spark.conf.unset(flag)
  }
}
