package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, RefreshSqlLogCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class WindowRankOneAppendSpec extends IvmParitySpecBase("window-rank-one-append") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.QueryLogEnabledKey -> "true", FeatureGate.WindowTopOneAppendEnabledKey -> "true")

  private def executed(view: String): Seq[String] =
    sql("SHOW OPENIVM QUERY LOG")
      .collect()
      .filter { row =>
        row.getAs[String]("view_name").split("\\.").last == view &&
        row.getAs[String]("category") == "rewritten_stmt"
      }
      .map(_.getAs[String]("sql_text"))
      .toSeq

  it("uses only the stored winner and appends, and falls back on ambiguous ties or retractions") {
    val schema = "(id STRING, part STRING, seq INT, off INT, notification STRING, payload STRING)"
    sql(s"CREATE TABLE wapp_events $schema USING DELTA")
    sql(s"CREATE TABLE wapp_deletes $schema USING DELTA")
    sql("""INSERT INTO wapp_events VALUES
          |('a', '1', 2, 1, 'a-old', 'prior a'), ('b', '1', 1, 1, 'b-old', 'prior b'),
          |(NULL, '1', NULL, 1, 'null-old', 'prior null')""".stripMargin)
    val query =
      """WITH inputs AS (
        |  SELECT * FROM wapp_events UNION ALL SELECT * FROM wapp_deletes
        |), keyed AS (
        |  SELECT sha2(id, 256) AS observation_id, part, seq, off, notification, payload FROM inputs
        |), ranked AS (
        |  SELECT *, ROW_NUMBER() OVER (PARTITION BY observation_id ORDER BY
        |    part DESC NULLS LAST, seq DESC NULLS LAST, off DESC NULLS LAST, notification DESC NULLS LAST) AS rn
        |  FROM keyed
        |)
        |SELECT observation_id, part, seq, off, notification, payload FROM ranked WHERE rn = 1""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW wapp_mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql("""INSERT INTO wapp_events VALUES
          |('a', NULL, 5, 1, 'a-loser', 'loses on null part'), ('b', '1', 2, 1, 'b-new', 'winner'),
          |('b', '1', 2, 1, 'b-new', 'winner'), (NULL, '1', 1, 1, 'null-new', 'wins on seq')""".stripMargin)
    sql("INSERT INTO wapp_deletes VALUES ('c', '1', 1, 1, 'inserted', 'delete notification')")
    RefreshSqlLogCatalog.removeAll(spark)
    refreshMv("wapp_mv")
    assertMvCorrect("wapp_mv", query)
    val appendStatements = executed("wapp_mv").mkString("\n")
    appendStatements should include("WHERE NOT `openivm_append_stored_")
    appendStatements should not include "WHEN MATCHED AND NOT"
    appendStatements should not include "/_ivm/view_deltas/"

    sql("INSERT INTO wapp_events VALUES ('b', '1', 2, 1, 'b-new', 'a different tied winner')")
    RefreshSqlLogCatalog.removeAll(spark)
    refreshMv("wapp_mv")
    val tieStatements = executed("wapp_mv").mkString("\n")
    tieStatements should include("HAVING count(*) > 1")
    tieStatements should not include "WHERE NOT `openivm_append_stored_"
    val tied = sql("SELECT payload FROM wapp_mv WHERE notification = 'b-new'").collect().map(_.getString(0))
    tied should have length 1
    Set("winner", "a different tied winner") should contain(tied.head)

    sql("DELETE FROM wapp_events WHERE notification = 'b-new'")
    RefreshSqlLogCatalog.removeAll(spark)
    refreshMv("wapp_mv")
    assertMvCorrect("wapp_mv", query)
    executed("wapp_mv").mkString("\n") should not include "openivm_append_best_"
  }
}
