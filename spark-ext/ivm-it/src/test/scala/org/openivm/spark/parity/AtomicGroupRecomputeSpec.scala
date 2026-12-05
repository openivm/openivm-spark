package org.openivm.spark.parity

import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class AtomicGroupRecomputeSpec extends IvmParitySpecBase("atomic-group-recompute") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.refresh.atomicGroupRecompute.enabled" -> "true",
    "spark.openivm.queryLog.enabled"                     -> "true"
  )

  it("deletes missing groups, updates surviving groups, and inserts new groups in one write") {
    sql("CREATE TABLE issue_events (assessment INT, code STRING, score INT) USING DELTA")
    sql("CREATE TABLE active_assessments (assessment INT, account INT) USING DELTA")
    sql("INSERT INTO active_assessments VALUES (1, 10)")
    sql("INSERT INTO issue_events VALUES (1, 'kept', 2), (1, 'removed', 7)")
    val query =
      """SELECT a.account, e.code, MAX(e.score) AS score, COUNT(*) AS hits
        |FROM issue_events e
        |JOIN active_assessments a ON e.assessment = a.assessment
        |GROUP BY a.account, e.code""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW current_issues REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql("UPDATE active_assessments SET assessment = 2 WHERE account = 10")
    sql("INSERT INTO issue_events VALUES (2, 'kept', 8), (2, 'added', 6), (2, NULL, 5)")
    refreshMv("current_issues")
    assertMvCorrect("current_issues", query)
    val merges = sql("SHOW OPENIVM QUERY LOG").collect().filter { row =>
      row.getAs[String]("view_name").endsWith("current_issues") &&
      row.getAs[String]("category") == "rewritten_stmt" &&
      row.getAs[String]("stmt_kind") == "merge"
    }
    merges should have size 1
    merges.head.getAs[String]("sql_text") should include("__openivm_aggregate_present")
  }
}
