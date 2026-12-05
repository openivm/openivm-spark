package org.openivm.spark.parity

import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class AtomicGroupRecomputeSpec extends IvmParitySpecBase("atomic-group-recompute") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.refresh.atomicGroupRecompute.enabled"  -> "true",
    "spark.openivm.refresh.appendPublicAggregate.enabled" -> "true",
    "spark.openivm.queryLog.enabled"                      -> "true",
    "spark.openivm.profile.refresh"                       -> "true"
  )

  private def atomicEligibility(view: String): Seq[String] =
    sql("SHOW OPENIVM REFRESH PROFILE").collect().toSeq.collect {
      case row
          if row.getAs[String]("view_name").endsWith(view) &&
            row.getAs[String]("step_name") == "atomic_group_recompute_eligibility" =>
        row.getAs[String]("detail")
    }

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
    atomicEligibility("current_issues") shouldBe Seq("eligible")
  }

  it("appends to a consumed aggregate and publishes exact changes through its backing table") {
    sql("CREATE TABLE group_measurements (region STRING, value BIGINT) USING DELTA")
    sql("INSERT INTO group_measurements VALUES (NULL, 5), (NULL, 7), ('wet', 4)")
    val query = "SELECT region, MIN(value) AS lowest, MAX(value) AS highest, SUM(value) AS total " +
      "FROM group_measurements GROUP BY region"
    val child         = "SELECT SUM(lowest) AS total_minimum FROM measure_groups"
    val expectedChild = s"SELECT SUM(lowest) AS total_minimum FROM ($query) q"
    sql(s"CREATE MATERIALIZED VIEW measure_groups REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(s"CREATE MATERIALIZED VIEW measure_minimum REFRESH POLICY INCREMENTAL STRICT AS $child")
    sql("INSERT INTO group_measurements VALUES (NULL, 2), ('wet', 8), ('new', NULL)")
    refreshMv("measure_groups")
    refreshMv("measure_minimum")
    assertMvCorrect("measure_groups", query)
    assertMvCorrect("measure_minimum", expectedChild)
    val writes = sql("SHOW OPENIVM QUERY LOG").collect().filter { row =>
      row.getAs[String]("view_name").endsWith("measure_groups") &&
      row.getAs[String]("category") == "rewritten_stmt" && row.getAs[String]("stmt_kind") == "merge"
    }
    writes should have size 1
    writes.head.getAs[String]("sql_text").toLowerCase(java.util.Locale.ROOT) should include("least(")
    atomicEligibility("measure_groups") shouldBe Seq("rejected=other_refresh_path")

    sql("DELETE FROM group_measurements WHERE region IS NULL AND value = 2")
    sql("UPDATE group_measurements SET value = 3 WHERE region = 'wet'")
    sql("INSERT INTO group_measurements VALUES ('wet', 6)")
    refreshMv("measure_groups")
    refreshMv("measure_minimum")
    assertMvCorrect("measure_groups", query)
    assertMvCorrect("measure_minimum", expectedChild)
  }
}
