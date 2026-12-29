package org.openivm.spark.parity

import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class AtomicGroupRecomputeSpec extends IvmParitySpecBase("atomic-group-recompute") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.refresh.appendPublicAggregate.enabled" -> "true",
    "spark.openivm.queryLog.enabled"                      -> "true"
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

    sql("DELETE FROM group_measurements WHERE region IS NULL AND value = 2")
    sql("UPDATE group_measurements SET value = 3 WHERE region = 'wet'")
    sql("INSERT INTO group_measurements VALUES ('wet', 6)")
    refreshMv("measure_groups")
    refreshMv("measure_minimum")
    assertMvCorrect("measure_groups", query)
    assertMvCorrect("measure_minimum", expectedChild)
  }

  it("keeps deletion vectors when a NULL group the view never held arrives and leaves in one batch") {
    sql("CREATE TABLE null_group_events (code STRING, score INT) USING DELTA")
    sql("INSERT INTO null_group_events VALUES ('kept', 2), ('removed', 7)")
    val query    = "SELECT code, MAX(score) AS score, COUNT(*) AS hits FROM null_group_events GROUP BY code"
    val vectors  = "spark.databricks.delta.properties.defaults.enableDeletionVectors"
    val previous = spark.conf.getOption(vectors)
    spark.conf.set(vectors, "true")
    try sql(s"CREATE MATERIALIZED VIEW null_group_issues REFRESH POLICY INCREMENTAL STRICT AS $query")
    finally previous.fold(spark.conf.unset(vectors))(spark.conf.set(vectors, _))
    sql("INSERT INTO null_group_events VALUES (NULL, 5), ('kept', 9)")
    sql("DELETE FROM null_group_events WHERE code IS NULL OR code = 'removed'")
    val persistent = "spark.databricks.delta.merge.deletionVectors.persistent"
    val prior      = spark.conf.getOption(persistent)
    spark.conf.set(persistent, "true")
    try refreshMv("null_group_issues")
    finally prior.fold(spark.conf.unset(persistent))(spark.conf.set(persistent, _))
    assertMvCorrect("null_group_issues", query)
    val merges = sql("SHOW OPENIVM QUERY LOG").collect().filter { row =>
      row.getAs[String]("view_name").endsWith("null_group_issues") &&
      row.getAs[String]("category") == "rewritten_stmt" &&
      row.getAs[String]("stmt_kind") == "merge"
    }
    merges should have size 1
    merges.head.getAs[String]("sql_text") should include("__openivm_aggregate_present")
    DeltaLog
      .forTable(spark, mvDataLocation("null_group_issues"))
      .update()
      .allFiles
      .where("deletionVector IS NOT NULL")
      .count() should be > 0L
  }
}
