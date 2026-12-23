package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class TerminalCurrentDiffCdfSpec extends IvmParitySpecBase("terminal-current-diff") with CdfMode {
  override protected def compiledProgramOnly: Boolean = true

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.profile.refresh"                          -> "true",
    "spark.openivm.refresh.terminalCurrentDiffMerge.enabled" -> "true"
  )

  it("replaces nullable grouped keys with duplicate rows in one CDF merge") {
    sql("CREATE TABLE observations (day INT, service_group STRING, region STRING, amount DOUBLE) USING DELTA")
    sql("CREATE TABLE services (service_group STRING, service_key INT) USING DELTA")
    sql("CREATE TABLE regions (region STRING, region_key INT) USING DELTA")
    sql(
      "INSERT INTO observations VALUES (1, 'a', 'east', 5D), (1, 'a', NULL, 8D), (2, 'b', 'west', 1D), (3, 'a', NULL, 6D)"
    )
    sql("INSERT INTO services VALUES ('a', 1), ('b', 2)")
    sql("INSERT INTO regions VALUES ('east', 10), ('east', 10), ('west', 11)")
    val query =
      """WITH agg AS (
        |  SELECT day, service_group, region, COUNT(*) AS n, SUM(COALESCE(amount, 0.0)) AS total
        |  FROM observations GROUP BY day, service_group, region
        |)
        |SELECT a.day, a.service_group, a.region, s.service_key, r.region_key,
        |       CAST(a.n AS INT) AS n, CAST(a.total AS DOUBLE) AS total
        |FROM agg a LEFT JOIN services s ON a.service_group = s.service_group
        |LEFT JOIN regions r ON a.region = r.region""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW labeled_totals REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(
      "CREATE MATERIALIZED VIEW total_labels REFRESH POLICY INCREMENTAL STRICT AS SELECT day, service_group, region_key FROM labeled_totals"
    )

    sql("DELETE FROM observations WHERE day = 3")
    sql("INSERT INTO observations VALUES (1, 'a', NULL, 2D), (4, 'b', 'west', 9D)")
    sql("DELETE FROM regions WHERE region = 'east'")
    sql("INSERT INTO regions VALUES ('east', 21), ('east', 21), ('east', 22)")
    refreshMv("labeled_totals")
    assertMvCorrect("labeled_totals", query)
    refreshMv("total_labels")
    assertMvCorrect("total_labels", s"SELECT day, service_group, region_key FROM ($query)")

    val profile =
      sql("SHOW OPENIVM REFRESH PROFILE").collect().filter(_.getAs[String]("view_name").endsWith("labeled_totals"))
    profile.count(_.getAs[String]("step_name") == "terminal_current_diff_merge") shouldBe 1
    profile
      .filter(_.getAs[String]("step_name") == "execute_refresh_sql_stmt")
      .count(_.getAs[String]("detail").contains("stmt_kind=merge")) shouldBe 1
    profile.exists(_.getAs[String]("detail").contains("stmt_kind=insert_into")) shouldBe false
  }

  it("uses the current grouped row as the membership witness in a non-unique diff") {
    sql("CREATE TABLE inventory (team STRING, label STRING) USING DELTA")
    sql("CREATE TABLE log_rows (team STRING, label STRING) USING DELTA")
    sql("INSERT INTO inventory VALUES ('a','first'),('a','first')")
    sql("INSERT INTO log_rows VALUES (' a ', 'First'),(' A ', 'first'),('b','second'),('b','SECOND')")
    val query = """
      |WITH observations AS (
      |  SELECT MAX(team) team, MAX(label) label FROM log_rows
      |  WHERE team IS NOT NULL AND label IS NOT NULL GROUP BY lower(trim(team)), lower(trim(label))
      |)
      |SELECT team, label, true AS owned FROM inventory
      |UNION ALL
      |SELECT o.team, o.label, false AS owned FROM observations o
      |WHERE NOT EXISTS (SELECT 1 FROM inventory i
      |  WHERE lower(trim(i.team)) = lower(trim(o.team)) AND lower(trim(i.label)) = lower(trim(o.label)))
      |""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW directory REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql("DELETE FROM inventory WHERE team='a'")
    sql("INSERT INTO inventory VALUES ('B', 'second'),('B','second')")
    sql("INSERT INTO log_rows VALUES ('c','third'),(NULL, 'missing')")
    refreshMv("directory")
    assertMvCorrect("directory", query)
    val steps = sql("SHOW OPENIVM REFRESH PROFILE").where("view_name LIKE '%directory'").select("step_name").collect()
    steps.count(_.getString(0) == "group_recompute_anti_join") shouldBe 1
    steps.count(_.getString(0) == "terminal_current_diff_merge") shouldBe 1
  }
}
