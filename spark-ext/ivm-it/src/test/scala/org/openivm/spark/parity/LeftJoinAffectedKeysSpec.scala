package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

class LeftJoinAffectedKeysSpec extends LeftJoinAffectedKeysScenarios with InterceptMode

class LeftJoinAffectedKeysCdfSpec extends LeftJoinAffectedKeysScenarios with CdfMode

abstract class LeftJoinAffectedKeysScenarios extends IvmParitySpecBase("left-join-affected-keys") {
  self: IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.refresh.leftJoinAffectedKeys.enabled" -> "true",
    "spark.openivm.queryLog.enabled"                     -> "true",
    "spark.openivm.profile.refresh"                      -> "true"
  )

  it("replaces affected left-join rows and propagates the signed bag to a downstream aggregate") {
    sql("CREATE TABLE assessment_base (id INT, revision INT, owner INT) USING DELTA")
    sql("CREATE TABLE assessment_recommendation (id INT, revision INT, result STRING) USING DELTA")
    sql("CREATE TABLE assessment_owner_input (id INT, label STRING) USING DELTA")
    sql("INSERT INTO assessment_base VALUES (1, 1, 8), (2, 1, 9), (5, 1, 8), (NULL, 1, 9)")
    sql("INSERT INTO assessment_recommendation VALUES (1, 1, 'old')")
    sql("INSERT INTO assessment_owner_input VALUES (8, 'first')")
    sql("CREATE MATERIALIZED VIEW assessment_owners AS SELECT * FROM assessment_owner_input")
    val query =
      """WITH owners AS (SELECT DISTINCT id, label FROM assessment_owners WHERE label IS NOT NULL)
        |SELECT b.id, b.revision, r.result, o.label
        |FROM assessment_base b
        |LEFT JOIN owners o ON b.owner = o.id
        |LEFT JOIN assessment_recommendation r ON b.id = r.id AND b.revision = r.revision""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW assessment_join REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql("CREATE MATERIALIZED VIEW assessment_totals AS SELECT label, COUNT(*) AS n FROM assessment_join GROUP BY label")
    sql("DELETE FROM assessment_recommendation WHERE id = 1")
    sql(
      "INSERT INTO assessment_recommendation VALUES (2, 1, 'new'), (2, 1, 'new'), (5, 2, 'other revision'), (NULL, 1, 'null key')"
    )
    sql("INSERT INTO assessment_owner_input VALUES (9, 'second'), (9, 'second')")
    sql("INSERT INTO assessment_base VALUES (3, 1, 8), (4, 1, NULL)")
    refreshMv("assessment_owners")
    refreshMv("assessment_join")
    assertMvCorrect("assessment_join", query)
    refreshMv("assessment_totals")
    assertMvCorrect("assessment_totals", s"SELECT label, COUNT(*) AS n FROM ($query) q GROUP BY label")
    val paths = sql("SHOW OPENIVM REFRESH PROFILE").collect()
    paths.exists(row =>
      row.getAs[String]("view_name").endsWith("assessment_join") &&
        row.getAs[String]("step_name") == "left_join_affected_keys"
    ) shouldBe true
    val stage = sql("SHOW OPENIVM QUERY LOG")
      .collect()
      .find { row =>
        row.getAs[String]("view_name").endsWith("assessment_join") &&
        row.getAs[String]("category") == "rewritten_stmt" && row.getAs[String]("stmt_kind") == "view_delta_ctas"
      }
      .get
      .getAs[String]("sql_text")
    stage should include(
      "SELECT `id` AS openivm_left_key FROM `openivm_delta_assessment_recommendation` WHERE `id` IS NOT NULL"
    )
    stage should include("openivm_key_base.`owner` = openivm_key_delta.openivm_join_key_0")
  }
}
