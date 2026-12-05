package org.openivm.spark.parity

import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

class LeftJoinAffectedKeysSpec extends IvmParitySpecBase("left-join-affected-keys") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.refresh.leftJoinAffectedKeys.enabled" -> "true",
    "spark.openivm.profile.refresh"                      -> "true"
  )

  it("replaces affected left-join rows and propagates the signed bag to a downstream aggregate") {
    sql("CREATE TABLE assessment_base (id INT, revision INT, owner INT) USING DELTA")
    sql("CREATE TABLE assessment_recommendation (id INT, revision INT, result STRING) USING DELTA")
    sql("CREATE TABLE assessment_owner_input (id INT, label STRING) USING DELTA")
    sql("INSERT INTO assessment_base VALUES (1, 1, 8), (2, 1, 9), (NULL, 1, 9)")
    sql("INSERT INTO assessment_recommendation VALUES (1, 1, 'old')")
    sql("INSERT INTO assessment_owner_input VALUES (8, 'first')")
    sql("CREATE MATERIALIZED VIEW assessment_owners AS SELECT * FROM assessment_owner_input")
    val query =
      """WITH owners AS (SELECT DISTINCT id, label FROM assessment_owners WHERE label IS NOT NULL)
        |SELECT b.id, b.revision, r.result, o.label
        |FROM assessment_base b
        |LEFT JOIN assessment_recommendation r ON b.id = r.id AND b.revision = r.revision
        |LEFT JOIN owners o ON b.owner = o.id""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW assessment_join REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql("CREATE MATERIALIZED VIEW assessment_totals AS SELECT label, COUNT(*) AS n FROM assessment_join GROUP BY label")
    sql("DELETE FROM assessment_recommendation WHERE id = 1")
    sql("INSERT INTO assessment_recommendation VALUES (2, 1, 'new'), (2, 1, 'new'), (2, 2, 'other revision')")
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
  }
}
