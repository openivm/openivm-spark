package org.openivm.spark.parity

import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParitySpecBase}

class LeftJoinAffectedKeysSpec extends IvmParitySpecBase("left-join-affected-keys") with InterceptMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.refresh.leftJoinAffectedKeys.enabled" -> "true",
    "spark.openivm.profile.refresh"                      -> "true"
  )

  it("replaces affected left-join rows and propagates the signed bag to a downstream aggregate") {
    sql("CREATE TABLE assessment_base (id INT, revision INT, owner INT) USING DELTA")
    sql("CREATE TABLE assessment_recommendation (id INT, revision INT, result STRING) USING DELTA")
    sql("CREATE TABLE assessment_owner_input (id INT, label STRING) USING DELTA")
    sql("CREATE TABLE assessment_owner_codes (id INT, code STRING) USING DELTA")
    sql("INSERT INTO assessment_base VALUES (1, 1, 8), (2, 1, 9), (NULL, 1, 9)")
    sql("INSERT INTO assessment_recommendation VALUES (1, 1, 'old')")
    sql("INSERT INTO assessment_owner_input VALUES (8, 'first')")
    sql("CREATE MATERIALIZED VIEW assessment_owners AS SELECT * FROM assessment_owner_input")
    val query =
      """WITH owners AS (SELECT DISTINCT id, label FROM assessment_owners WHERE label IS NOT NULL)
        |SELECT b.id, b.revision, r.result, o.label, c.code
        |FROM assessment_base b
        |LEFT JOIN assessment_recommendation r ON b.id = r.id AND b.revision = r.revision
        |LEFT JOIN owners o ON b.owner = o.id
        |LEFT JOIN assessment_owner_codes c ON b.owner = c.id""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW assessment_join REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql("CREATE MATERIALIZED VIEW assessment_totals AS SELECT label, COUNT(*) AS n FROM assessment_join GROUP BY label")
    sql("DELETE FROM assessment_recommendation WHERE id = 1")
    sql("INSERT INTO assessment_recommendation VALUES (2, 1, 'new'), (2, 1, 'new'), (2, 2, 'other revision')")
    sql("INSERT INTO assessment_owner_input VALUES (9, 'second'), (9, 'second')")
    sql("INSERT INTO assessment_base VALUES (3, 1, 8), (4, 1, NULL)")
    sql("INSERT INTO assessment_owner_codes VALUES (9, 'same lookup key')")
    refreshMv("assessment_owners")
    refreshMv("assessment_join")
    assertMvCorrect("assessment_join", query)
    refreshMv("assessment_totals")
    assertMvCorrect("assessment_totals", s"SELECT label, COUNT(*) AS n FROM ($query) q GROUP BY label")
    val paths = sql("SHOW OPENIVM REFRESH PROFILE").collect()
    def details(view: String, step: String): Seq[String] = paths.toSeq.collect {
      case row if row.getAs[String]("view_name").endsWith(view) && row.getAs[String]("step_name") == step =>
        row.getAs[String]("detail")
    }
    details("assessment_join", "left_join_affected_keys") should have size 1
    details("assessment_join", "left_join_affected_keys_eligibility") shouldBe Seq("eligible")
    details("assessment_join", "left_join_shared_lookup_scans_eligibility") shouldBe Seq("eligible;lookups=3;scans=2")
    details("assessment_totals", "left_join_affected_keys_eligibility") shouldBe Seq("rejected=refresh_type")
  }
}

class LeftJoinAffectedKeysCdfSpec extends IvmParitySpecBase("left-join-affected-keys") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.refresh.leftJoinAffectedKeys.enabled" -> "true",
    "spark.openivm.profile.refresh"                      -> "true"
  )

  it("reports the change-feed gate for a left-join projection") {
    sql("CREATE TABLE observations (id INT) USING DELTA")
    sql("CREATE TABLE labels (id INT, label STRING) USING DELTA")
    sql("INSERT INTO observations VALUES (1), (2)")
    val query = "SELECT o.id, l.label FROM observations o LEFT JOIN labels l ON o.id = l.id"
    sql(s"CREATE MATERIALIZED VIEW labeled REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql("INSERT INTO labels VALUES (2, 'new')")
    refreshMv("labeled")
    assertMvCorrect("labeled", query)
    val details = sql("SHOW OPENIVM REFRESH PROFILE")
      .collect()
      .toSeq
      .collect {
        case row if row.getAs[String]("view_name").endsWith("labeled") =>
          row.getAs[String]("step_name") -> row.getAs[String]("detail")
      }
      .toMap
    details("left_join_affected_keys_eligibility") shouldBe "rejected=change_feed"
    details("left_join_shared_lookup_scans_eligibility") shouldBe "rejected=change_feed"
  }
}
