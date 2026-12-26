package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A ranked view beside a constant member: the latest row per key looked up through a LEFT JOIN, with a constant
  * unknown member appended, or a UNION ALL arm that labels its rows with a literal, looked up by that label after the
  * ranking. The constant member holds no window, and a literal label selects all of its arm's rows or none, so the
  * refresh stays exact as the lookups change.
  */
class ConstantArmWindowCdfSpec extends IvmParitySpecBase("constant-arm-window") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def refreshesExactly(view: String, query: String, changes: Seq[Seq[String]]): Unit = {
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    assertMvCorrect(view, query)
    changes.foreach { batch =>
      batch.foreach(sql)
      withClue(s"after ${batch.mkString("; ")}: ") {
        sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS")
          .head()
          .getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  it("appends an unknown member to the latest row per key looked up through a LEFT JOIN") {
    sql("CREATE TABLE caw_a_snap (id STRING, seen_at TIMESTAMP, ver BIGINT, kind STRING) USING DELTA")
    sql("CREATE TABLE caw_a_place (id STRING, path STRING, is_main BOOLEAN) USING DELTA")
    sql("INSERT INTO caw_a_snap VALUES ('a', TIMESTAMP'2026-12-01 00:00:00', 1, 'x')")
    sql("INSERT INTO caw_a_place VALUES ('a', '/p/a', true)")
    val query =
      """WITH ranked AS (
        |  SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY seen_at DESC NULLS LAST, ver DESC NULLS LAST, STRUCT(*))
        |    AS rn
        |  FROM caw_a_snap WHERE id IS NOT NULL
        |), latest AS (SELECT * FROM ranked WHERE rn = 1)
        |SELECT latest.id, place.path, latest.kind, latest.seen_at
        |FROM latest LEFT JOIN caw_a_place place ON latest.id = place.id AND place.is_main
        |UNION ALL
        |SELECT 'UNKNOWN', 'UNKNOWN', CAST(NULL AS STRING), CAST(NULL AS TIMESTAMP)""".stripMargin
    refreshesExactly(
      "caw_a_members",
      query,
      Seq(
        Seq(
          "INSERT INTO caw_a_snap VALUES ('a', TIMESTAMP'2026-12-02 00:00:00', 2, 'y'), " +
            "('b', TIMESTAMP'2026-12-02 00:00:00', 1, 'x')",
          "INSERT INTO caw_a_place VALUES ('b', '/p/b', true)"
        ),
        Seq("UPDATE caw_a_place SET path = '/p/a2' WHERE id = 'a'"),
        Seq("UPDATE caw_a_place SET is_main = false WHERE id = 'b'"),
        Seq("DELETE FROM caw_a_snap WHERE id = 'a' AND ver = 2"),
        Seq("INSERT INTO caw_a_snap VALUES ('UNKNOWN', TIMESTAMP'2026-12-03 00:00:00', 1, 'z')"),
        Seq("DELETE FROM caw_a_snap WHERE id = 'UNKNOWN'", "INSERT INTO caw_a_place VALUES ('UNKNOWN', '/p/u', true)")
      )
    )
  }

  it("looks up a literal arm label after ranking a UNION ALL, as the label's lookup changes") {
    sql("CREATE TABLE caw_b_facts (k INT, v INT) USING DELTA")
    sql("CREATE TABLE caw_b_items (k INT, label STRING, v BIGINT) USING DELTA")
    sql("CREATE TABLE caw_b_names (label STRING, name STRING) USING DELTA")
    sql("INSERT INTO caw_b_facts VALUES (1, 2), (1, 3), (2, 4)")
    sql("INSERT INTO caw_b_items VALUES (1, 'X', 9), (2, 'TOTAL', 1)")
    sql("INSERT INTO caw_b_names VALUES ('TOTAL', 'sum'), ('X', 'x')")
    val query =
      """WITH combined AS (
        |  SELECT k, 'TOTAL' AS label, SUM(v) AS v FROM caw_b_facts GROUP BY k
        |  UNION ALL
        |  SELECT k, label, v FROM caw_b_items
        |), ranked AS (
        |  SELECT k, label, v, ROW_NUMBER() OVER (PARTITION BY k, label ORDER BY v DESC, STRUCT(*)) AS rn FROM combined
        |)
        |SELECT r.k, r.label, r.v, n.name FROM ranked r INNER JOIN caw_b_names n ON r.label = n.label
        |WHERE r.rn = 1""".stripMargin
    refreshesExactly(
      "caw_b_labeled",
      query,
      Seq(
        Seq("UPDATE caw_b_names SET name = 'all' WHERE label = 'TOTAL'"),
        Seq("INSERT INTO caw_b_facts VALUES (1, 5), (3, 1)"),
        Seq("INSERT INTO caw_b_items VALUES (1, 'X', 10), (1, 'TOTAL', 99)"),
        Seq("DELETE FROM caw_b_names WHERE label = 'TOTAL'"),
        Seq("INSERT INTO caw_b_names VALUES ('TOTAL', 'sum')", "DELETE FROM caw_b_facts WHERE k = 2")
      )
    )
  }
}
