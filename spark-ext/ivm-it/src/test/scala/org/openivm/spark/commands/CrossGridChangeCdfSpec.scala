package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.{Failure, Success, Try}

/** A window over a cross join whose side without owners changes: a grid of days crossed with the ranked keys that own
  * the rows, or a grid none of whose columns the view reads. Any change to the grid's rows, even to how many there
  * are, reaches every owner, so the refresh stays exact. A cross join of two ranked sides has no side the refresh can
  * compare whole, so it is refused.
  */
class CrossGridChangeCdfSpec extends IvmParitySpecBase("cross-grid-change") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def create(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )

  private def refresh(view: String) =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  // Applies each batch of changes, then refreshes once and compares the view with its query.
  private def refreshesExactly(view: String, query: String, batches: Seq[Seq[String]]): Unit =
    batches.foreach { batch =>
      batch.foreach(sql)
      withClue(s"after ${batch.mkString("; ")}: ") {
        refresh(view).getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }

  it("refreshes ranked keys crossed with a grid of days when the grid changes, alone or with the readings") {
    sql("CREATE TABLE cgc_a_days (d INT) USING DELTA")
    sql("INSERT INTO cgc_a_days VALUES (1), (2), (3), (4)")
    sql("CREATE TABLE cgc_a_readings (k INT, d INT, v INT) USING DELTA")
    sql("INSERT INTO cgc_a_readings SELECT CAST(id AS INT), 1 + CAST(id % 3 AS INT), 10 FROM range(12)")
    val query =
      """WITH days AS (SELECT d FROM cgc_a_days WHERE d IN (SELECT EXPLODE(SEQUENCE(1, 3)))),
        |ranked AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY k, d ORDER BY v DESC) AS rn FROM cgc_a_readings),
        |latest AS (SELECT k, d, v FROM ranked WHERE rn = 1),
        |keys AS (SELECT DISTINCT k FROM latest)
        |SELECT days.d, keys.k, l.v FROM days CROSS JOIN keys
        |LEFT JOIN latest l ON keys.k = l.k AND days.d = l.d""".stripMargin
    create("cgc_a_grid", query)
    assertMvCorrect("cgc_a_grid", query)
    refreshesExactly(
      "cgc_a_grid",
      query,
      Seq(
        Seq("INSERT INTO cgc_a_readings VALUES (3, 1, 20), (31, 2, 4)"),
        Seq("DELETE FROM cgc_a_days WHERE d = 2"),
        Seq("INSERT INTO cgc_a_days VALUES (2), (5)", "DELETE FROM cgc_a_readings WHERE k = 31 OR v = 20"),
        Seq("INSERT INTO cgc_a_days VALUES (3)")
      )
    )
  }

  it("reaches every owner when rows of a grid that the view never reads come or go") {
    sql("CREATE TABLE cgc_b_facts (k INT, v INT) USING DELTA")
    sql("INSERT INTO cgc_b_facts VALUES (1, 10), (1, 20), (2, 5), (3, 7)")
    sql("CREATE TABLE cgc_b_grid (g INT) USING DELTA")
    sql("INSERT INTO cgc_b_grid VALUES (1), (2)")
    val query = "SELECT f.k, f.v, SUM(f.v) OVER (PARTITION BY f.k) AS total FROM cgc_b_facts f CROSS JOIN cgc_b_grid g"
    create("cgc_b_totals", query)
    assertMvCorrect("cgc_b_totals", query)
    refreshesExactly(
      "cgc_b_totals",
      query,
      Seq(
        Seq("INSERT INTO cgc_b_grid VALUES (3)"),
        Seq("INSERT INTO cgc_b_facts VALUES (2, 1)", "DELETE FROM cgc_b_grid WHERE g = 1"),
        Seq("UPDATE cgc_b_grid SET g = 9 WHERE g = 2")
      )
    )
  }

  it("refuses a cross join of two ranked sides, at CREATE or before its refresh writes") {
    sql("CREATE TABLE cgc_c_left (k INT, v INT) USING DELTA")
    sql("CREATE TABLE cgc_c_right (j INT, w INT) USING DELTA")
    sql("INSERT INTO cgc_c_left VALUES (1, 1), (1, 2), (2, 1)")
    sql("INSERT INTO cgc_c_right VALUES (7, 1), (8, 1), (8, 3)")
    val query =
      """WITH a AS (SELECT k, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM cgc_c_left),
        |b AS (SELECT j, ROW_NUMBER() OVER (PARTITION BY j ORDER BY w) AS rn FROM cgc_c_right)
        |SELECT a.k, b.j FROM (SELECT k FROM a WHERE rn = 1) a CROSS JOIN (SELECT j FROM b WHERE rn = 1) b""".stripMargin
    Try(create("cgc_c_pairs", query)) match {
      case Failure(e: AnalysisException) =>
        e.getMessage should (include("OPERATOR_NOT_INCREMENTALIZABLE") and include("Unsupported window input"))
        spark.catalog.tableExists("cgc_c_pairs") shouldBe false
      case Failure(e) => throw e
      case Success(_) =>
        val start = mvDataVersion("cgc_c_pairs")
        sql("INSERT INTO cgc_c_right VALUES (9, 1)")
        intercept[IllegalArgumentException](refreshMv("cgc_c_pairs")).getMessage should
          include("Unsupported window input")
        mvDataVersion("cgc_c_pairs") shouldBe start
    }
  }
}
