package org.openivm.spark.commands

import org.apache.spark.sql.Row
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A one-row parameter such as the bounds of a calendar, crossed with a join of the rows that own the view's windows,
  * moves every owner when it changes. Each refresh below moves it, or leaves it, and the view refreshes incrementally
  * to its query (#393).
  */
class CalendarParameterJoinCdfSpec extends IvmParitySpecBase("calendar-parameter-join") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def maintains(views: Seq[(String, String)], changes: Seq[String]): Unit = {
    views.foreach { case (view, query) =>
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
      assertMvCorrect(view, query)
    }
    changes.foreach { change =>
      sql(change)
      views.foreach { case (view, query) =>
        withClue(s"$view after $change: ") {
          refresh(view).getAs[String]("outcome") shouldBe "incremental_executed"
          assertMvCorrect(view, query)
        }
      }
    }
  }

  private def ctes(fact: String): String =
    s"""WITH latest AS (
       | SELECT k, d, v FROM (
       |  SELECT k, d, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v DESC, STRUCT(*)) AS rn FROM $fact
       | ) WHERE rn = 1
       |), dim (d, attr) AS (VALUES ('a', 'x'), ('b', 'y')), bounds AS (SELECT MAX(v) AS top FROM $fact)
       |""".stripMargin

  // Raises, lowers and keeps the largest value, and empties the fact and fills it again.
  private def moves(fact: String): Seq[String] = Seq(
    s"INSERT INTO $fact VALUES (4, 'a', 9), (2, 'c', 7)",
    s"INSERT INTO $fact VALUES (5, 'b', 1)",
    s"UPDATE $fact SET v = 8 WHERE v = 9",
    s"DELETE FROM $fact WHERE v = 8",
    s"UPDATE $fact SET d = 'a' WHERE k = 3",
    s"DELETE FROM $fact",
    s"INSERT INTO $fact VALUES (1, 'b', 3), (6, 'a', 2)"
  )

  it("replaces the old lookup row at its full timestamp when the caller writes milliseconds") {
    val timestamp = "spark.sql.parquet.outputTimestampType"
    val view      = "cpj_precision_mv"
    val query =
      """SELECT f.ts, CAST(f.ts AS DATE) AS d, COALESCE(h.label,'?') AS label
        |FROM cpj_precision_fact f LEFT JOIN cpj_precision_hist h ON f.k=h.k AND h.lo<f.ts+INTERVAL 1 DAY
        |AND (h.hi>=f.ts+INTERVAL 1 DAY OR h.hi IS NULL)
        |WHERE f.ts<CAST(CURRENT_DATE() AS TIMESTAMP) OR f.ts IS NULL""".stripMargin
    MvCommandHelper.withSessionConf(
      spark,
      Map("spark.sql.session.timeZone" -> "UTC", timestamp -> "TIMESTAMP_MICROS")
    ) {
      sql("CREATE TABLE cpj_precision_fact(k INT, ts TIMESTAMP) USING DELTA")
      sql("CREATE TABLE cpj_precision_hist(k INT, lo TIMESTAMP, hi TIMESTAMP, label STRING) USING DELTA")
      sql("INSERT INTO cpj_precision_fact VALUES (1,TIMESTAMP'2001-01-02 00:00:00.123456')")
      sql("INSERT INTO cpj_precision_hist VALUES (1,TIMESTAMP'2001-01-01',NULL,'old')")
      def millis[A](f: => A): A = MvCommandHelper.withSessionConf(spark, Map(timestamp -> "TIMESTAMP_MILLIS"))(f)
      millis {
        sql(
          s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
            s"REFRESH POLICY INCREMENTAL STRICT AS $query"
        )
        spark.conf.get(timestamp) shouldBe "TIMESTAMP_MILLIS"
        assertMvCorrect(view, query)
      }
      sql("UPDATE cpj_precision_hist SET label='new' WHERE k=1")
      millis {
        refresh(view).getAs[String]("outcome") shouldBe "incremental_executed"
        spark.conf.get(timestamp) shouldBe "TIMESTAMP_MILLIS"
        assertMvCorrect(view, query)
      }
    }
  }

  it("repairs every owner when one-row bounds crossed above a left or inner join move") {
    sql("CREATE TABLE cpj_a_fact (k INT, d STRING, v INT) USING DELTA")
    sql("INSERT INTO cpj_a_fact VALUES (1, 'a', 1), (1, 'b', 2), (2, 'b', 5), (3, 'c', 4)")
    def view(join: String) =
      ctes("cpj_a_fact") + "SELECT l.k, l.d, l.v, x.attr, b.top, b.top - l.v AS gap " +
        s"FROM latest l $join dim x ON l.d = x.d CROSS JOIN bounds b"
    maintains(
      Seq("cpj_a_left" -> view("LEFT JOIN"), "cpj_a_inner" -> view("JOIN")),
      moves("cpj_a_fact")
    )
  }

  it("repairs every owner when the bounds are crossed before the rows they bound") {
    sql("CREATE TABLE cpj_b_fact (k INT, d STRING, v INT) USING DELTA")
    sql("INSERT INTO cpj_b_fact VALUES (1, 'a', 1), (1, 'b', 2), (2, 'b', 5), (3, 'c', 4)")
    maintains(
      Seq(
        "cpj_b_first" -> (ctes("cpj_b_fact") + "SELECT l.k, l.d, l.v, x.attr, b.top " +
          "FROM bounds b CROSS JOIN latest l LEFT JOIN dim x ON l.d = x.d")
      ),
      moves("cpj_b_fact")
    )
  }

  it("repairs owners that the joined lookup side keys when the bounds move") {
    sql("CREATE TABLE cpj_c_fact (k INT, d STRING, v INT) USING DELTA")
    sql("INSERT INTO cpj_c_fact VALUES (1, 'a', 1), (1, 'b', 2), (2, 'b', 5), (3, 'c', 4)")
    maintains(
      Seq(
        "cpj_c_by_attr" -> (ctes("cpj_c_fact") + "SELECT l.k, x.attr, b.top, " +
          "SUM(l.v) OVER (PARTITION BY x.attr) AS total FROM latest l JOIN dim x ON l.d = x.d CROSS JOIN bounds b")
      ),
      moves("cpj_c_fact")
    )
  }
}
