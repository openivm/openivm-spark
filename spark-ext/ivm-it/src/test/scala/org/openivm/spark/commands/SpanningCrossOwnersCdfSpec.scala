package org.openivm.spark.commands

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.{Failure, Success, Try}

/** A window whose partition reads both sides of a cross join, or of an inner join on a range alone: groups paired
  * with a fallback member, a key that falls back to that member, and the dates in reach of each reading. A changed row
  * on either side reaches the owners it pairs with on the other, so the refresh stays exact. Two ranked sides have no
  * side the refresh can read whole, so that pairing is refused.
  */
class SpanningCrossOwnersCdfSpec extends IvmParitySpecBase("spanning-cross-owners") with CdfMode {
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
  private def refreshesExactly(view: String, query: String, batches: Seq[Seq[String]]): Unit = {
    create(view, query)
    assertMvCorrect(view, query)
    batches.foreach { batch =>
      batch.foreach(sql)
      withClue(s"after ${batch.mkString("; ")}: ") {
        refresh(view).getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  it("ranks groups paired with a fallback member as either side changes, repeats or empties") {
    sql("CREATE TABLE sco_a_subs (sub STRING, d DATE, ingest TIMESTAMP) USING DELTA")
    sql("CREATE TABLE sco_a_cust (tp INT, ck BIGINT) USING DELTA")
    sql("INSERT INTO sco_a_cust VALUES (-1, 0), (10, 100)")
    sql(
      "INSERT INTO sco_a_subs VALUES ('s1', DATE'2026-12-01', TIMESTAMP'2026-12-01 01:00:00'), " +
        "('s3', DATE'2026-12-01', TIMESTAMP'2026-12-01 02:00:00'), ('s5', DATE'2026-12-02', TIMESTAMP'2026-12-02 01:00:00')"
    )
    val query =
      """WITH fallback AS (SELECT ck FROM sco_a_cust WHERE tp = -1),
        |grouped AS (
        |  SELECT s.d, f.ck, s.sub, MAX(s.ingest) AS latest FROM sco_a_subs s CROSS JOIN fallback f
        |  GROUP BY s.d, f.ck, s.sub)
        |SELECT d, ck, sub, ROW_NUMBER() OVER (PARTITION BY d, ck ORDER BY latest DESC, sub) AS rn
        |FROM grouped""".stripMargin
    refreshesExactly(
      "sco_a_ranked",
      query,
      Seq(
        Seq(
          "INSERT INTO sco_a_subs VALUES ('s2', DATE'2026-12-01', TIMESTAMP'2026-12-01 03:00:00'), " +
            "('s4', DATE'2026-12-03', TIMESTAMP'2026-12-03 01:00:00')"
        ),
        Seq("UPDATE sco_a_cust SET ck = 5 WHERE tp = -1"),
        Seq("INSERT INTO sco_a_cust VALUES (-1, 6)", "DELETE FROM sco_a_subs WHERE sub = 's3'"),
        Seq("UPDATE sco_a_subs SET ingest = TIMESTAMP'2026-12-01 09:00:00' WHERE sub = 's1'"),
        Seq("DELETE FROM sco_a_cust WHERE tp = -1"),
        Seq(
          "INSERT INTO sco_a_cust VALUES (-1, 0)",
          "INSERT INTO sco_a_subs VALUES ('s6', DATE'2026-12-02', TIMESTAMP'2026-12-02 05:00:00')"
        )
      )
    )
  }

  it("numbers groups keyed by a member that falls back to a default member from the same table") {
    sql("CREATE TABLE sco_b_subs (sub STRING, d DATE, ingest TIMESTAMP) USING DELTA")
    sql("CREATE TABLE sco_b_map (sub STRING, tp INT) USING DELTA")
    sql("CREATE TABLE sco_b_cust (tp INT, ck BIGINT) USING DELTA")
    sql("INSERT INTO sco_b_cust VALUES (-1, 0), (10, 100), (20, 200)")
    sql("INSERT INTO sco_b_map VALUES ('s1', 10), ('s2', 20)")
    sql(
      "INSERT INTO sco_b_subs VALUES ('s1', DATE'2026-12-01', TIMESTAMP'2026-12-01 01:00:00'), " +
        "('s3', DATE'2026-12-01', TIMESTAMP'2026-12-01 02:00:00')"
    )
    val query =
      """WITH fallback AS (SELECT ck FROM sco_b_cust WHERE tp = -1),
        |grouped AS (
        |  SELECT s.d, COALESCE(c.ck, f.ck) AS ck, COUNT(DISTINCT s.sub) AS n, MAX(s.ingest) AS latest
        |  FROM sco_b_subs s LEFT JOIN sco_b_map m ON s.sub = m.sub LEFT JOIN sco_b_cust c ON m.tp = c.tp
        |  CROSS JOIN fallback f
        |  GROUP BY s.d, COALESCE(c.ck, f.ck))
        |SELECT d, ck, n, ROW_NUMBER() OVER (PARTITION BY d, ck ORDER BY latest DESC, n DESC, STRUCT(*)) AS rn
        |FROM grouped""".stripMargin
    refreshesExactly(
      "sco_b_numbered",
      query,
      Seq(
        Seq(
          "INSERT INTO sco_b_subs VALUES ('s2', DATE'2026-12-01', TIMESTAMP'2026-12-01 03:00:00'), " +
            "('s4', DATE'2026-12-02', TIMESTAMP'2026-12-02 01:00:00')",
          "INSERT INTO sco_b_map VALUES ('s3', 20)"
        ),
        Seq("UPDATE sco_b_cust SET ck = 7 WHERE tp = -1"),
        Seq("UPDATE sco_b_cust SET ck = 7 WHERE tp = 20"),
        Seq("DELETE FROM sco_b_map WHERE sub = 's1'", "INSERT INTO sco_b_cust VALUES (-1, 8)"),
        Seq("DELETE FROM sco_b_cust WHERE tp = -1"),
        Seq("INSERT INTO sco_b_cust VALUES (-1, 0)")
      )
    )
  }

  it("ranks each reading within the dates in reach of it over an inner join on a range alone") {
    sql("CREATE TABLE sco_c_readings (k STRING, dt DATE, v INT) USING DELTA")
    sql("INSERT INTO sco_c_readings VALUES ('a', DATE'2026-12-01', 1), ('b', DATE'2026-12-10', 2)")
    val query =
      """SELECT sd, k, v FROM (
        |  SELECT d.sd, u.k, u.v, ROW_NUMBER() OVER (PARTITION BY d.sd, u.k ORDER BY u.dt DESC, STRUCT(*)) AS rn
        |  FROM (SELECT DISTINCT dt AS sd FROM sco_c_readings) d
        |  INNER JOIN sco_c_readings u ON u.dt > DATE_SUB(d.sd, 28) AND u.dt < DATE_ADD(d.sd, 1)
        |) WHERE rn = 1""".stripMargin
    refreshesExactly(
      "sco_c_latest",
      query,
      Seq(
        Seq("INSERT INTO sco_c_readings VALUES ('a', DATE'2026-12-15', 7), ('c', DATE'2026-12-12', 3)"),
        Seq("UPDATE sco_c_readings SET v = 9 WHERE k = 'b'"),
        Seq("DELETE FROM sco_c_readings WHERE dt = DATE'2026-12-10'"),
        Seq("INSERT INTO sco_c_readings VALUES ('a', DATE'2026-11-20', 4)"),
        Seq("UPDATE sco_c_readings SET dt = DATE'2026-12-02' WHERE k = 'c'")
      )
    )
  }

  it("ranks within an owner computed from both sides, as members merge with the fallback or leave it") {
    sql("CREATE TABLE sco_d_subs (sub STRING, tp INT, ingest TIMESTAMP) USING DELTA")
    sql("CREATE TABLE sco_d_cust (tp INT, ck BIGINT) USING DELTA")
    sql("INSERT INTO sco_d_cust VALUES (-1, 0), (10, 100), (20, 200)")
    sql(
      "INSERT INTO sco_d_subs VALUES ('s1', 10, TIMESTAMP'2026-12-01 01:00:00'), " +
        "('s2', 30, TIMESTAMP'2026-12-01 02:00:00'), ('s3', 20, TIMESTAMP'2026-12-01 03:00:00')"
    )
    val query =
      """WITH fallback AS (SELECT ck FROM sco_d_cust WHERE tp = -1),
        |grouped AS (
        |  SELECT COALESCE(c.ck, f.ck) AS ck, s.sub, MAX(s.ingest) AS latest
        |  FROM sco_d_subs s LEFT JOIN sco_d_cust c ON s.tp = c.tp CROSS JOIN fallback f
        |  GROUP BY COALESCE(c.ck, f.ck), s.sub)
        |SELECT ck, sub, ROW_NUMBER() OVER (PARTITION BY ck ORDER BY latest DESC, sub) AS rn FROM grouped""".stripMargin
    refreshesExactly(
      "sco_d_members",
      query,
      Seq(
        Seq("INSERT INTO sco_d_subs VALUES ('s4', 40, TIMESTAMP'2026-12-02 01:00:00')"),
        Seq("UPDATE sco_d_cust SET ck = 200 WHERE tp = -1"),
        Seq("UPDATE sco_d_cust SET ck = 5 WHERE tp = 20", "INSERT INTO sco_d_cust VALUES (30, 300)"),
        Seq("DELETE FROM sco_d_cust WHERE tp = 10", "UPDATE sco_d_subs SET tp = 20 WHERE sub = 's4'")
      )
    )
  }

  it("totals the peak of ranked readings per member and latest date, with a fallback member and lookups") {
    sql("CREATE TABLE sco_f_obs (k STRING, grp STRING, dt DATE, v INT) USING DELTA")
    sql("CREATE TABLE sco_f_map (grp STRING, code INT) USING DELTA")
    sql("CREATE TABLE sco_f_members (code INT, ck BIGINT) USING DELTA")
    sql(
      "INSERT INTO sco_f_obs VALUES ('a', 'g1', DATE'2026-12-01', 4), ('b', 'g1', DATE'2026-12-05', 2), " +
        "('a', 'g2', DATE'2026-12-08', 7), ('c', 'g3', DATE'2026-12-08', 1)"
    )
    sql("INSERT INTO sco_f_map VALUES ('g1', 10), ('g2', 20)")
    sql("INSERT INTO sco_f_members VALUES (-1, 0), (10, 100), (20, 200)")
    val query =
      """WITH dates AS (SELECT DISTINCT dt AS sd FROM sco_f_obs),
        |latest_date AS (SELECT MAX(sd) AS latest FROM dates),
        |ranked AS (
        |  SELECT d.sd, u.k, u.grp, u.v,
        |    ROW_NUMBER() OVER (PARTITION BY d.sd, u.k ORDER BY u.dt DESC, STRUCT(*)) AS rn
        |  FROM dates d INNER JOIN sco_f_obs u ON u.dt > DATE_SUB(d.sd, 28) AND u.dt < DATE_ADD(d.sd, 1)
        |),
        |daily AS (SELECT sd, grp, SUM(v) AS total FROM ranked WHERE rn = 1 GROUP BY sd, grp),
        |peak AS (SELECT grp, MAX(total) AS peak FROM daily GROUP BY grp),
        |fallback AS (SELECT ck FROM sco_f_members WHERE code = -1)
        |SELECT COALESCE(m.ck, f.ck) AS ck, l.latest, COUNT(DISTINCT p.grp) AS groups, SUM(p.peak) AS peak
        |FROM peak p CROSS JOIN latest_date l CROSS JOIN fallback f
        |LEFT JOIN sco_f_map mp ON p.grp = mp.grp LEFT JOIN sco_f_members m ON mp.code = m.code
        |GROUP BY COALESCE(m.ck, f.ck), l.latest""".stripMargin
    refreshesExactly(
      "sco_f_peaks",
      query,
      Seq(
        Seq("INSERT INTO sco_f_obs VALUES ('b', 'g2', DATE'2026-12-10', 9)"),
        Seq("INSERT INTO sco_f_obs VALUES ('c', 'g3', DATE'2026-11-20', 5)"),
        Seq("UPDATE sco_f_map SET code = 20 WHERE grp = 'g1'", "INSERT INTO sco_f_map VALUES ('g3', 10)"),
        Seq("UPDATE sco_f_members SET ck = 7 WHERE code = -1", "DELETE FROM sco_f_map WHERE grp = 'g3'"),
        Seq("DELETE FROM sco_f_obs WHERE dt = DATE'2026-12-10'")
      )
    )
  }

  it("refuses an owner pairing two ranked sides, at CREATE or before its refresh writes") {
    sql("CREATE TABLE sco_e_left (k INT, v INT) USING DELTA")
    sql("CREATE TABLE sco_e_right (j INT, w INT) USING DELTA")
    sql("INSERT INTO sco_e_left VALUES (1, 1), (1, 2), (2, 1)")
    sql("INSERT INTO sco_e_right VALUES (7, 1), (8, 1), (8, 3)")
    val query =
      """WITH a AS (SELECT k, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY v) AS rn FROM sco_e_left),
        |b AS (SELECT j, w, ROW_NUMBER() OVER (PARTITION BY j ORDER BY w) AS rn FROM sco_e_right)
        |SELECT x.k, y.j, ROW_NUMBER() OVER (PARTITION BY x.k, y.j ORDER BY x.v, y.w) AS rn
        |FROM (SELECT k, v FROM a WHERE rn = 1) x CROSS JOIN (SELECT j, w FROM b WHERE rn = 1) y""".stripMargin
    Try(create("sco_e_pairs", query)) match {
      case Failure(e: AnalysisException) =>
        e.getMessage should (include("OPERATOR_NOT_INCREMENTALIZABLE") and include("Unsupported window input"))
        spark.catalog.tableExists("sco_e_pairs") shouldBe false
      case Failure(e) => throw e
      case Success(_) =>
        val start = mvDataVersion("sco_e_pairs")
        sql("INSERT INTO sco_e_right VALUES (9, 1)")
        intercept[IllegalArgumentException](refreshMv("sco_e_pairs")).getMessage should
          include("Unsupported window input")
        mvDataVersion("sco_e_pairs") shouldBe start
    }
  }
}
