package org.openivm.spark.commands

import org.apache.spark.sql.Row
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A view can join a lookup on a value computed from a window's result, such as a grade derived from the latest
  * status of each owner, or an account taken from the nearest observation. When that lookup changes, the refresh
  * looks for the owners of the changed values, which no column below the window holds: it replays every partition of
  * the window, and finds the owners without a windowed row from the keys of the window's input.
  */
class ComputedBoundaryWindowCdfSpec extends IvmParitySpecBase("computed-boundary-window") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def create(view: String, query: String): Unit = {
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    assertMvCorrect(view, query)
  }

  private def maintains(view: String, query: String, steps: Seq[Seq[String]]): Unit = {
    create(view, query)
    steps.foreach { step =>
      step.foreach(sql)
      withClue(s"$view after ${step.mkString("; ")}: ") {
        refresh(view).getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  private def status(column: String): String =
    s"CASE WHEN LOWER(COALESCE(h.$column, '')) IN ('pass', 'fail') THEN h.$column END AS $column"

  private def first(column: String): String =
    s"FIRST_VALUE($column, true) OVER (PARTITION BY id, dt ORDER BY t DESC NULLS LAST, STRUCT(*) " +
      s"ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS f$column"

  private def grade(column: String): String =
    s"CASE WHEN LOWER(COALESCE(p.f$column, '')) = 'pass' THEN 'pass' " +
      s"WHEN LOWER(COALESCE(p.f$column, '')) = 'fail' THEN 'failed' ELSE 'unknown' END AS r$column"

  // The latest status of the keys of each dated owner, classified, and joined to a code table by its class. An owner
  // whose keys have no status keeps NULL statuses, so it takes the class 'U'.
  private def classified(p: String, latest: String => String = identity): String =
    s"""WITH own AS (SELECT d.id, d.dt, d.ks, d.v FROM ${p}_d d),
       |own_keys AS (SELECT DISTINCT id, dt, EXPLODE(ks) AS k FROM own),
       |matched AS (SELECT own_keys.id, own_keys.dt, h.t, ${status("a")}, ${status("b")}, h.c
       | FROM ${p}_h h INNER JOIN own_keys ON h.k = own_keys.k WHERE h.t <= CAST(own_keys.dt AS TIMESTAMP)),
       |latest_status AS (${latest(
        s"SELECT DISTINCT id, dt, ${first("a")}, ${first("b")}, ${first("c")} FROM matched"
      )}),
       |graded AS (SELECT own.id, own.dt, own.v, ${grade("a")}, ${grade("b")}
       | FROM own LEFT JOIN latest_status p ON own.id = p.id AND own.dt = p.dt),
       |classes AS (SELECT *, CASE WHEN ra = 'pass' THEN 'A' WHEN rb = 'pass' THEN 'B'
       | WHEN ra = 'failed' OR rb = 'failed' THEN 'X' ELSE 'U' END AS code FROM graded)
       |SELECT c.id, c.dt, c.v, c.ra, c.rb, t.tkey FROM classes c INNER JOIN ${p}_t t ON c.code = t.code""".stripMargin

  private def statuses(p: String, codes: String): Unit = {
    sql(s"CREATE TABLE ${p}_d (id STRING, dt DATE, ks ARRAY<STRING>, v INT) USING DELTA")
    sql(s"CREATE TABLE ${p}_h (k STRING, t TIMESTAMP, a STRING, b STRING, c STRING) USING DELTA")
    sql(s"CREATE TABLE ${p}_t (code STRING, tkey INT) USING DELTA")
    sql(s"INSERT INTO ${p}_t VALUES $codes")
  }

  it("repairs a grade computed from the latest statuses as the code table and every input change") {
    statuses("cbw_a", "('A', 1), ('B', 2), ('X', 3), ('U', 4)")
    sql(
      "INSERT INTO cbw_a_d VALUES ('i1', DATE'2026-12-20', ARRAY('k1', 'k2'), 1), " +
        "('i2', DATE'2026-12-20', ARRAY('k3'), 2), ('i5', DATE'2026-12-20', ARRAY('k8'), 5)"
    )
    sql(
      "INSERT INTO cbw_a_h VALUES ('k1', TIMESTAMP'2026-12-01 00:00:00', 'Pass', NULL, 'Fail'), " +
        "('k3', TIMESTAMP'2026-12-02 00:00:00', NULL, 'Pass', NULL), " +
        "('k2', TIMESTAMP'2026-12-03 00:00:00', 'junk', 'Fail', NULL)"
    )
    maintains(
      "cbw_a_view",
      classified("cbw_a"),
      Seq(
        Seq(
          "INSERT INTO cbw_a_d VALUES ('i3', DATE'2026-12-21', ARRAY('k1', 'k4'), 3), " +
            "('i1', DATE'2026-12-21', ARRAY('k2'), 1)",
          "INSERT INTO cbw_a_h VALUES ('k1', TIMESTAMP'2026-12-05 00:00:00', 'Fail', 'Pass', NULL), " +
            "('k4', TIMESTAMP'2026-12-06 00:00:00', NULL, NULL, 'Pass'), " +
            "('k9', TIMESTAMP'2026-12-06 00:00:00', 'Pass', NULL, NULL)"
        ),
        Seq("UPDATE cbw_a_t SET tkey = 5 WHERE code = 'A'"),
        // The class of an owner without a status, as well as of one whose statuses are all NULL.
        Seq(
          "UPDATE cbw_a_t SET tkey = 6 WHERE code = 'U'",
          "INSERT INTO cbw_a_h VALUES ('k2', TIMESTAMP'2026-12-10 00:00:00', 'Pass', 'Fail', NULL)"
        ),
        Seq(
          "UPDATE cbw_a_h SET a = 'Pass' WHERE k = 'k4'",
          "UPDATE cbw_a_d SET ks = ARRAY('k1', 'k3') WHERE id = 'i3'",
          "INSERT INTO cbw_a_t VALUES ('Z', 7)"
        ),
        Seq("DELETE FROM cbw_a_h WHERE k = 'k3'", "DELETE FROM cbw_a_t WHERE code = 'X'"),
        Seq("DELETE FROM cbw_a_d WHERE dt = DATE'2026-12-21'", "INSERT INTO cbw_a_t VALUES ('X', 8)"),
        Seq("UPDATE cbw_a_t SET code = 'V' WHERE code = 'U'")
      )
    )
  }

  it("repairs readings attributed to the nearest observed account as the accounts' owners change") {
    val keys = "family STRING, kind STRING, item STRING, acct STRING, dt DATE"
    sql(s"CREATE TABLE cbw_b_stock ($keys, band STRING) USING DELTA")
    sql(s"CREATE TABLE cbw_b_cost ($keys, units INT) USING DELTA")
    sql("CREATE TABLE cbw_b_hits (family STRING, item STRING, acct STRING, dt DATE, hits BIGINT) USING DELTA")
    sql("CREATE TABLE cbw_b_reads (code STRING, item STRING, acct STRING, dt DATE, amount INT) USING DELTA")
    sql("CREATE TABLE cbw_b_accts (acct STRING, num STRING) USING DELTA")
    sql(
      "INSERT INTO cbw_b_stock VALUES ('P1', 'D', 'r1', 's1', DATE'2026-12-01', 't1'), " +
        "('P1', 'D', 'r1', 's1', DATE'2026-12-03', 't1'), ('P1', 'D', 'r2', 's2', DATE'2026-12-02', 't2'), " +
        "('P2', 'E', 'e1', 's1', DATE'2026-12-01', 't1'), ('P3', 'D', 'r9', 's1', DATE'2026-12-01', 't1')"
    )
    sql(
      "INSERT INTO cbw_b_cost VALUES ('P1', 'D', 'r1', 's1', DATE'2026-12-01', 10), " +
        "('P1', 'D', 'r3', 's3', DATE'2026-12-04', 5)"
    )
    sql("INSERT INTO cbw_b_hits VALUES ('P1', 'r2', 's2', DATE'2026-12-05', 100)")
    sql(
      "INSERT INTO cbw_b_reads VALUES ('P1', 'r1', 's1', DATE'2026-12-01', 50), " +
        "('P1', 'r1', '-1', DATE'2026-12-02', 60), ('P1', 'r2', '-1', DATE'2026-12-04', 70), " +
        "('P1', 'r4', '-1', DATE'2026-12-01', 80), ('P1', 'r1', '-1', DATE'2026-12-03', 65)"
    )
    sql("INSERT INTO cbw_b_accts VALUES ('s1', '100'), ('s2', 'x2'), ('-1', '0')")
    val window = "PARTITION BY family, item ORDER BY dt, is_read, STRUCT(*)"
    maintains(
      "cbw_b_view",
      s"""WITH open_reads AS (
         | SELECT DISTINCT s.code, s.item, s.dt FROM cbw_b_reads s
         | LEFT ANTI JOIN cbw_b_stock i ON i.kind = 'D' AND s.code = i.family AND s.item = i.item AND s.dt = i.dt
         | WHERE s.acct = '-1'
         |), open_items AS (SELECT DISTINCT code, item FROM open_reads),
         |seen_days AS (
         | SELECT o.family, o.item, o.dt, MIN(o.acct) AS acct FROM (
         |  SELECT family, item, acct, dt FROM cbw_b_stock WHERE kind = 'D'
         |  UNION ALL SELECT family, item, acct, dt FROM cbw_b_cost WHERE kind = 'D'
         |  UNION ALL SELECT family, item, acct, dt FROM cbw_b_hits
         | ) AS o
         | LEFT SEMI JOIN open_items AS u ON o.family = u.code AND o.item = u.item
         | WHERE o.item <> '-1' AND o.acct IS NOT NULL AND o.acct <> '-1'
         | GROUP BY o.family, o.item, o.dt
         |), timeline AS (
         | SELECT family, item, dt, acct, 0 AS is_read FROM seen_days
         | UNION ALL
         | SELECT code AS family, item, dt, CAST(NULL AS STRING) AS acct, 1 AS is_read FROM open_reads
         |), neighbours AS (
         | SELECT family, item, dt, is_read,
         |  LAST_VALUE(acct, TRUE) OVER ($window ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS prev_acct,
         |  LAST_VALUE(CASE WHEN is_read = 0 THEN dt END, TRUE)
         |   OVER ($window ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS prev_dt,
         |  FIRST_VALUE(acct, TRUE) OVER ($window ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS next_acct,
         |  FIRST_VALUE(CASE WHEN is_read = 0 THEN dt END, TRUE)
         |   OVER ($window ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) AS next_dt
         | FROM timeline
         |), resolved_reads AS (
         | SELECT family AS code, item, dt,
         |  CASE WHEN prev_dt IS NOT NULL AND (next_dt IS NULL OR DATEDIFF(dt, prev_dt) <= DATEDIFF(next_dt, dt))
         |   THEN prev_acct ELSE next_acct END AS acct
         | FROM neighbours WHERE is_read = 1
         |), reads_attributed AS (
         | SELECT s.code, s.item, s.dt, s.amount, COALESCE(NULLIF(s.acct, '-1'), r.acct, '-1') AS acct
         | FROM cbw_b_reads s LEFT JOIN resolved_reads r
         |  ON s.acct = '-1' AND s.code = r.code AND s.item = r.item AND s.dt = r.dt
         |), reads_by_day AS (
         | SELECT code, item, acct, dt, MAX(amount) AS amount FROM reads_attributed GROUP BY code, item, acct, dt
         |), item_keys AS (
         | SELECT family, kind, item, acct, dt FROM cbw_b_stock
         | UNION SELECT family, kind, item, acct, dt FROM cbw_b_cost
         | UNION SELECT family, 'D' AS kind, item, acct, dt FROM cbw_b_hits
         | UNION SELECT code AS family, 'D' AS kind, item, acct, dt FROM reads_by_day
         |)
         |SELECT k.family, k.kind, k.item, k.acct, k.dt, TRY_CAST(c.num AS BIGINT) AS num,
         | COALESCE(i.band, 'Unknown') AS band, b.units, q.hits, st.amount
         |FROM item_keys k
         |LEFT JOIN cbw_b_stock i
         | ON k.family = i.family AND k.kind = i.kind AND k.item = i.item AND k.acct = i.acct AND k.dt = i.dt
         |LEFT JOIN cbw_b_cost b
         | ON k.family = b.family AND k.kind = b.kind AND k.item = b.item AND k.acct = b.acct AND k.dt = b.dt
         |LEFT JOIN cbw_b_hits q
         | ON k.kind = 'D' AND k.family = q.family AND k.item = q.item AND k.acct = q.acct AND k.dt = q.dt
         |LEFT JOIN reads_by_day st
         | ON k.kind = 'D' AND k.family = st.code AND k.item = st.item AND k.acct = st.acct AND k.dt = st.dt
         |LEFT JOIN cbw_b_accts c ON k.acct = c.acct
         |WHERE k.family IN ('P1', 'P2')""".stripMargin,
      Seq(
        Seq(
          "INSERT INTO cbw_b_stock VALUES ('P1', 'D', 'r4', 's4', DATE'2026-12-03', 't1')",
          "INSERT INTO cbw_b_reads VALUES ('P1', 'r2', '-1', DATE'2026-12-06', 75)"
        ),
        Seq(
          "UPDATE cbw_b_cost SET acct = 's5' WHERE item = 'r3'",
          "INSERT INTO cbw_b_hits VALUES ('P1', 'r1', 's6', DATE'2026-12-02', 7)"
        ),
        Seq("INSERT INTO cbw_b_accts VALUES ('s4', '400')", "UPDATE cbw_b_accts SET num = '101' WHERE acct = 's1'"),
        Seq(
          "DELETE FROM cbw_b_stock WHERE item = 'r4'",
          "UPDATE cbw_b_stock SET band = 't3' WHERE item = 'r2'",
          "UPDATE cbw_b_reads SET amount = 99 WHERE item = 'r2' AND dt = DATE'2026-12-04'",
          "DELETE FROM cbw_b_cost WHERE item = 'r1'"
        ),
        Seq("DELETE FROM cbw_b_hits", "DELETE FROM cbw_b_accts WHERE acct = '-1'")
      )
    )
  }

  it("refuses, before writing, a changed class of owners without a status when a status can be filtered out") {
    statuses("cbw_c", "('A', 1), ('U', 4)")
    sql("INSERT INTO cbw_c_d VALUES ('i1', DATE'2026-12-20', ARRAY('k1'), 1), ('i2', DATE'2026-12-20', ARRAY('k2'), 2)")
    sql(
      "INSERT INTO cbw_c_h VALUES ('k1', TIMESTAMP'2026-12-01 00:00:00', 'Pass', NULL, NULL), " +
        "('k2', TIMESTAMP'2026-12-02 00:00:00', NULL, NULL, 'Pass')"
    )
    // The filter drops the statuses of i2, whose class 'U' the keys below the window can't tell.
    val view = "cbw_c_view"
    create(view, classified("cbw_c", q => s"SELECT * FROM ($q) s WHERE fa IS NOT NULL OR fb IS NOT NULL"))
    sql("UPDATE cbw_c_t SET tkey = 9 WHERE code = 'U'")
    val start = mvDataVersion(view)
    val error = intercept[Exception](refresh(view))
    Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString(" | ") should
      include("INCREMENTAL STRICT: Cannot bound owners without a lookup row")
    mvDataVersion(view) shouldBe start
  }
}
