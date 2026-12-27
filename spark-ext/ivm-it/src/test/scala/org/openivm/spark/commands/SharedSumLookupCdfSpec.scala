package org.openivm.spark.commands

import org.apache.spark.sql.Row
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A lookup change reaches the groups it joins, and the refresh re-reads those groups to find their owners. A floating
  * SUM or AVG in such a group can round differently in each read, but its value doesn't choose any owner, even when
  * the lookup keys on another aggregate of the group, so finding them doesn't refuse it. A value that does decide
  * membership, such as a SUM a HAVING filter reads, is still checked.
  */
class SharedSumLookupCdfSpec extends IvmParitySpecBase("shared-sum-lookup") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def create(view: String, query: String): Unit = {
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    assertMvCorrect(view, query)
  }

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def grouped(prefix: String, having: String = "") =
    s"""SELECT g.*, COALESCE(m.name, 'Unknown') AS name FROM (
       | SELECT b.c, b.grp, t.tkey, SUM(b.wt) AS sv, AVG(b.n) AS an,
       |  CASE WHEN b.code = 'A' THEN SUM(b.n) ELSE COUNT(*) END AS mixed, COUNT(*) AS cnt
       | FROM ${prefix}_b b INNER JOIN ${prefix}_t t ON b.code = t.code
       | GROUP BY b.c, b.grp, t.tkey, b.code $having
       |) g LEFT JOIN ${prefix}_m m ON LOWER(TRIM(g.grp)) = m.grp""".stripMargin

  private def tables(prefix: String): Unit = {
    sql(s"CREATE TABLE ${prefix}_b (c STRING, grp STRING, code STRING, wt DOUBLE, n INT) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_t (code STRING, tkey INT) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_m (grp STRING, name STRING) USING DELTA")
    sql(
      s"INSERT INTO ${prefix}_b VALUES ('c1', 'G1', 'A', 4.5, 1), ('c1', 'G1', 'A', 8.25, 2), " +
        "('c2', 'G2', 'B', 2.5, 3)"
    )
    sql(s"INSERT INTO ${prefix}_t VALUES ('A', 1), ('B', 2)")
    sql(s"INSERT INTO ${prefix}_m VALUES ('g1', 'Group one')")
  }

  it("keeps floating sums and averages per group when a lookup change reaches groups of several rows") {
    tables("ssl_a")
    val query = grouped("ssl_a")
    create("ssl_a_mv", query)
    Seq(
      "UPDATE ssl_a_m SET name = 'First' WHERE grp = 'g1'",
      "INSERT INTO ssl_a_m VALUES ('g2', 'Group two')",
      "INSERT INTO ssl_a_b VALUES ('c2', 'G2', 'B', 0.75, 4)",
      "DELETE FROM ssl_a_m WHERE grp = 'g2'",
      "UPDATE ssl_a_b SET wt = 1.5 WHERE wt = 4.5",
      "INSERT INTO ssl_a_m VALUES ('g2', 'Back')",
      "UPDATE ssl_a_t SET tkey = 3 WHERE code = 'A'",
      "DELETE FROM ssl_a_b WHERE n = 2"
    ).foreach { change =>
      sql(change)
      withClue(s"after $change: ") {
        refresh("ssl_a_mv").getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect("ssl_a_mv", query)
      }
    }
  }

  it("still refuses a lookup change when a HAVING filter reads a floating sum of several rows") {
    tables("ssl_b")
    val query = grouped("ssl_b", "HAVING SUM(b.wt) > 3")
    create("ssl_b_mv", query)
    sql("UPDATE ssl_b_m SET name = 'First' WHERE grp = 'g1'")
    val failure = intercept[Exception](refresh("ssl_b_mv"))
    failure.getMessage should include("Ambiguous shared SUM lookup")
  }

  // Each event group looks up the latest row of its MIN(acct) in a STRICT view.
  private def latestAccount(prefix: String, on: String = ""): String = {
    sql(s"CREATE TABLE ${prefix}_events (did STRING, acct STRING, qty DOUBLE) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_accounts (acct STRING, t TIMESTAMP, k STRING) USING DELTA")
    sql(s"INSERT INTO ${prefix}_events VALUES ('s1', 's1', 1.0)")
    sql(s"INSERT INTO ${prefix}_accounts VALUES ('s1', TIMESTAMP'2026-12-23 05:00:00', 's1')")
    sql(
      s"CREATE MATERIALIZED VIEW ${prefix}_acct REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM ${prefix}_accounts"
    )
    s"""WITH base AS (SELECT did, MIN(acct) AS acct, SUM(qty) AS qty FROM ${prefix}_events GROUP BY did),
       |latest AS (
       |  SELECT acct, k FROM (
       |    SELECT acct, k, ROW_NUMBER() OVER (PARTITION BY acct ORDER BY t DESC, k DESC, STRUCT(*)) AS rn
       |    FROM ${prefix}_acct
       |  ) WHERE rn = 1
       |)
       |SELECT b.did, b.qty, COALESCE(l.k, '-1') AS acct_key
       |FROM base b LEFT JOIN latest l ON b.acct = l.acct$on
       |""".stripMargin
  }

  // Applies each batch, then refreshes the account view and the view under test, which must stay exact.
  private def refreshRounds(prefix: String, query: String, rounds: Seq[Seq[String]]): Unit =
    rounds.foreach { batch =>
      batch.foreach(sql)
      sql(s"REFRESH MATERIALIZED VIEW ${prefix}_acct")
      withClue(s"after ${batch.mkString("; ")}: ") {
        refresh(s"${prefix}_mv").getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(s"${prefix}_mv", query)
      }
    }

  it("keeps a floating sum of repeated rows when the lookup keys on another aggregate of its group") {
    val query = latestAccount("ssl_c")
    create("ssl_c_mv", query)
    refreshRounds(
      "ssl_c",
      query,
      Seq(
        Seq(
          "INSERT INTO ssl_c_events VALUES ('s1', 's1', 1.0), ('s2', 's2', 2.0), ('u0', 'u0', 100.0)",
          "INSERT INTO ssl_c_accounts VALUES ('s1', TIMESTAMP'2026-12-23 05:00:00', 's1'), " +
            "('s2', TIMESTAMP'2026-12-23 05:00:00', 's2'), ('u1', TIMESTAMP'2026-12-22 05:00:00', 'u1')"
        ),
        Seq(
          "INSERT INTO ssl_c_events VALUES ('u1', 'u1', 101.0)",
          "INSERT INTO ssl_c_accounts VALUES ('u0', TIMESTAMP'2026-12-22 05:00:00', 'u0')"
        ),
        Seq("UPDATE ssl_c_accounts SET k = 's1b' WHERE acct = 's1'"),
        Seq("DELETE FROM ssl_c_events WHERE did = 's2'", "INSERT INTO ssl_c_events VALUES ('s1', 's1', 1.0)")
      )
    )
  }

  it("keeps a floating sum of repeated rows that the lookup join also reads") {
    val query = latestAccount("ssl_d", " AND b.qty < 50")
    create("ssl_d_mv", query)
    refreshRounds(
      "ssl_d",
      query,
      Seq(
        Seq("INSERT INTO ssl_d_events VALUES ('s1', 's1', 1.0)"),
        Seq("UPDATE ssl_d_accounts SET k = 's1b' WHERE acct = 's1'"),
        Seq("INSERT INTO ssl_d_events VALUES ('s1', 's1', 60.0)"),
        Seq("UPDATE ssl_d_accounts SET k = 's1c' WHERE acct = 's1'")
      )
    )
  }
}
