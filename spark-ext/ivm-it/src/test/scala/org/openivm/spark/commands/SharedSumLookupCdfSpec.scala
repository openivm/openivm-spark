package org.openivm.spark.commands

import org.apache.spark.sql.Row
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A lookup change reaches the groups it joins, and the refresh re-reads those groups to find their owners. A floating
  * SUM or AVG in such a group can round differently in each read, but its value doesn't choose any owner, so finding
  * them doesn't refuse it. A value that does decide membership, such as a SUM a HAVING filter reads, is still checked.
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
}
