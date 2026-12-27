package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Windows whose rows reach the output through a RIGHT JOIN, which the refresh plans as the mirrored LEFT JOIN (#431).
  */
class RightJoinWindowCdfSpec extends IvmParitySpecBase("right-join-window") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  // The view reads `<p>_src` and a keyed dimension `<p>_dim`. After each change it refreshes incrementally and matches
  // its query; the group the first insert adds has no dimension row until a later change adds one.
  private def maintains(p: String, query: String): Unit = {
    sql(s"CREATE TABLE ${p}_src (g STRING, id STRING, ts TIMESTAMP) USING DELTA")
    sql(
      s"INSERT INTO ${p}_src VALUES ('a', 'r1', TIMESTAMP'2026-12-01 00:00:00'), " +
        s"('a', 'r2', TIMESTAMP'2026-12-01 06:00:00'), ('b', 'r3', TIMESTAMP'2026-12-02 00:00:00')"
    )
    sql(s"CREATE TABLE ${p}_dim_src (g STRING, owner STRING) USING DELTA")
    sql(s"INSERT INTO ${p}_dim_src VALUES ('a', 'o1'), ('b', 'o2')")
    sql(
      s"CREATE MATERIALIZED VIEW ${p}_dim REFRESH POLICY INCREMENTAL STRICT AS " +
        s"SELECT g, MAX(owner) AS owner FROM ${p}_dim_src GROUP BY g"
    )
    val view = s"${p}_mv"
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    assertMvCorrect(view, query)
    Seq(
      s"INSERT INTO ${p}_src VALUES ('a', 'r4', TIMESTAMP'2026-12-03 00:00:00'), " +
        s"('c', 'r5', TIMESTAMP'2026-12-03 01:00:00')",
      s"INSERT INTO ${p}_dim_src VALUES ('c', 'o3')",
      s"UPDATE ${p}_src SET ts = TIMESTAMP'2026-11-30 00:00:00' WHERE id = 'r3'",
      s"UPDATE ${p}_dim_src SET owner = 'o9' WHERE g = 'a'",
      s"DELETE FROM ${p}_src WHERE id = 'r1'"
    ).foreach { change =>
      sql(change)
      sql(s"REFRESH MATERIALIZED VIEW ${p}_dim")
      withClue(s"$view after $change: ") {
        sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS")
          .head()
          .getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  private def groups(p: String, labeled: Boolean = false): String = {
    val keys = if (labeled) "scope, g" else "g"
    val rows = if (labeled) "(SELECT 'X' AS scope, g, prev_ts FROM w)" else "w"
    s"""WITH w AS (SELECT g, ts, LAG(ts) OVER (PARTITION BY g ORDER BY ts, id, STRUCT(*)) AS prev_ts FROM ${p}_src),
       |s AS (SELECT $keys, COUNT(*) AS n, MAX(prev_ts) AS last_prev FROM $rows GROUP BY $keys)
       |""".stripMargin
  }

  it("numbers the groups of a partitioned window that a keyed dimension RIGHT JOINs") {
    maintains(
      "rjw_num",
      groups("rjw_num") +
        "SELECT ROW_NUMBER() OVER (ORDER BY s.g) AS k, d.owner, s.g, s.n, s.last_prev " +
        "FROM rjw_num_dim d RIGHT JOIN s ON d.g = s.g"
    )
  }

  it("numbers labeled groups that a keyed dimension RIGHT JOINs by the label, then their key") {
    maintains(
      "rjw_label",
      groups("rjw_label", labeled = true) +
        "SELECT ROW_NUMBER() OVER (ORDER BY s.scope, s.g) AS k, d.owner, s.scope, s.g, s.n, s.last_prev " +
        "FROM rjw_label_dim d RIGHT JOIN s ON d.g = s.g"
    )
  }
}
