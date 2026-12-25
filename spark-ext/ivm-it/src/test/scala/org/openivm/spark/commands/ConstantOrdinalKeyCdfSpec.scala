package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A global ROW_NUMBER ordered first by a scope label, a column that is constant in each set of rows it labels, over
  * groups of a partitioned window (#405).
  */
class ConstantOrdinalKeyCdfSpec extends IvmParitySpecBase("constant-ordinal-key") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  // After each change, the view refreshes incrementally and matches its query. A `dimension` is a keyed view the
  // query joins; the group the first insert adds has no row in it until a later change adds one.
  private def maintains(source: String, view: String, query: String, dimension: Option[String] = None): Unit = {
    sql(s"CREATE TABLE $source (g STRING, id STRING, ts TIMESTAMP) USING DELTA")
    sql(
      s"INSERT INTO $source VALUES ('a', 'r1', TIMESTAMP'2026-12-01 00:00:00'), " +
        s"('a', 'r2', TIMESTAMP'2026-12-01 06:00:00'), ('b', 'r3', TIMESTAMP'2026-12-02 00:00:00')"
    )
    dimension.foreach { d =>
      sql(s"CREATE TABLE ${d}_src (g STRING, owner STRING) USING DELTA")
      sql(s"INSERT INTO ${d}_src VALUES ('a', 'o1'), ('b', 'o2')")
      sql(
        s"CREATE MATERIALIZED VIEW $d REFRESH POLICY INCREMENTAL STRICT AS " +
          s"SELECT g, MAX(owner) AS owner FROM ${d}_src GROUP BY g"
      )
    }
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    assertMvCorrect(view, query)
    val dimensionChanges = dimension.toSeq.flatMap { d =>
      Seq(s"INSERT INTO ${d}_src VALUES ('c', 'o3')", s"UPDATE ${d}_src SET owner = 'o9' WHERE g = 'a'")
    }
    (Seq(
      s"INSERT INTO $source VALUES ('a', 'r4', TIMESTAMP'2026-12-03 00:00:00'), " +
        s"('c', 'r5', TIMESTAMP'2026-12-03 01:00:00')",
      s"UPDATE $source SET ts = TIMESTAMP'2026-11-30 00:00:00' WHERE id = 'r3'",
      s"DELETE FROM $source WHERE id = 'r1'"
    ) ++ dimensionChanges).foreach { change =>
      sql(change)
      dimension.foreach(d => sql(s"REFRESH MATERIALIZED VIEW $d"))
      withClue(s"$view after $change: ") {
        sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS")
          .head()
          .getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  private def gaps(source: String): String =
    s"WITH w AS (SELECT g, ts, LAG(ts) OVER (PARTITION BY g ORDER BY ts, id, STRUCT(*)) AS prev_ts FROM $source) "

  private def labeled(source: String): String =
    gaps(source) +
      """, s AS (
        | SELECT scope, g, COUNT(*) AS n, AVG(CAST(ts AS DOUBLE) - CAST(prev_ts AS DOUBLE)) AS avg_gap
        | FROM (SELECT 'X' AS scope, g, ts, prev_ts FROM w) GROUP BY scope, g
        |)
        |""".stripMargin

  it("numbers groups by a constant scope label they are grouped by, then their key") {
    maintains(
      "cok_label_src",
      "cok_label",
      labeled("cok_label_src") + "SELECT ROW_NUMBER() OVER (ORDER BY scope, g) AS k, scope, g, n, avg_gap FROM s"
    )
  }

  it("numbers groups by a constant added after their GROUP BY, then their key") {
    maintains(
      "cok_after_src",
      "cok_after",
      gaps("cok_after_src") +
        """, s AS (SELECT 'X' AS scope, g, COUNT(*) AS n, MAX(prev_ts) AS last_prev FROM w GROUP BY g)
          |SELECT ROW_NUMBER() OVER (ORDER BY scope, g) AS k, scope, g, n, last_prev FROM s""".stripMargin
    )
  }

  it("numbers the groups of two scopes by each scope's label, then the group key") {
    maintains(
      "cok_scopes_src",
      "cok_scopes",
      gaps("cok_scopes_src") +
        """, s AS (
          | SELECT 'PerGroup' AS scope, g AS item, COUNT(*) AS n FROM w GROUP BY g
          | UNION ALL
          | SELECT 'PerDay' AS scope, CAST(CAST(ts AS DATE) AS STRING) AS item, COUNT(*) AS n
          | FROM w GROUP BY CAST(CAST(ts AS DATE) AS STRING)
          |)
          |SELECT ROW_NUMBER() OVER (ORDER BY scope, item) AS k, scope, item, n FROM s""".stripMargin
    )
  }

  it("numbers labeled groups LEFT JOINed to a keyed dimension by the label, then their key") {
    maintains(
      "cok_left_src",
      "cok_left",
      labeled("cok_left_src") +
        """SELECT ROW_NUMBER() OVER (ORDER BY s.scope, s.g) AS k, d.owner, s.scope, s.g, s.n, s.avg_gap
          |FROM s LEFT JOIN cok_left_dim d ON s.g = d.g""".stripMargin,
      Some("cok_left_dim")
    )
  }

  it("numbers labeled groups joined to a keyed dimension by the label, then their key") {
    maintains(
      "cok_inner_src",
      "cok_inner",
      labeled("cok_inner_src") +
        """SELECT ROW_NUMBER() OVER (ORDER BY s.scope, s.g) AS k, d.owner, s.scope, s.g, s.n, s.avg_gap
          |FROM s JOIN cok_inner_dim d ON s.g = d.g""".stripMargin,
      Some("cok_inner_dim")
    )
  }
}
