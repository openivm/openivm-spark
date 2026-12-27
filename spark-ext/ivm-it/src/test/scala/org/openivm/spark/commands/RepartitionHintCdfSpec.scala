package org.openivm.spark.commands

import org.apache.spark.sql.Row
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A REPARTITION, COALESCE or REBALANCE hint only redistributes the rows it returns. A refresh traces and reads the
  * view as if the hint weren't there, so a hinted view refreshes exactly as the same view without the hint.
  */
class RepartitionHintCdfSpec extends IvmParitySpecBase("repartition-hint") with CdfMode {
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
          Seq("incremental_executed", "no_pending_deltas", "cdf_net_zero_skip") should contain(
            refresh(view).getAs[String]("outcome")
          )
          assertMvCorrect(view, query)
        }
      }
    }
  }

  it("keeps a grouped join and its lookup under REPARTITION, REPARTITION BY and REBALANCE hints") {
    sql(
      "CREATE TABLE rph_a_b (c STRING, grp STRING, outcome STRING, code STRING, kind STRING, tag STRING, " +
        "cnt INT, wt INT) USING DELTA"
    )
    sql("CREATE TABLE rph_a_t (code STRING, tkey INT) USING DELTA")
    sql("CREATE TABLE rph_a_m (grp STRING, name STRING) USING DELTA")
    sql(
      "INSERT INTO rph_a_b VALUES ('c1', 'G1', 'held', 'A', 'k1', 'B1', 3, 4), " +
        "('c1', 'G1', 'held', 'A', 'k2', 'B1', 0, 8)"
    )
    sql("INSERT INTO rph_a_t VALUES ('A', 1), ('B', 2)")
    sql("INSERT INTO rph_a_m VALUES ('g1', 'Group one')")
    def hinted(hint: String) =
      s"""SELECT /*+ $hint */ g.*, COALESCE(m.name, 'Unknown') AS name FROM (
         | SELECT b.c, b.grp, b.outcome, t.tkey, b.kind, b.tag,
         |  CASE WHEN b.kind = 'k1' THEN SUM(b.cnt) ELSE COUNT(*) END AS c1, COUNT(*) AS c2, SUM(b.wt) AS sv
         | FROM rph_a_b b INNER JOIN rph_a_t t ON b.code = t.code
         | GROUP BY b.c, b.grp, b.outcome, t.tkey, b.kind, b.tag
         |) g LEFT JOIN rph_a_m m ON LOWER(TRIM(g.grp)) = m.grp""".stripMargin
    maintains(
      Seq(
        "rph_a_repartition" -> hinted("REPARTITION(1)"),
        "rph_a_by_column"   -> hinted("REPARTITION(2, c)"),
        "rph_a_rebalance"   -> hinted("REBALANCE(c)")
      ),
      Seq(
        "INSERT INTO rph_a_b VALUES ('c2', 'G2', 'open', 'B', 'k1', 'B2', 5, 2), " +
          "('c1', 'G1', 'held', 'A', 'k1', 'B1', 1, 1)",
        "INSERT INTO rph_a_m VALUES ('g2', 'Group two')",
        "UPDATE rph_a_b SET cnt = 7 WHERE c = 'c2'",
        "UPDATE rph_a_t SET tkey = 3 WHERE code = 'B'",
        "DELETE FROM rph_a_b WHERE kind = 'k2'",
        "DELETE FROM rph_a_m WHERE grp = 'g1'"
      )
    )
  }

  it("keeps the latest row per key under a hint on the window and one on its result") {
    sql("CREATE TABLE rph_b_e (k STRING, ts INT, v INT) USING DELTA")
    sql("INSERT INTO rph_b_e VALUES ('a', 1, 10), ('a', 2, 20), ('b', 1, 30)")
    maintains(
      Seq(
        "rph_b_latest" -> """SELECT /*+ COALESCE(1) */ k, ts, v FROM (
           | SELECT /*+ REPARTITION(3, k) */ k, ts, v,
           |  ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC, v, STRUCT(*)) AS rn
           | FROM rph_b_e
           |) WHERE rn = 1""".stripMargin
      ),
      Seq(
        "INSERT INTO rph_b_e VALUES ('a', 3, 5), ('c', 1, 1)",
        "UPDATE rph_b_e SET ts = 9 WHERE k = 'b'",
        "DELETE FROM rph_b_e WHERE k = 'a' AND ts = 3"
      )
    )
  }

  it("numbers a monthly snapshot by its group keys under a hint on the SELECT that numbers it") {
    sql(
      "CREATE TABLE rph_c_inv (item STRING, month_key INT, ts INT, k2 INT, k3 INT, f BOOLEAN, cores INT) USING DELTA"
    )
    sql(
      "INSERT INTO rph_c_inv VALUES ('m1', 1, 1, 1, 1, TRUE, 4), ('m1', 1, 2, 2, 1, FALSE, 8), " +
        "('m2', 1, 1, 1, 1, TRUE, 2), ('m3', 2, 1, 1, 2, FALSE, 6)"
    )
    maintains(
      Seq(
        "rph_c_snapshot" -> """WITH latest AS (
           | SELECT *, ROW_NUMBER() OVER (PARTITION BY item, month_key ORDER BY ts DESC, STRUCT(*)) AS rn FROM rph_c_inv
           |), deduped AS (SELECT * FROM latest WHERE rn = 1),
           |agg AS (
           | SELECT month_key, k2, k3, SUM(CASE WHEN f THEN 1 ELSE 0 END) AS flagged, COUNT(DISTINCT item) AS items,
           |  SUM(cores) AS cores
           | FROM deduped GROUP BY ALL
           |)
           |SELECT /*+ REPARTITION(1) */
           | CAST(ROW_NUMBER() OVER (ORDER BY month_key, k2, k3) AS INT) AS primary_key, month_key, k2, k3,
           | CAST(flagged AS INT) AS flagged, CAST(items AS INT) AS items, CAST(cores AS INT) AS cores
           |FROM agg WHERE items > 0
           |SORT BY month_key, k2, k3 ASC""".stripMargin
      ),
      Seq(
        // A new item in a new group renumbers every later group.
        "INSERT INTO rph_c_inv VALUES ('m4', 1, 1, 1, 0, FALSE, 1)",
        // A newer event moves an item to another group, and an older one changes nothing.
        "INSERT INTO rph_c_inv VALUES ('m2', 1, 5, 2, 1, TRUE, 3), ('m3', 2, 0, 9, 9, TRUE, 9)",
        "UPDATE rph_c_inv SET cores = 7 WHERE item = 'm3'",
        "INSERT INTO rph_c_inv VALUES ('m5', 0, 1, 3, 3, TRUE, 5)",
        "DELETE FROM rph_c_inv WHERE item = 'm1'"
      )
    )
  }
}
