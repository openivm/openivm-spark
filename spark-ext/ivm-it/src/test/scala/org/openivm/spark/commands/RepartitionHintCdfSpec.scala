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
          Seq("incremental_executed", "no_pending_deltas") should contain(refresh(view).getAs[String]("outcome"))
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
}
