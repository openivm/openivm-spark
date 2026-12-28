package org.openivm.spark.commands

import org.apache.spark.sql.Row
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A window can read the rows a LATERAL VIEW generates, such as an unpivot with STACK or a list split with EXPLODE.
  * Each generated row comes from one input row, so a refresh repairs the partitions of the changed input rows,
  * directly, after a join and in one branch of a UNION ALL (#403).
  */
class GenerateWindowInputCdfSpec extends IvmParitySpecBase("generate-window-input") with CdfMode {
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
          // A change to a table the view doesn't read leaves it with nothing to refresh.
          Seq("incremental_executed", "no_pending_deltas", "cdf_net_zero_skip") should contain(
            refresh(view).getAs[String]("outcome")
          )
          assertMvCorrect(view, query)
        }
      }
    }
  }

  it("keeps the latest unpivoted value per key directly, after a join and in one branch of a UNION ALL") {
    sql("CREATE TABLE gwi_a_g (k STRING, d DATE, a INT, b INT) USING DELTA")
    sql("CREATE TABLE gwi_a_h (k STRING, d DATE, c INT) USING DELTA")
    sql("CREATE TABLE gwi_a_dim (k STRING, ck STRING) USING DELTA")
    sql("INSERT INTO gwi_a_g VALUES ('x', DATE'2026-12-20', 1, 2)")
    sql("INSERT INTO gwi_a_h VALUES ('x', DATE'2026-12-20', 5)")
    sql("INSERT INTO gwi_a_dim VALUES ('x', 'cx'), ('y', 'cy')")
    val stack = "LATERAL VIEW STACK(2, 'A', g.a, 'B', g.b) s AS code, n"
    maintains(
      Seq(
        "gwi_a_direct" -> s"""SELECT * FROM (
           | SELECT g.k, g.d, code, n, ROW_NUMBER() OVER (PARTITION BY g.k, g.d, code ORDER BY n DESC, STRUCT(*)) AS rn
           | FROM gwi_a_g g $stack
           |) WHERE rn = 1""".stripMargin,
        "gwi_a_joined" -> s"""SELECT * FROM (
           | SELECT x.ck, g.d, code, n, ROW_NUMBER() OVER (PARTITION BY x.ck, g.d, code ORDER BY n DESC, STRUCT(*)) AS rn
           | FROM gwi_a_g g INNER JOIN gwi_a_dim x ON g.k = x.k $stack
           |) WHERE rn = 1""".stripMargin,
        "gwi_a_union" -> s"""SELECT * FROM (
           | SELECT *, ROW_NUMBER() OVER (PARTITION BY k, d, code ORDER BY n DESC, STRUCT(*)) AS rn FROM (
           |  SELECT g.k, g.d, code, n FROM gwi_a_g g $stack
           |  UNION ALL
           |  SELECT h.k, h.d, 'C' AS code, h.c AS n FROM gwi_a_h h
           | )
           |) WHERE rn = 1""".stripMargin
      ),
      Seq(
        "INSERT INTO gwi_a_g VALUES ('y', DATE'2026-12-21', 3, 4), ('x', DATE'2026-12-20', 7, 0)",
        "INSERT INTO gwi_a_h VALUES ('y', DATE'2026-12-21', 6)",
        "UPDATE gwi_a_g SET b = 9 WHERE k = 'x' AND a = 1",
        "DELETE FROM gwi_a_g WHERE a = 7",
        "INSERT INTO gwi_a_dim VALUES ('z', 'cz')",
        "INSERT INTO gwi_a_g VALUES ('z', DATE'2026-12-22', 1, 1)",
        "DELETE FROM gwi_a_h"
      )
    )
  }

  it("keeps the latest row per exploded value, with and without a key the input row carries") {
    sql("CREATE TABLE gwi_b_rows (id INT, zones STRING, seen INT) USING DELTA")
    sql("INSERT INTO gwi_b_rows VALUES (1, 'a,b', 1), (2, 'b', 2), (3, 'c,a', 3)")
    val zone = "LATERAL VIEW EXPLODE(SPLIT(r.zones, ',')) z AS zone"
    maintains(
      Seq(
        "gwi_b_by_zone" -> s"""SELECT zone, id, seen FROM (
           | SELECT zone, r.id, r.seen, ROW_NUMBER() OVER (PARTITION BY zone ORDER BY r.seen DESC, STRUCT(*)) AS rn
           | FROM gwi_b_rows r $zone
           |) WHERE rn = 1""".stripMargin,
        "gwi_b_by_row" -> s"""SELECT r.id, zone, r.seen,
           | COUNT(*) OVER (PARTITION BY r.id) AS zones_of_row,
           | ROW_NUMBER() OVER (PARTITION BY r.id, zone ORDER BY r.seen, STRUCT(*)) AS copy
           |FROM gwi_b_rows r $zone""".stripMargin
      ),
      Seq(
        "INSERT INTO gwi_b_rows VALUES (4, 'b,d', 4), (1, 'a', 0)",
        "UPDATE gwi_b_rows SET zones = 'd' WHERE id = 2",
        "UPDATE gwi_b_rows SET seen = 9 WHERE id = 3",
        "DELETE FROM gwi_b_rows WHERE id = 4",
        "INSERT INTO gwi_b_rows VALUES (5, 'a,a', 5)"
      )
    )
  }
}
