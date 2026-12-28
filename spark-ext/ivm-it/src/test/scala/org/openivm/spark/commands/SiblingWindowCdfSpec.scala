package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, Row}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class SiblingWindowCdfSpec extends IvmParitySpecBase("sibling-window") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def create(view: String, policy: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  private def explained(view: String, query: String): String =
    sql(s"EXPLAIN CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
      .head()
      .getAs[String]("plan")

  it("accepts a struct(*) tiebreak beside a sibling window at CREATE, EXPLAIN and ALTER, and still refuses ties") {
    sql("CREATE TABLE ssk_s (k STRING, t TIMESTAMP, v INT, x STRING) USING DELTA")
    sql("CREATE TABLE ssk_f (k STRING, t TIMESTAMP, v INT, x STRING) USING DELTA")
    sql(
      """INSERT INTO ssk_s VALUES ('a', TIMESTAMP'2026-12-20 01:00:00', 1, 'p'),
        |('a', TIMESTAMP'2026-12-20 01:00:00', 2, NULL), ('b', TIMESTAMP'2026-12-20 02:00:00', 3, 'q')""".stripMargin
    )
    sql(
      """INSERT INTO ssk_f VALUES ('a', TIMESTAMP'2026-12-19 01:00:00', 7, 'r'),
        |('a', TIMESTAMP'2026-12-19 01:00:00', 8, 's'), ('c', TIMESTAMP'2026-12-18 01:00:00', 9, NULL)""".stripMargin
    )
    // The windows of one SELECT share the projection that computes struct(*), and a window with another OVER clause
    // passes on only the columns the SELECT reads, not every column the struct holds (#508).
    def single(order: String) =
      s"""SELECT k, COALESCE(x, 'z') AS xx, COUNT(v) OVER (PARTITION BY k) AS n,
         |ROW_NUMBER() OVER (PARTITION BY k ORDER BY $order) AS rn FROM ssk_s""".stripMargin
    def joined(order: String) =
      s"""SELECT c.k, c.t, COALESCE(f.x, c.x) AS xx, COUNT(f.v) OVER (PARTITION BY c.k, c.t) AS n,
         |ROW_NUMBER() OVER (PARTITION BY c.k, c.t ORDER BY f.t DESC, $order) AS rn
         |FROM ssk_s c LEFT JOIN ssk_f f ON c.k = f.k""".stripMargin
    val accepted = Seq("ssk_single" -> single("t DESC, STRUCT(*)"), "ssk_joined" -> joined("STRUCT(*)"))
    accepted.foreach { case (view, query) =>
      withClue(s"$view: ") {
        explained(view, query) should include("The Materialized View can be incrementally refreshed.")
        create(view, "INCREMENTAL STRICT", query)
        create(s"${view}_auto", "AUTO", query)
        sql(s"ALTER MATERIALIZED VIEW ${view}_auto SET REFRESH POLICY INCREMENTAL STRICT")
      }
    }
    // Rows that still tie are refused alike.
    Seq(
      "ssk_tied"   -> single("t DESC"),
      "ssk_subset" -> single("t DESC, STRUCT(k, t)"),
      "ssk_halves" -> joined("STRUCT(c.k, c.t, c.v)")
    ).foreach { case (view, query) =>
      withClue(s"$view: ") {
        explained(view, query) should include("- NONDETERMINISTIC_WINDOW_ORDER:")
        intercept[AnalysisException](create(view, "INCREMENTAL STRICT", query)).getMessage should include(
          s"`$view` cannot use INCREMENTAL STRICT: NONDETERMINISTIC_WINDOW_ORDER"
        )
        create(s"${view}_auto", "AUTO", query)
        intercept[AnalysisException](
          sql(s"ALTER MATERIALIZED VIEW ${view}_auto SET REFRESH POLICY INCREMENTAL STRICT")
        ).getMessage should include("NONDETERMINISTIC_WINDOW_ORDER")
      }
    }
    Seq(
      "INSERT INTO ssk_s VALUES ('a', TIMESTAMP'2026-12-20 01:00:00', 4, 'p'), " +
        "('c', TIMESTAMP'2026-12-21 01:00:00', 5, NULL)",
      "INSERT INTO ssk_f VALUES ('b', TIMESTAMP'2026-12-21 01:00:00', 6, 'u'), " +
        "('a', TIMESTAMP'2026-12-19 01:00:00', 7, 'r')",
      "UPDATE ssk_s SET x = 'w' WHERE v = 2",
      "DELETE FROM ssk_f WHERE v = 8"
    ).foreach { change =>
      sql(change)
      accepted.foreach { case (view, query) =>
        // The single-table view doesn't read ssk_f, so a change to it leaves that view nothing to apply.
        val outcome =
          if (view == "ssk_single" && change.contains("ssk_f")) "no_pending_deltas" else "incremental_executed"
        Seq(view, s"${view}_auto").foreach { refreshed =>
          withClue(s"$refreshed after $change: ") {
            refresh(refreshed).getAs[String]("outcome") shouldBe outcome
            assertMvCorrect(refreshed, query)
          }
        }
      }
    }
  }
}
