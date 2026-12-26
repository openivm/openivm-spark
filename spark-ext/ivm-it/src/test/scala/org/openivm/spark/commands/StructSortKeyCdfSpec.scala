package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, Row}
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A `struct(...)` window sort key, such as the `struct(*)` tiebreak INCREMENTAL STRICT asks for, orders rows as its
  * fields do, whether it stays in the window or Spark computes it below the window as a column of its own (`_w1`). On
  * both lines the refresh reads it as its fields, as it reads them listed (#362), and CREATE, EXPLAIN and ALTER count
  * every column it holds as ordered, also beside another window of the same SELECT (#508).
  */
class StructSortKeyCdfSpec extends IvmParitySpecBase("struct-sort-key") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.ProfileRefreshKey -> "true", FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def create(view: String, policy: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  it("follows only the old and new winners of a partition whose ties a struct(*) breaks") {
    sql("CREATE TABLE ssk_hosts(id INT, room STRING, rev INT) USING DELTA")
    sql("CREATE TABLE ssk_log(meter STRING, room STRING, rev INT, active INT) USING DELTA")
    sql("CREATE TABLE ssk_reported(meter STRING) USING DELTA")
    sql("INSERT INTO ssk_hosts VALUES (1, 'one', 1), (2, 'two', 1), (3, 'none', 1), (4, 'three', 1)")
    sql("INSERT INTO ssk_hosts SELECT CAST(id AS INT), 'crowd', 1 FROM range(100, 140)")
    sql(
      """INSERT INTO ssk_log VALUES ('A', 'crowd', 1, 1), ('a', 'ONE', 2, 1), ('A', 'crowd', 99, 0),
        |('b', 'crowd', 1, 1), ('B', NULL, 2, 1), ('c', 'three', 1, 1)""".stripMargin
    )
    sql("INSERT INTO ssk_reported VALUES ('c')")
    val query =
      """WITH latest AS (
        | SELECT *, ROW_NUMBER() OVER (PARTITION BY LOWER(meter) ORDER BY rev DESC, struct(*)) AS pos
        | FROM ssk_log WHERE active = 1
        |), shown AS (
        | SELECT LOWER(COALESCE(l.room, 'NONE')) AS room
        | FROM latest l LEFT ANTI JOIN ssk_reported x ON LOWER(l.meter) = x.meter WHERE l.pos = 1
        |), totals AS (
        | SELECT room, COUNT(*) AS n FROM shown GROUP BY room
        |), hosts AS (
        | SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY rev DESC, struct(*)) AS pos FROM ssk_hosts
        |)
        |SELECT h.id, h.room, t.n FROM hosts h LEFT JOIN totals t ON h.room = t.room WHERE h.pos = 1""".stripMargin
    create("ssk_counts", "INCREMENTAL STRICT", query)
    Seq(
      // The old winner survives below a new one, and the inactive row must not hide it.
      "INSERT INTO ssk_log VALUES ('A', 'two', 3, 1)",
      // Removing the winner exposes the previous one again.
      "DELETE FROM ssk_log WHERE rev = 3",
      // Only membership moves.
      "UPDATE ssk_reported SET meter = 'b' WHERE meter = 'c'"
    ).foreach { change =>
      sql(change)
      withClue(s"after $change: ") {
        refresh("ssk_counts").getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect("ssk_counts", query)
      }
    }
    RefreshProfileCatalog
      .scanAll(spark)
      .exists(s => s.viewName.endsWith("ssk_counts") && s.stepName == "window_surviving_winners") shouldBe true
  }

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
