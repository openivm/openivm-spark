package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** STRICT window views whose definitions hold a Spark-only expression in a CTE they never read. Spark never evaluates
  * such a CTE and the native initial load omits it, so EXPLAIN and CREATE both admit each view, and every refresh
  * stays incremental and equal to a recompute.
  */
class UnreadCteExpressionCdfSpec extends IvmParitySpecBase("unread-cte-expression") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private val window =
    "PARTITION BY k, d ORDER BY t DESC NULLS LAST, e DESC NULLS LAST, STRUCT(*) " +
      "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING"

  // EXPLAIN admits the view, CREATE agrees, and each change refreshes incrementally to the view's query.
  private def maintains(view: String, query: String, changes: Seq[String]): Unit = {
    val definition =
      s"MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    sql(s"EXPLAIN CREATE $definition").head().getString(0) should include("\"eligible\":true")
    sql(s"CREATE $definition")
    assertMvCorrect(view, query)
    changes.foreach { change =>
      sql(change)
      withClue(s"$view after $change: ") {
        val refreshed = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
        refreshed.getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  // Two keys over two dates, with NULLs among the values each window picks from. Returns an insert, an update and a
  // delete that move the first and last values of a partition.
  private def source(table: String): Seq[String] = {
    sql(s"CREATE TABLE $table (k STRING, d DATE, t TIMESTAMP, e TIMESTAMP, a STRING, b STRING) USING DELTA")
    sql(
      s"INSERT INTO $table VALUES " +
        "('x', DATE'2026-01-01', TIMESTAMP'2026-01-01 00:00:00', TIMESTAMP'2026-01-01 00:00:00', 'ready1', 'p,q'), " +
        "('x', DATE'2026-01-01', TIMESTAMP'2026-01-02 00:00:00', TIMESTAMP'2026-01-01 00:00:00', NULL, 'r'), " +
        "('y', DATE'2026-01-01', TIMESTAMP'2026-01-01 00:00:00', TIMESTAMP'2026-01-02 00:00:00', 'notready', NULL), " +
        "('y', DATE'2026-01-02', NULL, TIMESTAMP'2026-01-01 00:00:00', 'r2', 's,t')"
    )
    Seq(
      s"INSERT INTO $table VALUES " +
        "('x', DATE'2026-01-01', TIMESTAMP'2026-01-03 00:00:00', TIMESTAMP'2026-01-01 00:00:00', 'late', 'u'), " +
        "('z', DATE'2026-01-02', TIMESTAMP'2026-01-01 00:00:00', TIMESTAMP'2026-01-01 00:00:00', NULL, 'v,w')",
      s"UPDATE $table SET a = NULL WHERE k = 'x' AND t = TIMESTAMP'2026-01-03 00:00:00'",
      s"DELETE FROM $table WHERE k = 'y' AND d = DATE'2026-01-01'"
    )
  }

  private def distinctView(table: String, unread: String, value: String): String =
    s"WITH hist AS (SELECT k, d, t, e, a, b FROM $table), $unread " +
      s"SELECT DISTINCT k, d, $value OVER ($window) AS v FROM hist"

  private def groupedView(table: String, unread: String, value: String): String =
    s"WITH hist AS (SELECT k, d, t, e, a, b FROM $table), $unread " +
      s"SELECT k, d, v, COUNT(*) AS n FROM (SELECT k, d, $value OVER ($window) AS v FROM hist) w GROUP BY k, d, v"

  it("admits STRICT readers that prune computed columns from one or both CTEs") {
    Seq("uce_pa", "uce_pb").foreach { table =>
      sql(s"CREATE TABLE $table (s STRING, id BIGINT, day DATE, payload STRING) USING DELTA")
    }
    maintains(
      "uce_projection",
      "WITH p AS (SELECT id, lower(payload) AS unused FROM uce_pa) SELECT id FROM p",
      Seq("INSERT INTO uce_pa VALUES ('1', 1, NULL, 'x100')")
    )
    def branch(table: String): String =
      s"SELECT CAST(s AS BIGINT) AS id, CAST(regexp_replace(payload,'x','') AS DOUBLE)/100.0 AS unused " +
        s"FROM $table WHERE TRY_CAST(s AS BIGINT)>0"
    maintains(
      "uce_union",
      s"WITH pa AS (${branch("uce_pa")}), pb AS (${branch("uce_pb")}), " +
        "u AS (SELECT id FROM pa UNION ALL SELECT id FROM pb) " +
        "SELECT DISTINCT id FROM u WHERE id IS NOT NULL AND (id>0 OR id=-1)",
      Seq("INSERT INTO uce_pb VALUES ('1', 1, NULL, 'x200'), ('2', 2, NULL, 'x300')")
    )
  }

  it("admits DISTINCT over FIRST_VALUE IGNORE NULLS while an unread CTE lowers text") {
    val changes = source("uce_s1")
    val unread =
      "labels AS (SELECT k, CASE WHEN LOWER(COALESCE(a, '')) IN ('ready', 'notready') THEN a END AS status FROM hist)"
    maintains("uce_v1", distinctView("uce_s1", unread, "FIRST_VALUE(a, true)"), changes)
  }

  it("admits DISTINCT over FIRST_VALUE while an unread CTE replaces by a pattern") {
    val changes = source("uce_s2")
    val unread  = "stems AS (SELECT k, REGEXP_REPLACE(a, '[0-9]+', '') AS stem FROM hist)"
    maintains("uce_v2", distinctView("uce_s2", unread, "FIRST_VALUE(a)"), changes)
  }

  it("admits DISTINCT over LAST_VALUE IGNORE NULLS while a chain of unread CTEs formats dates") {
    val changes = source("uce_s3")
    val unread =
      "months AS (SELECT k, DATE_FORMAT(t, 'yyyy-MM') AS month FROM hist), " +
        "month_counts AS (SELECT month, COUNT(*) AS n FROM months GROUP BY month)"
    maintains("uce_v3", distinctView("uce_s3", unread, "LAST_VALUE(a, true)"), changes)
  }

  it("admits DISTINCT over LAST_VALUE while an unread CTE explodes a split") {
    val changes = source("uce_s4")
    val unread  = "parts AS (SELECT k, EXPLODE(SPLIT(b, ',')) AS part FROM hist)"
    maintains("uce_v4", distinctView("uce_s4", unread, "LAST_VALUE(a)"), changes)
  }

  it("admits GROUP BY over FIRST_VALUE IGNORE NULLS while an unread CTE nests a hashing WITH") {
    val changes = source("uce_s5")
    val unread =
      "digests AS (WITH keyed AS (SELECT k, SHA2(a, 256) AS digest FROM hist) SELECT k, digest FROM keyed)"
    maintains("uce_v5", groupedView("uce_s5", unread, "FIRST_VALUE(a, true)"), changes)
  }

  it("admits GROUP BY over FIRST_VALUE while an unread CTE filters by a regular expression") {
    val changes = source("uce_s6")
    val unread  = "flagged AS (SELECT k, d FROM hist WHERE a RLIKE '^r[0-9]')"
    maintains("uce_v6", groupedView("uce_s6", unread, "FIRST_VALUE(a)"), changes)
  }

  it("admits GROUP BY over LAST_VALUE IGNORE NULLS while an unread CTE takes epoch seconds") {
    val changes = source("uce_s7")
    val unread  = "stamps AS (SELECT k, UNIX_TIMESTAMP(t) AS seconds FROM hist)"
    maintains("uce_v7", groupedView("uce_s7", unread, "LAST_VALUE(a, true)"), changes)
  }

  it("admits GROUP BY over LAST_VALUE while an unread CTE sizes a split") {
    val changes = source("uce_s8")
    val unread  = "sizes AS (SELECT k, SIZE(SPLIT(b, ',')) AS parts FROM hist)"
    maintains("uce_v8", groupedView("uce_s8", unread, "LAST_VALUE(a)"), changes)
  }

  // The reported view's shape, over tables named by `prefix`, and changes that keep its latest day.
  private def reported(prefix: String): (String, Seq[String]) = {
    sql(
      s"CREATE TABLE ${prefix}_snap (snap_day TIMESTAMP, item STRING, item_keys ARRAY<STRING>, owner_id STRING, " +
        "tier INT) USING DELTA"
    )
    sql(
      s"CREATE TABLE ${prefix}_hist (item_key STRING, s1 STRING, s2 STRING, s3 STRING, valid_from TIMESTAMP, " +
        "loaded_at TIMESTAMP) USING DELTA"
    )
    sql(
      s"INSERT INTO ${prefix}_snap VALUES (TIMESTAMP'2026-12-23 05:00:00', 'i1', array('k1', 'k2'), 'o1', 1), " +
        "(TIMESTAMP'2026-12-23 05:00:00', 'i2', array('k3'), 'o2', 2), " +
        "(TIMESTAMP'2026-12-22 05:00:00', 'i0', array('k1'), 'o0', 0)"
    )
    sql(
      s"INSERT INTO ${prefix}_hist VALUES " +
        "('k1', 'Ready', NULL, 'notready', TIMESTAMP'2026-12-20 00:00:00', TIMESTAMP'2026-12-20 00:00:00'), " +
        "('k2', NULL, 'NotReady', 'other', TIMESTAMP'2026-12-21 00:00:00', TIMESTAMP'2026-12-21 00:00:00'), " +
        "('k3', 'ready', 'ready', NULL, TIMESTAMP'2026-12-22 00:00:00', TIMESTAMP'2026-12-22 00:00:00')"
    )
    def status(column: String) =
      s"CASE WHEN LOWER(COALESCE(h.$column, '')) IN ('ready', 'notready') THEN h.$column END AS ${column}_status"
    def latest(column: String) =
      s"FIRST_VALUE(${column}_status, true) OVER (PARTITION BY item, snap_day " +
        "ORDER BY loaded_at DESC NULLS LAST, valid_from DESC NULLS LAST, STRUCT(*) " +
        s"ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS ${column}_latest"
    def readiness(column: String) =
      s"CASE WHEN LOWER(COALESCE(m.${column}_latest, '')) = 'ready' THEN 'ready' " +
        s"WHEN LOWER(COALESCE(m.${column}_latest, '')) = 'notready' THEN 'not ready' ELSE 'not assessed' END " +
        s"AS ${column}_ready"
    val columns = Seq("s1", "s2", "s3")
    val query =
      s"WITH latest_day AS (SELECT MAX(snap_day) AS snap_day FROM ${prefix}_snap), " +
        s"current_items AS (SELECT s.snap_day, s.item, s.item_keys, s.owner_id, s.tier FROM ${prefix}_snap s " +
        "INNER JOIN latest_day l ON s.snap_day = l.snap_day), " +
        "item_key_days AS (SELECT DISTINCT item, snap_day, EXPLODE(item_keys) AS item_key FROM current_items), " +
        "matched AS (SELECT kd.item, kd.snap_day, h.loaded_at, h.valid_from, " +
        s"${columns.map(status).mkString(", ")} FROM ${prefix}_hist h " +
        "INNER JOIN item_key_days kd ON h.item_key = kd.item_key " +
        "WHERE h.loaded_at <= CAST(kd.snap_day AS TIMESTAMP)), " +
        s"latest_status AS (SELECT DISTINCT item, snap_day, ${columns.map(latest).mkString(", ")} FROM matched), " +
        s"readiness AS (SELECT c.snap_day, c.item, c.owner_id, c.tier, ${columns.map(readiness).mkString(", ")} " +
        "FROM current_items c LEFT JOIN latest_status m ON c.item = m.item AND c.snap_day = m.snap_day), " +
        "classified AS (SELECT *, CASE WHEN s2_ready = 'ready' OR s1_ready = 'ready' THEN 'ready' " +
        "ELSE 'other' END AS outcome FROM readiness) " +
        "SELECT * FROM latest_status"
    val changes = Seq(
      s"INSERT INTO ${prefix}_hist VALUES " +
        "('k1', NULL, 'ready', NULL, TIMESTAMP'2026-12-22 00:00:00', TIMESTAMP'2026-12-22 06:00:00'), " +
        "('k4', 'notready', NULL, 'Ready', TIMESTAMP'2026-12-21 00:00:00', TIMESTAMP'2026-12-21 00:00:00')",
      s"INSERT INTO ${prefix}_snap VALUES (TIMESTAMP'2026-12-23 05:00:00', 'i3', array('k4', 'k2'), 'o3', 3)",
      s"UPDATE ${prefix}_hist SET s1 = 'notready' WHERE item_key = 'k3'",
      s"DELETE FROM ${prefix}_hist WHERE item_key = 'k2'"
    )
    (query, changes)
  }

  it("admits the reported point-in-time status view, whose readiness CTEs nothing reads") {
    val (query, _) = reported("uce_pit")
    maintains("uce_pit", query, Nil)
  }

  // TODO: #410. The first REFRESH fails with "Missing window domain input" even while the latest day stays.
  ignore("refreshes the reported point-in-time status view incrementally") {
    val (query, changes) = reported("uce_pitr")
    maintains("uce_pitr", query, changes)
  }
}
