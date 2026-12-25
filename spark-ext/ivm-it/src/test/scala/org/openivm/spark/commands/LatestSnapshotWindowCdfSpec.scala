package org.openivm.spark.commands

import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A view that reads the latest snapshot of a table through an equality join to the table's one-row MAX, then windows
  * the rows it joins to it (#410). When the latest date moves, the owners of the old and the new date both change.
  */
class LatestSnapshotWindowCdfSpec extends IvmParitySpecBase("latest-snapshot-window") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def maintains(view: String, query: String, changes: String*): Unit = {
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    assertMvCorrect(view, query)
    changes.foreach { change =>
      withClue(s"$view after $change: ") {
        sql(change)
        sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS")
          .head()
          .getAs[String]("outcome") shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  // The latest instances, their keys exploded, and the latest history row of each instance at its date.
  it("maintains the latest snapshot's point-in-time windows as the latest date moves") {
    sql("CREATE TABLE lsw_d (id STRING, dt DATE, ks ARRAY<STRING>) USING DELTA")
    sql("CREATE TABLE lsw_h (k STRING, t TIMESTAMP, a STRING, b STRING) USING DELTA")
    sql("INSERT INTO lsw_d VALUES ('i1', DATE'2026-12-20', array('k1', 'k2')), ('i2', DATE'2026-12-20', array('k3'))")
    sql(
      "INSERT INTO lsw_h VALUES ('k1', TIMESTAMP'2026-12-19 00:00:00', 'a1', 'b1'), " +
        "('k3', TIMESTAMP'2026-12-18 00:00:00', 'a3', 'b3')"
    )
    maintains(
      "lsw_ready",
      """WITH di AS (SELECT d.id, d.dt, d.ks FROM lsw_d d INNER JOIN (SELECT MAX(dt) AS mdt FROM lsw_d) l
        |  ON d.dt = l.mdt),
        |kd AS (SELECT DISTINCT id, dt, EXPLODE(ks) AS k FROM di),
        |mc AS (SELECT kd.id, kd.dt, h.t, h.a, h.b FROM lsw_h h INNER JOIN kd ON h.k = kd.k
        |  WHERE h.t <= CAST(kd.dt AS TIMESTAMP)),
        |pit AS (SELECT DISTINCT id, dt,
        |  FIRST_VALUE(a, true) OVER (PARTITION BY id, dt ORDER BY t DESC NULLS LAST, STRUCT(*)
        |   ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS fa,
        |  FIRST_VALUE(b, true) OVER (PARTITION BY id, dt ORDER BY t DESC NULLS LAST, STRUCT(*)
        |   ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS fb
        |  FROM mc)
        |SELECT di.id, di.dt, COALESCE(p.fa, 'none') AS fa, COALESCE(p.fb, 'none') AS fb
        |FROM di LEFT JOIN pit p ON di.id = p.id AND di.dt = p.dt""".stripMargin,
      // A later date replaces every latest instance.
      "INSERT INTO lsw_d VALUES ('i3', DATE'2026-12-21', array('k1', 'k4')), ('i1', DATE'2026-12-21', array('k2'))",
      // History alone changes the point-in-time values of the latest date.
      "INSERT INTO lsw_h VALUES ('k1', TIMESTAMP'2026-12-20 12:00:00', 'a1b', 'b1b'), " +
        "('k4', TIMESTAMP'2026-12-20 06:00:00', 'a4', 'b4'), ('k9', TIMESTAMP'2026-12-20 00:00:00', 'a9', 'b9')",
      // An instance changes its keys at the latest date.
      "UPDATE lsw_d SET ks = array('k1') WHERE id = 'i1' AND dt = DATE'2026-12-21'",
      // Removing the latest date brings the previous one back.
      "DELETE FROM lsw_d WHERE dt = DATE'2026-12-21'"
    )
  }

  it("totals the rows of the latest date as it moves") {
    sql("CREATE TABLE lsw_s (id STRING, dt DATE, v INT) USING DELTA")
    sql("INSERT INTO lsw_s VALUES ('a', DATE'2026-12-01', 1), ('b', DATE'2026-12-01', 2), ('a', DATE'2026-11-30', 5)")
    maintains(
      "lsw_ranked",
      """SELECT s.id, s.dt, s.v, SUM(s.v) OVER (PARTITION BY s.dt) AS day_total
        |FROM lsw_s s INNER JOIN (SELECT MAX(dt) AS mdt FROM lsw_s) l ON s.dt = l.mdt""".stripMargin,
      "INSERT INTO lsw_s VALUES ('c', DATE'2026-12-02', 3)",
      "INSERT INTO lsw_s VALUES ('d', DATE'2026-12-02', 4), ('e', DATE'2026-11-29', 9)",
      "DELETE FROM lsw_s WHERE dt = DATE'2026-12-02'"
    )
  }

  // The view's final join: a target dimension keyed by a code computed from the latest statuses (#417).
  it("keeps the target of a code computed from the latest statuses as the dimension changes") {
    sql("CREATE TABLE lsw_t (id STRING, dt DATE, ks ARRAY<STRING>) USING DELTA")
    sql("CREATE TABLE lsw_m (k STRING, t TIMESTAMP, pa STRING, pb STRING) USING DELTA")
    sql("CREATE TABLE lsw_target (code STRING, target_key INT) USING DELTA")
    sql("INSERT INTO lsw_target VALUES ('PA', 1), ('PB', 2), ('UNKNOWN', 4)")
    sql("INSERT INTO lsw_t VALUES ('i1', DATE'2026-12-20', array('k1')), ('i2', DATE'2026-12-20', array('k2'))")
    sql(
      "INSERT INTO lsw_m VALUES ('k1', TIMESTAMP'2026-12-19 00:00:00', 'Yes', 'No'), " +
        "('k2', TIMESTAMP'2026-12-19 00:00:00', 'No', 'Yes')"
    )
    maintains(
      "lsw_targets",
      """WITH di AS (SELECT d.id, d.dt, d.ks FROM lsw_t d INNER JOIN (SELECT MAX(dt) AS mdt FROM lsw_t) l
        |  ON d.dt = l.mdt),
        |kd AS (SELECT DISTINCT id, dt, EXPLODE(ks) AS k FROM di),
        |mc AS (SELECT kd.id, kd.dt, m.t, m.pa, m.pb FROM lsw_m m INNER JOIN kd ON m.k = kd.k
        |  WHERE m.t <= CAST(kd.dt AS TIMESTAMP)),
        |pit AS (SELECT DISTINCT id, dt,
        |  FIRST_VALUE(pa, true) OVER (PARTITION BY id, dt ORDER BY t DESC NULLS LAST, STRUCT(*)
        |   ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS pa,
        |  FIRST_VALUE(pb, true) OVER (PARTITION BY id, dt ORDER BY t DESC NULLS LAST, STRUCT(*)
        |   ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) AS pb
        |  FROM mc),
        |classified AS (SELECT di.id, di.dt,
        |  CASE WHEN LOWER(COALESCE(p.pa, '')) = 'yes' THEN 'PA'
        |   WHEN LOWER(COALESCE(p.pb, '')) = 'yes' THEN 'PB' ELSE 'UNKNOWN' END AS code
        |  FROM di LEFT JOIN pit p ON di.id = p.id AND di.dt = p.dt)
        |SELECT c.id, c.dt, c.code, t.target_key FROM classified c INNER JOIN lsw_target t ON c.code = t.code""".stripMargin,
      // The target dimension alone changes.
      "UPDATE lsw_target SET target_key = 11 WHERE code = 'PA'",
      // A newer status moves an instance to another code.
      "INSERT INTO lsw_m VALUES ('k1', TIMESTAMP'2026-12-19 12:00:00', 'No', 'Yes')",
      // A target no instance has yet, then one every instance loses.
      "INSERT INTO lsw_target VALUES ('PC', 3)",
      "DELETE FROM lsw_target WHERE code = 'PB'"
    )
  }
}
