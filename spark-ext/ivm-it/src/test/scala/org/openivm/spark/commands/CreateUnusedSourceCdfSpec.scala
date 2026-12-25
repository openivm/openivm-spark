package org.openivm.spark.commands

import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.time.{Instant, ZoneOffset}

/** A definition can name a table only in a common table expression it never uses. CREATE binds every table the plan
  * reads to its captured snapshot, so it creates such a view, and its refreshes stay exact when that table changes.
  */
class CreateUnusedSourceCdfSpec extends IvmParitySpecBase("create-unused-source") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private def strategy(view: String): String =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get.refreshTypeName

  it("creates and refreshes a STRICT window view whose unused CTE alone names a table") {
    sql("CREATE TABLE cus_d (id STRING, dt DATE, ks ARRAY<STRING>) USING DELTA")
    sql("CREATE TABLE cus_dk (id STRING, dt DATE, k STRING) USING DELTA")
    sql("CREATE TABLE cus_h (k STRING, t TIMESTAMP, a STRING, b STRING, c STRING) USING DELTA")
    sql("INSERT INTO cus_d VALUES ('i1', DATE '2026-12-20', ARRAY('k1', 'k2')), ('i2', DATE '2026-12-20', ARRAY('k3'))")
    sql(
      "INSERT INTO cus_dk VALUES ('i1', DATE '2026-12-20', 'k1'), ('i1', DATE '2026-12-20', 'k2'), " +
        "('i2', DATE '2026-12-20', 'k3')"
    )
    sql(
      "INSERT INTO cus_h VALUES ('k1', TIMESTAMP '2026-12-01 00:00:00', 'Ready', NULL, 'NotReady'), " +
        "('k3', TIMESTAMP '2026-12-02 00:00:00', NULL, 'Ready', NULL)"
    )
    val window = "OVER (PARTITION BY id, dt ORDER BY t DESC NULLS LAST, STRUCT(*) " +
      "ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING)"
    val query =
      s"""WITH di AS (SELECT d.id, d.dt, d.ks FROM cus_d d),
         |kd AS (SELECT DISTINCT id, dt, k FROM cus_dk),
         |mc AS (SELECT kd.id, kd.dt, h.t, h.a, h.b, h.c FROM cus_h h INNER JOIN kd ON h.k = kd.k
         |  WHERE h.t <= CAST(kd.dt AS TIMESTAMP)),
         |pit AS (SELECT DISTINCT id, dt, FIRST_VALUE(a, true) $window AS fa, FIRST_VALUE(b, true) $window AS fb,
         |  FIRST_VALUE(c, true) $window AS fc FROM mc)
         |SELECT * FROM pit""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW cus_pit REFRESH POLICY INCREMENTAL STRICT AS $query")
    strategy("cus_pit") shouldBe "WINDOW_PARTITION"
    assertMvCorrect("cus_pit", query)

    sql("INSERT INTO cus_h VALUES ('k2', TIMESTAMP '2026-12-03 00:00:00', 'Ready', 'Ready', 'Ready')")
    sql("INSERT INTO cus_d VALUES ('i3', DATE '2026-12-21', ARRAY('k9'))")
    refreshMv("cus_pit")
    assertMvCorrect("cus_pit", query)
    sql("UPDATE cus_d SET ks = ARRAY('k1') WHERE id = 'i2'")
    refreshMv("cus_pit")
    assertMvCorrect("cus_pit", query)
  }

  it("creates and refreshes a clock-window view whose unused CTE alone names a table") {
    sql("CREATE TABLE cus_cw_a (k STRING, d DATE) USING DELTA")
    sql("CREATE TABLE cus_cw_b (k STRING) USING DELTA")
    sql("INSERT INTO cus_cw_a VALUES ('a', DATE '2026-03-01'), ('b', DATE '2026-03-09')")
    sql("INSERT INTO cus_cw_b VALUES ('x')")
    val query = "WITH unused AS (SELECT k FROM cus_cw_b), used AS (SELECT k, d FROM cus_cw_a) " +
      "SELECT k, d, current_date() AS as_of FROM used"
    val T0 = Instant.parse("2026-03-10T10:30:00Z")
    val T1 = T0.plusSeconds(86400L)
    def frozen(at: Instant): String =
      query.replace("current_date()", s"DATE '${at.atOffset(ZoneOffset.UTC).toLocalDate}'")
    EvaluationClock.withFixedClock(T0) {
      sql(s"CREATE MATERIALIZED VIEW cus_cw REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    }
    strategy("cus_cw") shouldBe RefreshTypeCode.ClockWindowRecomputeName
    assertMvCorrect("cus_cw", frozen(T0))

    sql("INSERT INTO cus_cw_a VALUES ('c', DATE '2026-03-11')")
    sql("INSERT INTO cus_cw_b VALUES ('y')")
    EvaluationClock.withFixedClock(T1)(refreshMv("cus_cw"))
    assertMvCorrect("cus_cw", frozen(T1))
  }

  private def unusedClocked(prefix: String, view: String, select: String): Unit = {
    sql(s"CREATE TABLE ${prefix}_e (id INT, d DATE, v INT) USING DELTA")
    sql(s"CREATE TABLE ${prefix}_x (id INT) USING DELTA")
    sql(
      s"INSERT INTO ${prefix}_e VALUES (1, DATE '2026-03-01', 10), (1, DATE '2026-03-05', 11), (2, DATE '2026-01-15', 20)"
    )
    sql(s"INSERT INTO ${prefix}_x VALUES (1)")
    val query = s"WITH unused AS (SELECT id FROM ${prefix}_x) $select"
    val T0    = Instant.parse("2026-03-10T10:30:00Z")
    def frozen(at: Instant): String =
      query.replace("current_date()", s"DATE '${at.atOffset(ZoneOffset.UTC).toLocalDate}'")
    EvaluationClock.withFixedClock(T0) {
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    }
    strategy(view) should not be RefreshTypeCode.FullRefreshName
    assertMvCorrect(view, frozen(T0))

    // The first write to the table only the unused CTE names, alone and then beside a write the view reads.
    sql(s"INSERT INTO ${prefix}_x VALUES (2)")
    EvaluationClock.withFixedClock(T0)(refreshMv(view))
    assertMvCorrect(view, frozen(T0))
    sql(s"INSERT INTO ${prefix}_e VALUES (2, DATE '2026-03-12', 21), (3, DATE '2026-03-11', 30)")
    sql(s"DELETE FROM ${prefix}_x WHERE id = 1")
    val T1 = T0.plusSeconds(3 * 86400L)
    EvaluationClock.withFixedClock(T1)(refreshMv(view))
    assertMvCorrect(view, frozen(T1))
  }

  it("refreshes a STRICT clock-bounded projection after a table only its unused CTE names changes") {
    unusedClocked("cus_cp", "cus_cp", "SELECT id, d, v FROM cus_cp_e WHERE d >= DATE_SUB(current_date(), 30)")
  }

  it("refreshes a STRICT clock-bounded latest row after a table only its unused CTE names changes") {
    unusedClocked(
      "cus_cr",
      "cus_cr",
      "SELECT id, d, v FROM (SELECT id, d, v, ROW_NUMBER() OVER (PARTITION BY id ORDER BY d DESC, v DESC) AS rn " +
        "FROM cus_cr_e WHERE d >= DATE_SUB(current_date(), 30)) WHERE rn = 1"
    )
  }
}
