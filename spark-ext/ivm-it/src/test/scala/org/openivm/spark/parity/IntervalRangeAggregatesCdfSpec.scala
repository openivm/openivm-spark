package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.optimizer.IntervalRangeAggregates
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class IntervalRangeAggregatesCdfSpec extends IvmParitySpecBase("interval-range-aggregates") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.ProfileRefreshKey -> "true")

  it("replaces both interval scans in the current snapshot and preserves downstream CDF") {
    sql("CREATE TABLE observations(k STRING, id INT, ts TIMESTAMP, outcome STRING) USING DELTA")
    sql("""INSERT INTO observations VALUES
      ('a', 1, TIMESTAMP '2026-01-01', 'FAIL'), ('a', 1, TIMESTAMP '2026-01-01', 'FAIL'),
      ('a', 2, TIMESTAMP '2026-01-02', NULL), ('a', 3, TIMESTAMP '2026-01-03', 'FAIL'),
      ('a', 4, TIMESTAMP '2026-01-04', 'PASS'), ('a', NULL, TIMESTAMP '2026-01-03', 'PASS'),
      ('b', 1, TIMESTAMP '2026-01-01', 'PASS'), ('b', 2, NULL, 'FAIL'),
      (NULL, 2, TIMESTAMP '2026-01-01', 'FAIL')""")
    val query     = """
      WITH anchors AS (SELECT k,id,MIN(ts) hi FROM observations GROUP BY k,id),
      history AS (SELECT k, MIN(ts) observed_start FROM observations GROUP BY k),
      bounds AS (
        SELECT a.k, a.id, a.hi, CASE WHEN h.observed_start > a.hi - INTERVAL 2 DAYS
          THEN h.observed_start ELSE a.hi - INTERVAL 2 DAYS END lo
        FROM anchors a INNER JOIN history h ON a.k = h.k
      ), joined AS (
        SELECT a.k, a.id, a.hi, a.lo, o.ts, o.outcome
        FROM bounds a INNER JOIN observations o ON a.k=o.k AND a.lo <= o.ts AND a.hi >= o.ts
      ), totals AS (
        SELECT k,id,hi,MIN(lo) obs_start,COUNT(*) n,SUM(CASE WHEN outcome='FAIL' THEN 1 ELSE 0 END) f
        FROM joined GROUP BY k,id,hi
      ), failures AS (
        SELECT k,id,MIN(ts) first_fail,MAX(ts) last_fail FROM joined WHERE outcome='FAIL' GROUP BY k,id
      )
      SELECT t.k,t.id,t.hi,t.obs_start,t.n,t.f, f.k AS matched_key,f.first_fail,f.last_fail
      FROM totals t LEFT JOIN failures f ON t.k=f.k AND t.id=f.id
    """
    val ambiguous = query.replace("FROM observations GROUP BY k,id)", "FROM observations GROUP BY k,id,ts)")
    assert(ambiguous != query)
    assert(IntervalRangeAggregates(spark.sql(ambiguous)).isEmpty)
    val duplicate = query.replace("ON a.k=o.k", "ON a.k=o.k AND a.k=o.outcome")
    val unsafe    = query.replace("outcome='FAIL'", "CAST(outcome AS INT)=1")
    Seq(duplicate, unsafe).foreach { variant =>
      assert(variant != query)
      assert(IntervalRangeAggregates(spark.sql(variant)).isEmpty)
    }

    sql(s"CREATE MATERIALIZED VIEW interval_mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(
      "CREATE MATERIALIZED VIEW interval_child REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM interval_mv WHERE k = 'a'"
    )
    sql("INSERT INTO observations VALUES ('a', 5, TIMESTAMP '2026-01-05', 'FAIL')")
    sql("UPDATE observations SET outcome='PASS' WHERE k='a' AND id=3")
    refreshMv("interval_mv")
    assertMvCorrect("interval_mv", query)
    refreshMv("interval_child")
    assertMvCorrect("interval_child", s"SELECT * FROM ($query) WHERE k = 'a'")
    val profile = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.split('.').last == "interval_mv")
    withClue(profile.map(_.stepName).mkString(", ")) {
      profile.count(_.stepName == "group_recompute_interval_prefix") shouldBe 1
    }
  }
}
