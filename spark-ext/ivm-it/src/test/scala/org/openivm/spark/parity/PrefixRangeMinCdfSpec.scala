package org.openivm.spark.parity

import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.optimizer.PrefixRangeMin
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class PrefixRangeMinCdfSpec extends IvmParitySpecBase("prefix-range-min") with CdfMode {
  override protected def compiledProgramOnly: Boolean = true

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.WindowSnapshotCacheEnabledKey -> "true",
    FeatureGate.ProfileRefreshKey             -> "true"
  )

  it("replaces the recovery range aggregation inside a single-reader CDF window snapshot") {
    sql(
      "CREATE TABLE observations(k STRING, id INT, episode INT, stopped BOOLEAN, at_time TIMESTAMP, day_key INT) USING DELTA"
    )
    sql("""INSERT INTO observations VALUES
      ('a', 1, 0, TRUE, TIMESTAMP '2026-01-01', 1), ('a', 2, 0, TRUE, NULL, 2),
      ('a', 3, 0, FALSE, TIMESTAMP '2026-01-05', 9), ('a', 4, 1, TRUE, TIMESTAMP '2026-01-04', 4),
      ('a', 5, 1, FALSE, NULL, 6), ('a', 6, 1, FALSE, TIMESTAMP '2026-01-03', 7),
      ('b', 1, 0, TRUE, NULL, NULL), ('b', 2, 0, FALSE, NULL, NULL),
      ('c', 1, 0, TRUE, NULL, NULL), (NULL, 1, 0, TRUE, NULL, NULL), (NULL, 2, 0, FALSE, NULL, 8)""")
    val query        = """
      WITH ranked AS (
        SELECT *, ROW_NUMBER() OVER (PARTITION BY k ORDER BY id, struct(*)) AS seq FROM observations
      ), episodes AS (
        SELECT k, episode, MAX(seq) AS threshold FROM ranked WHERE stopped GROUP BY k,episode
      ), recovery AS (
        SELECT e.k, e.episode, MIN(r.at_time) AS next_time, MIN(r.day_key) AS next_day
        FROM episodes e INNER JOIN ranked r ON r.k=e.k AND r.seq>e.threshold AND NOT r.stopped
        GROUP BY e.k,e.episode
      )
      SELECT ROW_NUMBER() OVER (ORDER BY e.k,e.episode) AS id,e.k,e.episode,r.next_time,r.next_day
      FROM episodes e LEFT JOIN recovery r ON e.k=r.k AND e.episode=r.episode
    """
    val recoveryBody = query.take(query.indexOf("SELECT ROW_NUMBER() OVER (ORDER BY e.k,e.episode)"))
    val repeated     = recoveryBody.replace("r.k=e.k", "r.k=e.k AND e.episode=r.episode AND e.episode=r.id")
    assert(PrefixRangeMin(spark.sql(repeated + "SELECT * FROM recovery")).isEmpty)
    val ties      = spark.sql(recoveryBody.replace(" AND NOT r.stopped", "") + "SELECT * FROM recovery")
    val optimized = PrefixRangeMin(ties).getOrElse(fail("expected prefix eligibility with tied probe and run scores"))
    assert(ties.schema == optimized.schema)
    assert(ties.exceptAll(optimized).take(1).isEmpty)
    assert(optimized.exceptAll(ties).take(1).isEmpty)
    assert(optimized.filter("k = 'a' AND episode = 0").head().getAs[Int]("next_day") == 4)
    assert(optimized.filter("k = 'b' AND next_time IS NULL AND next_day IS NULL").count() == 1)
    assert(optimized.filter("k IS NULL OR k = 'c'").count() == 0)

    sql(s"CREATE MATERIALIZED VIEW history_mv REFRESH POLICY INCREMENTAL STRICT AS $query")
    sql(
      "CREATE MATERIALIZED VIEW history_child REFRESH POLICY INCREMENTAL STRICT AS SELECT * FROM history_mv WHERE k = 'a'"
    )
    sql("INSERT INTO observations VALUES ('a', 7, 1, FALSE, TIMESTAMP '2026-01-02', 3), ('c', 2, 0, FALSE, NULL, 7)")
    refreshMv("history_mv")
    assertMvCorrect("history_mv", query)
    refreshMv("history_child")
    assertMvCorrect("history_child", s"SELECT * FROM ($query) WHERE k = 'a'")
    val profile = RefreshProfileCatalog.scanAll(spark).filter(_.viewName.split('.').last == "history_mv")
    withClue(profile.map(_.stepName).mkString(", ")) {
      profile.count(_.stepName == "window_prefix_range_min") shouldBe 1
      profile.filter(_.stepName == "window_execution_scope").map(_.detail) shouldBe
        Seq("scope=affected_partitions;changed_keys=2;selected_rows=3")
    }
    sql("INSERT INTO observations VALUES ('a', 8, 2, TRUE, NULL, NULL)")
    refreshMv("history_mv")
    assertMvCorrect("history_mv", query)
    refreshMv("history_child")
    assertMvCorrect("history_child", s"SELECT * FROM ($query) WHERE k = 'a'")
  }
}
