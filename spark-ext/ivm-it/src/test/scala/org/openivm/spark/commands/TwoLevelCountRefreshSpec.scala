package org.openivm.spark.commands

import java.util.concurrent.{Callable, Executors, TimeUnit}

import org.openivm.spark.common.TwoLevelCountState
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class TwoLevelCountRefreshSpec extends IvmParitySpecBase("two-level-count-refresh") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.openivm.refresh.fullInputWitness.enabled" -> "true",
    "spark.openivm.profile.refresh"                  -> "true"
  )

  it("preserves grouped validation and lookup changes through ordinary CREATE and REFRESH") {
    sql("CREATE TABLE observations_a (metric STRING, k INT, publication STRING) USING DELTA")
    sql("CREATE TABLE observations_b (metric STRING, k INT, publication STRING) USING DELTA")
    sql("CREATE TABLE metric_registry (metric STRING) USING DELTA")
    sql("INSERT INTO observations_a VALUES ('m1', 1, 'this'), ('m1', 1, 'other'), ('m2', NULL, 'other')")
    sql("INSERT INTO observations_b VALUES ('m1', 2, 'this'), (NULL, 4, 'this'), ('m3', 1, NULL)")
    sql("INSERT INTO metric_registry VALUES ('m1'), ('m2')")
    sql("""CREATE MATERIALIZED VIEW counted_observations REFRESH POLICY AUTO AS
          |SELECT metric, k, publication, CURRENT_TIMESTAMP() AS observed FROM observations_a
          |UNION ALL SELECT metric, k, publication, CAST(NULL AS TIMESTAMP) FROM observations_b""".stripMargin)
    spark.sql(s"OPTIMIZE delta.`${mvDataLocation("counted_observations")}`")
    mvDataVersion("counted_observations") shouldBe 1L
    val query = """WITH grains AS (
                  |  SELECT metric, k, COUNT(*) AS n,
                  |    SUM(CASE WHEN publication = 'this' THEN 0 ELSE 1 END) AS foreign_rows
                  |  FROM counted_observations GROUP BY metric, k
                  |), metrics AS (
                  |  SELECT metric, SUM(n) AS rows, COUNT(*) AS grains, SUM(foreign_rows) AS foreign_rows,
                  |    SUM(CASE WHEN metric IS NULL OR k IS NULL THEN n ELSE 0 END) AS null_rows
                  |  FROM grains GROUP BY metric
                  |)
                  |SELECT m.metric, m.rows, m.grains, m.foreign_rows, m.null_rows, r.metric AS registered
                  |FROM metrics m LEFT JOIN metric_registry r ON m.metric = r.metric""".stripMargin
    sql(s"CREATE MATERIALIZED VIEW validation_counts REFRESH POLICY FULL AS $query")
    assertMvCorrect("validation_counts", query)
    def refreshAndCheck(): Unit = {
      refreshMv("counted_observations")
      refreshMv("validation_counts")
      assertMvCorrect("validation_counts", query)
    }
    sql("DELETE FROM observations_a WHERE publication = 'other'")
    sql("UPDATE observations_b SET k = 1, publication = 'other' WHERE metric = 'm1'")
    sql("INSERT INTO observations_b VALUES ('m4', 9, 'this'), ('m4', 9, 'this'), (NULL, NULL, NULL)")
    refreshAndCheck()
    sql("INSERT INTO metric_registry VALUES ('m4'), ('m4')")
    refreshAndCheck()
    sql("DELETE FROM observations_b")
    refreshAndCheck()
    val rows = sql("SHOW OPENIVM REFRESH PROFILE")
      .where("view_name LIKE '%validation_counts' AND step_name = 'two_level_count'")
      .select("detail")
      .collect()
      .map(_.getString(0))
      .toSeq
    rows.count(_ == "bootstrap") shouldBe 1
    rows.count(_ == "signed_changes") shouldBe 3
  }

  it("collects changes outside the shard session and leaves the cursor intact if collection fails") {
    val state   = new TwoLevelCountState.Store(spark, "default.staged_counts")
    val delta   = TwoLevelCountState.Delta(Array[Byte](1), "group", hasNullKey = false, 1L, 0L)
    val initial = state.applyChanges("source", 0L, None, bootstrap = true)(Iterator.single(delta))
    val before  = state.cursor
    before shouldBe Some(TwoLevelCountState.Cursor("source", 0L))
    val executor = Executors.newSingleThreadExecutor()
    try {
      intercept[IllegalStateException] {
        state.applyChanges("source", 1L, before, bootstrap = false) {
          Iterator.single(delta) ++ Iterator.single(delta).map { _ =>
            val cursor = executor.submit(new Callable[Option[TwoLevelCountState.Cursor]] {
              override def call(): Option[TwoLevelCountState.Cursor] = state.cursor
            })
            cursor.get(5L, TimeUnit.SECONDS) shouldBe before
            throw new IllegalStateException("change collection failed")
          }
        }
      }.getMessage shouldBe "change collection failed"
      state.cursor shouldBe before
      val totals = state.applyChanges("source", 0L, before, bootstrap = false)(Iterator.empty)
      totals shouldBe initial
    } finally executor.shutdownNow()
  }
}
