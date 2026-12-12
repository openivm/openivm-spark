package org.openivm.spark.commands

import java.util.concurrent.{Callable, Executors, TimeUnit}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{MvCatalog, TwoLevelCountState}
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

  it("rebuilds one stale index from the pinned producer when the feed is too large, then resumes signed replay") {
    val splitSize    = "spark.sql.files.maxPartitionBytes"
    val originalSize = spark.conf.get(splitSize)
    spark.conf.set(splitSize, "4k")
    try {
      sql("CREATE TABLE rebuild_base (metric STRING, k INT, publication STRING) USING DELTA")
      sql("CREATE TABLE rebuild_aux (metric STRING, k INT, publication STRING) USING DELTA")
      sql("ALTER TABLE rebuild_base SET TBLPROPERTIES ('comment' = 'recovery fixture')")
      sql("INSERT INTO rebuild_base SELECT 'm1', CAST(id AS INT), 'this' FROM range(32)")
      sql("INSERT INTO rebuild_base VALUES ('m0', -1, 'this')")
      sql("INSERT INTO rebuild_aux VALUES ('m2', -1, 'this')")
      sql(
        """CREATE MATERIALIZED VIEW rebuild_observations REFRESH POLICY FULL AS
            |SELECT metric, k, publication, CURRENT_TIMESTAMP() AS observed FROM rebuild_base
            |UNION ALL SELECT metric, k, publication, CAST(NULL AS TIMESTAMP) FROM rebuild_aux""".stripMargin
      )
      val query = """WITH grains AS (
                    | SELECT metric, k, COUNT(*) AS n, SUM(CASE WHEN publication = 'this' THEN 0 ELSE 1 END) AS f
                    | FROM rebuild_observations GROUP BY metric, k
                    |) SELECT metric, SUM(n) AS rows, COUNT(*) AS grains, SUM(f) AS flagged,
                    | SUM(CASE WHEN metric IS NULL OR k IS NULL THEN n ELSE 0 END) AS null_rows FROM grains GROUP BY metric""".stripMargin
      sql(s"CREATE MATERIALIZED VIEW default.rebuild_counts REFRESH POLICY FULL AS $query")
      assertMvCorrect("rebuild_counts", query)
      val state = new TwoLevelCountState.Store(spark, "default.rebuild_counts")
      def pathsFor(view: String) = sql("SHOW OPENIVM REFRESH PROFILE")
        .where(s"view_name LIKE '%$view' AND step_name = 'two_level_count'")
        .select("detail")
        .collect()
        .map(_.getString(0))
        .toSeq
      pathsFor("rebuild_counts") should contain("bootstrap")
      val initial      = state.cursor.get
      val producerPath = mvDataLocation("rebuild_observations")
      spark.sql(s"ALTER TABLE delta.`$producerPath` SET TBLPROPERTIES ('comment' = 'unwitnessed layout')")
      sql(s"CREATE MATERIALIZED VIEW default.rebuild_missing_counts REFRESH POLICY FULL AS $query")
      val missing = new TwoLevelCountState.Store(spark, "default.rebuild_missing_counts")
      missing.cursor shouldBe None
      for (round <- 1 to 8) sql(s"UPDATE rebuild_base SET publication = 'other-$round'")
      sql("DELETE FROM rebuild_base WHERE k = 0 OR metric = 'm0'")
      sql("INSERT INTO rebuild_base VALUES ('m1', 1, 'this'), ('m2', NULL, 'this')")
      refreshMv("rebuild_observations")
      val version = mvDataVersion("rebuild_observations")
      val log     = DeltaLog.forTable(spark, new Path(producerPath))
      val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier("rebuild_observations")).get
      ProjectedFullRefreshChanges.read(
        spark,
        log,
        meta.querySql,
        meta.sourceTables,
        initial.version,
        version,
        Seq("metric", "k", "publication"),
        maxScanBytes = math.max(log.getSnapshotAt(version).sizeInBytes, spark.sessionState.conf.filesMaxPartitionBytes)
      ) shouldBe Left("cdf_exceeds_snapshot")
      state.cursor shouldBe Some(initial)
      refreshMv("default.rebuild_counts")
      assertMvCorrect("rebuild_counts", query)
      state.cursor.map(_.version) shouldBe Some(version)
      refreshMv("default.rebuild_missing_counts")
      assertMvCorrect("rebuild_missing_counts", query)
      missing.cursor.map(_.version) shouldBe Some(version)
      refreshMv("default.rebuild_counts")
      state.cursor.map(_.version) shouldBe Some(version)

      sql("INSERT INTO rebuild_base VALUES ('m1', 64, 'this'), ('m0', 2, 'this')")
      refreshMv("rebuild_observations")
      refreshMv("default.rebuild_counts")
      assertMvCorrect("rebuild_counts", query)
      state.cursor.map(_.version) shouldBe Some(mvDataVersion("rebuild_observations"))
      val paths = pathsFor("rebuild_counts")
      paths.count(_ == "rebootstrap_cdf_exceeds_snapshot") shouldBe 1
      paths.count(_ == "bootstrap") shouldBe 2
      paths.count(_ == "signed_changes") shouldBe 1
      paths.filter(_.startsWith("rejected_")) shouldBe empty
      pathsFor("rebuild_missing_counts").count(_ == "rebootstrap_missing_index") shouldBe 1
    } finally spark.conf.set(splitSize, originalSize)
  }
}
