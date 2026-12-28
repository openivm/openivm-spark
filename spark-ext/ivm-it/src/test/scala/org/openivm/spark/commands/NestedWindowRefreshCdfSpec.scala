package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, Row}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class NestedWindowRefreshCdfSpec extends IvmParitySpecBase("nested-window-refresh") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def create(view: String, query: String, policy: String = "INCREMENTAL STRICT"): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  // After each change, every view refreshes incrementally and matches its query.
  private def maintains(views: Seq[(String, String)], changes: Seq[String], upstream: Seq[String] = Nil): Unit = {
    views.foreach { case (view, query) => create(view, query) }
    changes.foreach { change =>
      sql(change)
      upstream.foreach(refreshMv)
      views.foreach { case (view, query) =>
        withClue(s"$view after $change: ") {
          refresh(view).getAs[String]("outcome") shouldBe "incremental_executed"
          assertMvCorrect(view, query)
        }
      }
    }
  }

  private def latest(source: String): String =
    s"WITH f AS (SELECT k, v, t, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC, struct(*)) AS rn FROM $source), " +
      "l AS (SELECT k, v FROM f WHERE rn = 1) "

  it("numbers the latest row per key by that key and struct(*), with a joined keyed view and an unknown member") {
    sql("CREATE TABLE nwr_img_src (image STRING, snap DATE, repo STRING) USING DELTA")
    sql("CREATE TABLE nwr_own_src (image STRING, owner STRING) USING DELTA")
    sql(
      "INSERT INTO nwr_img_src VALUES ('b', DATE'2026-12-01', 'r1'), ('b', DATE'2026-12-02', 'r2'), " +
        "('d', DATE'2026-12-01', 'r3')"
    )
    sql("INSERT INTO nwr_own_src VALUES ('b', 'zed'), ('b', 'amy'), ('d', 'bob')")
    sql(
      "CREATE MATERIALIZED VIEW nwr_owner AS " +
        "SELECT image, MIN(owner) AS owner, COUNT(*) AS owners FROM nwr_own_src GROUP BY image"
    )
    val query =
      """WITH findings AS (
        | SELECT image, repo, snap, ROW_NUMBER() OVER (PARTITION BY image ORDER BY snap DESC, STRUCT(*)) AS rn
        | FROM nwr_img_src WHERE image IS NOT NULL
        |), latest AS (SELECT image, repo FROM findings WHERE rn = 1),
        |known AS (
        | SELECT CAST(ROW_NUMBER() OVER (ORDER BY l.image, STRUCT(*)) AS INT) AS image_key,
        |  l.image, l.repo, o.owner, COALESCE(o.owners, 0) AS owners, FALSE AS is_unknown
        | FROM latest AS l LEFT JOIN nwr_owner AS o ON l.image = o.image
        |)
        |SELECT * FROM known
        |UNION ALL
        |SELECT CAST(-1 AS INT), 'Unknown', CAST(NULL AS STRING), CAST(NULL AS STRING), CAST(0 AS BIGINT), TRUE""".stripMargin
    maintains(
      Seq("nwr_img_dim" -> query),
      Seq(
        "INSERT INTO nwr_img_src VALUES ('a', DATE'2026-12-03', 'r4'), ('c', DATE'2026-12-03', 'r5')",
        "UPDATE nwr_img_src SET repo = 'r9' WHERE image = 'b' AND snap = DATE'2026-12-02'",
        "DELETE FROM nwr_img_src WHERE image = 'a'",
        "INSERT INTO nwr_own_src VALUES ('d', 'abe'), ('c', 'cat')"
      ),
      upstream = Seq("nwr_owner")
    )
  }

  it("numbers a daily grain with rolling sums and keyed dimensions by its GROUP BY key and struct(*)") {
    sql("CREATE TABLE nwr_out_src (day DATE, suite STRING, outcome STRING) USING DELTA")
    sql("CREATE TABLE nwr_suite_src (suite STRING, name STRING) USING DELTA")
    sql("CREATE TABLE nwr_cal_src (day DATE) USING DELTA")
    sql(
      "INSERT INTO nwr_out_src VALUES (DATE'2026-12-01', 's1', 'PASS'), (DATE'2026-12-01', 's1', 'FAIL'), " +
        "(DATE'2026-12-02', 's1', 'PASS'), (DATE'2026-12-01', 's2', 'PASS')"
    )
    sql("INSERT INTO nwr_suite_src VALUES ('s1', 'one'), ('s2', 'two'), ('s3', 'three')")
    sql("INSERT INTO nwr_cal_src SELECT DATE_ADD(DATE'2026-11-28', CAST(id AS INT)) FROM range(10)")
    sql("CREATE MATERIALIZED VIEW nwr_suite AS SELECT suite, MIN(name) AS name FROM nwr_suite_src GROUP BY suite")
    sql(
      "CREATE MATERIALIZED VIEW nwr_date AS SELECT CAST(DATE_FORMAT(day, 'yyyyMMdd') AS INT) AS date_key, " +
        "MIN(day) AS day FROM nwr_cal_src GROUP BY CAST(DATE_FORMAT(day, 'yyyyMMdd') AS INT)"
    )
    val query =
      """WITH daily AS (
        | SELECT day, suite, COUNT(*) AS builds, SUM(CASE WHEN outcome = 'FAIL' THEN 1 ELSE 0 END) AS failures
        | FROM nwr_out_src WHERE suite IS NOT NULL GROUP BY day, suite
        |), rolling AS (
        | SELECT d.*, CAST(SUM(d.builds) OVER (PARTITION BY d.suite ORDER BY d.day
        |  ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS INT) AS builds_7d
        | FROM daily d
        |)
        |SELECT CAST(ROW_NUMBER() OVER (ORDER BY d.day, d.suite, STRUCT(*)) AS INT) AS fact_key,
        | s.name, dd.date_key, d.day, d.suite, CAST(d.builds AS INT) AS builds, CAST(d.failures AS INT) AS failures,
        | d.builds_7d
        |FROM rolling d
        |LEFT JOIN nwr_suite s ON d.suite = s.suite
        |LEFT JOIN nwr_date dd ON CAST(DATE_FORMAT(d.day, 'yyyyMMdd') AS INT) = dd.date_key""".stripMargin
    maintains(
      Seq("nwr_daily" -> query),
      Seq(
        "INSERT INTO nwr_out_src VALUES (DATE'2026-11-30', 's2', 'FAIL'), (DATE'2026-12-03', 's3', 'PASS')",
        "INSERT INTO nwr_out_src VALUES (DATE'2026-12-01', 's1', 'FAIL')",
        "DELETE FROM nwr_out_src WHERE day = DATE'2026-12-02'",
        "UPDATE nwr_suite_src SET name = 'uno' WHERE suite = 's1'"
      ),
      upstream = Seq("nwr_suite")
    )
  }

  it("numbers failure episodes by a prefix that includes their GROUP BY key, and by a hidden key one that hides it") {
    sql("CREATE TABLE nwr_run_src (pipeline INT, suite STRING, seq INT, outcome STRING) USING DELTA")
    sql(
      "INSERT INTO nwr_run_src VALUES (1, 's', 1, 'FAIL'), (1, 's', 2, 'FAIL'), (1, 's', 3, 'PASS'), " +
        "(1, 's', 4, 'FAIL'), (1, 's', 5, 'FAIL'), (2, 's', 1, 'FAIL'), (2, 's', 2, 'FAIL')"
    )
    def episodes(order: String, grain: String): String =
      s"""WITH failed AS (
         | SELECT r.*, r.seq - ROW_NUMBER() OVER (PARTITION BY r.pipeline, r.suite ORDER BY r.seq, STRUCT(*)) AS grp
         | FROM nwr_run_src r WHERE r.outcome = 'FAIL'
         |), episodes AS (
         | SELECT pipeline, suite, grp, MIN(seq) AS first_seq, MAX(seq) AS last_seq, CAST(COUNT(*) AS INT) AS fails
         | FROM failed GROUP BY pipeline, suite, grp HAVING COUNT(*) >= 2
         |)
         |SELECT CAST(ROW_NUMBER() OVER (ORDER BY $order, STRUCT(*)) AS INT) AS fact_key,
         | e.pipeline, e.suite, $grain e.first_seq, e.last_seq, e.fails
         |FROM episodes e""".stripMargin
    maintains(
      Seq(
        "nwr_episode"        -> episodes("e.pipeline, e.suite, e.first_seq, e.grp", "e.grp,"),
        "nwr_episode_hidden" -> episodes("e.pipeline, e.suite, e.first_seq", "")
      ),
      Seq(
        "INSERT INTO nwr_run_src VALUES (0, 's', 1, 'FAIL'), (0, 's', 2, 'FAIL')",
        "INSERT INTO nwr_run_src VALUES (1, 's', 6, 'FAIL')",
        "UPDATE nwr_run_src SET outcome = 'FAIL' WHERE pipeline = 1 AND seq = 3",
        "DELETE FROM nwr_run_src WHERE pipeline = 2"
      )
    )
  }

  it("keeps a failure number over DISTINCT rows and struct(*) private to the joins that pair repairs") {
    sql("CREATE TABLE nwr_build_src (pipeline INT, build INT, result STRING, finish INT) USING DELTA")
    sql("CREATE TABLE nwr_fail_src (pipeline INT, build INT, suite STRING) USING DELTA")
    sql(
      "INSERT INTO nwr_build_src VALUES (1, 10, 'failed', 1), (1, 11, 'failed', 2), (1, 12, 'succeeded', 3), " +
        "(2, 20, 'failed', 1), (2, 21, 'succeeded', 2)"
    )
    sql("INSERT INTO nwr_fail_src VALUES (1, 10, 'a'), (1, 11, 'a'), (1, 11, 'b'), (2, 20, 'a'), (2, 20, 'a')")
    val query =
      """WITH builds_idx AS (
        | SELECT pipeline, build, result, finish,
        |  ROW_NUMBER() OVER (PARTITION BY pipeline ORDER BY finish, build, STRUCT(*)) AS build_idx
        | FROM nwr_build_src
        |), failures_raw AS (
        | SELECT DISTINCT pipeline, build AS failed_build, suite FROM nwr_fail_src
        |), failures AS (
        | SELECT ROW_NUMBER() OVER (ORDER BY f.pipeline, f.failed_build, f.suite, STRUCT(*)) AS failure_id, f.*
        | FROM failures_raw f
        |), failure_builds AS (
        | SELECT f.failure_id, f.pipeline, f.failed_build, f.suite, b.build_idx AS failed_idx
        | FROM failures f INNER JOIN builds_idx b ON f.pipeline = b.pipeline AND f.failed_build = b.build
        |), candidates AS (
        | SELECT f.failure_id, b.build AS repair_build,
        |  ROW_NUMBER() OVER (PARTITION BY f.failure_id ORDER BY b.build_idx, STRUCT(*)) AS candidate_rank
        | FROM failure_builds f INNER JOIN builds_idx b ON f.pipeline = b.pipeline AND f.failed_idx < b.build_idx
        | WHERE b.result = 'succeeded'
        |)
        |SELECT f.pipeline, f.suite, f.failed_build, c.repair_build
        |FROM failure_builds f LEFT JOIN candidates c ON f.failure_id = c.failure_id AND c.candidate_rank = 1""".stripMargin
    maintains(
      Seq("nwr_repairs" -> query),
      Seq(
        "INSERT INTO nwr_fail_src VALUES (0, 10, 'z'), (1, 12, 'c')",
        "INSERT INTO nwr_build_src VALUES (2, 22, 'succeeded', 0), (0, 10, 'failed', 1), (0, 11, 'succeeded', 2)",
        "DELETE FROM nwr_fail_src WHERE suite = 'a' AND pipeline = 1"
      )
    )
  }

  it("renumbers keys ordered descending, with NULLs last, by a struct of the view's columns, or within partitions") {
    sql("CREATE TABLE nwr_ord_src (k STRING, t TIMESTAMP, v STRING) USING DELTA")
    sql(
      "INSERT INTO nwr_ord_src VALUES ('b', TIMESTAMP'2026-12-01 00:00:00', 'x'), " +
        "('d', TIMESTAMP'2026-12-01 00:00:00', NULL), (NULL, TIMESTAMP'2026-12-01 00:00:00', 'x')"
    )
    val l = latest("nwr_ord_src")
    maintains(
      Seq(
        "nwr_ord_desc" -> (l + "SELECT ROW_NUMBER() OVER (ORDER BY l.k DESC) AS r, l.* FROM l"),
        "nwr_ord_nulls" -> (l + "SELECT ROW_NUMBER() OVER (ORDER BY l.v NULLS LAST, l.k DESC NULLS FIRST) AS r, l.* FROM l"),
        "nwr_ord_struct" -> (l + "SELECT ROW_NUMBER() OVER (ORDER BY STRUCT(l.v, l.k) DESC) AS r, l.* FROM l"),
        "nwr_ord_ranked" -> (l + "SELECT k, v, ROW_NUMBER() OVER (PARTITION BY v ORDER BY k) AS r FROM l")
      ),
      Seq(
        "INSERT INTO nwr_ord_src VALUES ('a', TIMESTAMP'2026-12-02 00:00:00', NULL), ('e', TIMESTAMP'2026-12-02 00:00:00', 'w')",
        "UPDATE nwr_ord_src SET v = 'a' WHERE k = 'd'",
        "DELETE FROM nwr_ord_src WHERE k IS NULL OR k = 'e'"
      )
    )
  }

  it("relabels SUM, COUNT and decimal AVG over all rows beside a ranking") {
    sql("CREATE TABLE nwr_sum_src (k INT, t INT, n INT, d DECIMAL(10, 2)) USING DELTA")
    sql("INSERT INTO nwr_sum_src VALUES (1, 1, 5, 1.25), (1, 2, 7, 2.50), (2, 1, 9, 3.75)")
    val query =
      """SELECT k, t, total, rows_seen, mean FROM (
        | SELECT *, SUM(n) OVER () AS total, COUNT(*) OVER () AS rows_seen, AVG(d) OVER () AS mean,
        |  ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC, struct(*)) AS rn
        | FROM nwr_sum_src
        |) WHERE rn = 1""".stripMargin
    maintains(
      Seq("nwr_totals" -> query),
      Seq(
        "INSERT INTO nwr_sum_src VALUES (3, 1, 1, 0.10)",
        "UPDATE nwr_sum_src SET n = 100 WHERE k = 1 AND t = 1",
        "DELETE FROM nwr_sum_src WHERE k = 2"
      )
    )
  }

  it("renumbers a latest row whose struct(*) holds its rank, and a UNION of keys joined to latest rows") {
    sql("CREATE TABLE nwr_runs_src (id INT, name STRING, branch STRING, finish TIMESTAMP, build BIGINT) USING DELTA")
    sql("CREATE TABLE nwr_inv_src (asset STRING, region STRING, sid STRING, day INT) USING DELTA")
    sql("CREATE TABLE nwr_scan_src (asset STRING, scan INT) USING DELTA")
    sql(
      "INSERT INTO nwr_runs_src VALUES (1, 'p1', 'main', TIMESTAMP'2026-12-01 00:00:00', 100), " +
        "(1, 'p1', 'dev', TIMESTAMP'2026-12-02 00:00:00', 101), (2, 'p2', 'main', NULL, 200), " +
        "(2, 'p2', 'x', TIMESTAMP'2026-12-01 00:00:00', 199)"
    )
    sql("INSERT INTO nwr_inv_src VALUES ('a1', 'r1', 's1', 1), ('a1', 'r2', 's1', 2), ('a2', 'r1', 's2', 1)")
    sql("INSERT INTO nwr_scan_src VALUES ('a1', 1), ('a3', 2)")
    val upstream = Seq("nwr_runs", "nwr_inv", "nwr_scan")
    upstream.foreach(v => create(v, s"SELECT * FROM ${v}_src"))
    val pipeline =
      """WITH ranked AS (SELECT id, name, branch AS default_branch, ROW_NUMBER() OVER (PARTITION BY id
        |  ORDER BY finish DESC NULLS LAST, build DESC, STRUCT(*)) AS rn FROM nwr_runs)
        |SELECT CAST(ROW_NUMBER() OVER (ORDER BY id, STRUCT(*)) AS INT) AS pipeline_key, id, name, default_branch
        |FROM ranked WHERE rn = 1""".stripMargin
    val asset =
      """WITH inv AS (SELECT asset, region, sid FROM (SELECT asset, region, sid, ROW_NUMBER() OVER
        |  (PARTITION BY asset ORDER BY day DESC, STRUCT(*)) AS rn FROM nwr_inv) WHERE rn = 1),
        |ids AS (SELECT asset FROM inv UNION SELECT DISTINCT asset FROM nwr_scan WHERE asset IS NOT NULL)
        |SELECT CAST(ROW_NUMBER() OVER (ORDER BY a.asset, STRUCT(*)) AS INT) AS asset_key, a.asset, i.region
        |FROM ids AS a LEFT JOIN inv AS i ON a.asset = i.asset""".stripMargin
    Seq("nwr_pipeline_x" -> pipeline, "nwr_asset_x" -> asset).foreach { case (view, query) =>
      sql(s"EXPLAIN CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
        .head()
        .getAs[String]("plan") should include("The Materialized View can be incrementally refreshed.")
    }
    maintains(
      Seq("nwr_pipeline" -> pipeline),
      Seq(
        "INSERT INTO nwr_runs_src VALUES (1, 'p1b', 'rel', TIMESTAMP'2026-12-03 00:00:00', 102), " +
          "(3, 'p3', 'main', TIMESTAMP'2026-12-01 00:00:00', 300), (2, 'p2', 'y', NULL, 201)"
      ),
      upstream = Seq("nwr_runs")
    )
    maintains(
      Seq("nwr_asset" -> asset),
      Seq(
        "INSERT INTO nwr_inv_src VALUES ('a2', 'r9', 's1', 3), ('a4', 'r1', 's3', 3)",
        "INSERT INTO nwr_scan_src VALUES ('a5', 3), ('a1', 4)"
      ),
      upstream = Seq("nwr_inv", "nwr_scan")
    )
  }

  it("refuses windows over all rows a refresh can't renumber at CREATE, EXPLAIN and ALTER, and keeps hidden keys") {
    sql("CREATE TABLE nwr_no_src (k INT, t TIMESTAMP, v STRING, n INT) USING DELTA")
    sql(
      "INSERT INTO nwr_no_src VALUES (1, TIMESTAMP'2026-12-20 00:00:00', 'a', 1), " +
        "(2, TIMESTAMP'2026-12-21 00:00:00', 'c', 3)"
    )
    val l      = latest("nwr_no_src")
    val tiled  = l + "SELECT NTILE(2) OVER (ORDER BY l.k) AS r, l.* FROM l"
    val hidden = l + "SELECT ROW_NUMBER() OVER (ORDER BY l.v, struct(*)) AS r, l.k FROM l"
    Seq(
      "nwr_no_tile"   -> tiled -> "ntile() over all rows sits in a view with a partitioned window",
      "nwr_no_offset" -> (l + "SELECT l.*, LAG(l.v, 2) OVER (ORDER BY l.k) prev FROM l") ->
        "lag() over all rows sits in a view with a partitioned window",
      "nwr_no_avg" -> ("SELECT k, v, AVG(n) OVER () AS mean, " +
        "ROW_NUMBER() OVER (PARTITION BY k ORDER BY t DESC, struct(*)) AS rn FROM nwr_no_src") ->
        "AVG of a DECIMAL column"
    ).foreach { case ((view, query), reason) =>
      val error = intercept[AnalysisException](create(view, query))
      error.getMessage should include(s"`$view` cannot use INCREMENTAL STRICT: OPERATOR_NOT_INCREMENTALIZABLE")
      error.getMessage should include(reason)
      spark.catalog.tableExists(view) shouldBe false
    }
    val plan = sql(s"EXPLAIN CREATE MATERIALIZED VIEW nwr_no_tile REFRESH POLICY INCREMENTAL STRICT AS $tiled")
      .head()
      .getAs[String]("plan")
    plan should include("- OPERATOR_NOT_INCREMENTALIZABLE: ntile() over all rows sits in a view")
    create("nwr_no_auto", tiled, policy = "AUTO")
    intercept[AnalysisException](
      sql("ALTER MATERIALIZED VIEW nwr_no_auto SET REFRESH POLICY INCREMENTAL STRICT")
    ).getMessage should include("OPERATOR_NOT_INCREMENTALIZABLE: ntile() over all rows")
    // A ROW_NUMBER ordered by columns the view doesn't output keeps them as hidden sort keys (#374).
    maintains(
      Seq("nwr_no_hidden" -> hidden),
      Seq(
        "INSERT INTO nwr_no_src VALUES (3, TIMESTAMP'2026-12-22 00:00:00', 'b', 2), " +
          "(1, TIMESTAMP'2026-12-23 00:00:00', 'z', 4)",
        "UPDATE nwr_no_src SET v = 'a' WHERE k = 2",
        "DELETE FROM nwr_no_src WHERE k = 3"
      )
    )
  }

  it("repairs global ranks with peers and offsets beside partitioned windows") {
    sql("CREATE TABLE nwr_peer_src (k INT, t INT, v STRING) USING DELTA")
    sql(
      "INSERT INTO nwr_peer_src VALUES (NULL,1,'n'), (1,1,'a'), (2,1,'b'), (2,2,'c'), " +
        "(4,1,NULL), (5,1,'z'), (9,1,'q'), (10,1,'r')"
    )
    val base =
      "WITH p AS (SELECT k, t, v, ROW_NUMBER() OVER (PARTITION BY k ORDER BY t, struct(*)) rn FROM nwr_peer_src) "
    val grouped = base + ", g AS (SELECT k, MAX(v) v, MAX(rn) n FROM p GROUP BY k) "
    val views = Seq(
      "nwr_peer_rank"   -> (base + "SELECT k,t,v,rn,RANK() OVER (ORDER BY k) r FROM p"),
      "nwr_peer_dense"  -> (base + "SELECT k,t,v,rn,DENSE_RANK() OVER (ORDER BY k) r FROM p"),
      "nwr_peer_copies" -> (base + "SELECT k,t,RANK() OVER (ORDER BY k) r FROM p WHERE rn <= 4"),
      "nwr_peer_lag"    -> (grouped + "SELECT k,v,n,LAG(v) OVER (ORDER BY k) prior_v FROM g"),
      "nwr_peer_lead"   -> (grouped + "SELECT k,v,n,LEAD(v) OVER (ORDER BY k) next_v FROM g")
    )
    maintains(
      views,
      Seq(
        "INSERT INTO nwr_peer_src VALUES (3,1,'d')",
        "DELETE FROM nwr_peer_src WHERE k = 2",
        "UPDATE nwr_peer_src SET k = 6 WHERE k IS NULL",
        "INSERT INTO nwr_peer_src VALUES (2,1,'a'), (2,1,'b')",
        "UPDATE nwr_peer_src SET k=4,t=NULL WHERE k=2 AND v='b'"
      )
    )
    views.foreach { case (view, _) =>
      val version        = mvDataVersion(view)
      val path           = mvDataLocation(view)
      def rows(at: Long) = spark.read.format("delta").option("versionAsOf", at).load(path)
      val after          = rows(version)
      val before         = rows(version - 1L)
      val changes =
        spark.read.format("delta").option("readChangeFeed", "true").option("startingVersion", version).load(path)
      Seq("delete" -> before.exceptAll(after), "insert" -> after.exceptAll(before)).foreach { case (kind, expected) =>
        val actual = changes.where(s"_change_type = '$kind'").selectExpr(after.columns.toIndexedSeq: _*)
        withClue(s"$view $kind images: ") {
          actual.exceptAll(expected).count() shouldBe 0L
          expected.exceptAll(actual).count() shouldBe 0L
        }
      }
    }
    Seq("nwr_peer_lag", "nwr_peer_lead").foreach { view =>
      spark.read
        .format("delta")
        .option("readChangeFeed", "true")
        .option("startingVersion", mvDataVersion(view))
        .load(mvDataLocation(view))
        .where("k = 10")
        .count() shouldBe 0L
    }
  }
}
