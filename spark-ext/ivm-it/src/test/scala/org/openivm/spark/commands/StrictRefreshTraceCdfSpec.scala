package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, Row}
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.util.{Failure, Success, Try}

/** A STRICT refresh repairs some window views by the window partitions a change reaches, and refuses a change it can't
  * trace there. CREATE, EXPLAIN and ALTER to STRICT build that trace for a change to each input and refuse such a view
  * with the refresh's reason, so a STRICT view is either refused up front or refreshes exactly after changes to its
  * inputs.
  */
class StrictRefreshTraceCdfSpec extends IvmParitySpecBase("strict-refresh-trace") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val hash = "0123456789abcdef0123456789abcdef"

  private def refresh(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  /** The refusal, if CREATE and EXPLAIN refuse the view alike; otherwise checks that it refreshes exactly. */
  private def refusedOrExact(view: String, query: String, changes: Seq[String]): Option[String] = {
    val plan = sql(s"EXPLAIN CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
      .head()
      .getAs[String]("plan")
    Try(
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      )
    ) match {
      case Failure(error: AnalysisException) =>
        error.getMessage should include(s"`$view` cannot use INCREMENTAL STRICT: OPERATOR_NOT_INCREMENTALIZABLE")
        error.getMessage should include("can't trace")
        plan should include("- OPERATOR_NOT_INCREMENTALIZABLE: INCREMENTAL STRICT refreshes this view by the window")
        spark.catalog.tableExists(view) shouldBe false
        Some(error.getMessage)
      case Failure(error) => throw error
      case Success(_) =>
        plan should include("The Materialized View can be incrementally refreshed.")
        assertMvCorrect(view, query)
        changes.foreach { change =>
          sql(change)
          withClue(s"$view after $change: ") {
            refresh(view).getAs[String]("outcome") shouldBe "incremental_executed"
            assertMvCorrect(view, query)
          }
        }
        None
    }
  }

  it("refreshes the latest row per key over a range-only join, inner or outer, and refuses it over ranked readings") {
    def readings(t: String): Seq[String] = {
      sql(s"CREATE TABLE $t (k STRING, dt DATE, v INT) USING DELTA")
      sql(s"INSERT INTO $t VALUES ('a', DATE'2026-12-01', 1), ('b', DATE'2026-12-10', 2)")
      Seq(
        s"INSERT INTO $t VALUES ('a', DATE'2026-12-15', 7), ('c', DATE'2026-12-12', 3)",
        s"UPDATE $t SET v = 9 WHERE k = 'b'",
        s"DELETE FROM $t WHERE k = 'a' AND dt = DATE'2026-12-01'"
      )
    }
    def latest(t: String, join: String, on: String = "", rows: Option[String] = None) =
      s"""SELECT sd, k, v FROM (
         | SELECT d.sd, u.k, u.v, ROW_NUMBER() OVER (PARTITION BY d.sd, u.k ORDER BY u.dt DESC, STRUCT(*)) AS rn
         | FROM (SELECT DISTINCT ${if (on.isEmpty) "" else "k AS dk, "}dt AS sd FROM $t) d
         | $join JOIN ${rows.getOrElse(t)} u ON $on u.dt > DATE_SUB(d.sd, 28) AND u.dt < DATE_ADD(d.sd, 1)
         |) WHERE rn = 1""".stripMargin
    refusedOrExact("srt_a_range", latest("srt_a_r", "INNER"), readings("srt_a_r")) shouldBe None
    refusedOrExact("srt_a_keyed", latest("srt_a_k", "INNER", "u.k = d.dk AND"), readings("srt_a_k")) shouldBe None
    refusedOrExact("srt_a_outer", latest("srt_a_o", "LEFT"), readings("srt_a_o")) shouldBe None
    // The refresh would read the ranked side of a join on no equality whole, so CREATE refuses it.
    val ranked =
      "(SELECT k, dt, v FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY k, dt ORDER BY v DESC, STRUCT(*)) AS rk " +
        "FROM srt_a_n) WHERE rk = 1)"
    refusedOrExact("srt_a_ranked", latest("srt_a_n", "LEFT", rows = Some(ranked)), readings("srt_a_n"))
      .getOrElse(fail("srt_a_ranked was created")) should include("Joined window requires an equality anchor")
  }

  it("refuses a global ROW_NUMBER ordered by a constant label of groups over a LAG, or refreshes it exactly") {
    sql("CREATE TABLE srt_b_t (g STRING, id STRING, ts TIMESTAMP) USING DELTA")
    sql(
      "INSERT INTO srt_b_t VALUES ('a', 'r1', TIMESTAMP'2026-12-01 00:00:00'), " +
        "('a', 'r2', TIMESTAMP'2026-12-01 06:00:00'), ('b', 'r3', TIMESTAMP'2026-12-02 00:00:00')"
    )
    refusedOrExact(
      "srt_b_scoped",
      """WITH w AS (SELECT g, ts, LAG(ts) OVER (PARTITION BY g ORDER BY ts, id, STRUCT(*)) AS prev_ts FROM srt_b_t),
        |s AS (
        | SELECT scope, g, COUNT(*) AS n, AVG(CAST(ts AS DOUBLE) - CAST(prev_ts AS DOUBLE)) AS avg_gap
        | FROM (SELECT 'X' AS scope, g, ts, prev_ts FROM w)
        | GROUP BY scope, g
        |)
        |SELECT ROW_NUMBER() OVER (ORDER BY scope, g) AS k, scope, g, n, avg_gap FROM s""".stripMargin,
      Seq(
        "INSERT INTO srt_b_t VALUES ('a', 'r4', TIMESTAMP'2026-12-03 00:00:00'), " +
          "('c', 'r5', TIMESTAMP'2026-12-03 01:00:00')",
        "DELETE FROM srt_b_t WHERE id = 'r2'"
      )
    )
  }

  it("refuses at ALTER to STRICT what CREATE refuses, with the same reason, and keeps the view's policy") {
    sql("CREATE TABLE srt_c_snaps (id STRING, dt DATE, t TIMESTAMP, a STRING) USING DELTA")
    sql(
      """INSERT INTO srt_c_snaps VALUES
        | ('i1', DATE'2026-12-20', TIMESTAMP'2026-12-20 01:00:00', 'x1'),
        | ('i1', DATE'2026-12-20', TIMESTAMP'2026-12-20 03:00:00', 'x2'),
        | ('i2', DATE'2026-12-20', TIMESTAMP'2026-12-20 02:00:00', 'y1'),
        | ('i1', DATE'2026-12-19', TIMESTAMP'2026-12-19 05:00:00', 'z1')""".stripMargin
    )
    val latest = "dt = (SELECT MAX(dt) FROM srt_c_snaps)"
    // The first two window the latest date's rows by a partition that the date doesn't follow (#458).
    val views = Seq(
      "srt_c_latest" ->
        s"""WITH r AS (SELECT id, dt, t, a, MAX(t) OVER (PARTITION BY id) AS mt FROM srt_c_snaps WHERE $latest)
           |SELECT id, dt, t, a FROM r WHERE t = mt""".stripMargin,
      "srt_c_joined" ->
        s"""WITH f AS (SELECT id, dt, t, a FROM srt_c_snaps WHERE $latest),
           |w AS (SELECT DISTINCT id, MAX(t) OVER (PARTITION BY id) AS mt FROM srt_c_snaps)
           |SELECT w.id, w.mt, f.dt, f.a FROM w LEFT JOIN f ON w.id = f.id AND w.mt = f.t""".stripMargin,
      "srt_c_keyed" ->
        "SELECT id, t, a FROM (SELECT id, t, a, MAX(t) OVER (PARTITION BY id) AS mt FROM srt_c_snaps) WHERE t = mt"
    )
    def refused(statement: => Any): Option[String] = Try(statement) match {
      case Failure(error: AnalysisException) => Some(error.getMessage)
      case Failure(error)                    => throw error
      case Success(_)                        => None
    }
    def create(view: String, policy: String, query: String) =
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
          s"REFRESH POLICY $policy AS $query"
      )
    val verdicts = views.map { case (view, query) =>
      val created = refused(create(view, "INCREMENTAL STRICT", query))
      create(s"${view}_auto", "AUTO", query)
      val altered = refused(sql(s"ALTER MATERIALIZED VIEW ${view}_auto SET REFRESH POLICY INCREMENTAL STRICT"))
      withClue(s"$view: ") {
        altered.isDefined shouldBe created.isDefined
        created.foreach { refusal =>
          val reason = refusal.linesIterator.find(_.contains("can't trace")).getOrElse(fail(refusal))
          altered.get should include(
            s"Cannot set REFRESH POLICY INCREMENTAL STRICT on `${view}_auto`: OPERATOR_NOT_INCREMENTALIZABLE"
          )
          altered.get should include(reason)
          val id = spark.sessionState.sqlParser.parseTableIdentifier(s"${view}_auto")
          MvCatalog.lookup(spark, id).get.refreshPolicy shouldBe RefreshPolicy.Auto
        }
      }
      created.isDefined
    }
    verdicts shouldBe Seq(true, true, false)
    // The refused views stay on AUTO, which recomputes what it can't trace; the accepted one refreshes under STRICT.
    Seq(
      "INSERT INTO srt_c_snaps VALUES ('i1', DATE'2026-12-21', TIMESTAMP'2026-12-21 01:00:00', 'x3')",
      "UPDATE srt_c_snaps SET a = 'y2' WHERE id = 'i2'",
      "DELETE FROM srt_c_snaps WHERE dt = DATE'2026-12-21'"
    ).foreach { change =>
      sql(change)
      views.zip(verdicts).foreach { case ((view, query), refusedAtCreate) =>
        (if (refusedAtCreate) Seq(s"${view}_auto") else Seq(view, s"${view}_auto")).foreach { refreshed =>
          withClue(s"$refreshed after $change: ") {
            val outcome = refresh(refreshed).getAs[String]("outcome")
            if (!refusedAtCreate) outcome shouldBe "incremental_executed"
            assertMvCorrect(refreshed, query)
          }
        }
      }
    }
  }

  it("refuses at ALTER from FULL to STRICT what the switched view's refresh would refuse, and keeps what it traces") {
    sql("CREATE TABLE srt_f_n (k STRING, dt DATE, v INT) USING DELTA")
    sql("INSERT INTO srt_f_n VALUES ('a', DATE'2026-12-01', 1), ('b', DATE'2026-12-10', 2)")
    sql("CREATE TABLE srt_f_s (id STRING, dt DATE, t TIMESTAMP, a STRING) USING DELTA")
    sql(
      """INSERT INTO srt_f_s VALUES
        | ('i1', DATE'2026-12-20', TIMESTAMP'2026-12-20 01:00:00', 'x1'),
        | ('i1', DATE'2026-12-20', TIMESTAMP'2026-12-20 03:00:00', 'x2'),
        | ('i2', DATE'2026-12-20', TIMESTAMP'2026-12-20 02:00:00', 'y1')""".stripMargin
    )
    // The refresh would read the ranked side of a join on no equality whole, which CREATE refuses (#458).
    val query =
      """SELECT sd, k, v FROM (
        | SELECT d.sd, u.k, u.v, ROW_NUMBER() OVER (PARTITION BY d.sd, u.k ORDER BY u.dt DESC, STRUCT(*)) AS rn
        | FROM (SELECT DISTINCT dt AS sd FROM srt_f_n) d
        | LEFT JOIN (SELECT k, dt, v FROM (
        |   SELECT *, ROW_NUMBER() OVER (PARTITION BY k, dt ORDER BY v DESC, STRUCT(*)) AS rk FROM srt_f_n
        | ) WHERE rk = 1) u ON u.dt > DATE_SUB(d.sd, 28) AND u.dt < DATE_ADD(d.sd, 1)
        |) WHERE rn = 1""".stripMargin
    // A view on FULL refreshes from its backing table's load, where the latest date is a join it traces.
    val latest =
      """WITH r AS (SELECT id, dt, t, a, MAX(t) OVER (PARTITION BY id) AS mt FROM srt_f_s
        |  WHERE dt = (SELECT MAX(dt) FROM srt_f_s))
        |SELECT id, dt, t, a FROM r WHERE t = mt""".stripMargin
    val views = Seq("srt_f_ranked" -> query, "srt_f_latest" -> latest)
    views.foreach { case (view, body) =>
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
          s"REFRESH POLICY FULL AS $body"
      )
    }
    def policy(view: String) =
      MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get.refreshPolicy
    val version = mvDataVersion("srt_f_ranked")
    val refusal = intercept[AnalysisException](
      sql("ALTER MATERIALIZED VIEW srt_f_ranked SET REFRESH POLICY INCREMENTAL STRICT")
    ).getMessage
    refusal should include(
      "Cannot set REFRESH POLICY INCREMENTAL STRICT on `srt_f_ranked`: OPERATOR_NOT_INCREMENTALIZABLE"
    )
    refusal should include("Joined window requires an equality anchor")
    policy("srt_f_ranked") shouldBe RefreshPolicy.Full
    mvDataVersion("srt_f_ranked") shouldBe version
    sql("ALTER MATERIALIZED VIEW srt_f_latest SET REFRESH POLICY INCREMENTAL STRICT")
    policy("srt_f_latest") shouldBe RefreshPolicy.IncrementalStrict
    Seq(
      "INSERT INTO srt_f_n VALUES ('a', DATE'2026-12-15', 7), ('c', DATE'2026-12-12', 3)",
      "UPDATE srt_f_n SET v = 9 WHERE k = 'b'",
      "INSERT INTO srt_f_s VALUES ('i2', DATE'2026-12-20', TIMESTAMP'2026-12-20 04:00:00', 'y2')",
      "INSERT INTO srt_f_s VALUES ('i1', DATE'2026-12-21', TIMESTAMP'2026-12-21 01:00:00', 'x3')",
      "DELETE FROM srt_f_s WHERE dt = DATE'2026-12-21'"
    ).foreach { change =>
      sql(change)
      views.foreach { case (view, body) =>
        withClue(s"$view after $change: ") {
          val outcome = refresh(view).getAs[String]("outcome")
          if (view == "srt_f_latest" && change.contains("srt_f_s")) outcome shouldBe "incremental_executed"
          assertMvCorrect(view, body)
        }
      }
    }
  }

  it("refuses a window over a scalar subquery's latest date, names the join it traces, and types its refresh") {
    sql("CREATE TABLE srt_e_s (id STRING, dt DATE, t TIMESTAMP, a STRING) USING DELTA")
    sql(
      """INSERT INTO srt_e_s VALUES
        | ('i1', DATE'2026-12-20', TIMESTAMP'2026-12-20 08:00:00', 'a1'),
        | ('i1', DATE'2026-12-20', TIMESTAMP'2026-12-20 09:00:00', 'a1b'),
        | ('i2', DATE'2026-12-20', TIMESTAMP'2026-12-20 07:00:00', 'a2'),
        | ('i1', DATE'2026-12-19', TIMESTAMP'2026-12-19 10:00:00', 'a0')""".stripMargin
    )
    val scalar =
      """WITH r AS (SELECT id, dt, t, a, MAX(t) OVER (PARTITION BY id) AS mt FROM srt_e_s
        |  WHERE dt = (SELECT MAX(dt) FROM srt_e_s))
        |SELECT id, dt, t, a FROM r WHERE t = mt""".stripMargin
    val latest = "srt_e_s s JOIN (SELECT MAX(dt) AS max_dt FROM srt_e_s) m ON s.dt = m.max_dt"
    val joined = Seq(
      "srt_e_joined" ->
        s"""WITH r AS (SELECT s.id, s.dt, s.t, s.a, MAX(s.t) OVER (PARTITION BY s.id) AS mt FROM $latest)
           |SELECT id, dt, t, a FROM r WHERE t = mt""".stripMargin,
      "srt_e_numbered" ->
        s"SELECT s.id, s.dt, s.a, ROW_NUMBER() OVER (PARTITION BY s.dt ORDER BY s.id, s.t, s.a) AS rn FROM $latest"
    )
    // CREATE and EXPLAIN refuse the scalar spelling (#460), naming the join the refresh traces, which they accept.
    refusedOrExact("srt_e_scalar", scalar, Nil).getOrElse(fail("srt_e_scalar was created")) should include(
      "Join its one row instead, such as JOIN (SELECT MAX(dt) AS max_dt FROM s) m ON dt = m.max_dt"
    )
    joined.foreach { case (view, query) => refusedOrExact(view, query, Nil) shouldBe None }
    // A STRICT view of the scalar spelling that an earlier engine created refuses its refresh, typed, before writing.
    val legacy = "srt_e_legacy"
    val id     = spark.sessionState.sqlParser.parseTableIdentifier(legacy)
    sql(
      s"CREATE MATERIALIZED VIEW $legacy TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') " +
        s"REFRESH POLICY AUTO AS $scalar"
    )
    val meta = MvCatalog.lookup(spark, id).get
    MvCatalog.upsert(
      spark,
      meta.copy(properties = meta.properties ++ MvMetadata.refreshPolicyProperties(RefreshPolicy.IncrementalStrict))
    )
    val changes = Seq(
      "INSERT INTO srt_e_s VALUES ('i2', DATE'2026-12-20', TIMESTAMP'2026-12-20 11:00:00', 'a2b'), " +
        "('i3', DATE'2026-12-20', TIMESTAMP'2026-12-20 05:00:00', 'a3')",
      "INSERT INTO srt_e_s VALUES ('i1', DATE'2026-12-21', TIMESTAMP'2026-12-21 08:00:00', 'a1c')",
      "INSERT INTO srt_e_s VALUES ('i4', DATE'2026-12-18', TIMESTAMP'2026-12-18 01:00:00', 'a4')",
      "DELETE FROM srt_e_s WHERE dt = DATE'2026-12-21'"
    )
    sql(changes.head)
    val version = mvDataVersion(legacy)
    val rows    = spark.table(legacy).collect().toSeq
    val error   = intercept[AnalysisException](refresh(legacy)).getMessage
    error should include("MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE")
    error should include("cannot refresh under INCREMENTAL STRICT: OPERATOR_NOT_INCREMENTALIZABLE")
    error should include("refused the change to")
    error should include("Unstable window input: a scalar subquery")
    error should include("SET REFRESH POLICY AUTO")
    mvDataVersion(legacy) shouldBe version
    spark.table(legacy).collect().toSeq should contain theSameElementsAs rows
    sql(s"ALTER MATERIALIZED VIEW $legacy SET REFRESH POLICY AUTO")
    refresh(legacy)
    assertMvCorrect(legacy, scalar)
    changes.zipWithIndex.foreach { case (change, i) =>
      if (i > 0) sql(change)
      joined.foreach { case (view, query) =>
        withClue(s"$view after $change: ") {
          refresh(view).getAs[String]("outcome") shouldBe "incremental_executed"
          assertMvCorrect(view, query)
        }
      }
    }
  }
}
