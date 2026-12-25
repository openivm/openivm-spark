package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** ALTER TABLE ... ADD COLUMNS on a view's own Delta table. A refresh writes only the columns its definition produces,
  * so a refresh under every policy refuses, and so does SET REFRESH POLICY FULL on a view without a backing table,
  * naming the change and a recovery that works: RESTORE the table to the version the view recorded, which keeps it
  * incremental, or DROP and CREATE it. A view with a backing table rebuilds exactly under FULL. A streaming table names
  * DROP STREAMING TABLE and CREATE. A refusal advances no cursor and writes no row.
  */
class OwnTableAddColumnsCdfSpec extends IvmParitySpecBase("own-table-add-columns") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                  -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey         -> "false",
    FeatureGate.StreamingCheckpointArchiveUriKey -> new File(warehouseDir, "archive").toURI.toString,
    "spark.sql.session.timeZone"                 -> "UTC"
  )

  override def afterAll(): Unit =
    try if (spark != null) spark.streams.active.foreach(_.stop())
    finally super.afterAll()

  private val hash   = "0123456789abcdef0123456789abcdef"
  private val Strict = "REFRESH POLICY INCREMENTAL STRICT"

  private def refresh(mv: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") -> row.getAs[String]("reason")
  }

  private def create(mv: String, policy: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') $policy " +
        s"AS $query"
    )

  private def target(mv: String): String = s"delta.`${mvDataLocation(mv)}`"

  private def recorded(mv: String): Long =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get.lastVersion

  private def addColumn(table: String): Unit = spark.sql(s"ALTER TABLE $table ADD COLUMNS (c6x INT)").collect()

  /** The refusal of a refresh of `mv` after a column was added to its own table: typed, naming the change and the
    * RESTORE that recovers it, and leaving the view's rows, Delta version and recorded state as they were.
    */
  private def refused(mv: String): Unit = {
    val before = state(mv)
    val error  = intercept[Exception](refresh(mv))
    withClue(s"$mv: ${error.getMessage}") {
      error shouldBe a[DeltaInputRefresh.UnprovenTarget]
      error.asInstanceOf[DeltaInputRefresh.UnprovenTarget].reason shouldBe "target_contract_changed"
      error.getMessage should include("ADD COLUMNS")
      error.getMessage should include("added `c6x`")
      error.getMessage should include(s"RESTORE TABLE ${target(mv)} TO VERSION AS OF ${recorded(mv)}")
      error.getMessage should include("DROP MATERIALIZED VIEW")
    }
    state(mv) shouldBe before
  }

  /** RESTOREs the own table of `mv` to its recorded version, as the refusal names; the view refreshes incrementally. */
  private def restored(mv: String, query: String, outcome: String): Unit = {
    spark.sql(s"RESTORE TABLE ${target(mv)} TO VERSION AS OF ${recorded(mv)}").collect()
    withClue(mv)(refresh(mv)._1 shouldBe outcome)
    assertMvCorrect(mv, query)
    spark.table(mv).columns should not contain "c6x"
  }

  private final class Source(label: String) {
    val src = s"oac_${label}_src"
    sql(s"CREATE TABLE $src (id INT, g STRING, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 'a', 10), (2, 'b', 20), (3, 'a', 30), (4, 'b', 40)")

    def change(n: Int): Unit = {
      sql(s"UPDATE $src SET v = v + 1 WHERE id = 3")
      sql(s"INSERT INTO $src VALUES (${10 + n}, '${if (n % 2 == 0) "a" else "b"}', ${100 + n})")
    }
  }

  /** AUTO and STRICT twins of an aggregate, which keeps a backing table, and of a projection, whose own table is the
    * view itself, each refreshed once. Returns each view, its query and its incremental outcome.
    */
  private def ordinary(label: String): (Source, Seq[(String, String, String)]) = {
    val source = new Source(label)
    val shapes = Seq(
      "agg"  -> s"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM ${source.src} GROUP BY g",
      "proj" -> s"SELECT id, g, v FROM ${source.src} WHERE v > 15"
    )
    val views = for {
      (shape, query)   <- shapes
      (suffix, policy) <- Seq("a" -> "", "s" -> Strict)
    } yield {
      val mv = s"oac_${label}_${shape}_$suffix"
      create(mv, policy, query)
      mv -> query
    }
    source.change(0)
    source -> views.map { case (mv, query) =>
      val outcome = refresh(mv)._1
      withClue(mv)(outcome should not be "full_refresh_executed")
      assertMvCorrect(mv, query)
      (mv, query, outcome)
    }
  }

  it("refuses AUTO and STRICT ordinary views after ADD COLUMNS on their own table until a RESTORE recovers them") {
    val (source, views) = ordinary("ord")
    views.foreach { case (mv, _, _) => addColumn(target(mv)) }
    source.change(1)
    views.foreach { case (mv, _, _) => refused(mv) }
    source.change(2)
    views.foreach { case (mv, _, _) => refused(mv) }
    views.foreach { case (mv, query, outcome) => restored(mv, query, outcome) }
    source.change(3)
    views.foreach { case (mv, query, outcome) =>
      withClue(mv)(refresh(mv)._1 shouldBe outcome)
      assertMvCorrect(mv, query)
    }
  }

  private def state(mv: String) =
    (mvDataVersion(mv), recorded(mv), spark.table(mv).collect().map(_.toString).sorted.toSeq)

  /** Runs `action` on `mv`: a refresh that succeeds leaves the view exact, a policy change that succeeds leaves it exact
    * or its rows as they were, and any failure is a typed refusal that leaves its rows, Delta version and recorded
    * state.
    */
  private def step(mv: String, query: String, label: String, refreshes: Boolean)(action: => Any): Unit = {
    val before = state(mv)
    withClue(s"$mv $label: ") {
      scala.util.Try(action).failed.toOption match {
        case None if refreshes || state(mv)._1 != before._1 => assertMvCorrect(mv, query)
        case None                                           => state(mv)._3 shouldBe before._3
        case Some(error) =>
          withClue(error.getMessage) {
            error shouldBe a[DeltaInputRefresh.UnprovenTarget]
            state(mv) shouldBe before
          }
      }
    }
  }

  it("keeps rows exact or refuses without changing them through SET REFRESH POLICY FULL and five refreshes") {
    val (source, views) = ordinary("seq")
    views.foreach { case (mv, _, _) => addColumn(target(mv)) }
    def refreshAll(label: String): Unit =
      views.foreach { case (mv, query, _) => step(mv, query, label, refreshes = true)(refresh(mv)) }
    def alter(views: Seq[(String, String, String)], policy: String): Unit =
      views.foreach { case (mv, query, _) =>
        step(mv, query, s"SET REFRESH POLICY $policy", refreshes = false)(
          sql(s"ALTER MATERIALIZED VIEW $mv SET REFRESH POLICY $policy")
        )
      }
    source.change(1)
    refreshAll("refresh 1")
    alter(views, "FULL")
    (2 to 6).foreach { n =>
      source.change(n)
      refreshAll(s"refresh $n")
    }
    alter(views.filter(_._1.endsWith("_s")), "AUTO")
    source.change(7)
    refreshAll("refresh 7")
    views.foreach { case (mv, query, _) =>
      if (mv.contains("_proj_")) spark.sql(s"RESTORE TABLE ${target(mv)} TO VERSION AS OF ${recorded(mv)}").collect()
      refresh(mv)
      withClue(mv)(assertMvCorrect(mv, query))
      spark.table(mv).columns should not contain "c6x"
    }
  }

  it("refuses before any write a view whose recorded version already includes the column its own table gained") {
    val (source, views) = ordinary("pin")
    views.foreach { case (mv, _, _) =>
      addColumn(target(mv))
      // A failed SET REFRESH POLICY FULL used to record the ADD COLUMNS commit as the view's version.
      val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get
      MvCatalog.upsert(spark, meta.copy(lastVersion = mvDataVersion(mv)))
    }
    source.change(1)
    views.foreach { case (mv, query, _) =>
      if (!mv.contains("_proj_")) step(mv, query, "refresh", refreshes = true)(refresh(mv))
      else {
        val before = state(mv)
        val error  = intercept[Exception](refresh(mv))
        withClue(s"$mv: ${error.getMessage}") {
          error shouldBe a[DeltaInputRefresh.UnprovenTarget]
          error.asInstanceOf[DeltaInputRefresh.UnprovenTarget].reason shouldBe "target_contract_changed"
          error.getMessage should include("added `c6x`")
          error.getMessage should include(s"DROP MATERIALIZED VIEW `$mv` and CREATE it again")
          error.getMessage should not include "RESTORE TABLE"
        }
        state(mv) shouldBe before
        sql(s"DROP MATERIALIZED VIEW $mv")
        create(mv, if (mv.endsWith("_s")) Strict else "", query)
        assertMvCorrect(mv, query)
      }
    }
    source.change(2)
    views.foreach { case (mv, query, _) => step(mv, query, "refresh 2", refreshes = true)(refresh(mv)) }
  }

  it("rebuilds an ordinary view whose own table gained a column after DROP MATERIALIZED VIEW and CREATE") {
    val (source, views) = ordinary("drop")
    views.foreach { case (mv, _, _) => addColumn(target(mv)) }
    source.change(1)
    views.foreach { case (mv, query, outcome) =>
      refused(mv)
      sql(s"DROP MATERIALIZED VIEW $mv")
      create(mv, if (mv.endsWith("_s")) Strict else "", query)
      assertMvCorrect(mv, query)
      spark.table(mv).columns should not contain "c6x"
      source.change(10 + views.indexWhere(_._1 == mv))
      withClue(mv)(refresh(mv)._1 shouldBe outcome)
      assertMvCorrect(mv, query)
    }
  }

  /** A view over `src` LEFT JOIN a relation-local Delta input on `lkp`, `clocked` behind a current_timestamp() cutoff
    * and a window, refreshed once.
    */
  private final class Subscription(label: String, policy: String, clocked: Boolean) {
    val src = s"oac_${label}_src"
    val lkp = s"oac_${label}_lkp"
    val mv  = s"oac_${label}_mv"

    private def body(options: String): String = {
      val lookup = s"(SELECT id, max(tag) AS tag FROM $lkp$options GROUP BY id)"
      if (!clocked) s"SELECT d.id, d.v, o.tag FROM $src d LEFT JOIN $lookup o ON d.owner = o.id"
      else
        s"""WITH cutoff AS (SELECT current_timestamp() AS ts),
           |events AS (SELECT e.* FROM $src e CROSS JOIN cutoff WHERE e.ts <= cutoff.ts),
           |states AS (SELECT *, lead(v) OVER (PARTITION BY g ORDER BY id, struct(*)) AS following FROM events)
           |SELECT coalesce(s.g, '-') AS k, s.id, s.following, o.tag FROM states s
           |LEFT JOIN $lookup o ON s.owner = o.id""".stripMargin
    }
    val query: String = body("")

    sql(s"CREATE TABLE $src (id INT, g STRING, v INT, owner STRING, ts TIMESTAMP) USING DELTA")
    sql(
      s"INSERT INTO $src VALUES (1, 'a', 10, 'x', TIMESTAMP '2024-01-01'), (2, 'b', 20, 'y', TIMESTAMP '2024-01-02')"
    )
    sql(s"CREATE TABLE $lkp (id STRING, tag STRING) USING DELTA")
    sql(s"INSERT INTO $lkp VALUES ('x', 'X'), ('y', 'Y')")
    create(mv, policy, body(" WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"))
    change(0)
    refresh(mv)._1 shouldBe "incremental_executed"
    assertMvCorrect(mv, query)

    def change(n: Int): Unit = {
      sql(s"INSERT INTO $src VALUES (${10 + n}, 'a', ${100 + n}, 'y', TIMESTAMP '2024-01-0${3 + n % 5}')")
      sql(s"UPDATE $lkp SET tag = 'Y$n' WHERE id = 'y'")
    }
  }

  private def subscriptions(clocked: Boolean): Unit = {
    val label = if (clocked) "clk" else "rel"
    val views = Seq(
      new Subscription(s"${label}_a", "", clocked),
      new Subscription(s"${label}_s", Strict, clocked)
    )
    views.foreach(view => addColumn(target(view.mv)))
    views.foreach(_.change(1))
    views.foreach(view => refused(view.mv))
    views.foreach(view => restored(view.mv, view.query, "incremental_executed"))
    views.foreach(_.change(2))
    views.foreach { view =>
      withClue(view.mv)(refresh(view.mv)._1 shouldBe "incremental_executed")
      assertMvCorrect(view.mv, view.query)
    }
  }

  it("refuses AUTO and STRICT relation-local views after ADD COLUMNS on their own table until a RESTORE") {
    subscriptions(clocked = false)
  }

  it("refuses AUTO and STRICT clocked relation-local views after ADD COLUMNS on their own table until a RESTORE") {
    subscriptions(clocked = true)
  }

  it("refuses to resume streaming tables whose target gained a column until DROP STREAMING TABLE and CREATE") {
    sql("CREATE TABLE oac_st_src (id INT, g STRING, v INT) USING DELTA")
    sql("INSERT INTO oac_st_src VALUES (1, 'a', 10), (2, 'b', 20)")
    def expected = spark.table("oac_st_src").collect().map(_.toString).sorted.toSeq
    Seq("cdf" -> "false", "log" -> "true").foreach { case (mode, skip) =>
      val st = s"oac_st_$mode"
      val declaration =
        s"CREATE STREAMING TABLE $st TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS SELECT id, g, v FROM " +
          s"STREAM(oac_st_src) WITH ('changeFeedMode'='$mode','skipChangeCommits'='$skip')"
      def start(): Unit = {
        val id = sql(declaration).head().getAs[String]("query_id")
        Option(spark.streams.get(id)).getOrElse(fail(s"$st did not start")).processAllAvailable()
      }
      def rows = spark.table(st).select("id", "g", "v").collect().map(_.toString).sorted.toSeq
      start()
      rows shouldBe expected
      sql(s"ALTER STREAMING TABLE $st STOP").collect()
      sql(s"INSERT INTO oac_st_src VALUES (${if (mode == "cdf") 3 else 4}, 'a', 30)")
      addColumn(s"delta.`${sql(s"DESCRIBE DETAIL $st").head().getAs[String]("location")}`")
      val error = intercept[AnalysisException](start())
      withClue(error.getMessage) {
        error.getMessage should include("schema drifted")
        error.getMessage should include("added `c6x`")
        error.getMessage should include(s"DROP STREAMING TABLE")
      }
      sql(s"DROP STREAMING TABLE $st").collect()
      start()
      rows shouldBe expected
      spark.table(st).columns should not contain "c6x"
      sql(s"ALTER STREAMING TABLE $st STOP").collect()
    }
  }
}
