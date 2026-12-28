package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.openivm.spark.common.{FeatureGate, RefreshProfileCatalog}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParityMode, IvmParitySpecBase}

/** #386: a refresh of a latest-row view publishes one commit on the view's table, also when an append ties the
  * view's order: a reader of the table never sees the keys the append touched missing.
  */
abstract class WindowTieSingleCommitScenarios(slug: String) extends IvmParitySpecBase(slug) {
  self: IvmParityMode =>
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false"
  )

  private val hash = "0123456789abcdef0123456789abcdef"

  /** The row of each key `k` of `src` that `rank` puts first by `order`, as dbt's latest-row model writes it. */
  protected def latest(src: String, order: String, rank: String = "ROW_NUMBER()"): String =
    s"SELECT id, k, ts, v FROM (SELECT id, k, ts, v, $rank OVER (PARTITION BY k ORDER BY $order) AS rn FROM $src) t " +
      "WHERE rn = 1"

  protected def source(src: String): Unit = {
    sql(s"CREATE TABLE $src (id INT, k STRING, ts INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,'a',10,1), (2,'a',5,2), (3,'b',20,3), (4,'c',30,4), (5,'d',40,5), (6,'e',50,6)")
  }

  protected def create(view: String, query: String, strict: Boolean = false): Unit = {
    val policy = if (strict) " REFRESH POLICY INCREMENTAL STRICT" else ""
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash')$policy " +
        s"AS $query"
    )
  }

  /** Refreshes `view` and checks that it published at most one commit, one when its rows changed, and that every new
    * version holds exactly the rows `query` has now, or, with `valid`, rows `valid` accepts. Returns the refresh's
    * window append steps.
    */
  protected def refreshOnce(view: String, query: String, valid: Option[DataFrame => Unit] = None): Seq[String] = {
    val expected               = spark.sql(query)
    val columns                = expected.columns.toSeq.map(c => s"`$c`")
    def rows(frame: DataFrame) = frame.collect().map(_.toString).sorted.toSeq
    def at(version: Long) =
      spark.read.format("delta").option("versionAsOf", version).load(mvDataLocation(view)).selectExpr(columns: _*)
    val now     = rows(expected)
    val before  = mvDataVersion(view)
    val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    val after   = mvDataVersion(view)
    withClue(s"$view, versions $before to $after: ") {
      after should be <= before + 1
      valid match {
        case Some(check) =>
          (before + 1 to after).foreach(version => withClue(s"version $version: ")(check(at(version))))
          check(spark.table(view).selectExpr(columns: _*))
        case None =>
          if (rows(at(before)) != now) after shouldBe before + 1
          (before + 1 to after).foreach(version => withClue(s"version $version: ")(rows(at(version)) shouldBe now))
          assertMvCorrect(view, query)
      }
    }
    RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.refreshId == receipt.getAs[String]("refresh_id"))
      .filter(r => r.stepName == "window_cdf_winners" || r.stepName == "window_cdf_append_fallback")
      .map(r => s"${r.stepName}=${r.detail}")
      .toSeq
  }

  /** Checks that `rows` hold one row for each key of `src`: a row of `src` with the key's latest `ts`. With rows tied
    * at a key's latest `ts`, any one of them is the view's row.
    */
  protected def latestRowPerKey(src: String)(rows: DataFrame): Unit = {
    val view = rows.select("id", "k", "ts", "v")
    val latest = spark.sql(
      s"SELECT DISTINCT s.id, s.k, s.ts, s.v FROM $src s JOIN (SELECT k, MAX(ts) AS ts FROM $src GROUP BY k) m " +
        "ON s.k = m.k AND s.ts = m.ts"
    )
    val keys = spark.table(src).select("k").distinct()
    withClue(view.collect().map(_.toString).sorted.mkString("rows ", ", ", ": ")) {
      view.groupBy("k").count().where("count <> 1").isEmpty shouldBe true
      view.select("k").exceptAll(keys).isEmpty shouldBe true
      keys.exceptAll(view.select("k")).isEmpty shouldBe true
      view.exceptAll(latest).isEmpty shouldBe true
    }
  }

  /** Applies `statements`, then refreshes each view in order and returns its window append steps. */
  protected def round(
      views: Seq[(String, String)],
      valid: Map[String, DataFrame => Unit] = Map.empty
  )(statements: String*): Map[String, Seq[String]] = {
    statements.foreach(sql)
    views.map { case (view, query) =>
      view -> withClue(statements.mkString("; ") + ": ")(refreshOnce(view, query, valid.get(view)))
    }.toMap
  }
}

class WindowTieSingleCommitCdfSpec extends WindowTieSingleCommitScenarios("window-tie-single-commit") with CdfMode {
  private val tied = Seq("window_cdf_winners=tie", "window_cdf_append_fallback=reason=tied_keys;commits=1")

  it("publishes appends that tie a latest-row order in one commit and keeps its controls at one") {
    source("wts_src")
    val views = Seq(
      "wts_tie"    -> latest("wts_src", "ts DESC"),
      "wts_unique" -> latest("wts_src", "ts DESC, id"),
      "wts_rank"   -> latest("wts_src", "ts DESC", rank = "RANK()"),
      "wts_numbered" -> ("SELECT id, k, ts, v, rn FROM (SELECT id, k, ts, v, " +
        "ROW_NUMBER() OVER (PARTITION BY k ORDER BY ts DESC, id) AS rn FROM wts_src) t")
    )
    val all = views :+ ("wts_child" -> "SELECT k, ts, v FROM wts_tie WHERE v > 0")
    all.foreach { case (view, query) => create(view, query) }
    val refresh = round(all, Map("wts_tie" -> latestRowPerKey("wts_src") _)) _

    refresh(Seq("INSERT INTO wts_src VALUES (7,'b',25,7), (8,'c',35,8)"))("wts_tie") should not contain tied.head
    // (9,'a',10) ties a's stored maximum; b, c and d get new maxima.
    refresh(Seq("INSERT INTO wts_src VALUES (9,'a',10,9), (10,'b',99,10), (11,'c',99,11), (12,'d',99,12)"))(
      "wts_tie"
    ) should contain allElementsOf tied
    // Appended rows tie each other, for a new key g and at e's new maximum.
    refresh(Seq("INSERT INTO wts_src VALUES (13,'g',70,13), (14,'g',70,14), (15,'e',60,15), (19,'e',60,19)"))(
      "wts_tie"
    ) should contain allElementsOf tied
    // A row that ties below a's maximum changes nothing.
    refresh(Seq("INSERT INTO wts_src VALUES (16,'a',5,16)"))
    // d's stored winner arrives again, and a new key h arrives twice.
    refresh(Seq("INSERT INTO wts_src VALUES (12,'d',99,12), (18,'h',80,18), (18,'h',80,18)"))
    refresh(Seq("DELETE FROM wts_src WHERE k = 'g'", "UPDATE wts_src SET v = v + 100 WHERE k = 'e'"))
  }

  it("publishes exact-duplicate appends under a STRUCT(*) tiebreak in one commit, AUTO and STRICT") {
    source("wtd_src")
    val query = latest("wtd_src", "ts DESC, STRUCT(*)")
    val child = "SELECT ts, COUNT(*) AS n FROM wtd_strict GROUP BY ts"
    val views = Seq("wtd_auto" -> query, "wtd_strict" -> query, "wtd_child" -> child)
    create("wtd_auto", query)
    create("wtd_strict", query, strict = true)
    create("wtd_child", child)
    val refresh = round(views) _

    refresh(Seq("INSERT INTO wtd_src VALUES (7,'b',25,7)"))
    // e's stored winner arrives again, and a new key h arrives twice.
    refresh(Seq("INSERT INTO wtd_src VALUES (6,'e',50,6), (17,'h',80,17), (17,'h',80,17)"))
    refresh(Seq("DELETE FROM wtd_src WHERE k = 'h'", "UPDATE wtd_src SET v = v + 100 WHERE k = 'b'"))
  }
}

class WindowTieSingleCommitInterceptSpec
    extends WindowTieSingleCommitScenarios("window-tie-single-commit-intercept")
    with InterceptMode {

  it("keeps tied latest-row appends at one commit in intercept mode") {
    source("wti_src")
    val views = Seq("wti_tie" -> latest("wti_src", "ts DESC"))
    views.foreach { case (view, query) => create(view, query) }
    val refresh = round(views, Map("wti_tie" -> latestRowPerKey("wti_src") _)) _
    refresh(Seq("INSERT INTO wti_src VALUES (7,'b',25,7), (8,'c',35,8)"))
    refresh(Seq("INSERT INTO wti_src VALUES (9,'a',10,9), (10,'b',99,10), (11,'c',99,11), (12,'d',99,12)"))
    refresh(Seq("INSERT INTO wti_src VALUES (13,'g',70,13), (14,'g',70,14), (15,'e',60,15), (19,'e',60,19)"))
    refresh(Seq("INSERT INTO wti_src VALUES (12,'d',99,12), (18,'h',80,18), (18,'h',80,18)"))
    refresh(Seq("DELETE FROM wti_src WHERE k = 'g'"))
  }
}
