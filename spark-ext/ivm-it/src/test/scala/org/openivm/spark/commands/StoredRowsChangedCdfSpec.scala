package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A view a STRING input feeds proves, on its first refresh in a session, that the rows it stores are the rows its
  * definition gives at the cut its last refresh recorded. Rows an earlier build left, such as DECIMAL sums it rounded
  * to 6 places (#345), fail that proof: AUTO and INCREMENTAL recompute the view once and maintain it from then on, and
  * INCREMENTAL STRICT refuses before any write and names remedies that work (#363). A same-SQL CREATE OR REPLACE
  * catches up under the current policy, including the same refusal under STRICT. A
  * Delta subscription rebuilds such rows under AUTO and refuses them otherwise, as rows it cannot prove. DECIMAL
  * products keep Spark's type (#353), so a new session proves them and refreshes incrementally, and products an earlier
  * build rounded recompute once, as the sums do.
  */
class StoredRowsChangedCdfSpec extends IvmParitySpecBase("stored-rows-changed") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash         = "0123456789abcdef0123456789abcdef"
  private val subscription = "WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"

  private def ident(view: String)          = spark.sessionState.sqlParser.parseTableIdentifier(view)
  private def meta(view: String)           = MvCatalog.lookup(spark, ident(view)).get
  private def backingVersion(view: String) = DeltaLog.forTable(spark, new Path(meta(view).location)).update().version

  private def create(view: String, policy: String, query: String, orReplace: Boolean = false): Unit =
    sql(
      s"CREATE ${if (orReplace) "OR REPLACE " else ""}MATERIALIZED VIEW $view " +
        s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') REFRESH POLICY $policy AS $query"
    )

  private def refresh(view: String): (String, String) = {
    val row = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    row.getAs[String]("outcome") -> row.getAs[String]("reason")
  }

  private def sums(src: String): String = s"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM $src GROUP BY g"

  private def seed(src: String): Unit = {
    sql(s"CREATE TABLE $src (id INT, g STRING, v DECIMAL(38,10)) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 'a', 0.1234567891), (2, 'a', 0.2222222222), (3, 'b', 1.0000000001)")
  }

  /** Records the backing table's latest commit as the view's own, as a refresh would. */
  private def acknowledge(view: String): Unit =
    MvCatalog.upsert(spark, meta(view).copy(lastVersion = backingVersion(view)))

  /** Rounds each stored sum to 6 places, as main's refreshes did (#345), in a commit the view records as its own. */
  private def roundedByEarlierBuild(view: String, query: String): Unit = {
    CommandLocalState.withDmlBypass {
      sql(s"UPDATE delta.`${meta(view).location}` SET s = CAST(ROUND(s, 6) AS DECIMAL(38,10))").collect()
    }
    acknowledge(view)
    spark.table(view).select("g", "n", "s").exceptAll(spark.sql(query)).count() should be > 0L
  }

  it("recomputes once a STRING-keyed view whose stored rows are not its definition's, under AUTO and INCREMENTAL") {
    val src   = "srca_src"
    val views = Seq("srca_auto" -> "AUTO", "srca_incremental" -> "INCREMENTAL")
    seed(src)
    views.foreach { case (view, policy) => create(view, policy, sums(src)) }
    sql(s"INSERT INTO $src VALUES (4, 'a', 0.3333333333)")
    views.foreach { case (view, _) => refresh(view)._1 shouldBe "incremental_executed" }
    views.foreach { case (view, _) => roundedByEarlierBuild(view, sums(src)) }

    sql(s"INSERT INTO $src VALUES (5, 'b', 0.0000004444)")
    views.foreach { case (view, _) =>
      withClue(s"$view: ") {
        refresh(view) shouldBe ("full_refresh_executed" -> "cdf_rebaseline")
        assertMvCorrect(view, sums(src))
      }
    }
    sql(s"INSERT INTO $src VALUES (6, 'a', 0.5555555555)")
    sql(s"DELETE FROM $src WHERE id = 1")
    views.foreach { case (view, _) =>
      withClue(s"$view after the recompute: ") {
        refresh(view)._1 shouldBe "incremental_executed"
        assertMvCorrect(view, sums(src))
      }
    }
  }

  it("refuses INCREMENTAL STRICT on a STRING-keyed view whose stored rows changed, and recovers as the error says") {
    val src = "srcs_src"
    seed(src)
    val (inPlace, auto) = ("srcs_in_place", "srcs_auto")
    Seq(inPlace, auto).foreach(create(_, "INCREMENTAL STRICT", sums(src)))
    sql(s"INSERT INTO $src VALUES (4, 'a', 0.3333333333)")
    Seq(inPlace, auto).foreach(view => refresh(view)._1 shouldBe "incremental_executed")
    Seq(inPlace, auto).foreach(roundedByEarlierBuild(_, sums(src)))

    sql(s"INSERT INTO $src VALUES (5, 'b', 0.0000004444)")
    Seq(inPlace, auto).foreach { view =>
      withClue(s"$view: ") {
        val before  = (backingVersion(view), meta(view))
        val refused = intercept[AnalysisException](refresh(view))
        refused.getMessage should include(RecordedProjection.ErrorClass)
        refused.getMessage should include("historical CDF text cut")
        refused.getMessage should include("SET REFRESH POLICY AUTO")
        refused.getMessage should include("SET REFRESH POLICY FULL")
        refused.getMessage should include(s"REFRESH MATERIALIZED VIEW `$view` FULL")
        refused.getMessage should include("DROP MATERIALIZED VIEW")
        (backingVersion(view), meta(view)) shouldBe before
      }
    }
    sql(s"ALTER MATERIALIZED VIEW $inPlace SET REFRESH POLICY FULL")
    sql(s"ALTER MATERIALIZED VIEW $inPlace SET REFRESH POLICY INCREMENTAL STRICT")
    assertMvCorrect(inPlace, sums(src))
    sql(s"ALTER MATERIALIZED VIEW $auto SET REFRESH POLICY AUTO")
    refresh(auto) shouldBe ("full_refresh_executed" -> "cdf_rebaseline")
    assertMvCorrect(auto, sums(src))
    sql(s"ALTER MATERIALIZED VIEW $auto SET REFRESH POLICY INCREMENTAL STRICT")

    sql(s"INSERT INTO $src VALUES (6, 'a', 0.5555555555)")
    Seq(inPlace, auto).foreach { view =>
      withClue(s"$view after the recompute: ") {
        refresh(view)._1 shouldBe "incremental_executed"
        assertMvCorrect(view, sums(src))
      }
    }
  }

  it("catches up and repairs under AUTO but requires explicit FULL for STRICT drift on same-SQL replacement") {
    val src     = "srcr_src"
    val changed = Seq("srcr_auto" -> "AUTO", "srcr_strict" -> "INCREMENTAL STRICT")
    val current = "srcr_current" -> "INCREMENTAL STRICT"
    val views   = changed :+ current
    seed(src)
    views.foreach { case (view, policy) => create(view, policy, sums(src)) }
    sql(s"INSERT INTO $src VALUES (4, 'a', 0.3333333333)")
    views.foreach { case (view, _) => refresh(view)._1 shouldBe "incremental_executed" }
    changed.foreach { case (view, _) => roundedByEarlierBuild(view, sums(src)) }
    // The proof checks the cut the last refresh recorded, whatever the sources hold since.
    sql(s"INSERT INTO $src VALUES (5, 'b', 0.0000004444)")
    def state(view: String) = (meta(view).properties(MvMetadata.CreateRefreshIdKey), meta(view).location)
    val before              = views.map { case (view, _) => view -> (state(view) -> backingVersion(view)) }.toMap

    val (strict, policy) = changed.last
    val strictBefore     = (meta(strict), backingVersion(strict))
    intercept[AnalysisException] {
      create(strict, policy, sums(src), orReplace = true)
    }.getMessage should include(RecordedProjection.ErrorClass)
    (meta(strict), backingVersion(strict)) shouldBe strictBefore
    sql(s"REFRESH MATERIALIZED VIEW $strict FULL")
    Seq(changed.head, current).foreach { case (view, currentPolicy) =>
      create(view, currentPolicy, sums(src), orReplace = true)
    }
    views.foreach { case (view, _) =>
      withClue(s"$view: ") {
        state(view) shouldBe before(view)._1
        backingVersion(view) should be > before(view)._2
        assertMvCorrect(view, sums(src))
      }
    }
    meta(strict).refreshPolicy shouldBe RefreshPolicy.IncrementalStrict

    sql(s"INSERT INTO $src VALUES (6, 'a', 0.5555555555)")
    views.foreach { case (view, _) =>
      withClue(s"$view after the replacement: ") {
        refresh(view)._1 shouldBe "incremental_executed"
        assertMvCorrect(view, sums(src))
      }
    }
  }

  it("rebuilds a Delta subscription whose stored rows changed under AUTO, and refuses one under INCREMENTAL STRICT") {
    val src            = "srcd_src"
    val (auto, strict) = ("srcd_auto", "srcd_strict")
    def subscribed(view: String, policy: String): Unit =
      sql(
        s"CREATE MATERIALIZED VIEW $view $policy AS SELECT g, COUNT(*) AS n, SUM(v) AS s FROM $src $subscription GROUP BY g"
      )
    seed(src)
    subscribed(auto, "")
    subscribed(strict, "REFRESH POLICY INCREMENTAL STRICT")
    sql(s"INSERT INTO $src VALUES (4, 'a', 0.3333333333)")
    Seq(auto, strict).foreach(refreshMv)
    Seq(auto, strict).foreach(roundedByEarlierBuild(_, sums(src)))

    sql(s"INSERT INTO $src VALUES (5, 'b', 0.0000004444)")
    refreshMv(auto)
    assertMvCorrect(auto, sums(src))
    val before  = (backingVersion(strict), meta(strict))
    val refused = intercept[DeltaInputRefresh.UnprovenTarget](refreshMv(strict))
    refused.getMessage should include("historical CDF text cut")
    refused.getMessage should include("RESUME INPUTS FROM CURRENT SNAPSHOT")
    (backingVersion(strict), meta(strict)) shouldBe before

    sql(s"INSERT INTO $src VALUES (6, 'a', 0.5555555555)")
    refreshMv(auto)
    assertMvCorrect(auto, sums(src))
  }

  it("keeps DECIMAL products exact across sessions, and recomputes once products an earlier build rounded") {
    val src            = "srcp_src"
    val (auto, strict) = ("srcp_auto", "srcp_strict")
    val query          = s"SELECT id, name, x * -1 AS m FROM $src"
    sql(s"CREATE TABLE $src (id INT, name STRING, x DECIMAL(38,18)) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 'a', 0.123456789012345678), (2, 'b', 1234567890123456789.123456789012345678)")
    create(auto, "AUTO", query)
    create(strict, "INCREMENTAL STRICT", query)
    // A commit the view records as its own changes the version a new session proves.
    def newSession(n: Int): Unit = Seq(auto, strict).foreach { view =>
      sql(s"ALTER TABLE delta.`${meta(view).location}` SET TBLPROPERTIES ('openivm.test.session' = '$n')")
      acknowledge(view)
    }
    def incremental(): Unit = Seq(auto, strict).foreach { view =>
      withClue(s"$view: ") {
        refresh(view)._1 shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
    sql(s"INSERT INTO $src VALUES (3, 'c', 0.987654321098765432)")
    incremental()

    // The products keep Spark's type (#353), so the stored rows hold in a new session.
    newSession(2)
    sql(s"INSERT INTO $src VALUES (4, 'd', 0.5)")
    incremental()

    // Products an earlier build rounded to 6 places fail the proof once.
    Seq(auto, strict).foreach { view =>
      CommandLocalState.withDmlBypass {
        sql(s"UPDATE delta.`${meta(view).location}` SET m = CAST(ROUND(m, 6) AS DECIMAL(38,16))").collect()
      }
      acknowledge(view)
    }
    sql(s"INSERT INTO $src VALUES (5, 'e', 0.25)")
    refresh(auto) shouldBe ("full_refresh_executed" -> "cdf_rebaseline")
    intercept[AnalysisException](refresh(strict)).getMessage should include(RecordedProjection.ErrorClass)
    sql(s"ALTER MATERIALIZED VIEW $strict SET REFRESH POLICY AUTO")
    refresh(strict) shouldBe ("full_refresh_executed" -> "cdf_rebaseline")
    sql(s"ALTER MATERIALIZED VIEW $strict SET REFRESH POLICY INCREMENTAL STRICT")
    Seq(auto, strict).foreach(assertMvCorrect(_, query))

    newSession(3)
    sql(s"DELETE FROM $src WHERE id = 1")
    incremental()
  }
}
