package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshPolicy}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A view no STRING input feeds, whose DECIMAL sums an earlier build rounded to 6 places (#345), was never proven, so
  * its refreshes added exact changes to the rounded sums and kept the error (#370). Its first refresh now proves them
  * once: AUTO and INCREMENTAL recompute such a view, INCREMENTAL STRICT refuses it before any write, a same-SQL
  * CREATE OR REPLACE rebuilds it, and a view whose sums hold keeps refreshing incrementally.
  */
class ExactDecimalSumsCdfSpec extends IvmParitySpecBase("exact-decimal-sums") with CdfMode {

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> s"$warehouseDir/state"
  )

  private val hash  = "0123456789abcdef0123456789abcdef"
  private val exact = "_ivm_exact_decimal_sums"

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

  private def keyed(src: String)  = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $src GROUP BY k"
  private def scalar(src: String) = s"SELECT COUNT(*) AS n, SUM(v) AS s FROM $src"

  private def seed(src: String): Unit = {
    sql(s"CREATE TABLE $src (id INT, k INT, v DECIMAL(38,18)) USING DELTA")
    sql(
      s"INSERT INTO $src VALUES (1, 1, 1.234567900123456790), (2, 1, 0.000000111111111111), " +
        "(3, 2, 2.833333777777777777)"
    )
  }

  /** Leaves `view` as a build before this one did: no record that its sums are exact, and, with `rounded`, each sum
    * rounded to 6 places (#345) in a commit the view records as its own. The next refresh runs in a new driver.
    */
  private def byEarlierBuild(view: String, query: String, rounded: Boolean): Unit = {
    if (rounded) CommandLocalState.withDmlBypass {
      sql(s"UPDATE delta.`${meta(view).location}` SET s = CAST(ROUND(s, 6) AS DECIMAL(38,18))").collect()
    }
    MvCatalog.upsert(
      spark,
      meta(view).copy(lastVersion = backingVersion(view), properties = meta(view).properties - exact)
    )
    ExactTextCdf.forgetProofsForTesting()
    spark.table(view).exceptAll(spark.sql(query)).isEmpty shouldBe !rounded
  }

  it("recomputes once a view no STRING input feeds whose DECIMAL sums an earlier build rounded") {
    val src = "eds_src"
    seed(src)
    val views = Seq(
      ("eds_keyed_auto", "AUTO", keyed(src)),
      ("eds_keyed_incremental", "INCREMENTAL", keyed(src)),
      ("eds_scalar_auto", "AUTO", scalar(src))
    )
    views.foreach { case (view, policy, query) => create(view, policy, query) }
    sql(s"INSERT INTO $src VALUES (4, 2, 0.000000333333333333)")
    views.foreach { case (view, _, _) => refresh(view)._1 shouldBe "incremental_executed" }
    views.foreach { case (view, _, query) => byEarlierBuild(view, query, rounded = true) }

    sql(s"INSERT INTO $src VALUES (5, 1, 1.000000000000000001)")
    views.foreach { case (view, _, query) =>
      withClue(s"$view: ") {
        refresh(view) shouldBe ("full_refresh_executed" -> "cdf_rebaseline")
        assertMvCorrect(view, query)
        meta(view).properties should contain key exact
      }
    }
    sql(s"UPDATE $src SET v = v + 0.000000000000000007 WHERE id = 2")
    sql(s"DELETE FROM $src WHERE id = 3")
    views.foreach { case (view, _, query) =>
      withClue(s"$view after the recompute: ") {
        refresh(view)._1 shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  it(
    "refuses INCREMENTAL STRICT on such a view before any write, including a same-SQL CREATE OR REPLACE, until an explicit FULL refresh"
  ) {
    val (src, view) = ("edss_src", "edss_keyed")
    seed(src)
    create(view, "INCREMENTAL STRICT", keyed(src))
    sql(s"INSERT INTO $src VALUES (4, 2, 0.000000333333333333)")
    refresh(view)._1 shouldBe "incremental_executed"
    byEarlierBuild(view, keyed(src), rounded = true)

    sql(s"INSERT INTO $src VALUES (5, 1, 1.000000000000000001)")
    val before  = (backingVersion(view), meta(view).lastVersion)
    val refused = intercept[AnalysisException](refresh(view))
    refused.getMessage should include(RecordedProjection.ErrorClass)
    (backingVersion(view), meta(view).lastVersion) shouldBe before
    intercept[AnalysisException](
      create(view, "INCREMENTAL STRICT", keyed(src), orReplace = true)
    ).getMessage should include(RecordedProjection.ErrorClass)
    (backingVersion(view), meta(view).lastVersion) shouldBe before
    sql(s"REFRESH MATERIALIZED VIEW $view FULL")
    meta(view).refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
    assertMvCorrect(view, keyed(src))
    sql(s"DELETE FROM $src WHERE id = 1")
    refresh(view)._1 shouldBe "incremental_executed"
    assertMvCorrect(view, keyed(src))
  }

  it(
    "proves once a view whose DECIMAL sums hold and keeps refreshing it incrementally, as any view it need not prove"
  ) {
    val src = "edsp_src"
    seed(src)
    val (decimal, integral) = ("edsp_decimal", "edsp_integral")
    create(decimal, "INCREMENTAL STRICT", keyed(src))
    create(integral, "INCREMENTAL STRICT", s"SELECT k, COUNT(*) AS n, SUM(id) AS s FROM $src GROUP BY k")
    meta(decimal).properties should contain key exact
    meta(integral).properties should not contain key(exact)
    sql(s"INSERT INTO $src VALUES (4, 2, 0.000000333333333333)")
    Seq(decimal, integral).foreach(view => refresh(view)._1 shouldBe "incremental_executed")
    byEarlierBuild(decimal, keyed(src), rounded = false)

    sql(s"INSERT INTO $src VALUES (5, 1, 1.000000000000000001)")
    Seq(decimal, integral).foreach(view => refresh(view)._1 shouldBe "incremental_executed")
    meta(decimal).properties should contain key exact
    assertMvCorrect(decimal, keyed(src))
  }
}
