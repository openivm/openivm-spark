package org.openivm.spark.commands

import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, MvCatalog, OpenIvmInputRebaselineRequiredException}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A CREATE IF NOT EXISTS that restates a view with a Delta subscription only lets the REFRESH after it in the same
  * session resume the view (#518). It reads nothing to do so (#545), and that REFRESH resumes only the view it
  * restated, where the REFRESH refuses for a reason a resume clears.
  */
class RestatementResumeCdfSpec extends IvmParitySpecBase("restatement-resume") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaAutoCompactKey                         -> "false",
    FeatureGate.StateSyncAsyncEnabledKey                    -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey    -> "rrs_landing",
    "spark.databricks.delta.retentionDurationCheck.enabled" -> "false"
  ) ++ RestatementCalls.SparkConf

  override def beforeAll(): Unit = {
    super.beforeAll()
    spark.sql("CREATE DATABASE IF NOT EXISTS rrs_landing")
    ()
  }

  private def table(name: String): String = {
    sql(s"CREATE TABLE $name (k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $name VALUES (1, 10), (2, 20)")
    name
  }

  private def restatement(view: String, query: String): String =
    s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY INCREMENTAL STRICT AS $query"

  // As dbt names a view: an unqualified name takes the catalog's legacy lookup, which analyzes the view (#545).
  private def registration(view: String) =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get

  private def location(view: String): String = registration(view).location

  private def restated(view: String, query: String): RestatementCalls.Counts =
    RestatementCalls.counted(spark, location(view))(sql(restatement(view, query)).collect())._2

  /** dbt's runs of `view` over `input`: its restatements, with no commit of the input since the view's refresh and
    * then after one, make no call in the restatement's check and none on the view's log.
    */
  private def restatesWithoutCalls(view: String, input: String, query: String, oracle: String): Unit = {
    sql(restatement(view, query)).collect()
    registration(view).properties should contain key DeltaSourcePolicy.Property
    refreshMv(view)
    restated(view, query) shouldBe RestatementCalls.Counts(0, 0)
    sql(s"INSERT INTO $input VALUES (3, 30)")
    restated(view, query) shouldBe RestatementCalls.Counts(0, 0)
    refreshMv(view)
    assertMvCorrect(view, oracle)
  }

  // Appends the view has not read lose their files: maintenance compacts them and VACUUM deletes what it replaced.
  private def compactedAway(input: String): Unit = {
    sql(s"INSERT INTO $input VALUES (1, 5)")
    sql(s"INSERT INTO $input VALUES (3, 30)")
    spark.sql(s"OPTIMIZE $input").collect()
    spark.sql(s"VACUUM $input RETAIN 0 HOURS").collect()
  }

  /** The refresh refuses with the typed condition, names the statement that resumes the view, and changes nothing. */
  private def refuses(view: String)(refresh: => Unit): Unit = {
    val before  = mvDataVersion(view)
    val failure = intercept[Exception](refresh)
    val causes  = Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).toList
    withClue(causes.map(e => String.valueOf(e.getMessage)).mkString("\n")) {
      causes.exists(_.isInstanceOf[OpenIvmInputRebaselineRequiredException]) shouldBe true
      causes.exists(e =>
        String.valueOf(e.getMessage).contains(OpenIvmInputRebaselineRequiredException.remedy(view))
      ) shouldBe true
    }
    mvDataVersion(view) shouldBe before
  }

  it("counts the calls a restatement of a view without a subscription makes in its check") {
    val input = table("rrs_plain")
    val query = s"SELECT k, v FROM $input"
    sql(restatement("default.rrs_plain_mv", query)).collect()
    restated("default.rrs_plain_mv", query).replacement should be > 0
    sql(s"INSERT INTO $input VALUES (3, 30)")
    val refreshed = RestatementCalls.counted(spark, location("default.rrs_plain_mv"))(refreshMv("default.rrs_plain_mv"))
    refreshed._2.viewLog should be > 0
  }

  it("makes no call to restate a view over a skip-listed input, before or after the input commits") {
    val input = table("rrs_landing.rrs_listed")
    val query = s"SELECT k, v FROM $input"
    restatesWithoutCalls("default.rrs_listed_mv", input, query, query)
  }

  it("makes no call to restate a view whose input is pinned exact, before or after the input commits") {
    val input = table("rrs_pinned")
    restatesWithoutCalls(
      "default.rrs_pinned_mv",
      input,
      s"SELECT k, SUM(v) AS s, COUNT(*) AS n FROM $input WITH ('skipChangeCommits' = 'false') GROUP BY k",
      s"SELECT k, SUM(v) AS s, COUNT(*) AS n FROM $input GROUP BY k"
    )
  }

  it("resumes at the REFRESH after it in the same session, and refuses typed at a REFRESH in another") {
    val input = table("rrs_landing.rrs_session")
    val query = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $input GROUP BY k"
    sql(restatement("rrs_session_mv", query)).collect()
    refreshMv("rrs_session_mv")
    compactedAway(input)
    sql(restatement("rrs_session_mv", query)).collect()
    refuses("rrs_session_mv")(spark.newSession().sql("REFRESH MATERIALIZED VIEW rrs_session_mv").collect())
    refreshMv("rrs_session_mv")
    assertMvCorrect("rrs_session_mv", query)
  }

  it("lets no REFRESH resume a view that was dropped and created again after its restatement") {
    val input = table("rrs_landing.rrs_replaced")
    val query = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $input GROUP BY k"
    sql(restatement("rrs_replaced_mv", query)).collect()
    refreshMv("rrs_replaced_mv")
    sql(restatement("rrs_replaced_mv", query)).collect()
    sql("DROP MATERIALIZED VIEW rrs_replaced_mv").collect()
    sql(s"CREATE MATERIALIZED VIEW rrs_replaced_mv REFRESH POLICY INCREMENTAL STRICT AS $query").collect()
    compactedAway(input)
    refuses("rrs_replaced_mv")(refreshMv("rrs_replaced_mv"))
  }

  it("lets no REFRESH resume a view whose restatement with another definition was refused") {
    val input = table("rrs_landing.rrs_redefined")
    val query = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $input GROUP BY k"
    sql(restatement("rrs_redefined_mv", query)).collect()
    refreshMv("rrs_redefined_mv")
    sql(restatement("rrs_redefined_mv", query)).collect()
    val redefined = s"SELECT k, SUM(v) AS s FROM $input GROUP BY k"
    intercept[Exception](sql(restatement("rrs_redefined_mv", redefined)).collect())
    compactedAway(input)
    refuses("rrs_redefined_mv")(refreshMv("rrs_redefined_mv"))
  }

  it("lets no REFRESH resume a view whose refresh policy changed after its restatement") {
    val input = table("rrs_landing.rrs_switched")
    val query = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $input GROUP BY k"
    sql(restatement("rrs_switched_mv", query)).collect()
    refreshMv("rrs_switched_mv")
    sql(restatement("rrs_switched_mv", query)).collect()
    // The switch writes nothing, so only the registration's policy tells the restated view from this one.
    sql("ALTER MATERIALIZED VIEW rrs_switched_mv SET REFRESH POLICY INCREMENTAL").collect()
    compactedAway(input)
    refuses("rrs_switched_mv")(refreshMv("rrs_switched_mv"))
  }

  it("lets no later REFRESH resume a view whose REFRESH after its restatement failed before reading it") {
    val input = table("rrs_landing.rrs_failed")
    val query = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $input GROUP BY k"
    sql(restatement("rrs_failed_mv", query)).collect()
    refreshMv("rrs_failed_mv")
    sql(restatement("rrs_failed_mv", query)).collect()
    val appId = DeltaSQLConf.DELTA_IDEMPOTENT_DML_TXN_APP_ID.key
    spark.conf.set(appId, "rrs")
    try intercept[IllegalStateException](refreshMv("rrs_failed_mv")).getMessage should include(appId)
    finally spark.conf.unset(appId)
    compactedAway(input)
    refuses("rrs_failed_mv")(refreshMv("rrs_failed_mv"))
  }

  it("resumes at a restatement that declares another unique key before it checks the key") {
    val input = table("rrs_landing.rrs_keyed")
    val query = s"SELECT k, COUNT(*) AS n FROM $input GROUP BY k"
    sql(restatement("rrs_keyed_mv", query)).collect()
    refreshMv("rrs_keyed_mv")
    // The commits the view has not read make n unique, then lose their files.
    sql(s"INSERT INTO $input VALUES (1, 5)")
    sql(s"INSERT INTO $input VALUES (1, 6)")
    spark.sql(s"OPTIMIZE $input").collect()
    spark.sql(s"VACUUM $input RETAIN 0 HOURS").collect()
    sql(
      s"""CREATE MATERIALIZED VIEW IF NOT EXISTS rrs_keyed_mv
         |TBLPROPERTIES ('${MvColumnContract.UniqueKeyProperty}' = '["n"]')
         |REFRESH POLICY INCREMENTAL STRICT AS $query""".stripMargin
    ).collect()
    registration("rrs_keyed_mv").properties.get(MvColumnContract.UniqueKeyProperty) shouldBe Some("""["n"]""")
    assertMvCorrect("rrs_keyed_mv", query)
  }
}
