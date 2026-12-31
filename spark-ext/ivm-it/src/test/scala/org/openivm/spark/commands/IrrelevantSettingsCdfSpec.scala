package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.openivm.spark.common.{FeatureGate, MvCatalog, OpenIvmInputSignatureException, SqlSettingsDigestInput}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** The SQL settings a view records leave out the warehouse location and the options of catalogs its query never
  * reads, and still match a record taken with them.
  */
class IrrelevantSettingsCdfSpec extends IvmParitySpecBase("irrelevant-settings") with CdfMode {

  private val Unused = "spark.sql.catalog.dsc_unused.warehouse"
  private val Read   = "spark.sql.catalog.dip_catalog.marker"
  private val hash   = "0123456789abcdef0123456789abcdef"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.ProfileRefreshKey        -> "true",
    "spark.sql.catalog.dip_catalog"      -> classOf[DeltaInputAliasCatalog].getName,
    Read                                 -> "a",
    "spark.sql.catalog.dsc_unused"       -> classOf[DeltaInputAliasCatalog].getName,
    Unused                               -> "/warehouse/a"
  )

  private def create(view: String, policy: String, query: String): Unit = {
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY $policy AS $query"
    ).collect()
    ()
  }

  private def guarded(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  private def messages(error: Throwable): String =
    Iterator.iterate(error)(_.getCause).takeWhile(_ != null).map(e => String.valueOf(e.getMessage)).mkString(" | ")

  private def digest(view: String, id: String): String =
    new ObjectMapper().readTree(RefreshEvidence.evidence(spark, view, id)).get("settings_digest").asText()

  it("keeps STRICT and FULL views when an option of a catalog they never read changes") {
    spark.sql("CREATE TABLE dsc_src (k INT, v BIGINT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    spark.sql("INSERT INTO dsc_src VALUES (1, 10), (2, 20)")
    val sum = "SELECT k, SUM(v) AS total, COUNT(*) AS n FROM dsc_src GROUP BY k"
    create("dsc_sum", "INCREMENTAL STRICT", sum)
    create("dsc_sub", "INCREMENTAL STRICT", "SELECT k, v FROM dsc_src WITH ('changeFeedMode'='log')")
    create("dsc_full", "FULL", "SELECT k, v FROM dsc_src")
    val initial = digest("dsc_sum", RefreshEvidence.createRefreshId(spark, "dsc_sum"))

    spark.conf.set(Unused, "/warehouse/b")
    try {
      val full = mvDataVersion("dsc_full")
      guarded("dsc_full") shouldBe "no_pending_deltas"
      mvDataVersion("dsc_full") shouldBe full
      spark.sql("INSERT INTO dsc_src VALUES (1, 5), (3, 30)")
      val receipt = sql(s"REFRESH MATERIALIZED VIEW dsc_sum EXPECT QUERY HASH '$hash' IF EXISTS").head()
      receipt.getAs[String]("outcome") shouldBe "incremental_executed"
      digest("dsc_sum", receipt.getAs[String]("refresh_id")) shouldBe initial
      guarded("dsc_sub") shouldBe "incremental_executed"
    } finally spark.conf.set(Unused, "/warehouse/a")
    assertMvCorrect("dsc_sum", sum)
    assertMvCorrect("dsc_sub", "SELECT k, v FROM dsc_src")
  }

  it("still records the options of a catalog a view reads") {
    val source = "dip_catalog.default.dsc_read_src"
    spark.sql(s"CREATE TABLE $source USING DELTA AS SELECT 1 AS k")
    val query = s"SELECT k FROM $source WITH ('changeFeedMode'='log')"
    SqlSettingsDigestInput.unusedCatalogOptions(
      spark,
      Seq(spark.sql(s"SELECT k FROM $source").queryExecution.analyzed)
    ) shouldBe
      Set(Unused)
    create("dsc_read", "INCREMENTAL STRICT", query)
    spark.sql(s"INSERT INTO $source VALUES (2)")
    spark.conf.set(Read, "b")
    try messages(intercept[Exception](guarded("dsc_read"))) should include("SQL settings changed")
    finally spark.conf.set(Read, "a")
    guarded("dsc_read") shouldBe "incremental_executed"
    assertMvCorrect("dsc_read", s"SELECT k FROM $source")
  }

  it("keeps CREATE and REFRESH evidence stable across unused catalog drift but refuses a changed input catalog") {
    val source = "dip_catalog.default.dsc_evidence_src"
    val view   = "dsc_evidence"
    spark.sql(s"CREATE TABLE $source (k INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    spark.sql(s"INSERT INTO $source VALUES (1), (1)")
    create(view, "INCREMENTAL STRICT", s"SELECT k FROM $source WITH ('changeFeedMode'='log')")
    val created  = RefreshEvidence.createRefreshId(spark, view)
    val original = digest(view, created)
    spark.conf.set(Unused, "/warehouse/moved")
    try {
      val expected = RefreshEvidence.expected(spark, view, created)
      val actual   = RefreshEvidence.actual(spark, view, created)
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
      spark.sql(s"INSERT INTO $source VALUES (2)")
      val receipt = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
      receipt.getAs[String]("outcome") shouldBe "incremental_executed"
      val refreshed = receipt.getAs[String]("refresh_id")
      digest(view, refreshed) shouldBe original
      spark.conf.set(Read, "changed")
      try {
        intercept[RefreshEvidence.Unreplayable](RefreshEvidence.expected(spark, view, refreshed)).code shouldBe
          RefreshEvidence.Unreplayable.SettingsChanged
        intercept[RefreshEvidence.Unreplayable](RefreshEvidence.actual(spark, view, refreshed)).code shouldBe
          RefreshEvidence.Unreplayable.SettingsChanged
      } finally spark.conf.set(Read, "a")
    } finally spark.conf.set(Unused, "/warehouse/a")
  }

  it("keeps skipped inputs through equivalent SETs and refuses clock or runtime drift without adopting a new cut") {
    sql("CREATE TABLE dsc_skip_src (region INT, amount INT) USING DELTA")
    sql("INSERT INTO dsc_skip_src VALUES (1,4),(1,4)")
    val view = "dsc_skip"
    val id   = spark.sessionState.sqlParser.parseTableIdentifier(view)
    def meta = MvCatalog.lookup(spark, id).get
    val create = s"""CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY AUTO AS
                    |SELECT region, SUM(amount) AS total, COUNT(*) AS n
                    |FROM dsc_skip_src WITH ('changeFeedMode'='log','skipChangeCommits'='true') GROUP BY region""".stripMargin
    val refresh = s"REFRESH MATERIALIZED VIEW $view"
    sql(create).collect()
    val reader                = "spark.sql.parquet.enableVectorizedReader"
    val parser                = "spark.sql.parser.escapedStringLiterals"
    def setting(name: String) = spark.sessionState.conf.getConfString(name)
    val defaults              = Seq(reader, parser).map(k => k -> setting(k).toUpperCase(java.util.Locale.ROOT)).toMap
    val original              = meta
    val version               = mvDataVersion(view)
    MvCommandHelper.withSessionConf(spark, defaults) {
      sql(create).collect()
      sql(refresh).collect()
      meta shouldBe original
    }
    def refused(reason: String): Unit = {
      val before = meta
      Seq(create, refresh).foreach { statement =>
        val error = intercept[OpenIvmInputSignatureException](sql(statement).collect())
        error.getCondition shouldBe "OPENIVM_INPUT_SIGNATURE_MISMATCH"
        error.getSqlState shouldBe "55000"
        error.getMessage should include(reason)
        error.getMessage should include(s"Spark ${spark.version}")
        error.getMessage should include("same state root")
        error.getMessage should include("previously skipped corrections")
        meta shouldBe before
        mvDataVersion(view) shouldBe version
      }
    }
    def drift(key: String): Unit =
      MvCommandHelper.withSessionConf(spark, Map(key -> (!setting(key).toBoolean).toString)) {
        refused("SQL settings changed")
      }
    drift(reader)
    sql("UPDATE dsc_skip_src SET amount=204")
    sql("INSERT INTO dsc_skip_src VALUES (1,2)")
    drift(parser)
    val writer = if (spark.version.startsWith("3.")) "4.1.0" else "3.5.1"
    val clock  = original.properties(ClockedCdf.Property)
    val legacy = clock.replace(s"|${spark.version}:effective:", s"|$writer:")
    MvCatalog.updateProperties(spark, id, original.properties.updated(ClockedCdf.Property, legacy))
    try refused(s"recorded on Spark $writer")
    finally MvCatalog.updateProperties(spark, id, original.properties)
    sql(create).collect()
    sql(refresh).collect()
    assertMvCorrect(view, "SELECT 1 AS region, 10L AS total, 3L AS n")
  }

  it("matches a FULL snapshot recorded with the warehouse location and unused catalog options") {
    val body = "SELECT k FROM dsc_legacy_src"
    spark.sql("CREATE TABLE dsc_legacy_src (k INT) USING DELTA")
    spark.sql("INSERT INTO dsc_legacy_src VALUES (1), (2)")
    sql(s"CREATE MATERIALIZED VIEW dsc_legacy REFRESH POLICY FULL AS $body").collect()

    val ignored = SqlSettingsDigestInput.unusedCatalogOptions(spark, Seq(spark.sql(body).queryExecution.analyzed))
    ignored shouldBe Set(Unused, Read)
    val current = SqlSettingsDigestInput(spark, ignored)
    val legacy  = current ++ (ignored + "spark.sql.warehouse.dir").map(key => key -> spark.conf.get(key))
    def digest(settings: Map[String, String]) =
      FullSourceSnapshot.settingsDigest(spark.version, settings, false, ignorePartitionSizing = false)
    val id      = spark.sessionState.sqlParser.parseTableIdentifier("dsc_legacy")
    val meta    = MvCatalog.lookup(spark, id).get
    val stored  = meta.properties(FullSourceSnapshot.Key)
    val written = stored.replace(digest(current), digest(legacy))
    written should not be stored
    MvCatalog.upsert(spark, meta.copy(properties = meta.properties.updated(FullSourceSnapshot.Key, written)))

    val version = mvDataVersion("dsc_legacy")
    refreshMv("dsc_legacy")
    mvDataVersion("dsc_legacy") shouldBe version
    assertMvCorrect("dsc_legacy", body)
  }
}
