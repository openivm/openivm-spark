package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import org.openivm.spark.common.{
  FeatureGate,
  MvCatalog,
  OpenIvmInputSignatureException,
  SparkRelease,
  SqlSettingsDigestInput
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** The SQL settings a view records leave out the warehouse location and the options of catalogs its query never
  * reads, and still match a record taken with them.
  */
class IrrelevantSettingsCdfSpec extends IvmParitySpecBase("irrelevant-settings") with CdfMode {

  private val Unused = "spark.sql.catalog.iceberg_hadoop.warehouse"
  private val Read   = "spark.sql.catalog.dip_catalog.marker"
  private val hash   = "0123456789abcdef0123456789abcdef"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey          -> "false",
    FeatureGate.ProfileRefreshKey                 -> "true",
    FeatureGate.WindowSinglePassReplaceEnabledKey -> "true",
    FeatureGate.GroupedWindowStateEnabledKey      -> "true",
    "spark.sql.catalog.dip_catalog"               -> classOf[DeltaInputAliasCatalog].getName,
    Read                                          -> "a",
    "spark.sql.catalog.iceberg_hadoop"            -> classOf[DeltaInputAliasCatalog].getName,
    "spark.sql.catalog.pbi"                       -> classOf[DeltaInputAliasCatalog].getName,
    Unused                                        -> "/warehouse/a"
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
    val ranked = "SELECT k,n,d,RANK() OVER (ORDER BY n DESC) AS rank FROM " +
      "(SELECT k,COUNT(*) AS n,COUNT(DISTINCT v) AS d FROM dsc_src GROUP BY k)"
    create("dsc_ranked", "INCREMENTAL STRICT", ranked)
    val initial = digest("dsc_sum", RefreshEvidence.createRefreshId(spark, "dsc_sum"))

    spark.conf.set(Unused, "/warehouse/b")
    spark.conf.unset("spark.sql.catalog.pbi")
    spark.conf.set("spark.sql.catalog.new_unused", classOf[DeltaInputAliasCatalog].getName)
    try {
      val full = mvDataVersion("dsc_full")
      guarded("dsc_full") shouldBe "no_pending_deltas"
      mvDataVersion("dsc_full") shouldBe full
      spark.sql("INSERT INTO dsc_src VALUES (1, 5), (3, 30)")
      val receipt = sql(s"REFRESH MATERIALIZED VIEW dsc_sum EXPECT QUERY HASH '$hash' IF EXISTS").head()
      receipt.getAs[String]("outcome") shouldBe "incremental_executed"
      digest("dsc_sum", receipt.getAs[String]("refresh_id")) shouldBe initial
      guarded("dsc_sub") shouldBe "incremental_executed"
      guarded("dsc_ranked") shouldBe "incremental_executed"
    } finally {
      spark.conf.set(Unused, "/warehouse/a")
      spark.conf.set("spark.sql.catalog.pbi", classOf[DeltaInputAliasCatalog].getName)
      spark.conf.unset("spark.sql.catalog.new_unused")
    }
    assertMvCorrect("dsc_sum", sum)
    assertMvCorrect("dsc_sub", "SELECT k, v FROM dsc_src")
    assertMvCorrect("dsc_ranked", ranked)
  }

  it("still records the options of a catalog a view reads") {
    val source = "dip_catalog.default.dsc_read_src"
    spark.sql(s"CREATE TABLE $source USING DELTA AS SELECT 1 AS k")
    val query = s"SELECT k FROM $source WITH ('changeFeedMode'='log')"
    SqlSettingsDigestInput.unusedCatalogOptions(
      spark,
      Seq(spark.sql(s"SELECT k FROM $source").queryExecution.analyzed)
    ) shouldBe
      Set(Unused, "spark.sql.catalog.iceberg_hadoop", "spark.sql.catalog.pbi")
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
    val create = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY AUTO AS " +
      "SELECT region, SUM(amount) AS total, COUNT(*) AS n FROM dsc_skip_src " +
      "WITH ('changeFeedMode'='log','skipChangeCommits'='true') GROUP BY region"
    val commands = Seq(create, s"REFRESH MATERIALIZED VIEW $view")
    def run()    = commands.foreach(sql(_).collect())
    sql(create).collect()
    val original = meta
    val version  = mvDataVersion(view)
    def refused(reason: String): Unit = {
      val before = meta
      commands.foreach { statement =>
        val error = intercept[OpenIvmInputSignatureException](sql(statement).collect())
        (error.getCondition, error.getSqlState) shouldBe ("OPENIVM_INPUT_SIGNATURE_MISMATCH", "55000")
        Seq(reason, s"Spark ${SparkRelease(spark.version)}", "same state root", "previously skipped corrections")
          .foreach(text => error.getMessage should include(text))
        meta shouldBe before
        mvDataVersion(view) shouldBe version
      }
    }
    val reader             = "spark.sql.parquet.binaryAsString"
    val parser             = "spark.sql.parser.escapedStringLiterals"
    val time               = "spark.sql.legacy.timeParserPolicy"
    def setting(k: String) = spark.sessionState.conf.getConfString(k)
    val defaults = Seq(reader, parser, time).map(k => k -> setting(k).toUpperCase(java.util.Locale.ROOT)).toMap
    MvCommandHelper.withSessionConf(spark, defaults)(run())
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.openivm.test.unknownOption" -> "changed"))(run())
    meta shouldBe original
    def drift(k: String, value: String) =
      MvCommandHelper.withSessionConf(spark, Map(k -> value))(refused("SQL settings changed"))
    drift(reader, (!setting(reader).toBoolean).toString)
    sql("UPDATE dsc_skip_src SET amount=204")
    sql("INSERT INTO dsc_skip_src VALUES (1,2)")
    drift(parser, (!setting(parser).toBoolean).toString)
    drift(time, if (defaults(time) == "LEGACY") "CORRECTED" else "LEGACY")
    val writer = if (spark.version.startsWith("3.")) "4.1.0" else "3.5.1"
    val build  = s"${spark.version}.101"
    Seq(writer -> s"$writer:semantic:effective:", build -> s"$build:effective:").foreach { case (recorded, form) =>
      val legacy = original
        .properties(ClockedCdf.Property)
        .replace(s"|${SparkRelease(spark.version)}:semantic:effective:", s"|$form")
      MvCatalog.updateProperties(spark, id, original.properties.updated(ClockedCdf.Property, legacy))
      try refused(s"recorded on Spark $recorded;")
      finally MvCatalog.updateProperties(spark, id, original.properties)
    }
    run()
    assertMvCorrect(view, "SELECT 1 AS region, 10L AS total, 3L AS n")
  }

  private def legacyInputs(ignored: Set[String], physical: Set[String], effective: Boolean) = {
    val current =
      if (effective) SqlSettingsDigestInput.effective(spark, ignored ++ physical)
      else SqlSettingsDigestInput(spark, ignored ++ physical)
    val registrations = ignored.filter { key =>
      key.startsWith("spark.sql.catalog.") && !key.stripPrefix("spark.sql.catalog.").contains('.')
    }
    Seq(
      "registrations" -> (current ++ registrations.map(key => key -> spark.conf.get(key))),
      "options"       -> (current ++ (ignored + "spark.sql.warehouse.dir").map(key => key -> spark.conf.get(key)))
    )
  }

  private def scoped(input: Map[String, String], scope: String, raw: Boolean, semantic: Boolean): String = {
    val excluded = scope match {
      case "columns" =>
        Set("parser.escapedStringLiterals", "datetime.java8API.enabled", "legacy.sizeOfNull", "session.timeZone")
          .map("spark.sql." + _)
      case "zoneless" => Set("spark.sql.session.timeZone")
      case "all"      => Set.empty[String]
    }
    val version = if (semantic) s"${SparkRelease(spark.version)}:semantic" else spark.version
    val style   = if (raw) "raw" else "style"
    val first = FullSourceSnapshot.settingsDigest(
      s"$version:effective:$scope:$style",
      input -- excluded,
      raw,
      ignorePartitionSizing = true
    )
    if (excluded.nonEmpty || raw)
      FullSourceSnapshot.settingsDigest(first, input, false, ignorePartitionSizing = true)
    else first
  }

  Seq("columns", "zoneless", "all").foreach { scope =>
    it(s"reuses legacy $scope settings with unread catalog registrations and options") {
      Seq("registrations", "options").foreach { variant =>
        val source = s"dsc_old_${scope}_${variant}_src"
        val view   = s"dsc_old_${scope}_${variant}"
        sql(s"CREATE TABLE $source (k INT, v BIGINT, ts TIMESTAMP) USING DELTA")
        sql(s"INSERT INTO $source VALUES (1,10,timestamp'2025-01-01 00:00:00')")
        val body = scope match {
          case "columns"  => s"SELECT k, v FROM $source"
          case "zoneless" => s"SELECT k, SUM(v) AS total FROM $source GROUP BY k"
          case "all"      => s"SELECT k, CAST(ts AS STRING) AS rendered FROM $source"
        }
        create(view, "INCREMENTAL STRICT", body)
        val id       = spark.sessionState.sqlParser.parseTableIdentifier(view)
        val meta     = MvCatalog.lookup(spark, id).get
        val key      = WindowPartitionKeys.IncrementalSettingsKey
        val plan     = spark.sql(body).queryExecution.analyzed
        val ignored  = SqlSettingsDigestInput.unusedCatalogOptions(spark, Seq(plan))
        val physical = Set(FeatureGate.ProjectionCandidateLimitSparkKey, "spark.sql.files.maxRecordsPerFile")
        ignored should contain("spark.sql.catalog.pbi")
        ignored should contain(Unused)
        // Freeze the semantic wire format shipped in 9d71958e, independently of the candidate enumeration.
        val frozen = scoped(SqlSettingsDigestInput.semantic(spark, ignored ++ physical), scope, true, true)
        meta.properties(key) shouldBe frozen
        val input  = legacyInputs(ignored, physical, effective = true).toMap.apply(variant)
        val legacy = scoped(input, scope, raw = variant == "registrations", semantic = false)
        legacy should not be frozen
        val stamped = meta.copy(properties = meta.properties.updated(key, legacy))
        MvCatalog.upsert(spark, stamped)
        sql(s"INSERT INTO $source VALUES (2,20,timestamp'2025-01-02 00:00:00')")
        if (scope == "all") {
          val version = mvDataVersion(view)
          MvCommandHelper.withSessionConf(spark, Map("spark.sql.session.timeZone" -> "Pacific/Honolulu")) {
            WindowPartitionKeys.matchesSettings(spark, legacy, plan) shouldBe false
            messages(intercept[Exception](guarded(view))) should include("settings")
            MvCatalog.lookup(spark, id).get shouldBe stamped
            mvDataVersion(view) shouldBe version
          }
        }
        WindowPartitionKeys.matchesSettings(spark, legacy, plan) shouldBe true
        guarded(view) shouldBe "incremental_executed"
        assertMvCorrect(view, body)
        WindowPartitionKeys
          .baselineSettings(
            spark,
            meta.refreshType,
            false,
            plan,
            projectedUnion = false
          )
          .get
          ._2 shouldBe frozen
      }
    }
  }

  it("reuses legacy static settings containing unread catalog registrations and options") {
    val view = "dsc_old_static"
    val body = "SELECT 1 AS k"
    create(view, "INCREMENTAL STRICT", body)
    val id          = spark.sessionState.sqlParser.parseTableIdentifier(view)
    val meta        = MvCatalog.lookup(spark, id).get
    val plan        = spark.sql(body).queryExecution.analyzed
    val ignored     = SqlSettingsDigestInput.unusedCatalogOptions(spark, Seq(plan))
    val ignoreStyle = meta.properties.get(FullSourceSnapshot.StaticIgnoresBinaryStyleKey).contains("true")
    val version     = mvDataVersion(view)
    legacyInputs(ignored, Set.empty, effective = false).foreach { case (_, input) =>
      val legacy = FullSourceSnapshot.settingsDigest(spark.version, input, ignoreStyle, ignorePartitionSizing = false)
      MvCatalog.upsert(
        spark,
        meta.copy(properties = meta.properties.updated(FullSourceSnapshot.StaticSettingsKey, legacy))
      )
      FullSourceSnapshot.settingsCandidates(
        spark,
        ignoreBinaryOutputStyle = ignoreStyle,
        plans = Seq(plan)
      ) should contain(legacy)
      refreshMv(view)
      mvDataVersion(view) shouldBe version
      assertMvCorrect(view, body)
    }
  }

  it("matches a FULL snapshot recorded with the warehouse location and unused catalog options") {
    val body = "SELECT k FROM dsc_legacy_src"
    spark.sql("CREATE TABLE dsc_legacy_src (k INT) USING DELTA")
    spark.sql("INSERT INTO dsc_legacy_src VALUES (1), (2)")
    sql(s"CREATE MATERIALIZED VIEW dsc_legacy REFRESH POLICY FULL AS $body").collect()

    val ignored = SqlSettingsDigestInput.unusedCatalogOptions(spark, Seq(spark.sql(body).queryExecution.analyzed))
    val registrations =
      Set("spark.sql.catalog.iceberg_hadoop", "spark.sql.catalog.pbi", "spark.sql.catalog.dip_catalog")
    ignored shouldBe Set(Unused, Read) ++ registrations
    val current = SqlSettingsDigestInput(spark, ignored)
    val legacy  = current ++ (ignored + "spark.sql.warehouse.dir").map(key => key -> spark.conf.get(key))
    def digest(settings: Map[String, String]) =
      FullSourceSnapshot.settingsDigest(spark.version, settings, false, ignorePartitionSizing = false)
    val id      = spark.sessionState.sqlParser.parseTableIdentifier("dsc_legacy")
    val meta    = MvCatalog.lookup(spark, id).get
    val stored  = meta.properties(FullSourceSnapshot.Key)
    val version = mvDataVersion("dsc_legacy")
    Seq(current ++ registrations.map(key => key -> spark.conf.get(key)), legacy).foreach { input =>
      val written = stored.replace(
        FullSourceSnapshot.settings(spark, plans = Seq(spark.sql(body).queryExecution.analyzed)),
        digest(input)
      )
      written should not be stored
      MvCatalog.upsert(spark, meta.copy(properties = meta.properties.updated(FullSourceSnapshot.Key, written)))
      refreshMv("dsc_legacy")
      mvDataVersion("dsc_legacy") shouldBe version
    }
    assertMvCorrect("dsc_legacy", body)
  }
}
