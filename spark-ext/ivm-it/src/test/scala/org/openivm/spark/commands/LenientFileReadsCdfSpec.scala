package org.openivm.spark.commands

import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeWatermark,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  RefreshPolicy,
  RefreshProfileCatalog,
  RefreshTypeCode,
  RetainedDeltaRows,
  SqlSettingsDigestInput
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.net.URI
import java.nio.file.{Files, Paths}
import scala.util.Try

/** Delta's snapshot and change-feed readers follow the session's ignoreCorruptFiles and
  * ignoreMissingFiles settings even when a read sets them to false. No CDF refresh may publish
  * a result or advance a cursor past a file Spark skipped.
  */
class LenientFileReadsCdfSpec extends IvmParitySpecBase("lenient-file-reads") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.ProfileRefreshKey        -> "true",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val Corrupt = "spark.sql.files.ignoreCorruptFiles"
  private val Missing = "spark.sql.files.ignoreMissingFiles"
  private val Hash    = "13f140c62070c1fc33dc64e67446f346"

  private val Clocked = """
    |WITH cutoff AS (SELECT current_timestamp() AS ts),
    |events AS (
    |  SELECT e.*, lower(trim(e.id)) AS resource FROM lfr_events e
    |  CROSS JOIN cutoff WHERE e.occurred <= cutoff.ts
    |),
    |bounds AS (
    |  SELECT min(to_date(occurred)) AS lo, max(ts) AS hi FROM events CROSS JOIN cutoff
    |),
    |days AS (
    |  SELECT explode(sequence(lo,to_date(hi),interval 1 day)) AS day FROM bounds
    |),
    |states AS (
    |  SELECT *, lead(occurred) OVER (PARTITION BY resource ORDER BY occurred, n, struct(*)) AS following FROM events
    |),
    |periods AS (
    |  SELECT s.*, to_date(occurred) AS first_day,
    |    least(coalesce(date_sub(to_date(following),1),to_date(hi)),to_date(occurred + INTERVAL 60 HOURS)) AS last_day
    |  FROM states s CROSS JOIN bounds WHERE s.occurred IS NOT NULL
    |),
    |expanded AS (
    |  SELECT *, explode(sequence(first_day,last_day,interval 1 day)) AS d FROM periods WHERE last_day>=first_day
    |)
    |SELECT coalesce(sha2(lower(trim(x.id)),256),'-') AS k, days.day, x.n, o.tag
    |FROM expanded x JOIN days ON x.d=days.day LEFT JOIN lfr_owners o ON x.owner=o.id
    |WHERE NOT x.deleted""".stripMargin

  private case class View(name: String, policy: String, query: String, subscribed: Boolean = false) {
    def refresh: String =
      if (subscribed) s"REFRESH MATERIALIZED VIEW $name EXPECT QUERY HASH '$Hash' IF EXISTS"
      else s"REFRESH MATERIALIZED VIEW $name"
    def create(): Unit = {
      val hash = if (subscribed) s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$Hash') " else ""
      sql(s"CREATE MATERIALIZED VIEW $name ${hash}REFRESH POLICY $policy AS $query").collect()
    }
    def expected: String = query.replace(" WITH ('changeFeedMode'='cdf', 'skipChangeCommits'='false')", "")
  }

  private def views(src: String, prefix: String): Seq[View] = Seq(
    View(s"${prefix}_auto", "AUTO", s"SELECT k, v FROM $src"),
    View(s"${prefix}_incremental", "INCREMENTAL", s"SELECT k, SUM(v) AS total, COUNT(*) AS n FROM $src GROUP BY k"),
    View(s"${prefix}_strict_rows", "INCREMENTAL STRICT", s"SELECT k, v FROM $src"),
    View(
      s"${prefix}_strict_sums",
      "INCREMENTAL STRICT",
      s"SELECT k, SUM(v) AS total, COUNT(*) AS n FROM $src GROUP BY k"
    ),
    View(s"${prefix}_full", "FULL", s"SELECT k, SUM(v) AS total FROM $src GROUP BY k"),
    View(
      s"${prefix}_subscribed",
      "INCREMENTAL STRICT",
      s"SELECT k, v FROM $src WITH ('changeFeedMode'='cdf', 'skipChangeCommits'='false')",
      subscribed = true
    )
  )

  private def meta(name: String): MvMetadata =
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(name))
      .getOrElse(fail(s"MV $name not found in catalog"))

  /** Runs one command and returns its failure, if any, and the refresh outcome it recorded. */
  private def attempt(command: String): (Option[Throwable], Option[String]) = {
    RefreshProfileCatalog.removeAll(spark)
    val failure = Try(sql(command).collect()).failed.toOption
    val outcome = RefreshProfileCatalog
      .scanAll(spark)
      .filter(_.stepName == "total_refresh")
      .flatMap(_.detail.split(';').find(_.startsWith("outcome=")).map(_.stripPrefix("outcome=")))
      .lastOption
    (failure, outcome)
  }

  private def refused(command: String, policy: String): Unit = {
    val (failure, outcome) = attempt(command)
    failure shouldBe defined
    val messages =
      Iterator.iterate[Throwable](failure.get)(_.getCause).takeWhile(_ != null).map(_.getMessage).mkString("\n")
    messages should include(s"$policy refresh of")
    messages should include("requires strict file reads")
    outcome shouldBe Some(
      if (policy == "INCREMENTAL STRICT") "incremental_strict_rejected" else "lenient_file_reads_rejected"
    )
  }

  it("refuses every CDF refresh that would read a file Spark skips, then catches up under strict reads") {
    val src = "lfr_src"
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (0, 1)")
    sql("CREATE TABLE lfr_events (id STRING, n INT, occurred TIMESTAMP, deleted BOOLEAN, owner STRING) USING DELTA")
    sql("CREATE TABLE lfr_owners (id STRING, tag STRING) USING DELTA")
    sql("INSERT INTO lfr_events VALUES ('a', 1, TIMESTAMP '2024-02-01', false, 'one')")
    sql("INSERT INTO lfr_owners VALUES ('one', 'first')")
    val all = views(src, "lfr") ++ Seq(
      // An unsupported set operation makes AUTO recompute the whole view.
      View("lfr_fallback", "AUTO", s"SELECT k, v FROM $src WHERE v > 0 INTERSECT ALL SELECT k, v FROM $src"),
      // A clocked view can publish on any refresh, even when no input moved.
      View("lfr_clock", "INCREMENTAL STRICT", Clocked)
    )
    val moved = View("lfr_moved", "INCREMENTAL", s"SELECT k, v FROM $src")
    (all :+ moved).foreach(_.create())
    meta("lfr_fallback").refreshType shouldBe RefreshTypeCode.FullRefresh
    meta("lfr_clock").properties.keySet should contain(ClockedCdf.Property)
    def state(view: View) = {
      val m = meta(view.name)
      (
        mvDataVersion(view.name),
        m.refreshPolicy,
        m.changeWatermarks,
        m.sourceTables.map(source => CdfWatermarkCatalog.get(spark, view.name, source)),
        ClockedCdf.recordedInstant(m)
      )
    }

    Seq(Corrupt, Missing).zipWithIndex.foreach { case (setting, i) =>
      val existing = spark.table(src).inputFiles.toSet
      sql(s"INSERT INTO $src VALUES (${10 + i}, 10), (${20 + i}, 20)")
      val written = spark.table(src).inputFiles.filterNot(existing).map(file => Paths.get(new URI(file))).toSeq
      written should not be empty
      val saved = written.map(path => path -> Files.readAllBytes(path))
      saved.foreach { case (path, bytes) =>
        if (setting == Corrupt) Files.write(path, Array.fill[Byte](bytes.length)('*'.toByte)) else Files.delete(path)
      }
      val before = (all :+ moved).map(view => view.name -> state(view)).toMap
      spark.conf.set(setting, "true")
      try {
        all.foreach(view => withClue(s"${view.name} with $setting: ")(refused(view.refresh, view.policy)))
        withClue(s"policy change with $setting: ") {
          refused(s"ALTER MATERIALIZED VIEW ${moved.name} SET REFRESH POLICY FULL", "FULL")
        }
      } finally spark.conf.unset(setting)
      (all :+ moved).foreach(view => withClue(s"${view.name} with $setting: ")(state(view) shouldBe before(view.name)))
      saved.foreach { case (path, bytes) => Files.write(path, bytes) }
    }

    all.foreach { view =>
      sql(view.refresh).collect()
      assertMvCorrect(view.name, view.expected)
    }
    sql(s"ALTER MATERIALIZED VIEW ${moved.name} SET REFRESH POLICY FULL").collect()
    meta(moved.name).refreshPolicy shouldBe RefreshPolicy.Full
    assertMvCorrect(moved.name, moved.query)
  }

  it("refuses to repair a lagging subscription cursor even when the source has not moved") {
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.CatalogBackendKey -> "delta")) {
      val src = "lfr_recovery_src"
      sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1, 10)")
      val head = DeltaTableVersion.requireLatest(spark, src)
      val view = views(src, "lfr_recovery").find(_.subscribed).get
      MvCommandHelper.withSessionConf(spark, Map(Corrupt -> "true")) {
        view.create()
        val source = meta(view.name).sourceTables.head
        def cursor = CdfWatermarkCatalog.get(spark, view.name, source)
        CdfWatermarkCatalog.put(spark, view.name, source, head)
        attempt(view.refresh) shouldBe ((None, Some("no_pending_deltas")))
        val before = meta(view.name)
        before.changeWatermarks(source) shouldBe ChangeWatermark.DeltaVersion(head)
        CdfWatermarkCatalog.removeForView(spark, view.name)
        CdfWatermarkCatalog.put(spark, view.name, source, head - 1)
        cursor shouldBe Some(head - 1)
        refused(view.refresh, view.policy)
        cursor shouldBe Some(head - 1)
        CdfWatermarkCatalog.removeForView(spark, view.name)
        refused(view.refresh, view.policy)
        cursor shouldBe None
        meta(view.name).changeWatermarks shouldBe before.changeWatermarks
        mvDataVersion(view.name) shouldBe before.lastVersion
        assertMvCorrect(view.name, view.expected)
      }
      val source = meta(view.name).sourceTables.head
      attempt(view.refresh) shouldBe ((None, Some("no_pending_deltas")))
      CdfWatermarkCatalog.get(spark, view.name, source) shouldBe Some(head)
      CdfWatermarkCatalog.put(spark, view.name, source, head - 1)
      attempt(view.refresh) shouldBe ((None, Some("no_pending_deltas")))
      CdfWatermarkCatalog.get(spark, view.name, source) shouldBe Some(head)
      assertMvCorrect(view.name, view.expected)
    }
  }

  it("refuses ordinary CDF cursor repair until strict reads are restored") {
    val src  = "lfr_ordinary_src"
    val view = View("lfr_ordinary", "AUTO", s"SELECT k, v FROM $src")
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10)")
    view.create()
    val source = meta(view.name).sourceTables.head
    val head   = DeltaTableVersion.requireLatest(spark, src)
    CdfWatermarkCatalog.removeForView(spark, view.name)
    CdfWatermarkCatalog.put(spark, view.name, source, head - 1)
    meta(view.name).changeWatermarks(source) shouldBe ChangeWatermark.DeltaVersion(head)
    MvCommandHelper.withSessionConf(spark, Map(Missing -> "true")) {
      refused(view.refresh, view.policy)
      CdfWatermarkCatalog.get(spark, view.name, source) shouldBe Some(head - 1)
    }
    attempt(view.refresh) shouldBe ((None, Some("no_pending_deltas")))
    CdfWatermarkCatalog.get(spark, view.name, source) shouldBe Some(head)
    assertMvCorrect(view.name, view.expected)
  }

  it("checks the subscription cut actually captured when a write races an idle refresh") {
    MvCommandHelper.withSessionConf(spark, Map(Missing -> "true")) {
      val src = "lfr_race_src"
      sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1, 10)")
      val view = views(src, "lfr_race").find(_.subscribed).get
      view.create()
      attempt(view.refresh) shouldBe ((None, Some("no_pending_deltas")))
      val before = meta(view.name)
      val source = before.sourceTables.head
      val head   = DeltaTableVersion.requireLatest(spark, src)
      before.changeWatermarks(source) shouldBe ChangeWatermark.DeltaVersion(head)
      CommandConcurrencyInjection.withBeforeRefreshCapture {
        sql(s"INSERT INTO $src VALUES (2, 20)").collect()
      } {
        refused(view.refresh, view.policy)
      }
      DeltaTableVersion.requireLatest(spark, src) shouldBe head + 1
      CdfWatermarkCatalog.get(spark, view.name, source) shouldBe Some(head)
      meta(view.name).changeWatermarks shouldBe before.changeWatermarks
      mvDataVersion(view.name) shouldBe before.lastVersion
      assertMvCorrect(view.name, "SELECT 1 AS k, 10L AS v")
    }
  }

  it("keeps no-op and absent refreshes, registration-only policy changes and strict settings on their normal paths") {
    val src = "lfr_ctl_src"
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (0, 1)")
    val all   = views(src, "lfr_ctl")
    val moved = View("lfr_ctl_moved", "INCREMENTAL", s"SELECT k, v FROM $src")
    (all :+ moved).foreach(_.create())
    all.foreach(view => sql(view.refresh).collect())

    Seq(Corrupt, Missing).foreach { setting =>
      spark.conf.set(setting, "true")
      try {
        // A subscription's clock signature covers every SQL setting, so it already rejects the change itself.
        all.filterNot(_.subscribed).foreach { view =>
          withClue(s"${view.name} with $setting: ") {
            // FULL's source snapshot digests every SQL setting, so the change itself forces a recompute.
            if (view.policy == "FULL") refused(view.refresh, view.policy)
            else attempt(view.refresh) shouldBe ((None, Some("no_pending_deltas")))
          }
        }
        val strict = all.find(_.name == "lfr_ctl_strict_sums").get
        val ansi   = "spark.sql.ansi.enabled"
        val before = meta(strict.name)
        MvCommandHelper.withSessionConf(spark, Map(ansi -> (!spark.sessionState.conf.ansiEnabled).toString)) {
          refused(strict.refresh, strict.policy)
          meta(strict.name) shouldBe before
        }
        sql(s"REFRESH MATERIALIZED VIEW lfr_ctl_absent EXPECT QUERY HASH '$Hash' IF EXISTS")
          .head()
          .getString(0) shouldBe "absent"
      } finally spark.conf.unset(setting)
    }
    spark.conf.set(Corrupt, "true")
    try {
      attempt(s"ALTER MATERIALIZED VIEW ${moved.name} SET REFRESH POLICY AUTO") shouldBe ((
        None,
        Some("policy_changed")
      ))
    } finally spark.conf.unset(Corrupt)
    meta(moved.name).refreshPolicy shouldBe RefreshPolicy.Auto

    Seq(Some("false"), None).zipWithIndex.foreach { case (value, i) =>
      value.foreach(setting => Seq(Corrupt, Missing).foreach(spark.conf.set(_, setting)))
      try {
        sql(s"INSERT INTO $src VALUES (${10 + i}, 10)")
        (all :+ moved.copy(policy = "AUTO")).foreach { view =>
          withClue(s"${view.name} with settings ${value.getOrElse("unset")}: ") {
            attempt(view.refresh) shouldBe ((
              None,
              Some(if (view.policy == "FULL") "full_refresh_executed" else "incremental_executed")
            ))
            assertMvCorrect(view.name, view.expected)
          }
        }
      } finally Seq(Corrupt, Missing).foreach(spark.conf.unset)
    }

    // A subscription registered under lenient reads keeps its idle no-op and refuses once its input moves.
    val lenientSrc = "lfr_ctl_lenient_src"
    sql(s"CREATE TABLE $lenientSrc (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $lenientSrc VALUES (0, 1)")
    val lenient = views(lenientSrc, "lfr_ctl_lenient").filter(_.subscribed).head
    Seq(Corrupt, Missing).foreach(spark.conf.set(_, "true"))
    try {
      lenient.create()
      attempt(lenient.refresh) shouldBe ((None, Some("no_pending_deltas")))
      sql(s"INSERT INTO $lenientSrc VALUES (1, 2)")
      val before = mvDataVersion(lenient.name)
      refused(lenient.refresh, lenient.policy)
      mvDataVersion(lenient.name) shouldBe before
    } finally Seq(Corrupt, Missing).foreach(spark.conf.unset)
  }

  it("records target maintenance under lenient reads only when no quiet cursor needs repair") {
    val src  = "lfr_maintenance_src"
    val view = View("lfr_maintenance", "INCREMENTAL STRICT", s"SELECT k, v FROM $src")
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10)")
    view.create()
    val source        = meta(view.name).sourceTables.head
    def cursor        = CdfWatermarkCatalog.get(spark, view.name, source)
    def quiet(): Unit = attempt(view.refresh) shouldBe ((None, Some("no_pending_deltas")))

    Seq(false, true).foreach { lagging =>
      sql(s"INSERT INTO $src VALUES (2, 20)")
      refreshMv(view.name)
      val before = meta(view.name)
      val head   = DeltaTableVersion.requireLatest(spark, src)
      before.changeWatermarks(source) shouldBe ChangeWatermark.DeltaVersion(head)
      cursor shouldBe Some(head)
      spark.newSession().sql(s"OPTIMIZE delta.`${before.location}`").collect()
      val compacted = mvDataVersion(view.name)
      compacted should be > before.lastVersion
      if (lagging) CdfWatermarkCatalog.put(spark, view.name, source, head - 1L)
      MvCommandHelper.withSessionConf(spark, Map(Corrupt -> "true")) {
        if (lagging) {
          refused(view.refresh, view.policy)
          meta(view.name) shouldBe before
          cursor shouldBe Some(head - 1L)
        } else quiet()
      }
      if (lagging) quiet()
      meta(view.name) shouldBe before.copy(
        lastVersion = compacted,
        properties = before.properties ++ SourceHistory.recordTarget(spark, before, compacted)
      )
      mvDataVersion(view.name) shouldBe compacted
      cursor shouldBe Some(head)
      assertMvCorrect(view.name, view.expected)
    }
  }

  Seq("projection", "group", "window", "subscription").foreach { shape =>
    it(s"upgrades a verified legacy $shape cut and refuses subsequent SQL drift") {
      val src = s"lfr_${shape}_legacy_src"
      sql(
        s"CREATE TABLE $src (k INT,v INT,t TIMESTAMP) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
      )
      sql(s"INSERT INTO $src VALUES (1,10,timestamp'2026-01-01 01:00:00')")
      val query = shape match {
        case "group"  => s"SELECT to_date(t) AS d, sum(v) AS total, count(*) AS n FROM $src GROUP BY to_date(t)"
        case "window" => s"SELECT k, to_date(t) AS d, row_number() OVER (PARTITION BY k ORDER BY v,t) AS rn FROM $src"
        case _        => s"SELECT k, to_date(t) AS d FROM $src"
      }
      val subscribed = shape == "subscription"
      val suffix     = if (subscribed) " WITH ('changeFeedMode'='log','skipChangeCommits'='true')" else ""
      val view       = View(s"lfr_${shape}_legacy", "INCREMENTAL STRICT", query + suffix, subscribed)
      MvCommandHelper.withSessionConf(spark, Map(FeatureGate.ClockWindowEnabledKey -> "false")) {
        ClockedCdf.legacySettingsForTesting.withValue(subscribed)(view.create())
      }
      val saved = meta(view.name)
      val props = saved.properties
      val key =
        if (subscribed) ClockedCdf.Property
        else if (shape == "window") WindowPartitionKeys.WindowSettingsKey
        else WindowPartitionKeys.IncrementalSettingsKey
      if (!subscribed) {
        val ignored = Set(FeatureGate.ProjectionCandidateLimitSparkKey, "spark.sql.files.maxRecordsPerFile")
        val digest = FullSourceSnapshot.settingsDigest(
          s"${spark.version}:effective:all:style",
          SqlSettingsDigestInput.effective(spark, ignored),
          false,
          true
        )
        MvCatalog.updateProperties(spark, saved.name, props.updated(key, digest))
      }
      meta(view.name).properties(key) should include(s"${spark.version}:effective:")
      if (shape == "projection" || subscribed)
        sql(s"INSERT INTO $src VALUES (2,15,timestamp'2026-01-01 03:00:00')")
      refreshMv(view.name)
      val upgraded = meta(view.name)
      upgraded.properties(key) should include(":semantic:")
      if (subscribed) {
        DeltaInputs.definition(upgraded.properties) shouldBe DeltaInputs.definition(props)
        upgraded.properties(MvMetadata.DefinitionIdentityKey) shouldBe DeltaInputs.definition(props)
        upgraded.properties(DeltaInputPlan.PortableProperty) should not be DeltaInputs.definition(props)
      }
      sql(s"INSERT INTO $src VALUES (1,20,timestamp'2026-01-02 01:00:00')")
      attempt(view.refresh) shouldBe ((None, Some("incremental_executed")))
      assertMvCorrect(view.name, query)
      val before = meta(view.name)
      sql(s"INSERT INTO $src VALUES (1,30,timestamp'2026-01-03 01:00:00')")
      MvCommandHelper.withSessionConf(spark, Map("spark.sql.session.timeZone" -> "America/New_York")) {
        attempt(view.refresh)._1 shouldBe defined
      }
      meta(view.name) shouldBe before
      mvDataVersion(view.name) shouldBe before.lastVersion
    }
  }

  it("recovers a subscription interrupted after publishing its upgraded clock") {
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.CatalogBackendKey -> "delta")) {
      val src = "lfr_clock_resume_src"
      sql(
        s"CREATE TABLE $src (k INT, t TIMESTAMP) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
      )
      sql(s"INSERT INTO $src VALUES (1, timestamp'2026-01-01 01:00:00')")
      val query = s"SELECT k, to_date(t) AS d FROM $src"
      val input = " WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
      val view  = View("lfr_clock_resume", "INCREMENTAL STRICT", query + input, subscribed = true)
      MvCommandHelper.withSessionConf(spark, Map(FeatureGate.ClockWindowEnabledKey -> "false")) {
        ClockedCdf.legacySettingsForTesting.withValue(true)(view.create())
      }
      val before = meta(view.name)
      before.properties(ClockedCdf.Property) should include(":effective:")
      val source  = before.sourceTables.head
      def cursor  = CdfWatermarkCatalog.get(spark, view.name, source)
      def pending = RetainedDeltaRows.pending(spark, view.name)
      val start   = DeltaTableVersion.requireLatest(spark, src)
      sql(s"INSERT INTO $src VALUES (2, timestamp'2026-01-01 03:00:00')")
      val head = DeltaTableVersion.requireLatest(spark, src)

      val interrupted = intercept[IllegalStateException] {
        CommandConcurrencyInjection.afterCatalogAdvance.withValue(
          Some(() => throw new IllegalStateException("interrupted after catalog advance"))
        )(sql(view.refresh).collect())
      }
      interrupted.getMessage should include("interrupted after catalog advance")
      val published = meta(view.name)
      published.properties(ClockedCdf.Property) should include(":semantic:")
      published.changeWatermarks(source) shouldBe ChangeWatermark.DeltaVersion(head)
      published.lastVersion should be > before.lastVersion
      cursor shouldBe Some(start)
      pending shouldBe defined

      sql(view.refresh).collect()
      mvDataVersion(view.name) shouldBe published.lastVersion
      meta(view.name).properties(ClockedCdf.Property) shouldBe published.properties(ClockedCdf.Property)
      cursor shouldBe Some(head)
      pending shouldBe None
      assertMvCorrect(view.name, query)
    }
  }

  it("validates an idle ordinary latest-distinct cut before allowing lenient target maintenance") {
    val src = "lfr_latest_src"
    sql(s"CREATE TABLE $src (part INT, stamp INT, id INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1,1,1),(1,1,2)")
    val query = s"""WITH p AS (SELECT max(part) AS part FROM default.$src),
      | s AS (SELECT a.part, max(a.stamp) AS stamp FROM default.$src a
      | JOIN p ON a.part = p.part GROUP BY a.part)
      | SELECT DISTINCT t.id FROM default.$src t JOIN s ON t.part = s.part AND t.stamp = s.stamp
      | WHERE t.id > 0""".stripMargin
    Seq(Corrupt, Missing).zipWithIndex.foreach { case (option, i) =>
      val view = View(s"lfr_latest_$i", "INCREMENTAL STRICT", query)
      MvCommandHelper.withSessionConf(spark, Map(option -> "true")) {
        view.create()
        val before = meta(view.name)
        before.properties should contain key ClockedCdf.Property
        attempt(view.refresh) shouldBe ((None, Some("no_pending_deltas")))
        meta(view.name) shouldBe before
        spark.newSession().sql(s"OPTIMIZE delta.`${before.location}` ZORDER BY (id)").collect()
        val end = mvDataVersion(view.name)
        end should be > before.lastVersion
        attempt(view.refresh) shouldBe ((None, Some("no_pending_deltas")))
        meta(view.name) shouldBe before.copy(
          lastVersion = end,
          properties = before.properties ++ SourceHistory.recordTarget(spark, before, end)
        )
        assertMvCorrect(view.name, query)
        val source = before.sourceTables.head
        val head   = DeltaTableVersion.requireLatest(spark, src)
        CdfWatermarkCatalog.put(spark, view.name, source, head - 1L)
        refused(view.refresh, view.policy)
        CdfWatermarkCatalog.get(spark, view.name, source) shouldBe Some(head - 1L)
        CdfWatermarkCatalog.put(spark, view.name, source, head)
        sql(s"INSERT INTO $src VALUES (1,1,${i + 3})")
        refused(view.refresh, view.policy)
        CdfWatermarkCatalog.get(spark, view.name, source) shouldBe Some(head)
        mvDataVersion(view.name) shouldBe end
      }
      // Prior releases signed SET strings before normalizing the two read flags.
      val saved = meta(view.name)
      val digest = MvCommandHelper.withSessionConf(spark, Map(option -> "tRuE")) {
        FullSourceSnapshot.settingsDigest(
          spark.version,
          SqlSettingsDigestInput(spark),
          ignoreBinaryOutputStyle = true,
          ignorePartitionSizing = false
        )
      }
      val clock  = saved.properties(ClockedCdf.Property)
      val legacy = s"${clock.takeWhile(_ != '|')}|$digest:${clock.split(':').last}"
      MvCatalog.updateProperties(spark, saved.name, saved.properties.updated(ClockedCdf.Property, legacy))
      refreshMv(view.name)
      meta(view.name).properties(ClockedCdf.Property) should endWith(clock.dropWhile(_ != '|'))
      assertMvCorrect(view.name, query)
    }
  }

  it("resumes a skipping subscription under strict reads without losing retained rows or accepting settings drift") {
    val src = "lfr_keep_src"
    sql(s"CREATE TABLE $src (k INT, v BIGINT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10)")
    val query = s"SELECT k, v FROM $src WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
    val view  = View("lfr_keep", "INCREMENTAL STRICT", query, subscribed = true)
    MvCommandHelper.withSessionConf(spark, Map(Missing -> "TRUE", Corrupt -> "true")) {
      view.create()
      sql(s"DELETE FROM $src WHERE k = 1")
      sql(s"INSERT INTO $src VALUES (2, 20)")
      refused(view.refresh, view.policy)
    }
    val before     = meta(view.name)
    val retry      = s"CREATE MATERIALIZED VIEW IF NOT EXISTS ${view.name} REFRESH POLICY ${view.policy} AS $query"
    val inspection = new com.fasterxml.jackson.databind.ObjectMapper().readTree(DeltaInputPlan.explain(spark, retry))
    inspection.get("scope_sha256").asText() shouldBe before.properties(MvMetadata.DefinitionIdentityKey)
    val permit = DeltaInputPlan.approve(spark, retry, inspection.get("approval_sha256").asText())
    try sql(retry).collect()
    finally DeltaInputPlan.release(spark, permit)
    meta(view.name) shouldBe before
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.session.timeZone" -> "America/New_York")) {
      intercept[IllegalArgumentException](DeltaInputPlan.explain(spark, view.refresh))
      intercept[IllegalArgumentException](sql(view.refresh).collect())
      meta(view.name) shouldBe before
    }
    MvCommandHelper.withSessionConf(spark, Map(DeltaInputPlan.RequireScope -> "true")) {
      val plan = new com.fasterxml.jackson.databind.ObjectMapper().readTree(DeltaInputPlan.explain(spark, view.refresh))
      val ticket = DeltaInputPlan.approve(spark, view.refresh, plan.get("approval_sha256").asText())
      val id =
        try sql(view.refresh).head().getString(4)
        finally DeltaInputPlan.release(spark, ticket)
      val expected = RefreshEvidence.expected(spark, view.name, id)
      val actual   = RefreshEvidence.actual(spark, view.name, id)
      actual.exceptAll(expected).count() shouldBe 0L
      expected.exceptAll(actual).count() shouldBe 0L
    }
    assertMvCorrect(view.name, "SELECT * FROM VALUES (1,10L),(2,20L) AS t(k,v)")
    sql(s"INSERT OVERWRITE TABLE $src VALUES (3, 30)")
    sql(view.refresh).head().getString(6) shouldBe "whole_source_overwrite"
    assertMvCorrect(view.name, s"SELECT k, v FROM $src")
  }

  it("rejects incomplete prior cuts before repairing cursors even when DISTINCT masks a missing retained row") {
    // A copy of the input retains the rows a lenient read captured, which the next refresh proves.
    MvCommandHelper.withSessionConf(
      spark,
      Map(FeatureGate.CatalogBackendKey -> "delta", FeatureGate.RetainedCopyEnabledKey -> "true")
    ) {
      val src = "lfr_partial"
      sql(s"CREATE TABLE $src (part INT, stamp INT, id INT) USING DELTA")
      sql(s"INSERT INTO $src VALUES (1,1,1)")
      val first = spark.table(src).inputFiles.toSet
      sql(s"INSERT INTO $src VALUES (1,1,2)")
      val second = spark.table(src).inputFiles.toSet -- first
      second.size shouldBe 1
      val path     = Paths.get(new URI(second.head))
      val bytes    = Files.readAllBytes(path)
      val exact    = "lfr_partial_exact"
      val retained = "lfr_partial_retained"
      val input    = s"default.$src WITH ('changeFeedMode'='log','skipChangeCommits'='true')"
      val latest = s"""WITH p AS (SELECT max(part) AS part FROM $input),
        | s AS (SELECT a.part, max(a.stamp) AS stamp FROM $input a
        | JOIN p ON a.part=p.part GROUP BY a.part)
        | SELECT DISTINCT t.part FROM $input t JOIN s ON t.part=s.part AND t.stamp=s.stamp
        | WHERE t.id > 0""".stripMargin
      Files.delete(path)
      try
        MvCommandHelper.withSessionConf(spark, Map(Missing -> "true")) {
          View(exact, "INCREMENTAL STRICT", s"SELECT id FROM $src WITH ('changeFeedMode'='cdf')", subscribed = true)
            .create()
          View(retained, "INCREMENTAL STRICT", latest, subscribed = true).create()
        }
      finally Files.write(path, bytes)
      sql(s"INSERT INTO $src VALUES (1,1,3)")
      Seq(exact -> "id", retained -> "part").foreach { case (name, column) =>
        val saved = meta(name)
        CdfWatermarkCatalog.removeForView(spark, name)
        intercept[IllegalArgumentException](refreshMv(name)).getMessage should include("incomplete")
        meta(name) shouldBe saved
        mvDataVersion(name) shouldBe saved.lastVersion
        CdfWatermarkCatalog.get(spark, name, saved.sourceTables.head) shouldBe None
        assertMvCorrect(name, s"SELECT 1 AS $column")
      }
    }
  }

  it("proves lenient MAP baselines by value before repairing their cursors") {
    MvCommandHelper.withSessionConf(spark, Map(FeatureGate.CatalogBackendKey -> "delta")) {
      val src = "lfr_map"
      sql(s"CREATE TABLE $src (d DATE, m MAP<STRING,INT>, s STRUCT<m:MAP<STRING,INT>>) USING DELTA")
      sql(s"INSERT INTO $src VALUES (DATE '2001-01-01', map('k',3,'j',1), named_struct('m', map('k',2,'j',1)))")
      def retained(mode: String) =
        s"SELECT s.m['k'] AS v FROM default.$src WITH ('changeFeedMode'='$mode','skipChangeCommits'='true')"
      val shapes = Seq(
        "lfr_map_log"      -> retained("log"),
        "lfr_map_cdf"      -> retained("cdf"),
        "lfr_map_calendar" -> s"SELECT d, m FROM $src WHERE d <= current_date()"
      )
      MvCommandHelper.withSessionConf(spark, Map(Missing -> "true")) {
        shapes.foreach { case (name, query) => View(name, "INCREMENTAL STRICT", query).create() }
      }
      shapes.foreach { case (name, _) =>
        val saved = meta(name)
        CdfWatermarkCatalog.removeForView(spark, name)
        refreshMv(name)
        mvDataVersion(name) shouldBe saved.lastVersion
        if (name != "lfr_map_calendar")
          CdfWatermarkCatalog.get(spark, name, saved.sourceTables.head) shouldBe
            Some(DeltaTableVersion.requireLatest(spark, src))
      }
      sql(s"INSERT INTO $src VALUES (DATE '2001-01-02', map('j',5,'k',4), named_struct('m', map('j',2,'k',7)))")
      shapes.foreach { case (name, _) => refreshMv(name) }
      Seq("lfr_map_log", "lfr_map_cdf").foreach(assertMvCorrect(_, s"SELECT s.m['k'] AS v FROM $src"))
      assertMvCorrect("lfr_map_calendar", s"SELECT d, m FROM $src", Set("m"))
    }
  }
}
