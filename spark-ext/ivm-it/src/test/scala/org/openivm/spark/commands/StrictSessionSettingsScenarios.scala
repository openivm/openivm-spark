package org.openivm.spark.commands

import org.openivm.spark.common.{CdfWatermarkCatalog, ChangeFeedMode, FeatureGate, MvCatalog, StagingCatalog}
import org.openivm.spark.parity.base.IvmParitySpecBase

/** Stored rows keep the session settings they were computed under, such as the time zone
  * of `CAST(ts AS DATE)`. STRICT refuses to merge them with rows computed under other
  * settings, and a non-STRICT refresh rebuilds the view instead.
  * Every name uses the `sss_` prefix.
  */
abstract class StrictSessionSettingsScenarios extends IvmParitySpecBase("strict-session-settings") {
  self: org.openivm.spark.parity.base.IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false", FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true")

  private val strict = "REFRESH POLICY INCREMENTAL STRICT"

  private def inZone[T](zone: String)(body: => T): T =
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.session.timeZone" -> zone))(body)

  private def settingsRecords(view: String): Seq[String] = {
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    WindowPartitionKeys.SettingsKeys.filter(meta.properties.contains)
  }

  private def settings(view: String): Map[String, String] =
    MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      .get
      .properties
      .filter { case (key, _) => WindowPartitionKeys.SettingsKeys.contains(key) }

  private def seed(table: String): Unit = {
    sql(s"CREATE TABLE $table (id INT, ts TIMESTAMP, grp INT, amt INT) USING DELTA")
    sql(s"""INSERT INTO $table VALUES (1, TIMESTAMP '2026-03-01 03:00:00', 1, 3),
           |(2, TIMESTAMP '2026-03-01 12:00:00', 2, 5), (3, TIMESTAMP '2026-03-02 05:00:00', 1, 7)""".stripMargin)
  }

  /** An AUTO write in another zone rebuilds the views there, so a policy-only promotion keeps
    * a proven baseline for that zone. A STRICT refresh in the original zone must refuse until
    * the view is rebuilt.
    */
  private def promote(table: String, views: Seq[(String, String)]): Unit = {
    val created = inZone("UTC") {
      views.map { case (view, body) =>
        sql(s"CREATE MATERIALIZED VIEW $view AS $body")
        settingsRecords(view) should have size 1
        view -> settings(view)
      }.toMap
    }
    inZone("America/Los_Angeles") {
      sql(s"INSERT INTO $table VALUES (4, TIMESTAMP '2026-03-01 20:00:00', 2, 1)")
      views.foreach { case (view, body) =>
        refreshMv(view)
        withClue(view) {
          assertMvCorrect(view, body)
          settings(view).keySet shouldBe created(view).keySet
          settings(view) should not be created(view)
        }
        sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT")
      }
      sql(s"UPDATE $table SET amt = 8 WHERE id = 3")
      views.foreach { case (view, body) =>
        refreshMv(view)
        withClue(view) { assertMvCorrect(view, body) }
      }
    }
    inZone("UTC") {
      sql(s"UPDATE $table SET amt = 9 WHERE id = 1")
      views.foreach { case (view, body) =>
        val version = mvDataVersion(view)
        withClue(view) {
          intercept[WindowPartitionKeys.Unproven](refreshMv(view)).getMessage should include(
            "spark.sql.session.timeZone"
          )
          mvDataVersion(view) shouldBe version
          sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY FULL")
          sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT")
          settings(view) shouldBe created(view)
          assertMvCorrect(view, body)
        }
      }
      sql(s"DELETE FROM $table WHERE id = 3")
      views.foreach { case (view, body) =>
        refreshMv(view)
        withClue(view) { assertMvCorrect(view, body) }
      }
    }
  }

  it("guards quiet and pending null sizes, then resumes incremental refresh after a new baseline") {
    val size    = "spark.sql.legacy.sizeOfNull"
    val ansi    = "spark.sql.ansi.enabled"
    val hash    = "0123456789abcdef0123456789abcdef"
    val body    = "SELECT id, size(split(tokens, ',')) AS n FROM sss_tokens"
    val quiet   = "sss_quiet"
    val pending = "sss_pending"
    val locked  = "sss_strict"
    val views   = Seq(quiet, pending, locked)
    def create(view: String): Unit = {
      val policy = if (view == locked) strict else "REFRESH POLICY AUTO"
      sql(s"""CREATE MATERIALIZED VIEW IF NOT EXISTS $view
             |TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') $policy AS $body""".stripMargin)
    }
    def refresh(view: String) = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
    def cut = {
      val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(locked)).get
      (
        mvDataVersion(locked),
        meta,
        CdfWatermarkCatalog.getAll(spark, locked, meta.sourceTables),
        StagingCatalog.collectFor(spark, locked, meta.sourceTables, meta.sourceWatermarks)
      )
    }
    def refuse(): Unit = {
      val before = cut
      intercept[WindowPartitionKeys.Unproven](refresh(locked)).getMessage should include(size)
      cut shouldBe before
    }
    def rebuild(view: String): Unit = {
      val receipt = refresh(view)
      receipt.getAs[String]("reason") shouldBe "sql_settings_changed"
      receipt.getAs[String]("outcome") shouldBe "full_refresh_executed"
      assertMvCorrect(view, body)
      val version = mvDataVersion(view)
      refresh(view).getAs[String]("outcome") shouldBe "no_pending_deltas"
      mvDataVersion(view) shouldBe version
    }
    MvCommandHelper.withSessionConf(spark, Map(ansi -> "false", size -> "true")) {
      sql("CREATE TABLE sss_tokens (id INT, tokens STRING) USING DELTA")
      sql("INSERT INTO sss_tokens VALUES (1,NULL),(2,'a,b')")
      views.foreach(create)
      MvCommandHelper.withSessionConf(spark, Map(size -> "false")) {
        views.foreach(create)
        refuse()
        rebuild(quiet)
        sql("INSERT INTO sss_tokens VALUES (3,NULL)")
        refuse()
        rebuild(pending)
        sql(s"REFRESH MATERIALIZED VIEW $locked FULL")
        assertMvCorrect(locked, body)
        sql("INSERT INTO sss_tokens VALUES (4,NULL)")
        views.foreach { view =>
          refresh(view).getAs[String]("outcome") shouldBe "incremental_executed"
          assertMvCorrect(view, body)
        }
      }
      MvCommandHelper.withSessionConf(spark, Map(ansi -> "true")) {
        rebuild(quiet)
      }
      rebuild(quiet)
    }
  }

  itCdf("does not acknowledge metadata-only or cancelling input changes across SQL settings") {
    val size = "spark.sql.legacy.sizeOfNull"
    val body = "SELECT id, size(split(s, ',')) AS n FROM sss_cancel"
    val view = "sss_cancel_mv"
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.ansi.enabled" -> "false", size -> "true")) {
      sql("CREATE TABLE sss_cancel (id INT, s STRING) USING DELTA")
      sql("INSERT INTO sss_cancel VALUES (1,NULL)")
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL AS $body")
      sql("ALTER TABLE sss_cancel SET TBLPROPERTIES ('sss.marker'='metadata')")
      MvCommandHelper.withSessionConf(spark, Map(size -> "false")) {
        refreshMv(view)
        assertMvCorrect(view, body)
        sql("INSERT INTO sss_cancel VALUES (2,'x')")
        sql("DELETE FROM sss_cancel WHERE id=2")
      }
      refreshMv(view)
      assertMvCorrect(view, body)
    }
  }

  it("refuses STRICT aggregates and projections after the session time zone changes") {
    val views = Seq(
      "sss_daily" -> "SELECT CAST(ts AS DATE) AS d, COUNT(*) AS n, SUM(amt) AS s FROM sss_events GROUP BY CAST(ts AS DATE)",
      "sss_rows"  -> "SELECT id, CAST(ts AS DATE) AS d, amt FROM sss_events",
      "sss_hours" -> "SELECT COUNT(*) AS n, SUM(hour(ts)) AS h FROM sss_events"
    )
    inZone("UTC") {
      seed("sss_events")
      views.foreach { case (view, body) => sql(s"CREATE MATERIALIZED VIEW $view $strict AS $body") }
    }
    inZone("America/Los_Angeles") {
      views.foreach { case (view, _) =>
        val version = mvDataVersion(view)
        intercept[WindowPartitionKeys.Unproven](refreshMv(view)).getMessage should include("spark.sql.session.timeZone")
        mvDataVersion(view) shouldBe version
      }
      sql("INSERT INTO sss_events VALUES (4, TIMESTAMP '2026-03-01 20:00:00', 2, 1)")
      sql("UPDATE sss_events SET amt = 9 WHERE id = 2")
      views.foreach { case (view, _) =>
        val version = mvDataVersion(view)
        withClue(view) {
          intercept[WindowPartitionKeys.Unproven](refreshMv(view)).getMessage should include(
            "spark.sql.session.timeZone"
          )
          mvDataVersion(view) shouldBe version
        }
      }
    }
    inZone("UTC") {
      views.foreach { case (view, body) =>
        refreshMv(view)
        withClue(view) { assertMvCorrect(view, body) }
      }
    }
  }

  it("rebuilds AUTO and INCREMENTAL views once when the session time zone changes") {
    val hash = "0123456789abcdef0123456789abcdef"
    val zoned = Seq(
      "sss_zone_daily" -> (
        "",
        "SELECT CAST(ts AS DATE) AS d, COUNT(*) AS n, SUM(amt) AS s FROM sss_zone GROUP BY CAST(ts AS DATE)"
      ),
      "sss_zone_rows" -> ("", "SELECT id, CAST(ts AS DATE) AS d, amt FROM sss_zone"),
      "sss_zone_last" -> (
        "REFRESH POLICY INCREMENTAL",
        "SELECT grp, COUNT(*) AS n, MAX(CAST(ts AS DATE)) AS d FROM sss_zone GROUP BY grp"
      ),
      "sss_zone_inc_rows" -> ("REFRESH POLICY INCREMENTAL", "SELECT id, CAST(ts AS DATE) AS d, amt FROM sss_zone"),
      "sss_zone_window" -> ("", "SELECT id, CAST(ts AS DATE) AS d, COUNT(*) OVER (PARTITION BY grp) AS n FROM sss_zone")
    )
    // Rows that do not read the time zone stay incremental, even though the recorded digest changes.
    val control = "sss_zone_groups"
    val views   = zoned :+ (control -> ("", "SELECT grp, COUNT(*) AS n, SUM(amt) AS s FROM sss_zone GROUP BY grp"))
    def refresh(rebuild: Boolean, quiet: Boolean = false, amountOnly: Boolean = false): Unit = views.foreach {
      case (view, (_, body)) =>
        val unchanged = amountOnly && (view == "sss_zone_last" || view == "sss_zone_window")
        val before    = if (quiet || unchanged) Some(mvDataVersion(view)) else None
        val receipt   = sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()
        withClue(view) {
          (receipt.getAs[String]("outcome"), receipt.getAs[String]("reason")) shouldBe (
            if (rebuild && view != control) ("full_refresh_executed", "sql_settings_changed")
            else if (unchanged) ("runtime_empty_delta_skip", null)
            else if (quiet) ("no_pending_deltas", null)
            else ("incremental_executed", null)
          )
          before.foreach { version =>
            if (rebuild && view != control) mvDataVersion(view) should be > version
            else mvDataVersion(view) shouldBe version
          }
          assertMvCorrect(view, body)
        }
    }
    def baselines = zoned.map { case (view, _) => view -> settings(view) }.toMap

    val utc = inZone("UTC") {
      seed("sss_zone")
      views.foreach { case (view, (policy, body)) =>
        sql(s"""CREATE MATERIALIZED VIEW $view
               |TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='$hash') $policy AS $body""".stripMargin)
      }
      sql("INSERT INTO sss_zone VALUES (5, TIMESTAMP '2026-03-05 12:00:00', 1, 2)")
      refresh(rebuild = false)
      baselines
    }
    utc.values.foreach(_ should have size 1)
    val la = inZone("America/Los_Angeles") {
      refresh(rebuild = true, quiet = true)
      val rebuilt = baselines
      refresh(rebuild = false, quiet = true)
      baselines shouldBe rebuilt
      sql("INSERT INTO sss_zone VALUES (6, TIMESTAMP '2026-03-10 12:00:00', 2, 4)")
      refresh(rebuild = false)
      sql("UPDATE sss_zone SET amt = 9 WHERE id = 1")
      refresh(rebuild = false, amountOnly = true)
      baselines shouldBe rebuilt
      rebuilt
    }
    zoned.foreach { case (view, _) => la(view).keySet shouldBe utc(view).keySet; la(view) should not be utc(view) }
    inZone("UTC") {
      sql("DELETE FROM sss_zone WHERE id = 3")
      refresh(rebuild = true)
      baselines shouldBe utc
      sql("INSERT INTO sss_zone VALUES (7, TIMESTAMP '2026-03-01 23:00:00', 2, 1)")
      refresh(rebuild = false)
    }
  }

  it("rebuilds an AUTO write in another zone, then refuses STRICT in the original zone") {
    inZone("UTC")(seed("sss_promo"))
    promote(
      "sss_promo",
      Seq(
        "sss_promo_window" ->
          "SELECT id, amt, CAST(ts AS DATE) AS d, COUNT(*) OVER (PARTITION BY CAST(ts AS DATE)) AS n FROM sss_promo",
        "sss_promo_daily" ->
          "SELECT CAST(ts AS DATE) AS d, COUNT(*) AS n, SUM(amt) AS s FROM sss_promo GROUP BY CAST(ts AS DATE)"
      )
    )
  }

  it("refuses a legacy window digest after a partial write and policy-only replacement") {
    inZone("UTC") {
      val view = "sss_legacy_window"
      val body =
        "SELECT id, amt, CAST(ts AS DATE) AS d, COUNT(*) OVER (PARTITION BY CAST(ts AS DATE)) AS n FROM sss_legacy"
      val id   = spark.sessionState.sqlParser.parseTableIdentifier(view)
      def meta = MvCatalog.lookup(spark, id).get
      def cut = {
        val m       = meta
        val offsets = CdfWatermarkCatalog.getAll(spark, view, m.sourceTables)
        val pending = StagingCatalog.collectFor(spark, view, m.sourceTables, m.sourceWatermarks)
        (mvDataVersion(view), m.lastVersion, m.changeWatermarks, offsets, pending)
      }
      def refuse(): Unit = {
        val before = cut
        intercept[WindowPartitionKeys.Unproven](refreshMv(view)).getMessage should include("window SQL settings")
        cut shouldBe before
      }
      seed("sss_legacy")
      sql(s"CREATE MATERIALIZED VIEW $view AS $body")
      val utc = meta.properties(settingsRecords(view).head)
      inZone("America/Los_Angeles") {
        sql("INSERT INTO sss_legacy VALUES (4, TIMESTAMP '2026-03-04 02:00:00Z', 2, 11)")
        refreshMv(view)
      }
      // Old AUTO windows kept the UTC digest even after writing rows in another zone.
      MvCatalog.updateProperties(
        spark,
        id,
        meta.properties - WindowPartitionKeys.WindowSettingsKey + (WindowPartitionKeys.SettingsKey -> utc)
      )
      sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL")
      sql("INSERT INTO sss_legacy VALUES (5, TIMESTAMP '2026-03-05 12:00:00', 2, 13)")
      refreshMv(view)
      val written = cut
      sql(s"CREATE OR REPLACE MATERIALIZED VIEW $view $strict AS $body")
      cut shouldBe written
      if (changeFeedMode == ChangeFeedMode.Cdf) CdfWatermarkCatalog.put(spark, view, meta.sourceTables.head, 0L)
      refuse()
      sql("INSERT INTO sss_legacy VALUES (6, TIMESTAMP '2026-03-06 12:00:00', 2, 17)")
      refuse()
      sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY FULL")
      sql(s"ALTER MATERIALIZED VIEW $view SET $strict")
      assertMvCorrect(view, body)
      sql("DELETE FROM sss_legacy WHERE id = 4")
      refreshMv(view)
      assertMvCorrect(view, body)
    }
  }

  itCdf("rebuilds a ranked window joined to a ranked lookup after an AUTO write in another zone") {
    inZone("UTC") {
      seed("sss_rank")
      sql("CREATE TABLE sss_rank_lookup (grp INT, region STRING, w INT) USING DELTA")
      sql("INSERT INTO sss_rank_lookup VALUES (1, 'east', 1), (2, 'west', 1)")
    }
    promote(
      "sss_rank",
      Seq(
        "sss_rank_latest" ->
          """WITH latest AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY CAST(ts AS DATE) ORDER BY id DESC, struct(*))
            |AS rn FROM sss_rank),
            |lk AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY w DESC, region) AS rn FROM sss_rank_lookup)
            |SELECT CAST(a.ts AS DATE) AS d, a.id, a.amt, b.region
            |FROM latest a LEFT JOIN lk b ON a.grp = b.grp AND b.rn = 1 WHERE a.rn = 1""".stripMargin
      )
    )
  }
}
