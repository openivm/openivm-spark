package org.openivm.spark.commands

import org.openivm.spark.common.{CdfWatermarkCatalog, ChangeFeedMode, FeatureGate, MvCatalog, StagingCatalog}
import org.openivm.spark.parity.base.IvmParitySpecBase

/** Stored rows keep the session settings they were computed under, such as the time zone
  * of `CAST(ts AS DATE)`. STRICT refuses to merge them with rows computed under other
  * settings, and a non-STRICT write under other settings drops the settings record.
  * Every name uses the `sss_` prefix.
  */
abstract class StrictSessionSettingsScenarios extends IvmParitySpecBase("strict-session-settings") {
  self: org.openivm.spark.parity.base.IvmParityMode =>

  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val strict = "REFRESH POLICY INCREMENTAL STRICT"

  private def inZone[T](zone: String)(body: => T): T =
    MvCommandHelper.withSessionConf(spark, Map("spark.sql.session.timeZone" -> zone))(body)

  private def settingsRecords(view: String): Seq[String] = {
    val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)).get
    WindowPartitionKeys.SettingsKeys.filter(meta.properties.contains)
  }

  private def seed(table: String): Unit = {
    sql(s"CREATE TABLE $table (id INT, ts TIMESTAMP, grp INT, amt INT) USING DELTA")
    sql(s"""INSERT INTO $table VALUES (1, TIMESTAMP '2026-03-01 03:00:00', 1, 3),
           |(2, TIMESTAMP '2026-03-01 12:00:00', 2, 5), (3, TIMESTAMP '2026-03-02 05:00:00', 1, 7)""".stripMargin)
  }

  /** An AUTO write in another zone, a policy-only promotion, then a STRICT refresh in the
    * original zone that must refuse until the view is rebuilt.
    */
  private def promote(table: String, views: Seq[(String, String)]): Unit = {
    inZone("UTC") {
      views.foreach { case (view, body) =>
        sql(s"CREATE MATERIALIZED VIEW $view AS $body")
        settingsRecords(view) should have size 1
      }
    }
    inZone("America/Los_Angeles") {
      sql(s"INSERT INTO $table VALUES (4, TIMESTAMP '2026-03-01 20:00:00', 2, 1)")
      views.foreach { case (view, _) =>
        refreshMv(view)
        withClue(view) { settingsRecords(view) shouldBe empty }
        sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT")
      }
    }
    inZone("UTC") {
      sql(s"UPDATE $table SET amt = 9 WHERE id = 1")
      views.foreach { case (view, body) =>
        val version = mvDataVersion(view)
        withClue(view) {
          intercept[WindowPartitionKeys.Unproven](refreshMv(view)).getMessage should include(
            "SQL settings; recreate the view"
          )
          mvDataVersion(view) shouldBe version
          sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY FULL")
          sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT")
          settingsRecords(view) should have size 1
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

  it("drops the settings record after an AUTO write in another zone") {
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
      MvCatalog.updateProperties(spark, id, meta.properties.updated(WindowPartitionKeys.SettingsKey, utc))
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

  itCdf("drops the settings record of a ranked window joined to a ranked lookup") {
    inZone("UTC") {
      seed("sss_rank")
      sql("CREATE TABLE sss_rank_lookup (grp INT, region STRING, w INT) USING DELTA")
      sql("INSERT INTO sss_rank_lookup VALUES (1, 'east', 1), (2, 'west', 1)")
    }
    promote(
      "sss_rank",
      Seq(
        "sss_rank_latest" ->
          """WITH latest AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY CAST(ts AS DATE) ORDER BY id DESC) AS rn
            |FROM sss_rank),
            |lk AS (SELECT *, ROW_NUMBER() OVER (PARTITION BY grp ORDER BY w DESC, region) AS rn FROM sss_rank_lookup)
            |SELECT CAST(a.ts AS DATE) AS d, a.id, a.amt, b.region
            |FROM latest a LEFT JOIN lk b ON a.grp = b.grp AND b.rn = 1 WHERE a.rn = 1""".stripMargin
      )
    )
  }
}
