package org.openivm.spark.commands

import java.io.File
import java.time.{Instant, ZoneOffset}
import java.time.format.DateTimeFormatter

import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A Fabric lakehouse reports a view's relation under the schema's internal database, while the view's catalog row keeps
  * the schema's name, `dbo`. A clock-window view finds a view its plan reads under either name (#534), so it reads a
  * view its own window bounds whole as a windowed view, not as a lookup its lookup limit refuses. The case runs in the
  * lakehouse's `dbo` and in `default`. It learns that from the view's row: a refresh of the reader opens none of the
  * tables behind the view it reads, which on OneLake takes several remote calls each.
  */
class FabricWindowedUpstreamCdfSpec extends IvmParitySpecBase("fabric-windowed-upstream") with CdfMode {

  // The lakehouse's Tables folder, by URI, as Fabric gives it.
  private def tables = new File(warehouseDir, "Tables").toURI.toString.stripSuffix("/")

  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.session.timeZone"         -> "UTC",
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.openivm.managedTablesRoot"    -> tables,
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString,
    // CREATE refuses any input a clock-window view would read whole, unless it's a windowed view.
    FeatureGate.ClockWindowMaxLookupBytesKey -> "1"
  ) ++ DeltaLogListings.SparkConf

  // Schema `dbo` of a lakehouse, which refuses a direct lookup by its own name, as Fabric does.
  private lazy val lakehouse: Unit = {
    FabricLakehouseCatalog.schema(spark, "dbo", Some(tables))
    ()
  }

  private val hash      = "0123456789abcdef0123456789abcdef"
  private val timestamp = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS").withZone(ZoneOffset.UTC)
  private val T0        = Instant.parse("2026-03-29T10:30:00Z")

  private def frozen(query: String, at: Instant): String =
    query
      .replaceAll("(?i)current_timestamp\\(\\)", s"TIMESTAMP '${timestamp.format(at)}'")
      .replaceAll("(?i)current_date\\(\\)", s"DATE '${at.atOffset(ZoneOffset.UTC).toLocalDate}'")

  private def create(view: String, query: String): Unit =
    EvaluationClock.withFixedClock(T0) {
      sql(
        s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
          s"REFRESH POLICY INCREMENTAL STRICT AS $query"
      ).collect()
    }

  private def refresh(view: String, at: Instant): String =
    EvaluationClock.withFixedClock(at) {
      sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")
    }

  Seq("dbo" -> "fpw", "default" -> "fpv").foreach { case (db, prefix) =>
    it(s"reads a view its own clock window bounds whole as a windowed view, in `$db`") {
      if (db == "dbo") lakehouse
      val p = s"$db.$prefix"
      sql(s"CREATE TABLE ${p}_events (k INT, t TIMESTAMP) USING DELTA")
      sql(
        s"INSERT INTO ${p}_events VALUES (1, TIMESTAMP '2026-02-27 23:00:00'), (2, TIMESTAMP '2026-03-01 09:00:00'), " +
          "(3, TIMESTAMP '2026-03-29 08:00:00')"
      )
      val window = s"${p}_window"
      val bounded =
        s"SELECT k, t FROM ${p}_events WHERE t >= CAST(CURRENT_DATE() - INTERVAL 1 MONTH AS TIMESTAMP) " +
          "AND t <= CURRENT_TIMESTAMP()"
      create(window, bounded)
      // The age reads the clock, so the reader recomputes at each refresh and reads the window view whole.
      val ages = s"${p}_ages"
      val reader =
        s"SELECT k, CAST((UNIX_SECONDS(CURRENT_TIMESTAMP()) - UNIX_SECONDS(t)) / 3600 AS BIGINT) AS age_hours " +
          s"FROM $window"
      create(ages, reader)
      MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(ages)).get.refreshTypeName shouldBe
        RefreshTypeCode.ClockWindowRecomputeName
      EvaluationClock.withFixedClock(T0)(assertMvCorrect(ages, frozen(reader, T0)))
      sql(s"INSERT INTO ${p}_events VALUES (4, TIMESTAMP '2026-03-30 12:00:00')")
      val later = T0.plusSeconds(2L * 86400L)
      refresh(window, later) should not be "full_refresh_executed"
      val (outcome, opened) = DeltaLogListings.counted(refresh(ages, later))
      outcome should not be "full_refresh_executed"
      opened.keySet should contain(s"${prefix}_window")
      opened.keySet should not contain s"${prefix}_events"
      EvaluationClock.withFixedClock(later)(assertMvCorrect(ages, frozen(reader, later)))
    }
  }
}
