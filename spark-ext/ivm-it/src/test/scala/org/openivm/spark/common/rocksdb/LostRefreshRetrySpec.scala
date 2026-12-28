package org.openivm.spark.common.rocksdb

import java.io.{File, IOException}
import java.time.Instant

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.EvaluationClock
import org.openivm.spark.common.{FeatureGate, MvCatalog, RefreshTypeCode}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class LostRefreshRetrySpec extends IvmParitySpecBase("lost-refresh-retry") with CdfMode {
  private val Land = "crr_land"

  override protected def extraSparkConf: Map[String, String] = Map(
    // Force the second skipped delete to replace the published generation rather than append another layer.
    FeatureGate.CompensationGenerationsKey               -> "1",
    FeatureGate.StateSyncUriKey                          -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> Land,
    "spark.sql.session.timeZone"                         -> "UTC",
    "spark.sql.catalogImplementation"                    -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  private val T = Instant.parse("2027-01-10T02:00:00Z")

  private def at[A](seconds: Long)(body: => A): A = EvaluationClock.withFixedClock(T.plusSeconds(seconds))(body)

  // A refresh whose synchronous state publication fails after its work; it reports whether the publication was lost.
  private def unpublished(view: String): Boolean = {
    val failure = new IOException("injected publication failure")
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw failure)
    try {
      refreshMv(view)
      false
    } catch {
      case error: Exception =>
        Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).exists(_ eq failure) || (throw error)
    } finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
  }

  // The next application: an empty local root that restores the last committed snapshot.
  private def coldStart(): Unit = {
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    DeltaLog.clearCache()
    deleteDir(new File(warehouseDir, "_openivm"))
    startSpark(extraSparkConf)
  }

  private final class Feeds(prefix: String) {
    private def create(name: String, skipping: Boolean): String = {
      val database = if (skipping) Land else "default"
      spark.sql(s"CREATE DATABASE IF NOT EXISTS $database").collect()
      val qualified = s"$database.$name"
      sql(
        s"CREATE TABLE $qualified (id STRING, logged_at STRING, region STRING, event_month STRING) USING DELTA " +
          "PARTITIONED BY (event_month)"
      )
      qualified
    }
    val feeds: Seq[String]   = Seq(create(s"${prefix}_f0", skipping = true), create(s"${prefix}_f1", skipping = true))
    val ledgers: Seq[String] = Seq(create(s"${prefix}_l0", skipping = false), create(s"${prefix}_l1", skipping = false))
    sql(s"CREATE TABLE default.${prefix}_dim (feed_name STRING) USING DELTA")
    sql(s"INSERT INTO default.${prefix}_dim VALUES ('f0')")

    def body(tables: Seq[String], clock: String): String = {
      val months = s"s.event_month BETWEEN date_format(CAST(date_sub(to_date($clock), 9) AS TIMESTAMP), 'yyyyMM') " +
        s"AND date_format($clock, 'yyyyMM')"
      val branches = tables.zipWithIndex.map { case (t, i) =>
        s"""SELECT 'f$i' AS feed_name, CAST(s.id AS STRING) AS message_id,
           |  TRY_CAST(s.logged_at AS TIMESTAMP) AS event_time, CAST(s.region AS STRING) AS source_region
           |FROM $t AS s
           |WHERE $months AND s.region IN ('eastus', 'westus')""".stripMargin
      }
      s"""WITH source_rows AS (
         |${branches.mkString("\nUNION ALL\n")}
         |), staged AS (
         |  SELECT r.feed_name, r.message_id, r.event_time, r.source_region
         |  FROM source_rows AS r
         |  WHERE r.event_time >= DATE_TRUNC('HOUR', $clock) - INTERVAL 197 HOURS AND r.event_time <= $clock
         |)
         |SELECT r.feed_name, r.message_id, r.event_time, r.source_region,
         |  CASE WHEN d.feed_name IS NULL THEN 'unmatched_feed' ELSE 'staged' END AS outcome
         |FROM staged AS r
         |LEFT JOIN default.${prefix}_dim AS d ON r.feed_name = d.feed_name""".stripMargin
    }

    def row(id: String, logged: String): String = s"('$id', '$logged', 'eastus', '${logged.take(7).replace("-", "")}')"

    // An accepted row lands in the feed and its ledger; a skipped DELETE only in the feed.
    def append(i: Int, rows: String*): Unit =
      Seq(feeds(i), ledgers(i)).foreach(t => sql(s"INSERT INTO $t VALUES ${rows.mkString(", ")}"))
    def skippedDelete(i: Int, id: String): Unit = sql(s"DELETE FROM ${feeds(i)} WHERE id = '$id'")

    /** dbt's statements for the model in a run. */
    def run(view: String): Unit = {
      sql(
        s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY INCREMENTAL STRICT AS " +
          body(feeds, "current_timestamp()")
      ).collect()
      refreshMv(view)
    }
  }

  /** Up to a refresh that publishes a compensation generation for the first feed, then a refresh that replaces that
    * feed's compensation in its local cut and loses its publication. Returns the generations on disk once the first
    * one is published.
    */
  private def stopAfterCompensation(f: Feeds, view: String): Set[String] = {
    f.append(0, f.row("a1", "2027-01-05 10:00:00"), f.row("a2", "2027-01-08 10:00:00"))
    f.append(1, f.row("b1", "2027-01-09 10:00:00"), f.row("b2", "2027-01-09 12:00:00"))
    at(0)(f.run(view))
    withClue("the view recomputes its clock window from snapshots and compensation: ") {
      MvCatalog.lookup(spark, TableIdentifier(view)).get.refreshTypeName shouldBe
        RefreshTypeCode.ClockWindowRecomputeName
    }
    f.skippedDelete(0, "a2")
    at(60)(f.run(view))
    val published = generations()
    f.skippedDelete(0, "a1")
    withClue("the refresh after the second skipped DELETE loses its publication: ") {
      at(120)(unpublished(view)) shouldBe true
    }
    published
  }

  // The compensation generations under the work root, as view/generation name prefixes.
  private def generations(): Set[String] =
    Option(new File(warehouseDir, "_ivm/skipped_changes").listFiles()).toSeq.flatten.flatMap { view =>
      Option(view.listFiles()).toSeq.flatten
        .filter(_.isDirectory)
        .map(g => s"${view.getName.take(8)}/${g.getName.take(8)}")
    }.toSet

  it("refreshes the next application exactly after dbt retried a stopped compensation-only refresh") {
    val f         = new Feeds("crr_a")
    val view      = "crr_a_mv"
    val published = stopAfterCompensation(f, view)
    // dbt retries the model in the same application after another skipped commit; its publication is lost as well.
    f.skippedDelete(1, "b1")
    at(600)(unpublished(view)) shouldBe true
    val retried = generations()
    published should have size 1
    retried should contain allElementsOf published
    coldStart()
    withClue(s"compensation generations published $published, after the retry $retried: ") {
      at(86400)(f.run(view))
      assertMvCorrect(view, f.body(f.ledgers, "TIMESTAMP'2027-01-11 02:00:00'"))
      // Each scan reads the incoming cut. First mark the recovered cut's predecessor, then collect it.
      spark.conf.set(FeatureGate.CompensationRetentionKey, "0")
      try {
        at(86401)(f.run(view))
        generations() should contain allElementsOf published
        at(86402)(f.run(view))
        generations().intersect(retried) shouldBe empty
      } finally spark.conf.unset(FeatureGate.CompensationRetentionKey)
    }
  }

  it("refreshes the next application exactly after a stopped compensation-only refresh that dbt did not retry") {
    val f    = new Feeds("crr_b")
    val view = "crr_b_mv"
    stopAfterCompensation(f, view)
    f.skippedDelete(1, "b1")
    coldStart()
    at(86400)(f.run(view))
    assertMvCorrect(view, f.body(f.ledgers, "TIMESTAMP'2027-01-11 02:00:00'"))
  }

  it("refuses a subscription policy switch without anchoring an unpublished target") {
    val src  = s"$Land.crr_policy_src"
    val view = "crr_policy_mv"
    val body = s"SELECT id FROM $src"
    sql(s"CREATE DATABASE IF NOT EXISTS $Land")
    sql(s"CREATE TABLE $src (id INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1)")
    val retention = "spark.databricks.delta.properties.defaults.logRetentionDuration"
    spark.conf.set(retention, "interval 1 day")
    try sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $body").collect()
    finally spark.conf.unset(retention)
    refreshMv(view)
    sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY AUTO").collect()
    sql(s"INSERT INTO $src VALUES (2)")
    unpublished(view) shouldBe true
    val before  = mvDataVersion(view)
    val written = MvCatalog.lookup(spark, TableIdentifier(view)).get
    before shouldBe written.lastVersion
    coldStart()
    intercept[org.apache.spark.sql.AnalysisException] {
      sql(s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT").collect()
    }.getMessage should include("MATERIALIZED_VIEW_SUBSCRIPTION_CHANGE_REFUSED")
    mvDataVersion(view) shouldBe before
    val restored = MvCatalog.lookup(spark, TableIdentifier(view)).get
    restored.lastVersion should be < before
    restored.refreshPolicy shouldBe written.refreshPolicy
    assertMvCorrect(view, body)
  }
}
