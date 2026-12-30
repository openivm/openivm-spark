package org.openivm.spark.common.rocksdb

import java.io.{File, IOException}
import java.time.Instant

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.commands.{EvaluationClock, RetainedFloor}
import org.openivm.spark.common.{DeltaSourceChanges, DeltaSourcePolicy, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Views over inputs of a database in spark.openivm.deltaInputs.skipChangeCommits.databases, the product's setup, when
  * a refresh commits its target and its synchronous state publication is lost: the next application restores the
  * previous generation into an empty local root, and dbt issues CREATE IF NOT EXISTS and REFRESH.
  */
class SkipSubscriptionLostPublicationSpec extends IvmParitySpecBase("skip-subscription-lost-pub") with CdfMode {
  private val Land = "sslp_land"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                          -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false",
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> Land,
    FeatureGate.ProfileRefreshKey                        -> "true",
    "spark.sql.session.timeZone"                         -> "UTC",
    "spark.sql.catalogImplementation"                    -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  private def cine(view: String, query: String): Unit =
    sql(s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY INCREMENTAL STRICT AS $query").collect()

  /** dbt's statements for a model in a run. */
  private def run(view: String, query: String): Unit = {
    cine(view, query)
    refreshMv(view)
  }

  // The refresh commits its target rows, then its synchronous publication fails before the snapshot marker.
  private def losePublication(view: String): Unit = {
    val failure = new IOException("injected publication failure")
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw failure)
    try {
      val error = intercept[Exception](refreshMv(view))
      Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toList should contain(failure)
    } finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
  }

  // A new application with an empty local root restores the last committed snapshot.
  private def coldStart(): Unit = {
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    DeltaLog.clearCache()
    deleteDir(new File(warehouseDir, "_openivm"))
    startSpark(extraSparkConf)
  }

  private def source(name: String): String = {
    spark.sql(s"CREATE DATABASE IF NOT EXISTS $Land").collect()
    val table = s"$Land.$name"
    sql(s"CREATE TABLE $table (k INT, v INT, d DATE) USING DELTA")
    table
  }

  it("rejects a destructive reset before STRICT restores a target whose retained copy lost publication") {
    val src   = source("sslp_guard_src")
    val mv    = "sslp_guard_mv"
    val query = s"SELECT k, v FROM $src"
    spark.conf.set(FeatureGate.RetainedCopyEnabledKey, "true")
    sql(s"INSERT INTO $src VALUES (1, 10, DATE'2027-01-01')")
    run(mv, query)
    def cut       = MvCatalog.lookup(spark, TableIdentifier(mv)).get.properties(DeltaSourcePolicy.Property)
    val published = cut
    val original  = mvDataVersion(mv)
    sql(s"INSERT INTO $src VALUES (2, 20, DATE'2027-01-02')")
    losePublication(mv)
    OpenIvmStateSync.resetForTesting()
    coldStart()
    spark.conf.set(FeatureGate.SkipOnResetKey, "fail")
    try {
      val written = mvDataVersion(mv)
      written should be > original
      cut shouldBe published
      sql(s"INSERT OVERWRITE TABLE $src VALUES (3, 30, DATE'2027-01-03')")
      val refused = intercept[DeltaSourceChanges.DestructiveReset](refreshMv(mv))
      (mvDataVersion(mv), cut) shouldBe ((written, published))
      spark.conf.set(FeatureGate.SkipAcceptResetKey, refused.acceptance)
      refreshMv(mv)
      assertMvCorrect(mv, query)
    } finally {
      spark.conf.unset(FeatureGate.SkipOnResetKey)
      spark.conf.unset(FeatureGate.SkipAcceptResetKey)
    }
  }

  it("refreshes a skip-listed projection whose refresh lost its publication, in the next application") {
    val src   = source("sslp_a_src")
    val query = s"SELECT k, v FROM $src"
    sql(s"INSERT INTO $src VALUES (1, 10, DATE'2027-01-01')")
    run("sslp_a_mv", query)
    run("sslp_a_reader", "SELECT COUNT(*) AS n, SUM(v) AS s FROM sslp_a_mv")
    sql(s"INSERT INTO $src VALUES (2, 20, DATE'2027-01-02')")
    losePublication("sslp_a_mv")
    coldStart()
    run("sslp_a_mv", query)
    assertMvCorrect("sslp_a_mv", query)
    run("sslp_a_reader", "SELECT COUNT(*) AS n, SUM(v) AS s FROM sslp_a_mv")
    assertMvCorrect("sslp_a_reader", s"SELECT COUNT(*) AS n, SUM(v) AS s FROM $src")
  }

  it("refreshes a skip-listed aggregate whose refresh lost its publication, in the next application") {
    val src   = source("sslp_b_src")
    val query = s"SELECT k, COUNT(*) AS n, SUM(v) AS s FROM $src GROUP BY k"
    sql(s"INSERT INTO $src VALUES (1, 10, DATE'2027-01-01'), (2, 5, DATE'2027-01-01')")
    run("sslp_b_mv", query)
    sql(s"INSERT INTO $src VALUES (1, 7, DATE'2027-01-02')")
    losePublication("sslp_b_mv")
    coldStart()
    run("sslp_b_mv", query)
    assertMvCorrect("sslp_b_mv", query)
  }

  it("refreshes a skip-listed clock-window view whose refresh lost its publication, in the next application") {
    val src    = source("sslp_c_src")
    val query  = s"SELECT k, v, d FROM $src WHERE d >= date_sub(current_date(), 7)"
    val clock  = Instant.parse("2027-01-10T02:00:00Z")
    val oracle = s"SELECT k, v, d FROM $src WHERE d >= date_sub(DATE'2027-01-10', 7)"
    sql(s"INSERT INTO $src VALUES (1, 10, DATE'2027-01-05'), (2, 20, DATE'2027-01-08')")
    EvaluationClock.withFixedClock(clock)(run("sslp_c_mv", query))
    sql(s"INSERT INTO $src VALUES (3, 30, DATE'2027-01-09')")
    EvaluationClock.withFixedClock(clock)(losePublication("sslp_c_mv"))
    coldStart()
    EvaluationClock.withFixedClock(clock)(run("sslp_c_mv", query))
    assertMvCorrect("sslp_c_mv", oracle)
  }

  it("leaves a lost publication pending when the refresh clock is behind its compensation floor") {
    val src          = source("sslp_e_src")
    val mv           = "sslp_e_mv"
    val query        = s"SELECT k, v, d FROM $src WHERE d >= date_sub(current_date(), 7)"
    def at(day: Int) = Instant.parse(f"2024-01-$day%02dT02:00:00Z")
    def cut          = MvCatalog.lookup(spark, TableIdentifier(mv)).get.properties(DeltaSourcePolicy.Property)

    sql(s"INSERT INTO $src VALUES (1, 10, DATE'2024-01-05')")
    EvaluationClock.withFixedClock(at(9))(sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY AUTO AS $query").collect())
    sql(s"DELETE FROM $src WHERE k = 1")
    sql(s"INSERT INTO $src VALUES (2, 20, DATE'2024-01-10')")
    val published = cut
    val version   = mvDataVersion(mv)
    EvaluationClock.withFixedClock(at(10))(losePublication(mv))
    // A lost driver cannot publish the failed refresh in its application-end evidence flush.
    OpenIvmStateSync.resetForTesting()
    coldStart()

    cut shouldBe published
    val written = mvDataVersion(mv)
    written should be > version
    intercept[RetainedFloor.Regression](EvaluationClock.withFixedClock(at(6))(refreshMv(mv)))
    (mvDataVersion(mv), cut) shouldBe ((written, published))

    sql(s"INSERT INTO $src VALUES (3, 30, DATE'2024-01-11')")
    sql(s"DELETE FROM $src WHERE k = 2")
    EvaluationClock.withFixedClock(at(11))(refreshMv(mv))
    assertMvCorrect(
      mv,
      "SELECT * FROM VALUES (1, 10, DATE'2024-01-05'), (2, 20, DATE'2024-01-10'), " +
        "(3, 30, DATE'2024-01-11') AS t(k, v, d)"
    )
  }

  it("refreshes a skip-listed clock-window view after two lost publications of skipped DELETEs") {
    val src   = source("sslp_d_src")
    val query = s"SELECT k, v, d FROM $src WHERE d >= date_sub(current_date(), 7)"
    val clock = Instant.parse("2027-01-10T02:00:00Z")
    // Skipped DELETEs leave their rows in the view while its window can select them, and change no target row.
    val oracle = "SELECT * FROM VALUES (1, 10, DATE'2027-01-05'), (2, 20, DATE'2027-01-08'), " +
      "(3, 30, DATE'2027-01-09') AS t(k, v, d)"
    sql(s"INSERT INTO $src VALUES (1, 10, DATE'2027-01-05'), (2, 20, DATE'2027-01-08'), (3, 30, DATE'2027-01-09')")
    EvaluationClock.withFixedClock(clock)(run("sslp_d_mv", query))
    sql(s"DELETE FROM $src WHERE k = 1")
    EvaluationClock.withFixedClock(clock)(refreshMv("sslp_d_mv"))
    sql(s"DELETE FROM $src WHERE k = 2")
    EvaluationClock.withFixedClock(clock)(losePublication("sslp_d_mv"))
    sql(s"DELETE FROM $src WHERE k = 3")
    EvaluationClock.withFixedClock(clock)(losePublication("sslp_d_mv"))
    coldStart()
    EvaluationClock.withFixedClock(clock)(run("sslp_d_mv", query))
    assertMvCorrect("sslp_d_mv", oracle)
  }
}
