package org.openivm.spark.commands

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaSourcePolicy, FeatureGate, MvCatalog}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** Turning the change data feed of a log-mode input on or off changes no row a log reader reads: it reads each commit's
  * added and removed files, never change data. Its views stay INCREMENTAL STRICT and exact across the toggle, keep
  * reading the input's log, and restate with CREATE ... IF NOT EXISTS (#464). A `cdf` input still cannot read across
  * commits made while its feed was off.
  */
abstract class LogInputFeedToggleScenarios(slug: String, p: String, ansi: Boolean)
    extends IvmParitySpecBase(slug)
    with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.ansi.enabled"             -> ansi.toString
  )

  private val hash        = "5d1e9c0b7a6f48e2b3c4d5a6f7e8d9c0"
  private val Incremental = "incremental_executed"
  private val Maintenance = "noop_fast_exit" -> "maintenance_only"

  private def statement(view: String, query: String): String =
    s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
      s"REFRESH POLICY INCREMENTAL STRICT AS $query"

  private def guarded(view: String): Row =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head()

  /** As a scheduled run does: restate each view with its unchanged CREATE ... IF NOT EXISTS, then refresh it. */
  private def run(views: Seq[(String, String)]): Seq[(String, String)] =
    views.map { case (view, query) =>
      sql(statement(view, query)).collect()
      val row = guarded(view)
      assertMvCorrect(view, query)
      row.getString(5) -> row.getString(6)
    }

  private def mode(view: String): Seq[DeltaSourcePolicy] =
    DeltaInputs.recordedPolicies(MvCatalog.lookup(spark, TableIdentifier(view)).get).values.toSeq

  private def feed(table: String, on: Boolean): Unit =
    spark.sql(s"ALTER TABLE $table SET TBLPROPERTIES ('delta.enableChangeDataFeed' = '$on')").collect()

  /** An input of `(id, g, v)` rows. Its feed stays off unless `cdf`. */
  private def input(table: String, deletionVectors: Boolean, cdf: Boolean = false): Unit = {
    spark.sql(
      s"CREATE TABLE $table (id INT, g STRING, v BIGINT) USING DELTA TBLPROPERTIES " +
        s"('delta.enableChangeDataFeed' = '$cdf', 'delta.enableDeletionVectors' = '$deletionVectors')"
    )
    spark.sql(s"INSERT INTO $table VALUES (1, 'x', 10), (2, 'y', 20), (5, 'y', 50)")
    ()
  }

  /** Two projections and two grouped views of `table`, created through the statement each run restates. */
  private def views(prefix: String, table: String): Seq[(String, String)] = {
    val all = Seq(
      s"${prefix}_vbs" -> s"SELECT id, v FROM $table",
      s"${prefix}_vfs" -> s"SELECT id, g, v * 2 AS w FROM $table WHERE v > 15",
      s"${prefix}_vgs" -> s"SELECT g, SUM(v) AS s FROM $table GROUP BY g",
      s"${prefix}_vgn" -> s"SELECT g, COUNT(*) AS n, SUM(v) AS s FROM $table GROUP BY g"
    )
    all.foreach { case (view, query) => sql(statement(view, query)).collect() }
    all.foreach { case (view, _) => mode(view) shouldBe Seq(DeltaSourcePolicy("log", skip = false)) }
    all
  }

  private def messages(error: Throwable): String =
    Iterator
      .iterate(error)(_.getCause)
      .takeWhile(_ != null)
      .map(e => s"${e.getClass.getName}: ${e.getMessage}")
      .mkString(" | ")

  Seq(false, true).foreach { dv =>
    it(s"keeps STRICT views of a log-mode input incremental after its change data feed is turned on (DV $dv)") {
      val (src, prefix) = (s"${p}_on_${dv}_src", s"${p}_on_$dv")
      input(src, dv)
      val all = views(prefix, src)
      spark.sql(s"INSERT INTO $src VALUES (3, 'x', 30)")
      run(all).map(_._1).distinct shouldBe Seq(Incremental)

      feed(src, on = true)
      run(all).distinct shouldBe Seq(Maintenance)
      spark.sql(s"INSERT INTO $src VALUES (4, 'y', 40)")
      run(all).map(_._1).distinct shouldBe Seq(Incremental)
      spark.sql(s"UPDATE $src SET v = v + 1 WHERE id = 1")
      spark.sql(s"DELETE FROM $src WHERE id = 2")
      run(all).map(_._1).distinct shouldBe Seq(Incremental)
      all.foreach { case (view, _) => mode(view) shouldBe Seq(DeltaSourcePolicy("log", skip = false)) }
    }
  }

  it("reads a write it has not read before the feed was turned on, and changes after it, in one refresh") {
    val (src, prefix) = (s"${p}_gap_src", s"${p}_gap")
    input(src, deletionVectors = true)
    val all = views(prefix, src)
    spark.sql(s"INSERT INTO $src VALUES (3, 'x', 30)")
    spark.sql(s"UPDATE $src SET v = v * 10 WHERE id = 5")
    feed(src, on = true)
    spark.sql(s"UPDATE $src SET v = v + 5 WHERE g = 'x'")
    spark.sql(s"DELETE FROM $src WHERE id = 2")
    run(all).map(_._1).distinct shouldBe Seq(Incremental)
    spark.sql(s"INSERT INTO $src VALUES (6, 'z', 60)")
    run(all).map(_._1).distinct shouldBe Seq(Incremental)
  }

  it("reads across the feed turned on, off and on again with writes in between") {
    val (src, prefix) = (s"${p}_flip_src", s"${p}_flip")
    input(src, deletionVectors = true)
    val all = views(prefix, src)
    feed(src, on = true)
    spark.sql(s"INSERT INTO $src VALUES (3, 'x', 30)")
    run(all).map(_._1).distinct shouldBe Seq(Incremental)
    feed(src, on = false)
    spark.sql(s"UPDATE $src SET v = v - 1 WHERE g = 'y'")
    spark.sql(s"DELETE FROM $src WHERE id = 1")
    feed(src, on = true)
    spark.sql(s"INSERT INTO $src VALUES (7, 'x', 70)")
    run(all).map(_._1).distinct shouldBe Seq(Incremental)
    feed(src, on = false)
    spark.sql(s"INSERT INTO $src VALUES (8, 'z', 80)")
    run(all).map(_._1).distinct shouldBe Seq(Incremental)
  }

  it("still refuses a cdf-mode input across commits made while its feed was off") {
    val (src, view) = (s"${p}_cdf_src", s"${p}_cdf_v")
    val query       = s"SELECT g, SUM(v) AS s FROM $src GROUP BY g"
    input(src, deletionVectors = true, cdf = true)
    val declared =
      s"SELECT g, SUM(v) AS s FROM $src WITH ('changeFeedMode'='cdf', 'skipChangeCommits'='false') GROUP BY g"
    sql(statement(view, declared)).collect()
    mode(view) shouldBe Seq(DeltaSourcePolicy("cdf", skip = false))
    spark.sql(s"INSERT INTO $src VALUES (3, 'x', 30)")
    guarded(view).getString(5) shouldBe Incremental
    assertMvCorrect(view, query)

    feed(src, on = false)
    spark.sql(s"INSERT INTO $src VALUES (4, 'y', 40)")
    messages(intercept[Exception](guarded(view))) should include("is disabled, so no refresh can read its changes")
    feed(src, on = true)
    val gap = messages(intercept[Exception](guarded(view)))
    gap should include("MissingDeltaInputHistoryException")
    gap should include("its change data feed changed at version")
    gap should include("Automatic recovery was not attempted because refresh policy is INCREMENTAL STRICT")
  }
}

class LogInputFeedToggleCdfSpec extends LogInputFeedToggleScenarios("log-input-feed-toggle", "lft", ansi = false)

class LogInputFeedToggleAnsiCdfSpec
    extends LogInputFeedToggleScenarios("log-input-feed-toggle-ansi", "lfa", ansi = true)
