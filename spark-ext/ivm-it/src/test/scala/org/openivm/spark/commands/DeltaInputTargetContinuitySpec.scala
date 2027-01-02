package org.openivm.spark.commands

import java.io.File

import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeWatermark,
  DeltaCommitClassifier,
  FeatureGate,
  MvCatalog,
  RefreshPolicy,
  RetainedDeltaRows
}
import org.openivm.spark.common.rocksdb.OpenIvmRocksDBRegistry
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** A view with a relation-local Delta input whose own table was restored, had its change feed toggled or was
  * maintained (#310). Proven maintenance keeps the incremental baseline. Any other history makes AUTO rebuild the
  * view from its inputs' current snapshots once, and the other policies refuse with a recovery that works.
  */
class DeltaInputTargetContinuitySpec extends IvmParitySpecBase("delta-input-target-continuity") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "state-sync-remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    "spark.sql.session.timeZone"         -> "UTC"
  )

  private val hash    = "0123456789abcdef0123456789abcdef"
  private val rebuilt = "full_refresh_executed" -> "state_lag"

  private final class Lookup(
      label: String,
      policy: String = "",
      mode: String = "cdf",
      skip: Boolean = false,
      clocked: Boolean = false
  ) {
    val src = s"ditc_${label}_src"
    val lkp = s"ditc_${label}_lkp"
    val mv  = s"ditc_${label}_mv"

    private def body(options: String): String = {
      val lookup = s"(SELECT id, max(tag) AS tag FROM $lkp$options GROUP BY id)"
      if (!clocked) s"SELECT d.id, d.v, o.tag FROM $src d LEFT JOIN $lookup o ON d.owner = o.id"
      else
        s"""WITH cutoff AS (SELECT current_timestamp() AS ts),
           |events AS (SELECT e.* FROM $src e CROSS JOIN cutoff WHERE e.ts <= cutoff.ts),
           |states AS (SELECT *, lead(v) OVER (PARTITION BY g ORDER BY id) AS following FROM events)
           |SELECT coalesce(s.g, '-') AS k, s.id, s.following, o.tag FROM states s
           |LEFT JOIN $lookup o ON s.owner = o.id""".stripMargin
    }
    private val query = body("")

    sql(s"CREATE TABLE $src (id INT, g STRING, v INT, owner STRING, ts TIMESTAMP) USING DELTA")
    sql(
      s"INSERT INTO $src VALUES (1, 'a', 10, 'x', TIMESTAMP '2024-01-01'), (2, 'b', 20, 'y', TIMESTAMP '2024-01-02')"
    )
    sql(s"CREATE TABLE $lkp (id STRING, tag STRING) USING DELTA")
    sql(s"INSERT INTO $lkp VALUES ('x', 'X')")
    sql(s"INSERT INTO $lkp VALUES ('y', 'Y')")
    sql(
      s"CREATE MATERIALIZED VIEW $mv TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') $policy AS " +
        body(s" WITH ('changeFeedMode'='$mode','skipChangeCommits'='$skip')")
    )
    change(0)
    refresh()._1 shouldBe "incremental_executed"
    correct()

    def target: String = s"delta.`${mvDataLocation(mv)}`"

    def recorded: Long = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get.lastVersion

    def refresh(): (String, String) = {
      val row = sql(s"REFRESH MATERIALIZED VIEW $mv EXPECT QUERY HASH '$hash' IF EXISTS").head()
      row.getAs[String]("outcome") -> row.getAs[String]("reason")
    }

    def change(n: Int): Unit = {
      val (g, owner) = if (n % 2 == 0) ("a", "x") else ("b", "y")
      sql(s"UPDATE $src SET v = v + 1 WHERE id = 1")
      sql(s"INSERT INTO $src VALUES (${10 + n}, '$g', ${100 + n}, '$owner', TIMESTAMP '2024-02-01')")
    }

    def correct(): Unit = assertMvCorrect(mv, query)

    def progress(): (Long, Long, Map[String, Long], Option[String], Vector[String]) = {
      val meta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get
      val name = MvCommandHelper.metaName(meta.name)
      (
        mvDataVersion(mv),
        meta.lastVersion,
        CdfWatermarkCatalog.getAll(spark, name, meta.sourceTables),
        RetainedDeltaRows.pending(spark, name),
        spark.table(mv).collect().iterator.map(_.toString).toVector.sorted
      )
    }

    /** The catalog, cursors and retained state describe the view's table and its inputs' current versions. */
    def consistent(): Unit = {
      val meta   = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(mv)).get
      val name   = MvCommandHelper.metaName(meta.name)
      val latest = meta.sourceTables.map(s => s -> DeltaCommitClassifier.latestVersion(spark, s)).toMap
      meta.lastVersion shouldBe mvDataVersion(mv)
      latest.foreach { case (source, version) =>
        meta.changeWatermarks(source) shouldBe ChangeWatermark.DeltaVersion(version)
      }
      CdfWatermarkCatalog.getAll(spark, name, meta.sourceTables) shouldBe latest
      RetainedDeltaRows.pending(spark, name) shouldBe None
    }

    def rebuildsThenStaysIncremental(n: Int): Unit = {
      change(n)
      refresh() shouldBe rebuilt
      correct()
      consistent()
      change(n + 1)
      refresh()._1 shouldBe "incremental_executed"
      correct()
      consistent()
    }

    def restorePrevious(): Unit = spark.sql(s"RESTORE TABLE $target TO VERSION AS OF ${recorded - 1L}").collect()

    def toggleChangeFeed(): Unit = Seq("false", "true").foreach { enabled =>
      spark.sql(s"ALTER TABLE $target SET TBLPROPERTIES ('delta.enableChangeDataFeed'='$enabled')").collect()
    }
  }

  private def policyOf(view: Lookup): RefreshPolicy =
    MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(view.mv)).get.refreshPolicy

  /** `view`, under `policy`, refuses until SET REFRESH POLICY AUTO lets a refresh rebuild it, then returns to `policy`
    * and stays incremental.
    */
  private def refusedUntilAuto(view: Lookup, cause: String, policy: String): Unit = {
    view.change(1)
    val before = view.progress()
    val error  = intercept[IllegalStateException](view.refresh())
    error.getMessage should include("state_lag")
    error.getMessage should include(cause)
    error.getMessage should include(s"ALTER MATERIALIZED VIEW ${view.mv} RESUME INPUTS FROM CURRENT SNAPSHOT")
    view.progress() shouldBe before
    val full = intercept[AnalysisException](sql(s"ALTER MATERIALIZED VIEW ${view.mv} SET REFRESH POLICY FULL"))
    full.getMessage should include(RefreshPolicyTransition.SubscriptionErrorClass)
    full.getMessage should include("SET REFRESH POLICY AUTO")
    view.progress() shouldBe before
    sql(s"ALTER MATERIALIZED VIEW ${view.mv} SET REFRESH POLICY AUTO")
    policyOf(view) shouldBe RefreshPolicy.Auto
    view.progress() shouldBe before
    // Its rows aren't proven until a refresh under AUTO rebuilds them, so it can't return to its policy yet.
    val back = intercept[AnalysisException](sql(s"ALTER MATERIALIZED VIEW ${view.mv} SET REFRESH POLICY $policy"))
    Seq(RefreshPolicyTransition.SubscriptionErrorClass, "state_lag", "REFRESH MATERIALIZED VIEW").foreach { text =>
      back.getMessage should include(text)
    }
    policyOf(view) shouldBe RefreshPolicy.Auto
    view.progress() shouldBe before
    view.rebuildsThenStaysIncremental(2)
    sql(s"ALTER MATERIALIZED VIEW ${view.mv} SET REFRESH POLICY $policy")
    policyOf(view) shouldBe RefreshPolicy.fromSql(policy)
    view.change(4)
    view.refresh()._1 shouldBe "incremental_executed"
    view.correct()
    view.consistent()
  }

  // Interrupt planning the Delta write, leaving the prepared rebuild without a target commit.
  private def interruptedWrite(view: Lookup): Unit = {
    val saved = spark.experimental.extraOptimizations
    spark.experimental.extraOptimizations = saved :+ new Rule[LogicalPlan] {
      override def apply(plan: LogicalPlan): LogicalPlan = {
        if (SparkSession.active.conf.getOption("spark.databricks.delta.write.txnAppId").nonEmpty)
          throw new IllegalStateException("interrupted before Delta commit")
        plan
      }
    }
    try intercept[IllegalStateException](view.refresh()).getMessage should include("interrupted before Delta commit")
    finally spark.experimental.extraOptimizations = saved
  }

  it("rebuilds AUTO views once after a RESTORE of their own table, then stays incremental") {
    Seq(new Lookup("restore_cdf"), new Lookup("restore_log_clock", mode = "log", clocked = true)).foreach { view =>
      view.restorePrevious()
      view.rebuildsThenStaysIncremental(1)
    }
  }

  it("resumes a STRICT view after a RESTORE of its own table without changing policy") {
    val view = new Lookup("restore_strict", "REFRESH POLICY INCREMENTAL STRICT")
    view.restorePrevious()
    view.change(1)
    val before = view.progress()
    val error  = intercept[DeltaInputRefresh.UnprovenTarget](view.refresh())
    val typed  = error.asInstanceOf[org.apache.spark.SparkThrowable]
    SparkCommandCompat.errorCondition(typed) shouldBe Some("OPENIVM_INPUT_REBASELINE_REQUIRED")
    typed.getSqlState shouldBe "55000"
    val remedy = s"ALTER MATERIALIZED VIEW ${view.mv} RESUME INPUTS FROM CURRENT SNAPSHOT"
    error.getMessage should (include("state_lag") and include("RESTORE") and include(remedy))
    view.progress() shouldBe before
    sql(remedy)
    policyOf(view) shouldBe RefreshPolicy.IncrementalStrict
    view.correct()
    view.consistent()
  }

  it("rebuilds AUTO views once after the change feed of their own table was turned off and on") {
    Seq(new Lookup("toggle_log", mode = "log"), new Lookup("toggle_cdf_clock", clocked = true)).foreach { view =>
      view.toggleChangeFeed()
      view.rebuildsThenStaysIncremental(1)
    }
  }

  it("refuses STRICT and INCREMENTAL views after a change feed toggle until SET REFRESH POLICY AUTO rebuilds them") {
    Seq("strict" -> "INCREMENTAL STRICT", "incremental" -> "INCREMENTAL").foreach { case (label, policy) =>
      val view = new Lookup(s"toggle_$label", s"REFRESH POLICY $policy")
      view.toggleChangeFeed()
      refusedUntilAuto(view, "delta.enableChangeDataFeed", policy)
    }
  }

  it("names a disabled change feed on its own table and rebuilds once it is enabled again") {
    val view = new Lookup("cdf_off")
    spark.sql(s"ALTER TABLE ${view.target} SET TBLPROPERTIES ('delta.enableChangeDataFeed'='false')").collect()
    view.change(1)
    val before = view.progress()
    val error  = intercept[IllegalStateException](view.refresh())
    error.getMessage should include("'delta.enableChangeDataFeed'='true'")
    view.progress() shouldBe before
    spark.sql(s"ALTER TABLE ${view.target} SET TBLPROPERTIES ('delta.enableChangeDataFeed'='true')").collect()
    view.rebuildsThenStaysIncremental(2)
  }

  it("stays incremental across maintenance of its own table and a RESTORE back to its recorded version") {
    val view = new Lookup("maintained", "REFRESH POLICY INCREMENTAL STRICT")
    Seq(
      "ALTER TABLE <t> SET TBLPROPERTIES ('delta.deletedFileRetentionDuration'='interval 30 days')",
      "ALTER TABLE <t> SET TBLPROPERTIES ('delta.autoOptimize.optimizeWrite'='true', 'delta.autoOptimize.autoCompact'='true')",
      "REORG TABLE <t> APPLY (PURGE)"
    ).zipWithIndex.foreach { case (operation, n) =>
      spark.sql(operation.replace("<t>", view.target)).collect()
      view.change(n + 1)
      withClue(operation)(view.refresh()._1 shouldBe "incremental_executed")
      view.correct()
    }
    val recorded = view.recorded
    spark.sql(s"INSERT INTO ${view.target} SELECT * FROM ${view.target} LIMIT 1").collect()
    spark.sql(s"RESTORE TABLE ${view.target} TO VERSION AS OF $recorded").collect()
    view.change(4)
    view.refresh()._1 shouldBe "incremental_executed"
    view.correct()
    view.consistent()
  }

  it("publishes an AUTO rebuild that committed before its refresh stopped, without writing it again") {
    val view = new Lookup("rebuild_written")
    view.restorePrevious()
    view.change(1)
    val failure = intercept[IllegalStateException] {
      CommandConcurrencyInjection.withBeforeRefreshFinalize(throw new IllegalStateException("after rebuild")) {
        view.refresh()
      }
    }
    failure.getMessage should include("after rebuild")
    OpenIvmRocksDBRegistry.closeAll()
    val written = mvDataVersion(view.mv)
    view.refresh() shouldBe ("no_pending_deltas" -> null)
    mvDataVersion(view.mv) shouldBe written
    view.correct()
    view.consistent()
    view.change(2)
    view.refresh()._1 shouldBe "incremental_executed"
    view.correct()
  }

  it("rebuilds again after an AUTO rebuild stopped before its Delta commit") {
    val view = new Lookup("rebuild_unwritten")
    view.restorePrevious()
    view.change(1)
    val before = mvDataVersion(view.mv)
    interruptedWrite(view)
    mvDataVersion(view.mv) shouldBe before
    view.progress()._4 should not be empty
    view.rebuildsThenStaysIncremental(2)
  }

  it("rebuilds a skipping subscription exactly after a RESTORE of its own table") {
    val view = new Lookup("skipping", skip = true)
    view.restorePrevious()
    view.change(1)
    // The skipping input re-cuts at its snapshot with every commit it skipped, so the rebuild keeps what it accepted.
    view.refresh() shouldBe rebuilt
    view.correct()
  }
}
