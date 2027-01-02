package org.openivm.spark.parity

import org.openivm.spark.commands.CommandConcurrencyInjection
import org.openivm.spark.common.{
  DeltaCommitClassifier,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  RefreshProfileCatalog,
  StagingCatalog,
  StagingDelta
}
import org.openivm.spark.parity.base.{CdfMode, InterceptMode, IvmParitySpecBase}

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.RemoveFile

import java.nio.file.{Files, Paths}
import java.sql.Timestamp
import java.util.UUID

private[parity] object RuntimeEmptyTarget {
  def unavailableAtFinalize(location: String)(refresh: => Unit): Unit = {
    val log    = Paths.get(new org.apache.hadoop.fs.Path(location).toUri.getPath, "_delta_log")
    val parked = log.resolveSibling("_parked_delta_log")
    var moved  = false
    try {
      CommandConcurrencyInjection.withBeforeRefreshFinalize {
        Files.move(log, parked)
        moved = true
        DeltaLog.clearCache()
      }(refresh)
    } finally {
      if (moved) {
        Files.move(parked, log)
        DeltaLog.clearCache()
      }
    }
  }
}

class RuntimeEmptyDeltaSkipSpec extends IvmParitySpecBase("runtime-empty-delta-skip") with InterceptMode {

  override protected def extraSparkConf: Map[String, String] =
    Map(
      FeatureGate.RuntimeEmptyDeltaSkipEnabledKey       -> "true",
      FeatureGate.ProfileRefreshKey                     -> "true",
      "spark.openivm.refresh.stagedRowPresence.enabled" -> "true",
      "spark.databricks.delta.stats.collect"            -> "true"
    )

  describe("runtime empty-delta refresh skip") {
    Seq("limit1_empty", "projected_union_net_zero").foreach { signal =>
      it(s"retains pending stages when the runtime-empty target is unavailable ($signal)") {
        restartSpark(extraSparkConf + ("spark.openivm.refresh.unionProjectedNetZero.enabled" -> "true"))
        val mv        = s"rteds_missing_$signal"
        val left      = s"${mv}_left"
        val right     = s"${mv}_right"
        val projected = signal == "projected_union_net_zero"
        Seq(left, right).foreach { source =>
          sql(s"CREATE TABLE $source (id INT, revision INT) USING DELTA")
          sql(s"INSERT INTO $source VALUES (1,1)")
        }
        val query =
          if (projected) s"SELECT id FROM $left UNION SELECT id FROM $right"
          else s"SELECT l.id, r.revision FROM $left VERSION AS OF 1 l JOIN $right r ON l.id=r.id"
        sql(s"CREATE MATERIALIZED VIEW $mv AS $query")
        def meta   = MvCatalog.lookup(spark, TableIdentifier(mv)).get
        val before = meta
        if (projected) sql(s"UPDATE $left SET revision = 2")
        else {
          sql(s"INSERT INTO $left VALUES (2,2)")
          val path = s"$warehouseDir/rteds-empty-signed-${UUID.randomUUID()}"
          spark.table(right).limit(0).selectExpr("*", "1 AS openivm_multiplicity").write.format("delta").save(path)
          StagingCatalog.record(
            spark,
            StagingDelta(
              s"default.$right",
              StagingDelta.OpTypes.MvViewDelta,
              path,
              new Timestamp(System.currentTimeMillis()),
              Seq.empty
            )
          )
        }
        def pending = StagingCatalog
          .collectFor(spark, mv, before.sourceTables, before.sourceWatermarks)
          .map(s => s.baseTable -> s.stagingPath)
          .toSet
        val staged = pending
        staged should not be empty
        if (!projected) staged.map(_._1) shouldBe before.sourceTables.toSet
        intercept[IllegalStateException] {
          RuntimeEmptyTarget.unavailableAtFinalize(before.location)(refreshMv(mv))
        }.getMessage should include("no committed Delta version")
        pending shouldBe staged
        meta shouldBe before
        refreshMv(mv)
        pending shouldBe empty
        mvDataVersion(mv) shouldBe before.lastVersion
        assertMvCorrect(mv, query)
        RefreshProfileCatalog
          .scanAll(spark)
          .exists(row =>
            row.viewName.endsWith(mv) && row.stepName == "runtime_empty_delta_skip" && row.detail
              .contains(s"signal=$signal")
          ) shouldBe true
      }
    }

    it("consumes an actually empty staging batch without writing a new MV version") {
      sql("CREATE TABLE IF NOT EXISTS rteds_users(id INT, name STRING) USING DELTA")
      sql("INSERT INTO rteds_users VALUES (1, 'Alice'), (2, 'Bob')")
      sql("CREATE MATERIALIZED VIEW rteds_mv AS SELECT id, name FROM rteds_users")

      val meta = MvCatalog
        .lookup(spark, TableIdentifier("rteds_mv"))
        .getOrElse(fail("rteds_mv metadata missing"))
      val source          = meta.sourceTables.head
      val beforeRows      = mvRows()
      val beforeMvVersion = DeltaCommitClassifier.latestVersion(spark, meta.location)

      recordEmptyStage(source, evolved = false)
      StagingCatalog.collectFor(spark, "rteds_mv", Seq(source)).nonEmpty shouldBe true

      refreshMv("rteds_mv")

      mvRows() shouldBe beforeRows
      assertMvCorrect("rteds_mv", "SELECT id, name FROM rteds_users")
      DeltaCommitClassifier.latestVersion(spark, meta.location) shouldBe beforeMvVersion
      StagingCatalog.collectFor(spark, "rteds_mv", Seq(source)).isEmpty shouldBe true
      presenceSteps("rteds_mv") shouldBe Seq("staged_delta_row_presence")

      recordEmptyStage(source, evolved = true)
      refreshMv("rteds_mv")
      DeltaCommitClassifier.latestVersion(spark, meta.location) shouldBe beforeMvVersion
      StagingCatalog.collectFor(spark, "rteds_mv", Seq(source)).isEmpty shouldBe true
      presenceSteps("rteds_mv").toSet shouldBe Set("staged_delta_row_presence", "source_delta_presence_scan")

      sql("INSERT INTO rteds_users VALUES (3, 'Carol')")
      refreshMv("rteds_mv")
      assertMvCorrect("rteds_mv", "SELECT id, name FROM rteds_users")
    }

    it("avoids a Spark scan on an unresolved source when a later committed stage has rows") {
      sql("CREATE TABLE rteds_left (id INT) USING DELTA")
      sql("CREATE TABLE rteds_right (id INT) USING DELTA")
      sql("INSERT INTO rteds_left VALUES (1)")
      sql("INSERT INTO rteds_right VALUES (2)")
      val query = "SELECT id FROM rteds_left UNION ALL SELECT id FROM rteds_right"
      sql(s"CREATE MATERIALIZED VIEW rteds_union REFRESH POLICY INCREMENTAL STRICT AS $query")
      val sources = MvCatalog
        .lookup(spark, TableIdentifier("rteds_union"))
        .getOrElse(fail("rteds_union metadata missing"))
        .sourceTables
      sources.size shouldBe 2
      recordEmptyStage(sources.head, evolved = true)
      sql(s"INSERT INTO ${sources.last} VALUES (3)")

      refreshMv("rteds_union")
      assertMvCorrect("rteds_union", query)
      presenceSteps("rteds_union") shouldBe Seq("staged_delta_row_presence")
    }
  }

  private def recordEmptyStage(source: String, evolved: Boolean): Unit = {
    val path = s"$warehouseDir/rteds-empty-stage-${UUID.randomUUID()}"
    spark.table(source).limit(0).write.format("delta").mode("overwrite").save(path)
    if (evolved) sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES ('delta.appendOnly' = 'true')")
    StagingCatalog.record(
      spark,
      StagingDelta(
        baseTable = source,
        opType = StagingDelta.OpTypes.Insert,
        stagingPath = path,
        txnTs = new Timestamp(System.currentTimeMillis()),
        consumedBy = Seq.empty
      )
    )
  }

  private def presenceSteps(view: String): Seq[String] =
    RefreshProfileCatalog
      .scanAll(spark)
      .collect {
        case row
            if row.viewName.split("\\.").last == view &&
              Set("staged_delta_row_presence", "source_delta_presence_scan").contains(row.stepName) =>
          row.stepName
      }
      .toSeq

  private def mvRows(): Seq[Row] =
    spark.table("rteds_mv").select("id", "name").orderBy("id").collect().toSeq
}

class RuntimeCdfPresenceSpec extends IvmParitySpecBase("runtime-cdf-presence") with CdfMode {
  private val CollectStats = "spark.databricks.delta.stats.collect"
  private val Proof        = "source_delta_log_presence"
  private val Scan         = "source_delta_presence_scan"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.RuntimeEmptyDeltaSkipEnabledKey -> "true",
    FeatureGate.ProfileRefreshKey               -> "true",
    FeatureGate.StrictRepairEnabledKey          -> "false",
    CollectStats                                -> "true"
  )

  private def presenceSteps(view: String): Seq[String] =
    RefreshProfileCatalog
      .scanAll(spark)
      .collect {
        case row if row.viewName.split("\\.").last == view && Set(Proof, Scan)(row.stepName) => row.stepName
      }
      .toSeq

  private def create(view: String, source: String, collectStats: Boolean = true): String = {
    sql(s"CREATE TABLE $source (id INT, v INT) USING DELTA TBLPROPERTIES ($cdfTblProps)")
    if (!collectStats) spark.conf.set(CollectStats, "false")
    try {
      sql(s"INSERT INTO $source VALUES (1, 10)")
      sql(s"INSERT INTO $source VALUES (2, 20)")
    } finally if (!collectStats) spark.conf.set(CollectStats, "true")
    val query = s"SELECT id, SUM(v) AS total FROM $source GROUP BY id"
    sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS $query")
    query
  }

  for (differentCount <- Seq(true, false)) {
    it(s"finds overwrite changes with different row count: $differentCount") {
      val view   = s"rtcp_overwrite_$differentCount"
      val source = s"${view}_src"
      val query  = create(view, source)
      val values = if (differentCount) "(1, 100), (2, 200), (3, 300)" else "(1, 100), (2, 200)"
      sql(s"INSERT OVERWRITE $source VALUES $values")
      refreshMv(view)
      assertMvCorrect(view, query)
      if (differentCount) {
        val log = DeltaTableVersion.deltaLogOption(spark, source).get
        val version = log.update().version
        val actions = log.getChanges(version, failOnDataLoss = true).next()._2
        java.nio.file.Files.write(
          java.nio.file.Paths.get("/tmp/golive-tree/cdf-presence-positive-debug.txt"),
          (actions.map(_.json).mkString("\n") +
            "\nprofile=" + presenceSteps(view).mkString(",") + "\n")
            .getBytes(java.nio.charset.StandardCharsets.UTF_8)
        )
      }
      presenceSteps(view) shouldBe Seq(if (differentCount) Proof else Scan)
    }
  }

  it("scans an overwrite when removed files have no row counts") {
    val view   = "rtcp_no_stats"
    val source = s"${view}_src"
    val query  = create(view, source, collectStats = false)
    sql(s"INSERT OVERWRITE $source VALUES (1, 100), (2, 200), (3, 300)")
    val log     = DeltaTableVersion.deltaLogOption(spark, source).get
    val version = log.update().version
    val removed = log.getChanges(version, failOnDataLoss = true).next()._2.collect { case file: RemoveFile =>
      file.numLogicalRecords
    }
    removed shouldBe Seq(None, None)
    refreshMv(view)
    assertMvCorrect(view, query)
    presenceSteps(view) shouldBe Seq(Scan)
  }

  for (update <- Seq(false, true)) {
    it(s"preserves a source OPTIMIZE with a subsequent update: $update") {
      val view          = s"rtcp_optimize_$update"
      val source        = s"${view}_src"
      val query         = create(view, source)
      val sourceVersion = DeltaTableVersion.latestOption(spark, source).get
      val targetVersion = mvDataVersion(view)
      sql(s"OPTIMIZE $source")
      DeltaTableVersion.latestOption(spark, source) shouldBe Some(sourceVersion + 1L)
      if (update) sql(s"UPDATE $source SET v = 100 WHERE id = 1")
      refreshMv(view)
      assertMvCorrect(view, query)
      if (update) presenceSteps(view) shouldBe Seq(Scan)
      else {
        mvDataVersion(view) shouldBe targetVersion
        presenceSteps(view) shouldBe empty
      }
    }
  }
}
