package org.openivm.spark.commands

import java.io.File
import java.nio.file.{Files, StandardCopyOption}

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.ChangeWatermark
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  OpenIvmInputRebaselineRequiredException
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

class SourceHistoryContinuitySpec extends IvmParitySpecBase("source-history-continuity") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey -> "shc_marked",
    FeatureGate.StateSyncAsyncEnabledKey                 -> "false"
  )

  private def copy(from: File, to: File): Unit =
    if (from.isDirectory) {
      Files.createDirectory(to.toPath)
      from.listFiles().foreach(child => copy(child, new File(to, child.getName)))
    } else Files.copy(from.toPath, to.toPath, StandardCopyOption.COPY_ATTRIBUTES)

  it("rejects or repairs reused Delta versions but accepts an exact copy") {
    sql("CREATE DATABASE IF NOT EXISTS shc_marked")
    for {
      (marked, policy, schedule) <- Seq(
        (false, "INCREMENTAL STRICT", "behind"),
        (false, "INCREMENTAL STRICT", "ahead"),
        (false, "INCREMENTAL STRICT", "equal"),
        (false, "AUTO", "behind"),
        (false, "AUTO", "ahead"),
        (false, "AUTO", "equal"),
        (true, "INCREMENTAL STRICT", "behind"),
        (true, "INCREMENTAL STRICT", "ahead"),
        (true, "AUTO", "behind"),
        (true, "AUTO", "ahead"),
        (false, "INCREMENTAL STRICT", "copy"),
        (true, "INCREMENTAL STRICT", "copy")
      )
    } withClue(s"marked=$marked policy=$policy schedule=$schedule: ") {
      val tag    = s"${if (marked) "m" else "o"}_${if (policy == "AUTO") "a" else "s"}_$schedule"
      val source = s"${if (marked) "shc_marked" else "default"}.shc_$tag"
      val view   = s"shc_${tag}_mv"
      val query  = s"SELECT id FROM $source"
      sql(s"CREATE TABLE $source (id INT) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1)")
      val before   = DeltaTableVersion.requireSnapshot(spark, source)
      val path     = new File(before.deltaLog.dataPath.toUri)
      val rollback = new File(path.getParentFile, s"${path.getName}_rollback")
      copy(path, rollback)
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY $policy AS $query")
      sql(s"INSERT INTO $source VALUES (2), (2)")
      refreshMv(view)
      assertMvCorrect(view, query)
      val selected =
        if (schedule != "copy") rollback
        else {
          val exact = new File(path.getParentFile, s"${path.getName}_exact")
          copy(path, exact)
          exact
        }
      val original = new File(path.getParentFile, s"${path.getName}_original")
      Files.move(path.toPath, original.toPath)
      Files.move(selected.toPath, path.toPath)
      DeltaLog.invalidateCache(spark, new Path(path.toURI))
      spark.catalog.refreshTable(source)
      if (schedule == "ahead" || schedule == "equal") sql(s"INSERT INTO $source VALUES (3), (3)")
      if (schedule == "ahead" || schedule == "copy") sql(s"INSERT INTO $source VALUES (4)")
      val active = DeltaTableVersion.requireSnapshot(spark, source)
      active.metadata.id shouldBe before.metadata.id
      active.version shouldBe (if (schedule == "behind") 1L else if (schedule == "equal") 2L else 3L)

      def state = {
        val meta = MvCatalog.lookup(spark, TableIdentifier(view)).get
        (
          mvDataVersion(view),
          meta.changeWatermarks,
          CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(meta.name), meta.sourceTables)
        )
      }
      if (schedule != "copy" && (marked || policy != "AUTO")) {
        val saved      = state
        val targetRows = spark.table(view).collect().toSeq
        def rejected(run: => Unit): Unit = {
          val error  = intercept[Exception](run)
          val causes = Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toList
          if (marked) {
            val refusal = causes.collectFirst { case e: OpenIvmInputRebaselineRequiredException => e }.get
            refusal.getMessage should include("RESUME INPUTS FROM CURRENT SNAPSHOT cannot recover rewritten history")
          } else
            causes.exists(e =>
              Option(e.getMessage).exists(_.contains(CdfCreateSnapshots.SourceReplacedErrorClass))
            ) shouldBe true
          state shouldBe saved
          spark.table(view).collect().toSeq should contain theSameElementsAs targetRows
        }
        rejected(refreshMv(view))
        if (marked) {
          rejected { sql(s"ALTER MATERIALIZED VIEW $view RESUME INPUTS FROM CURRENT SNAPSHOT"); () }
          Files.move(path.toPath, selected.toPath)
          Files.move(original.toPath, path.toPath)
          DeltaLog.invalidateCache(spark, new Path(path.toURI))
          spark.catalog.refreshTable(source)
        } else sql(s"REFRESH MATERIALIZED VIEW $view FULL")
      } else refreshMv(view)
      assertMvCorrect(view, query)
      val (_, stored, live) = state
      val current           = DeltaTableVersion.requireSnapshot(spark, source).version
      stored(source) shouldBe ChangeWatermark.DeltaVersion(current)
      live.get(source).forall(_ <= current) shouldBe true
      sql(s"INSERT INTO $source VALUES (5)")
      refreshMv(view)
      assertMvCorrect(view, query)
    }
    val source = "shc_fanout"
    val views  = (1 to 8).map(index => s"shc_fanout_$index")
    sql(s"CREATE TABLE $source (id INT) USING DELTA")
    sql(s"INSERT INTO $source VALUES (1)")
    views.foreach(view =>
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY INCREMENTAL STRICT AS SELECT id FROM $source")
    )
    val path = DeltaTableVersion.requireSnapshot(spark, source).deltaLog.dataPath
    DeltaLog.invalidateCache(spark, path)
    spark.catalog.refreshTable(source)
    val reads = scala.collection.mutable.ArrayBuffer.empty[String]
    SourceHistory.observeReadForTesting = reads += _
    try {
      views.foreach(refreshMv)
      reads.toSeq shouldBe Seq("open")
      reads.clear()
      views.foreach(refreshMv)
      reads shouldBe empty
    } finally SourceHistory.observeReadForTesting = _ => ()
  }

  it("refuses a rewritten target even when OPTIMIZE reaches its saved version, but accepts continuous maintenance") {
    sql("CREATE DATABASE IF NOT EXISTS shc_marked")
    for {
      marked <- Seq(false, true)
      (rewritten, policy, tag) <- Seq(
        (true, "INCREMENTAL STRICT", "rewritten"),
        (true, "AUTO", "repair"),
        (false, "INCREMENTAL STRICT", "continuous")
      )
    } withClue(s"marked=$marked target=$tag: ") {
      val name     = s"shc_target_${if (marked) "m" else "o"}_$tag"
      val source   = s"${if (marked) "shc_marked" else "default"}.$name"
      val view     = s"${name}_mv"
      val query    = s"SELECT id FROM $source"
      def metadata = MvCatalog.lookup(spark, TableIdentifier(view)).get
      sql(s"CREATE TABLE $source (id INT) USING DELTA")
      sql(s"INSERT INTO $source VALUES (1), (1)")
      sql(s"CREATE MATERIALIZED VIEW $view REFRESH POLICY $policy AS $query")
      sql(s"INSERT INTO $source VALUES (2)")
      refreshMv(view)
      val location = metadata.location
      val start    = DeltaTableVersion.requireSnapshot(spark, location)
      val path     = new File(start.deltaLog.dataPath.toUri)
      val lagged   = new File(path.getParentFile, s"${path.getName}_lagged")
      if (rewritten) copy(path, lagged)
      sql(s"INSERT INTO $source VALUES (3), (3)")
      refreshMv(view)
      assertMvCorrect(view, query)
      val recorded = metadata
      def rejected(): Exception = {
        val version = DeltaTableVersion.requireLatest(spark, location)
        val cursors = CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(recorded.name), recorded.sourceTables)
        val error   = intercept[Exception](refreshMv(view))
        metadata shouldBe recorded
        DeltaTableVersion.requireLatest(spark, location) shouldBe version
        CdfWatermarkCatalog.getAll(
          spark,
          MvCommandHelper.metaName(recorded.name),
          recorded.sourceTables
        ) shouldBe cursors
        error
      }
      val behind = if (rewritten) {
        Files.move(path.toPath, path.toPath.resolveSibling(s"${path.getName}_healthy"))
        Files.move(lagged.toPath, path.toPath)
        DeltaLog.invalidateCache(spark, new Path(path.toURI))
        if (policy != "AUTO") Some(rejected()) else None
      } else None
      sql(s"OPTIMIZE delta.`$location`")
      val compacted = DeltaTableVersion.requireSnapshot(spark, location)
      compacted.metadata.id shouldBe start.metadata.id
      compacted.version shouldBe (if (rewritten) recorded.lastVersion else recorded.lastVersion + 1)
      if (rewritten && policy != "AUTO") {
        (rejected() +: behind.toSeq).foreach {
          case error: DeltaInputRefresh.UnprovenTarget => error.reason shouldBe MvStateLag.HistoryChanged
          case error                                   => fail("Expected a typed target-history refusal", error)
        }
      } else {
        refreshMv(view)
        assertMvCorrect(view, query)
        if (!rewritten) DeltaTableVersion.requireLatest(spark, location) shouldBe compacted.version
        sql(s"INSERT INTO $source VALUES (4)")
        refreshMv(view)
        assertMvCorrect(view, query)
      }
    }
  }
}
