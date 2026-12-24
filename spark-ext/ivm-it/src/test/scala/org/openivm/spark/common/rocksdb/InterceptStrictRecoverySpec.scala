package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.delta.actions.CommitInfo
import org.openivm.spark.analyzer.SourceChangeLedger
import org.openivm.spark.commands.MaterializedViewLifecycle
import org.openivm.spark.common.{FeatureGate, MvCatalog, MvMetadata, OpenIvmGarbageCollector, StagingCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

import java.io.{File, IOException}
import java.net.URI
import java.nio.file.{Files, StandardCopyOption}
import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.concurrent.duration._

abstract class InterceptStrictLagSpecBase(slug: String) extends IvmParitySpecBase(slug) with InterceptMode {
  protected val remote = new File(warehouseDir, "remote")

  protected def publication: Map[String, String] = Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  // `RefreshCommitEvidence.UnmarkedKey`: these views recover a lost refresh by restoring it, as they do the commits of
  // a release before #389, which marked no write final. A refresh that marks one is published instead (see `publishes
  // a STRICT intercept refresh ...`).
  protected val unmarkedRefreshes = "spark.openivm.test.unmarkedRefreshes"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                   -> remote.toURI.toString,
    FeatureGate.CatalogBackendKey                 -> "rocksdb",
    FeatureGate.StrictRepairEnabledKey            -> "false",
    unmarkedRefreshes                             -> "true",
    "spark.sql.catalogImplementation"             -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  ) ++ publication

  private val hash = "0123456789abcdef0123456789abcdef"

  protected def group(src: String) = s"SELECT k, SUM(v) AS s, COUNT(*) AS c FROM $src GROUP BY k"
  protected def total(src: String) = s"SELECT SUM(v) AS s, COUNT(*) AS c FROM $src"

  protected def meta(view: String): MvMetadata = MvCatalog.lookup(spark, TableIdentifier(view)).get

  // The view's per-view state key.
  protected def key(view: String): String = {
    val name = meta(view).name
    name.database.fold(name.table)(db => s"$db.${name.table}")
  }

  protected def consumed(view: String): Option[Seq[String]] = StagingCatalog.consumedStagingPaths(spark, key(view))

  // Staging locations the view has not consumed yet.
  protected def pending(view: String): Seq[String] = {
    val recorded = meta(view)
    StagingCatalog.collectFor(spark, key(view), recorded.sourceTables, recorded.sourceWatermarks).map(_.stagingPath)
  }

  protected def source(src: String, layout: String = ""): Unit = {
    sql(s"CREATE TABLE $src(id INT, k STRING, v INT) USING DELTA $layout")
    sql(s"INSERT INTO $src VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 30), (4, 'c', 5)")
    ()
  }

  protected def strict(view: String, query: String): Unit =
    sql(
      s"CREATE MATERIALIZED VIEW $view TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$hash') " +
        s"REFRESH POLICY INCREMENTAL STRICT AS $query"
    ).collect()

  // The outcome of a guarded refresh, which needs synchronous publication.
  protected def guarded(view: String): String =
    sql(s"REFRESH MATERIALIZED VIEW $view EXPECT QUERY HASH '$hash' IF EXISTS").head().getAs[String]("outcome")

  protected def batch1(src: String): Unit = {
    sql(s"INSERT INTO $src VALUES (5, 'b', 7), (6, 'd', 1)")
    sql(s"UPDATE $src SET v = v + 100 WHERE id = 1")
    sql(s"DELETE FROM $src WHERE id = 4")
    ()
  }

  protected def batch2(src: String): Unit = {
    sql(s"INSERT INTO $src VALUES (7, 'a', 3), (8, 'c', 9)")
    sql(s"DELETE FROM $src WHERE id = 2")
    sql(s"UPDATE $src SET k = 'c' WHERE id = 3")
    ()
  }

  protected def batch3(src: String): Unit = {
    sql(s"INSERT INTO $src VALUES (9, 'e', 11)")
    sql(s"UPDATE $src SET v = v - 1 WHERE k = 'b'")
    ()
  }

  // Runs between two refreshes after `batch1`, emptying group d.
  protected def batchBetween(src: String): Unit = {
    sql(s"INSERT INTO $src VALUES (10, 'a', 2)")
    sql(s"DELETE FROM $src WHERE id = 6")
    ()
  }

  protected def tableLocation(table: String): String =
    spark.sessionState.catalog
      .getTableMetadata(spark.sessionState.sqlParser.parseTableIdentifier(table))
      .location
      .toString

  private def localDir(location: String): File =
    if (location.startsWith("file:")) new File(new URI(location)) else new File(location)

  protected def exists(location: String): Boolean = {
    val path = new Path(location)
    path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path)
  }

  // The refresh commits its target rows, then synchronous publication fails before the snapshot marker.
  protected def losePublication(view: String): Unit = {
    val failure = new IOException("injected publication failure")
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw failure)
    try {
      val error = intercept[Exception](refreshMv(view))
      Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).toList should contain(failure)
    } finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
  }

  // A new application with an empty local root restores the last committed snapshot. `stopped` runs while no
  // application holds the state.
  protected def coldStart(stopped: => Unit = ()): Unit = {
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    stopped
    DeltaLog.clearCache()
    deleteDir(new File(warehouseDir, "_openivm"))
    startSpark(extraSparkConf)
  }

  private def copyTree(from: File, to: File): Unit =
    if (from.isDirectory) {
      to.mkdirs()
      Option(from.listFiles()).getOrElse(Array.empty[File]).foreach(f => copyTree(f, new File(to, f.getName)))
    } else {
      Files.copy(from.toPath, to.toPath, StandardCopyOption.REPLACE_EXISTING, StandardCopyOption.COPY_ATTRIBUTES)
      ()
    }

  // A copy of the published state, to restore later as a lagging snapshot.
  protected def keepSnapshot(name: String): File = {
    OpenIvmStateSync.backupNow(spark)
    val side = new File(warehouseDir, name)
    copyTree(remote, side)
    side
  }

  protected def restoreSnapshot(side: File): Unit = {
    deleteDir(remote)
    copyTree(side, remote)
  }

  protected def commits(view: String, after: Long): Seq[(String, String)] =
    DeltaLog
      .forTable(spark, meta(view).location)
      .getChanges(after + 1L, failOnDataLoss = true)
      .flatMap(_._2.collect { case info: CommitInfo => info.operation -> info.userMetadata.orNull })
      .toVector

  private def binding(tag: String): Option[String] =
    Option(tag).flatMap(_.split(';').drop(1).collectFirst { case part if part.startsWith("b=") => part.drop(2) })

  // The lost commits, one RESTORE, then the replay, all bound to the state the lost refresh started from.
  protected def assertReplayed(view: String, recorded: Long, lost: Seq[(String, String)]): Unit = {
    meta(view).lastVersion shouldBe mvDataVersion(view)
    val written = commits(view, recorded)
    written.take(lost.size) shouldBe lost
    written(lost.size)._1 shouldBe "RESTORE"
    written.drop(lost.size + 1) should not be empty
    written.drop(lost.size + 1).map(_._1) should not contain "RESTORE"
    written.map(commit => binding(commit._2)).distinct should have size 1
    binding(written.head._2) should not be empty
  }

  // The lost commits of two refreshes, each bound to the state it started from, one RESTORE, then the replay bound
  // like the first of them.
  protected def assertChainReplayed(view: String, recorded: Long, lost: Seq[(String, String)]): Unit = {
    meta(view).lastVersion shouldBe mvDataVersion(view)
    val written = commits(view, recorded)
    written.take(lost.size) shouldBe lost
    lost.map(commit => binding(commit._2)).distinct.flatten should have size 2
    written(lost.size)._1 shouldBe "RESTORE"
    written.drop(lost.size + 1) should not be empty
    written.drop(lost.size + 1).map(_._1) should not contain "RESTORE"
    written.drop(lost.size).map(commit => binding(commit._2)).distinct shouldBe Seq(binding(lost.head._2))
  }

  // Adds a copy of one target file directly through Delta.
  protected def foreignCommit(location: String): Unit = {
    val log  = DeltaLog.forTable(spark, location)
    val file = log.update().allFiles.head()
    val copy = s"foreign-${UUID.randomUUID()}.parquet"
    Files.copy(new File(localDir(location), file.path).toPath, new File(localDir(location), copy).toPath)
    log
      .startTransaction(None, None)
      .commit(Seq(file.copy(path = copy, dataChange = true)), DeltaOperations.ManualUpdate)
    ()
  }

  // Removes the commits before the head's checkpoint, as log cleanup does.
  protected def cleanLog(location: String): Unit = {
    val dir  = new File(localDir(location), "_delta_log")
    val head = DeltaLog.forTable(spark, location).update().version
    dir.listFiles().exists(_.getName.startsWith(f"$head%020d.checkpoint")) shouldBe true
    dir.listFiles().foreach { file =>
      val digits = file.getName.takeWhile(_.isDigit)
      if (file.getName.endsWith(".json") && digits.length == 20 && digits.toLong < head) file.delete() shouldBe true
    }
  }

  // A refused refresh leaves the target's rows and version, the recorded version and the consumed records untouched.
  protected def assertRefused(view: String, recorded: Long, live: Long): Unit = {
    val before = meta(view)
    val marks  = consumed(view)
    val rows   = spark.read.format("delta").load(before.location).collect().toSeq
    intercept[IllegalStateException](refreshMv(view)).getMessage should include("state_lag")
    mvDataVersion(view) shouldBe live
    meta(view).lastVersion shouldBe recorded
    consumed(view) shouldBe marks
    commits(view, recorded).map(_._1) should not contain "RESTORE"
    spark.read.format("delta").load(before.location).collect().toSeq should contain theSameElementsAs rows
  }
}

class InterceptStrictRecoverySpec extends InterceptStrictLagSpecBase("intercept-strict-recovery") {
  it("publishes a STRICT intercept refresh whose state publication was lost instead of restoring it") {
    val src   = "default.isp_orders"
    val views = Seq("isp_group" -> group(src), "isp_total" -> total(src))
    source(src)
    views.foreach { case (view, query) => strict(view, query) }
    val recorded = views.map { case (view, _) => view -> meta(view).lastVersion }.toMap
    batch1(src)
    // A stopped intercept refresh is published only when the next one finds exactly the staged records it consumed,
    // so they are published before it, as a driver's earlier publication would. Records a restart recaptures instead
    // are new records, and the next refresh restores.
    OpenIvmStateSync.backupNow(spark)
    spark.conf.set(unmarkedRefreshes, "false")
    views.foreach { case (view, _) => losePublication(view) }
    val lost = views.map { case (view, _) => view -> commits(view, recorded(view)) }.toMap

    coldStart()
    batch2(src)
    views.foreach { case (view, query) =>
      withClue(s"$view: ") {
        meta(view).lastVersion shouldBe recorded(view)
        guarded(view) shouldBe "incremental_executed"
        assertMvCorrect(view, query)
        meta(view).lastVersion shouldBe mvDataVersion(view)
        // The lost commits stay the history a reader moves on from: no RESTORE takes it back to the recorded rows.
        val written = commits(view, recorded(view))
        written.take(lost(view).size) shouldBe lost(view)
        written.drop(lost(view).size) should not be empty
        written.map(_._1) should not contain "RESTORE"
        pending(view) shouldBe empty
      }
    }
  }

  it("replays each STRICT aggregate whose state publication was lost without recomputing it") {
    val src   = "default.isr_orders"
    val views = Seq("isr_group" -> group(src), "isr_total" -> total(src))
    source(src)
    views.foreach { case (view, query) => strict(view, query) }
    val recorded = views.map { case (view, _) => view -> meta(view).lastVersion }.toMap
    batch1(src)
    views.foreach { case (view, _) => losePublication(view) }
    val lost = views.map { case (view, _) => view -> commits(view, recorded(view)) }.toMap
    lost.values.foreach(_ should not be empty)

    coldStart()
    batch2(src)
    views.foreach { case (view, query) =>
      withClue(s"$view: ") {
        meta(view).lastVersion shouldBe recorded(view)
        guarded(view) shouldBe "incremental_executed"
        assertMvCorrect(view, query)
        assertReplayed(view, recorded(view), lost(view))
        pending(view) shouldBe empty
      }
    }

    coldStart()
    batch3(src)
    views.foreach { case (view, query) =>
      withClue(s"$view: ") {
        guarded(view) shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  it("replays a refresh lost to a lagging snapshot by capturing the source commits the snapshot lacks") {
    val src  = "default.isc_orders"
    val view = "isc_group"
    source(src)
    strict(view, group(src))
    val recorded = meta(view).lastVersion
    val side     = keepSnapshot("side-isc")
    batch1(src)
    refreshMv(view)
    assertMvCorrect(view, group(src))
    val lost = commits(view, recorded)

    coldStart(restoreSnapshot(side))
    meta(view).lastVersion shouldBe recorded
    batch2(src)
    guarded(view) shouldBe "incremental_executed"
    assertMvCorrect(view, group(src))
    assertReplayed(view, recorded, lost)

    coldStart()
    batch3(src)
    guarded(view) shouldBe "incremental_executed"
    assertMvCorrect(view, group(src))
  }

  it("replays a lost refresh together with a source commit written outside OpenIVM") {
    val src  = "default.isf_orders"
    val view = "isf_group"
    source(src)
    strict(view, group(src))
    val recorded = meta(view).lastVersion
    batch1(src)
    losePublication(view)
    val lost = commits(view, recorded)

    coldStart()
    val location = tableLocation(src)
    spark
      .createDataFrame(Seq((10, "a", 4), (11, "f", 6)))
      .toDF("id", "k", "v")
      .write
      .format("delta")
      .mode("append")
      .save(location)
    val ledger = StagingCatalog.ledger(spark, meta(view).sourceTables.head).get
    ledger.version should be < DeltaLog.forTable(spark, location).update().version
    guarded(view) shouldBe "incremental_executed"
    assertMvCorrect(view, group(src))
    assertReplayed(view, recorded, lost)
  }

  it("replays the lost refresh of every incrementally maintained shape") {
    val src = "default.ish_orders"
    val dim = "default.ish_names"
    source(src)
    sql(s"CREATE TABLE $dim(k STRING, name STRING) USING DELTA")
    sql(s"INSERT INTO $dim VALUES ('a', 'A'), ('b', 'B')")
    val views = Seq(
      "ish_projection" -> s"SELECT id, k, v FROM $src WHERE v > 4",
      "ish_window"     -> s"SELECT id, k, v, SUM(v) OVER (PARTITION BY k) AS ks FROM $src",
      "ish_join"       -> s"SELECT s.id, s.v, n.name FROM $src s JOIN $dim n ON s.k = n.k",
      "ish_left"       -> s"SELECT s.id, s.k, n.name FROM $src s LEFT JOIN $dim n ON s.k = n.k",
      "ish_distinct"   -> s"SELECT k, COUNT(DISTINCT v) AS d FROM $src GROUP BY k",
      "ish_range"      -> s"SELECT k, MIN(v) AS lo, MAX(v) AS hi FROM $src GROUP BY k"
    )
    views.foreach { case (view, query) => strict(view, query) }
    val recorded = views.map { case (view, _) => view -> meta(view).lastVersion }.toMap
    batch1(src)
    sql(s"INSERT INTO $dim VALUES ('d', 'D')")
    views.foreach { case (view, _) => losePublication(view) }
    val lost = views.map { case (view, _) => view -> commits(view, recorded(view)) }.toMap

    coldStart()
    batch2(src)
    sql(s"UPDATE $dim SET name = 'AA' WHERE k = 'a'")
    views.foreach { case (view, query) =>
      withClue(s"$view: ") {
        lost(view) should not be empty
        meta(view).lastVersion shouldBe recorded(view)
        guarded(view) shouldBe "incremental_executed"
        assertMvCorrect(view, query)
        assertReplayed(view, recorded(view), lost(view))
      }
    }

    coldStart()
    batch3(src)
    views.foreach { case (view, query) =>
      withClue(s"$view: ") {
        guarded(view) shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  it("replays the lost refreshes of an upstream and its consumer once the upstream recovers") {
    val src    = "default.isu_orders"
    val parent = "isu_group"
    val child  = "isu_large"
    val large  = s"SELECT k, s FROM $parent WHERE c > 1"
    source(src)
    strict(parent, group(src))
    strict(child, large)
    val recorded = Seq(parent, child).map(view => view -> meta(view).lastVersion).toMap
    batch1(src)
    Seq(parent, child).foreach(losePublication)
    val lost = Seq(parent, child).map(view => view -> commits(view, recorded(view))).toMap
    lost(child) should not be empty

    coldStart()
    batch2(src)
    val live    = mvDataVersion(child)
    val marks   = consumed(child)
    val refusal = intercept[IllegalStateException](refreshMv(child)).getMessage
    // The upstream acknowledgement check runs before the unpublished-changes check; either refusal is correct.
    withClue(refusal)(Seq("does not acknowledge", "unpublished changes").exists(refusal.contains) shouldBe true)
    mvDataVersion(child) shouldBe live
    consumed(child) shouldBe marks
    guarded(parent) shouldBe "incremental_executed"
    guarded(child) shouldBe "incremental_executed"
    assertMvCorrect(parent, group(src))
    assertMvCorrect(child, s"SELECT k, s FROM (${group(src)}) t WHERE c > 1")
    Seq(parent, child).foreach(view => withClue(s"$view: ")(assertReplayed(view, recorded(view), lost(view))))

    coldStart()
    batch3(src)
    Seq(parent, child).foreach(view => withClue(s"$view: ")(guarded(view) shouldBe "incremental_executed"))
    assertMvCorrect(parent, group(src))
    assertMvCorrect(child, s"SELECT k, s FROM (${group(src)}) t WHERE c > 1")
  }

  it("replays two intercept refreshes of one application whose state publications were both lost") {
    val src = "default.ist_orders"
    val views =
      Seq("ist_group" -> group(src), "ist_minmax" -> s"SELECT k, MIN(v) AS lo, MAX(v) AS hi FROM $src GROUP BY k")
    source(src)
    views.foreach { case (view, query) => strict(view, query) }
    val recorded = views.map { case (view, _) => view -> meta(view).lastVersion }.toMap
    val side     = keepSnapshot("side-ist")
    batch1(src)
    views.foreach { case (view, _) => losePublication(view) }
    batchBetween(src)
    views.foreach { case (view, _) => losePublication(view) }
    val lost = views.map { case (view, _) => view -> commits(view, recorded(view)) }.toMap

    coldStart(restoreSnapshot(side))
    batch2(src)
    views.foreach { case (view, query) =>
      withClue(s"$view: ") {
        meta(view).lastVersion shouldBe recorded(view)
        guarded(view) shouldBe "incremental_executed"
        assertMvCorrect(view, query)
        assertChainReplayed(view, recorded(view), lost(view))
        pending(view) shouldBe empty
      }
    }

    coldStart()
    batch3(src)
    views.foreach { case (view, query) =>
      withClue(s"$view: ") {
        guarded(view) shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  it("replays the refreshes after a snapshot that predates an earlier refresh of the view") {
    val src  = "default.iro_orders"
    val view = "iro_group"
    source(src)
    strict(view, group(src))
    val recorded = meta(view).lastVersion
    val side     = keepSnapshot("side-iro")
    batch1(src)
    refreshMv(view)
    batch2(src)
    losePublication(view)
    val lost = commits(view, recorded)

    coldStart(restoreSnapshot(side))
    meta(view).lastVersion shouldBe recorded
    batch3(src)
    guarded(view) shouldBe "incremental_executed"
    assertMvCorrect(view, group(src))
    assertChainReplayed(view, recorded, lost)
  }
}

class InterceptStrictAsyncRecoverySpec extends InterceptStrictLagSpecBase("intercept-strict-async") {
  override protected def publication: Map[String, String] = Map.empty

  private def snapshots: Set[String] =
    Option(new File(remote, ".openivm-state-sync/commits").list())
      .getOrElse(Array.empty[String])
      .filter(_.endsWith(".commit"))
      .toSet

  private def idle(): Boolean = {
    val deadline = 120.seconds.fromNow
    while (!OpenIvmStateSync.allBackupStatesIdleForTesting && deadline.hasTimeLeft()) Thread.sleep(20L)
    OpenIvmStateSync.allBackupStatesIdleForTesting
  }

  it("replays a STRICT refresh acknowledged before its asynchronous publication was lost") {
    val src  = "default.isa_orders"
    val view = "isa_group"
    FeatureGate.stateSyncAsyncEnabled(spark) shouldBe true
    source(src)
    strict(view, group(src))
    val recorded = meta(view).lastVersion
    batch1(src)
    idle() shouldBe true
    val published = snapshots
    published should not be empty

    // Every publication after the acknowledgement fails before its marker, as when the driver dies mid-upload.
    val entered = new CountDownLatch(1)
    val release = new CountDownLatch(1)
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting { () =>
      entered.countDown()
      release.await(120, TimeUnit.SECONDS)
      throw new IOException("injected driver loss before snapshot commit")
    }
    try {
      refreshMv(view)
      snapshots shouldBe published
      entered.await(60, TimeUnit.SECONDS) shouldBe true
      snapshots shouldBe published
      assertMvCorrect(view, group(src))
    } finally release.countDown()
    idle() shouldBe true
    snapshots shouldBe published
    val lost = commits(view, recorded)
    lost should not be empty

    coldStart(OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null))
    snapshots shouldBe published
    meta(view).lastVersion shouldBe recorded
    batch2(src)
    refreshMv(view)
    assertMvCorrect(view, group(src))
    assertReplayed(view, recorded, lost)
    idle() shouldBe true

    coldStart()
    meta(view).lastVersion shouldBe mvDataVersion(view)
    batch3(src)
    refreshMv(view)
    assertMvCorrect(view, group(src))
  }
}

class InterceptStrictRefusalSpec extends InterceptStrictLagSpecBase("intercept-strict-refusal") {
  it("refuses a foreign commit on the target after a lost publication") {
    val src  = "default.irf_orders"
    val view = "irf_group"
    source(src)
    strict(view, group(src))
    val recorded = meta(view).lastVersion
    batch1(src)
    losePublication(view)
    foreignCommit(meta(view).location)
    val live = mvDataVersion(view)

    coldStart()
    batch2(src)
    assertRefused(view, recorded, live)
  }

  it("refuses when the view's consumed records differ from those the lost refresh started from") {
    val src  = "default.irc_orders"
    val view = "irc_group"
    source(src)
    strict(view, group(src))
    val recorded = meta(view).lastVersion
    batch1(src)
    losePublication(view)
    val live = mvDataVersion(view)

    coldStart()
    // The restored state predates the lost refresh's staged records; capture them as that refresh did.
    SourceChangeLedger.reconcile(spark, meta(view).sourceTables)
    val unconsumed = pending(view)
    unconsumed should not be empty
    StagingCatalog.markConsumed(spark, key(view), unconsumed.take(1))
    assertRefused(view, recorded, live)
  }

  it("refuses a lagging snapshot whose staged changes garbage collection has since deleted") {
    val src  = "default.irg_orders"
    val view = "irg_group"
    source(src)
    strict(view, group(src))
    val recorded = meta(view).lastVersion
    batch1(src)
    val staged = pending(view)
    staged should not be empty
    val side = keepSnapshot("side-irg")
    refreshMv(view)
    val live = mvDataVersion(view)
    OpenIvmGarbageCollector.collect(spark, OpenIvmGarbageCollector.prepare(spark))
    staged.foreach(location => withClue(location)(exists(location) shouldBe false))

    coldStart(restoreSnapshot(side))
    meta(view).lastVersion shouldBe recorded
    pending(view) shouldBe staged
    assertRefused(view, recorded, live)
  }

  it("refuses a snapshot that predates an earlier refresh whose staged changes garbage collection deleted") {
    val src  = "default.iro_orders"
    val view = "iro_group"
    source(src)
    strict(view, group(src))
    val recorded = meta(view).lastVersion
    batch1(src)
    val staged = pending(view)
    staged should not be empty
    val side = keepSnapshot("side-iro")
    refreshMv(view)
    OpenIvmGarbageCollector.collect(spark, OpenIvmGarbageCollector.prepare(spark))
    staged.foreach(location => withClue(location)(exists(location) shouldBe false))
    batch2(src)
    losePublication(view)
    val live = mvDataVersion(view)

    coldStart(restoreSnapshot(side))
    meta(view).lastVersion shouldBe recorded
    pending(view) shouldBe staged
    assertRefused(view, recorded, live)
  }

  it("refuses a second lost refresh that did not start from the state the first one published") {
    val src  = "default.irp_orders"
    val view = "irp_group"
    source(src)
    strict(view, group(src))
    val recorded = meta(view).lastVersion
    val side     = keepSnapshot("side-irp")
    batch1(src)
    losePublication(view)
    // A property change lost together with the second refresh's publication.
    MvCatalog.updateProperties(spark, meta(view).name, meta(view).properties + ("irp.note" -> "unpublished"))
    batchBetween(src)
    losePublication(view)
    val live = mvDataVersion(view)

    coldStart(restoreSnapshot(side))
    meta(view).lastVersion shouldBe recorded
    assertRefused(view, recorded, live)
  }

  it("refuses a lost refresh when only an overwrite can describe its source commits") {
    val src  = "default.irh_orders"
    val view = "irh_group"
    source(src, "TBLPROPERTIES ('delta.checkpointInterval'='1')")
    strict(view, group(src))
    val recorded = meta(view).lastVersion
    val side     = keepSnapshot("side-irh")
    batch1(src)
    losePublication(view)
    val live = mvDataVersion(view)
    cleanLog(tableLocation(src))

    coldStart(restoreSnapshot(side))
    meta(view).lastVersion shouldBe recorded
    assertRefused(view, recorded, live)
  }
}

class InterceptStrictPresenceRefusalSpec extends InterceptStrictLagSpecBase("intercept-strict-presence") {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf + ("spark.openivm.refresh.distinctPresence.enabled" -> "true")

  it("keeps refusing a lost refresh of a view that keeps state outside its target") {
    val src  = "default.irs_orders"
    val view = "irs_presence"
    source(src)
    strict(view, s"SELECT DISTINCT k FROM $src")
    meta(view).properties.get("_ivm_distinct_presence") shouldBe Some("true")
    val recorded = meta(view).lastVersion
    batch1(src)
    losePublication(view)
    val live = mvDataVersion(view)

    coldStart()
    batch2(src)
    assertRefused(view, recorded, live)
  }
}

class InterceptStrictWitnessRecoverySpec extends InterceptStrictLagSpecBase("intercept-strict-witness") {
  override protected def extraSparkConf: Map[String, String] =
    super.extraSparkConf ++ Map(
      FeatureGate.CatalogBackendKey -> "delta",
      FeatureGate.CatalogPathKey    -> new File(warehouseDir, "catalog").toURI.toString
    )

  it("replays a STRICT refresh that the Delta catalog recorded but whose staging state was lost") {
    val src   = "default.isw_orders"
    val views = Seq("isw_group" -> group(src), "isw_projection" -> s"SELECT id, k, v FROM $src WHERE v > 4")
    source(src)
    views.foreach { case (view, query) => strict(view, query) }
    val recorded = views.map { case (view, _) => view -> meta(view).lastVersion }.toMap
    batch1(src)
    views.foreach { case (view, _) => losePublication(view) }
    val lost = views.map { case (view, _) => view -> commits(view, recorded(view)) }.toMap

    coldStart()
    batch2(src)
    views.foreach { case (view, query) =>
      withClue(s"$view: ") {
        lost(view) should not be empty
        meta(view).lastVersion shouldBe mvDataVersion(view)
        guarded(view) shouldBe "incremental_executed"
        assertMvCorrect(view, query)
        assertReplayed(view, recorded(view), lost(view))
      }
    }

    coldStart()
    batch3(src)
    views.foreach { case (view, query) =>
      withClue(s"$view: ") {
        guarded(view) shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  it("replays two STRICT refreshes that the Delta catalog recorded but whose staging state was lost") {
    val src   = "default.iwt_orders"
    val views = Seq("iwt_group" -> group(src), "iwt_projection" -> s"SELECT id, k, v FROM $src WHERE v > 4")
    source(src)
    views.foreach { case (view, query) => strict(view, query) }
    val recorded = views.map { case (view, _) => view -> meta(view).lastVersion }.toMap
    val side     = keepSnapshot("side-iwt")
    batch1(src)
    views.foreach { case (view, _) => losePublication(view) }
    batchBetween(src)
    views.foreach { case (view, _) => losePublication(view) }
    val lost = views.map { case (view, _) => view -> commits(view, recorded(view)) }.toMap

    coldStart(restoreSnapshot(side))
    batch2(src)
    views.foreach { case (view, query) =>
      withClue(s"$view: ") {
        meta(view).lastVersion shouldBe mvDataVersion(view)
        guarded(view) shouldBe "incremental_executed"
        assertMvCorrect(view, query)
        assertChainReplayed(view, recorded(view), lost(view))
      }
    }

    coldStart()
    batch3(src)
    views.foreach { case (view, query) =>
      withClue(s"$view: ") {
        guarded(view) shouldBe "incremental_executed"
        assertMvCorrect(view, query)
      }
    }
  }

  it("refuses a witnessed STRICT refresh when the view's consumed records differ from those it started from") {
    val src  = "default.iwc_orders"
    val view = "iwc_group"
    source(src)
    strict(view, group(src))
    batch1(src)
    losePublication(view)

    coldStart()
    val live = mvDataVersion(view)
    meta(view).lastVersion shouldBe live
    SourceChangeLedger.reconcile(spark, meta(view).sourceTables)
    val unconsumed = pending(view)
    unconsumed should not be empty
    StagingCatalog.markConsumed(spark, key(view), unconsumed.take(1))
    assertRefused(view, live, live)
  }
}
