package org.openivm.spark.common.rocksdb

import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.delta.actions.CommitInfo
import org.openivm.spark.commands.{CommandConcurrencyInjection, SourceRebinding}
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  DeltaCommitClassifier,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  RefreshPolicy
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.{File, IOException}
import java.net.URI
import java.nio.file.Files
import java.util.UUID

abstract class StrictRefreshLagSpecBase(slug: String) extends IvmParitySpecBase(slug) with CdfMode {
  // `RefreshCommitEvidence.UnmarkedKey`: these views recover a lost refresh by restoring it, as they do the commits of
  // a release before #389, which marked no write final. A refresh that marks one is published instead (see `publishes
  // a STRICT refresh whose ...`).
  protected val unmarkedRefreshes = "spark.openivm.test.unmarkedRefreshes"

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                   -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey          -> "false",
    FeatureGate.StrictRepairEnabledKey            -> "false",
    unmarkedRefreshes                             -> "true",
    "spark.sql.catalogImplementation"             -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true"
  )

  private val tagKey = "spark.databricks.delta.commitInfo.userMetadata"

  protected def meta(view: String) = MvCatalog.lookup(spark, TableIdentifier(view)).get

  // The view's live CDF cursors.
  protected def cursors(view: String): Map[String, Long] = {
    val recorded = meta(view)
    val name     = recorded.name.database.fold(recorded.name.table)(db => s"$db.${recorded.name.table}")
    CdfWatermarkCatalog.getAll(spark, name, recorded.sourceTables)
  }

  protected def strict(view: String, query: String, layout: String = ""): Unit =
    sql(s"CREATE MATERIALIZED VIEW $view $layout REFRESH POLICY INCREMENTAL STRICT AS $query").collect()

  // Creates `src` holding (1, 10) and an INCREMENTAL STRICT per-id total over it for each of `views`.
  protected def totals(src: String, views: Seq[String], layout: String = ""): String = {
    val body = s"SELECT id, SUM(v) AS total FROM $src GROUP BY id"
    sql(s"CREATE TABLE $src(id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10)")
    views.foreach(strict(_, body, layout))
    body
  }

  private def localDir(location: String): File =
    if (location.startsWith("file:")) new File(new URI(location)) else new File(location)

  private def logDir(location: String): File = new File(localDir(location), "_delta_log")

  protected def tableLog(table: String): File = {
    val id = spark.sessionState.sqlParser.parseTableIdentifier(table)
    new File(new File(spark.sessionState.catalog.getTableMetadata(id).location), "_delta_log")
  }

  private def commitVersion(file: File): Option[Long] = {
    val digits = file.getName.stripPrefix(".").takeWhile(_.isDigit)
    if (digits.length == 20) Some(digits.toLong) else None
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

  // A new application with an empty local root restores the last committed snapshot. `stopped` edits a target's
  // files while no application holds them.
  protected def coldStart(stopped: => Unit = ()): Unit = {
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    stopped
    DeltaLog.clearCache()
    deleteDir(new File(warehouseDir, "_openivm"))
    startSpark(extraSparkConf)
  }

  // As `coldStart`, but every publication fails until the application has stopped, as when its driver dies, so its
  // end publishes nothing either. The reset in `coldStart` disarms the failure before the next application starts.
  protected def crashStart(): Unit = {
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw new IOException("injected driver loss"))
    try coldStart()
    finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
  }

  // R1 commits and loses its state publication. After a restart, R2 restores the recorded version, replays and loses
  // its publication too, so each view's target holds R1's commits, R2's RESTORE and R2's replay.
  protected def loseTwice(src: String, views: Seq[String]): Unit = {
    sql(s"INSERT INTO $src VALUES (2, 20), (1, 5)")
    views.foreach(losePublication)
    coldStart()
    sql(s"INSERT INTO $src VALUES (2, 3), (3, 30)")
    views.foreach(losePublication)
  }

  protected def commits(view: String, after: Long): Seq[(String, String)] =
    DeltaLog
      .forTable(spark, meta(view).location)
      .getChanges(after + 1L, failOnDataLoss = true)
      .flatMap(_._2.collect { case info: CommitInfo => info.operation -> info.userMetadata.orNull })
      .toVector

  // Version of the first RESTORE after `after`.
  protected def restoreVersion(view: String, after: Long): Long = {
    val index = commits(view, after).indexWhere(_._1 == "RESTORE")
    index should be >= 0
    after + 1L + index
  }

  protected def evidence(tag: String): (String, Map[String, String]) = {
    val parts = tag.split(';')
    parts.head -> parts.drop(1).map(part => part.takeWhile(_ != '=') -> part.dropWhile(_ != '=').drop(1)).toMap
  }

  // Duplicates the target's rows in a commit that no refresh wrote, tagged as `tag`.
  protected def foreignWrite(location: String, tag: String): Unit = {
    val previous = spark.conf.getOption(tagKey)
    spark.conf.set(tagKey, tag)
    try spark.sql(s"INSERT INTO delta.`$location` SELECT * FROM delta.`$location`").collect()
    finally previous.fold(spark.conf.unset(tagKey))(spark.conf.set(tagKey, _))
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
  }

  // Moves the commit at `later` in front of the commit at `earlier`.
  protected def swap(location: String, earlier: Long, later: Long): Unit = {
    val dir = logDir(location)
    dir.listFiles().filter(_.getName.endsWith(".crc")).foreach(file => file.delete() shouldBe true)
    def json(version: Long) = new File(dir, f"$version%020d.json")
    val parked              = new File(dir, "parked.tmp")
    json(earlier).renameTo(parked) shouldBe true
    json(later).renameTo(json(earlier)) shouldBe true
    parked.renameTo(json(later)) shouldBe true
  }

  // Moves the commit at `from` to directly after the commit at `after`, keeping the order of the commits between.
  protected def interleave(location: String, after: Long, from: Long): Unit =
    (from to after + 2L by -1L).foreach(version => swap(location, version - 1L, version))

  // Removes the commits before the head's checkpoint, as log cleanup does.
  protected def cleanLog(location: String): Unit = {
    val head = DeltaLog.forTable(spark, location).update().version
    logDir(location).listFiles().exists(_.getName.startsWith(f"$head%020d.checkpoint")) shouldBe true
    logDir(location).listFiles().foreach { file =>
      if (file.getName.endsWith(".json") && commitVersion(file).exists(_ < head)) file.delete() shouldBe true
    }
  }

  // Removes one commit from the log. The head's checkpoint still lets readers load the current snapshot.
  protected def removeCommit(location: String, version: Long): Unit = {
    val dir = logDir(location)
    dir.listFiles().filter(_.getName.endsWith(".crc")).foreach(file => file.delete() shouldBe true)
    new File(dir, f"$version%020d.json").delete() shouldBe true
  }

  // Deletes the data files of the recorded version that the head no longer uses, as VACUUM does.
  protected def vacuum(location: String, recorded: Long): Unit = {
    val log     = DeltaLog.forTable(spark, location)
    val live    = log.update().allFiles.collect().map(_.path).toSet
    val retired = log.getSnapshotAt(recorded).allFiles.collect().map(_.path).filterNot(live)
    retired should not be empty
    retired.foreach(path => new File(localDir(location), path).delete() shouldBe true)
  }

  // Rows, version and progress of a target that a refused refresh must leave untouched.
  protected def assertRefused(view: String, recorded: Long, live: Long): Unit =
    assertUnchangedAfter(view, recorded, live) {
      intercept[IllegalStateException](refreshMv(view)).getMessage should include("state_lag")
    }

  protected def assertUnchangedAfter(view: String, recorded: Long, live: Long)(refusal: => Unit): Unit = {
    val before = meta(view)
    val read   = cursors(view)
    val rows   = spark.read.format("delta").load(before.location).collect().toSeq
    refusal
    mvDataVersion(view) shouldBe live
    meta(view).lastVersion shouldBe recorded
    meta(view).changeWatermarks shouldBe before.changeWatermarks
    cursors(view) shouldBe read
    spark.read.format("delta").load(before.location).collect().toSeq should contain theSameElementsAs rows
  }
}

class StrictRefreshAliasRecoverySpec extends StrictRefreshLagSpecBase("strict-refresh-alias") {
  override protected def extraSparkConf: Map[String, String] = super.extraSparkConf + SourceRebinding.logStore

  it("restores a refresh whose publication was lost with clocked aliases read at one version while a commit lands") {
    val shared = new File(warehouseDir, "sra_shared").getAbsolutePath
    val staged = new File(warehouseDir, "sra_staged").getAbsolutePath
    val view   = "sra_clocked"
    val names  = Seq("default.sra_src", "default.sra_alias")
    val query  = names.map(n => s"SELECT id FROM $n WHERE d <= current_date()").mkString(" UNION ALL ")
    sql(s"CREATE TABLE sra_src (id INT, d DATE) USING DELTA LOCATION '$shared'")
    spark.sql(s"CREATE TABLE sra_alias USING DELTA LOCATION '$shared'")
    sql("INSERT INTO sra_src VALUES (0, DATE '2020-01-01')")
    strict(view, query)
    val recorded = meta(view).lastVersion
    sql("INSERT INTO sra_src VALUES (1, DATE '2020-01-01')")
    losePublication(view)
    val live = mvDataVersion(view)
    live should be > recorded
    coldStart()

    val cut  = DeltaCommitClassifier.latestVersion(spark, shared)
    val late = cut + 1L
    SourceRebinding.copyTable(shared, staged)
    sql(s"INSERT INTO delta.`$staged` VALUES (2, DATE '2020-01-01')")
    // The refresh looks at the shared log once after its locks, so both aliases read that look's version, the
    // RESTORE after the cut replays to it, and the commit landing after it waits for the next refresh.
    CommandConcurrencyInjection.withBeforeRefreshApply(
      SourceRebinding.onNextListing(shared)(SourceRebinding.publishCommit(staged, shared, late))
    )(refreshMv(view))
    SourceRebinding.disarm() shouldBe true
    DeltaCommitClassifier.latestVersion(spark, shared) shouldBe late
    commits(view, live).head._1 shouldBe "RESTORE"
    meta(view).lastVersion shouldBe mvDataVersion(view)
    cursors(view) shouldBe names.map(_ -> cut).toMap
    val atCut = s"SELECT id FROM delta.`$shared` VERSION AS OF $cut WHERE d <= current_date()"
    assertMvCorrect(view, s"$atCut UNION ALL $atCut")

    refreshMv(view)
    cursors(view) shouldBe names.map(_ -> late).toMap
    assertMvCorrect(view, query)
  }
}

class StrictRefreshLagRecoverySpec extends StrictRefreshLagSpecBase("strict-refresh-lag") {
  it("publishes a STRICT refresh whose state publication was lost instead of restoring it") {
    val src  = "default.srp_orders"
    val view = "srp_totals"
    val body = s"SELECT id, SUM(v) AS total FROM $src GROUP BY id"
    sql(s"CREATE TABLE $src(id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10)")
    strict(view, body)
    val recorded = meta(view).lastVersion
    sql(s"INSERT INTO $src VALUES (2, 20), (1, 5)")
    val firstEnd = DeltaTableVersion.latestOption(spark, src).get
    spark.conf.set(unmarkedRefreshes, "false")
    losePublication(view)
    mvDataVersion(view) shouldBe recorded + 1

    coldStart()
    meta(view).lastVersion shouldBe recorded
    sql(s"INSERT INTO $src VALUES (2, 3), (3, 30)")
    refreshMv(view)
    assertMvCorrect(view, body)
    meta(view).lastVersion shouldBe mvDataVersion(view)
    // A reader of the lost commit only moves on to newer rows: the next refresh published that commit as it is,
    // under a later writer lease than the one its final mark names, then applied the later batch from it.
    val written = commits(view, recorded)
    written.map(_._1) shouldBe Seq("MERGE", "MERGE")
    val lost = evidence(written.head._2)._2
    lost.get("x") shouldBe Some(firstEnd.toString)
    lost.contains(DeltaCommitClassifier.FinalCommitField) shouldBe true
    lost.contains(DeltaCommitClassifier.WriterTokenField) shouldBe true
    evidence(written(1)._2)._2("b") should not be lost("b")

    coldStart()
    sql(s"DELETE FROM $src WHERE id = 3")
    refreshMv(view)
    assertMvCorrect(view, body)
  }

  it("replays a STRICT refresh whose state publication was lost without recomputing the view") {
    val src  = "default.srl_orders"
    val view = "srl_totals"
    val body = s"SELECT id, SUM(v) AS total FROM $src GROUP BY id"
    sql(s"CREATE TABLE $src(id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10)")
    strict(view, body)
    val recorded = meta(view).lastVersion
    sql(s"INSERT INTO $src VALUES (2, 20), (1, 5)")
    val firstEnd = DeltaTableVersion.latestOption(spark, src).get
    losePublication(view)
    val live = mvDataVersion(view)
    live shouldBe recorded + 1

    coldStart()
    meta(view).lastVersion shouldBe recorded
    sql(s"INSERT INTO $src VALUES (2, 3), (3, 30)")
    refreshMv(view)
    assertMvCorrect(view, body)
    meta(view).refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
    meta(view).lastVersion shouldBe mvDataVersion(view)
    val written = commits(view, recorded)
    written.map(_._1) shouldBe Seq("MERGE", "RESTORE", "MERGE")
    val tags = written.map(commit => evidence(commit._2))
    tags.map(_._1).distinct shouldBe Seq("openivm.refresh.v2")
    tags.map(_._2("b")).distinct should have size 1
    tags.map(_._2.get("x")) shouldBe
      Seq(Some(firstEnd.toString), None, Some(DeltaTableVersion.latestOption(spark, src).get.toString))

    coldStart()
    meta(view).lastVersion shouldBe mvDataVersion(view)
    sql(s"DELETE FROM $src WHERE id = 3")
    refreshMv(view)
    assertMvCorrect(view, body)
  }

  it("recovers each STRICT refresh shape after its publication was lost") {
    val src = "default.srs_src"
    val dim = "default.srs_dim"
    sql(s"CREATE TABLE $src(id INT, g INT, v INT) USING DELTA")
    sql(s"CREATE TABLE $dim(g INT, w INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 1, 10), (2, 1, 20), (3, 2, 30), (4, 3, 40)")
    sql(s"INSERT INTO $dim VALUES (1, 100), (2, 200), (3, 300)")
    val views = Seq(
      "srs_agg"    -> s"SELECT g, SUM(v) AS s, COUNT(*) AS c FROM $src GROUP BY g",
      "srs_minmax" -> s"SELECT g, MIN(v) AS mn, MAX(v) AS mx FROM $src GROUP BY g",
      "srs_window" -> s"SELECT id, g, v, SUM(v) OVER (PARTITION BY g ORDER BY id) AS rs FROM $src",
      "srs_dist"   -> s"SELECT DISTINCT g FROM $src",
      "srs_join"   -> s"SELECT a.id, a.v, b.w FROM $src a JOIN $dim b ON a.g = b.g",
      "srs_ljoin"  -> s"SELECT a.id, b.w FROM $src a LEFT JOIN $dim b ON a.g = b.g",
      "srs_proj"   -> s"SELECT id, v * 2 AS v2 FROM $src WHERE v > 0",
      "srs_scalar" -> s"SELECT SUM(v) AS s, COUNT(*) AS c FROM $src"
    )
    views.foreach { case (view, query) => strict(view, query) }
    sql(s"INSERT INTO $src VALUES (5, 2, 50), (6, 4, 60)")
    sql(s"UPDATE $src SET v = 25 WHERE id = 2")
    sql(s"DELETE FROM $src WHERE id = 3")
    sql(s"INSERT INTO $dim VALUES (4, 400)")
    views.foreach { case (view, _) => losePublication(view) }

    coldStart()
    sql(s"INSERT INTO $src VALUES (7, 1, 70)")
    views.foreach { case (view, query) =>
      withClue(s"$view: ") {
        refreshMv(view)
        assertMvCorrect(view, query)
        meta(view).lastVersion shouldBe mvDataVersion(view)
      }
    }
  }

  it("recovers through every commit of two refreshes whose state publications were lost") {
    val src      = "default.srd_orders"
    val view     = "srd_totals"
    val body     = totals(src, Seq(view))
    val recorded = meta(view).lastVersion
    loseTwice(src, Seq(view))
    val lost = commits(view, recorded)
    lost.count(_._1 == "RESTORE") shouldBe 1
    lost.last._1 should not be "RESTORE"

    coldStart()
    meta(view).lastVersion shouldBe recorded
    sql(s"INSERT INTO $src VALUES (3, 1)")
    refreshMv(view)
    assertMvCorrect(view, body)
    meta(view).refreshPolicy shouldBe RefreshPolicy.IncrementalStrict
    meta(view).lastVersion shouldBe mvDataVersion(view)
    val written = commits(view, recorded)
    written.take(lost.size) shouldBe lost
    written(lost.size)._1 shouldBe "RESTORE"
    written.drop(lost.size + 1) should not be empty
    written.drop(lost.size + 1).map(_._1) should not contain "RESTORE"
    val tags = written.map(commit => evidence(commit._2))
    tags.map(_._1).forall(DeltaCommitClassifier.refreshTagged) shouldBe true
    tags.map(_._2("b")).distinct should have size 1
    written.zip(tags).foreach { case ((operation, _), (_, fields)) =>
      withClue(s"$operation: ")(fields.contains("x") shouldBe (operation != "RESTORE"))
    }

    coldStart()
    meta(view).lastVersion shouldBe mvDataVersion(view)
    sql(s"DELETE FROM $src WHERE id = 3")
    refreshMv(view)
    assertMvCorrect(view, body)
  }

  it("replays two refreshes of one application whose state publications were both lost") {
    val src = "default.srt_orders"
    val views = Seq(
      "srt_totals" -> s"SELECT id, SUM(v) AS total FROM $src GROUP BY id",
      "srt_ranges" -> s"SELECT id, MIN(v) AS lo, MAX(v) AS hi FROM $src GROUP BY id"
    )
    sql(s"CREATE TABLE $src(id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 20)")
    views.foreach { case (view, query) => strict(view, query) }
    val recorded = views.map { case (view, _) => view -> meta(view).lastVersion }.toMap
    sql(s"INSERT INTO $src VALUES (3, 30), (1, 5)")
    views.foreach { case (view, _) => losePublication(view) }
    // The second refresh of each view starts from the state the first one published only locally.
    sql(s"DELETE FROM $src WHERE id = 2")
    sql(s"UPDATE $src SET v = v + 1 WHERE id = 3")
    views.foreach { case (view, _) => losePublication(view) }
    val lost = views.map { case (view, _) => view -> commits(view, recorded(view)) }.toMap

    coldStart()
    sql(s"INSERT INTO $src VALUES (4, 40)")
    views.foreach { case (view, query) =>
      withClue(s"$view: ") {
        meta(view).lastVersion shouldBe recorded(view)
        lost(view).map(commit => evidence(commit._2)._2("b")).distinct should have size 2
        refreshMv(view)
        assertMvCorrect(view, query)
        meta(view).lastVersion shouldBe mvDataVersion(view)
        val written = commits(view, recorded(view))
        written.take(lost(view).size) shouldBe lost(view)
        written(lost(view).size)._1 shouldBe "RESTORE"
        written.drop(lost(view).size + 1).map(_._1) should not contain "RESTORE"
      }
    }

    coldStart()
    sql(s"DELETE FROM $src WHERE id = 1")
    views.foreach { case (view, query) =>
      withClue(s"$view: ") {
        meta(view).lastVersion shouldBe mvDataVersion(view)
        refreshMv(view)
        assertMvCorrect(view, query)
      }
    }
  }

  it("replays the lost refreshes of an upstream and its consumer once the upstream acknowledges its target") {
    val src    = "default.src_orders"
    val parent = "src_totals"
    val child  = "src_large"
    val body   = totals(src, Seq(parent))
    val large  = s"SELECT id, total FROM $parent WHERE total > 10"
    strict(child, large)
    val recorded = Seq(parent, child).map(view => view -> meta(view).lastVersion).toMap
    sql(s"INSERT INTO $src VALUES (2, 20), (1, 5)")
    Seq(parent, child).foreach(losePublication)
    sql(s"INSERT INTO $src VALUES (3, 30), (2, -15)")
    Seq(parent, child).foreach(losePublication)
    val live = Seq(parent, child).map(view => view -> mvDataVersion(view)).toMap

    coldStart()
    sql(s"INSERT INTO $src VALUES (4, 40)")
    assertUnchangedAfter(child, recorded(child), live(child)) {
      intercept[IllegalStateException](refreshMv(child)).getMessage should include("does not acknowledge")
    }
    refreshMv(parent)
    assertMvCorrect(parent, body)
    refreshMv(child)
    assertMvCorrect(child, s"SELECT id, total FROM ($body) t WHERE total > 10")
    Seq(parent, child).foreach { view =>
      withClue(s"$view: ") {
        meta(view).lastVersion shouldBe mvDataVersion(view)
        commits(view, live(view)).headOption.map(_._1) shouldBe Some("RESTORE")
      }
    }

    coldStart()
    sql(s"DELETE FROM $src WHERE id = 1")
    refreshMv(parent)
    refreshMv(child)
    assertMvCorrect(parent, body)
    assertMvCorrect(child, s"SELECT id, total FROM ($body) t WHERE total > 10")
  }
}

class StrictRefreshLagRefusalSpec extends StrictRefreshLagSpecBase("strict-refresh-refusal") {
  it("refuses to undo a foreign commit after a lost publication, whatever it is tagged") {
    val src = "default.srf_input"
    sql(s"CREATE TABLE $src(k INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 1)")
    val tags  = Seq("", "openivm.refresh.v1", s"openivm.refresh.v2;b=${"0" * 64}")
    val views = tags.indices.map(i => s"srf_totals_$i")
    views.foreach(view => strict(view, s"SELECT k, SUM(v) AS total FROM $src GROUP BY k"))
    val recorded = views.map(view => view -> meta(view).lastVersion).toMap
    sql(s"INSERT INTO $src VALUES (2, 2)")
    views.foreach(losePublication)
    views.zip(tags).foreach { case (view, tag) => foreignWrite(meta(view).location, tag) }
    val live = views.map(view => view -> mvDataVersion(view)).toMap

    coldStart()
    views.foreach(view => withClue(s"$view: ")(assertRefused(view, recorded(view), live(view))))
  }

  it("refuses a foreign commit between the restore and the replay of a lost refresh") {
    val src  = "default.sri_orders"
    val view = "sri_totals"
    totals(src, Seq(view))
    val recorded = meta(view).lastVersion
    loseTwice(src, Seq(view))
    val location = meta(view).location
    val restored = restoreVersion(view, recorded)
    foreignWrite(location, "")
    val live = mvDataVersion(view)
    live should be > restored + 1L

    coldStart(interleave(location, restored, live))
    val operations = commits(view, recorded).map(_._1)
    operations(operations.indexOf("RESTORE") + 1) shouldBe "WRITE"
    operations.last should not be "WRITE"
    assertRefused(view, recorded, live)
  }

  it("refuses a second lost refresh that did not start from the state the first one published") {
    val src  = "default.srm_orders"
    val view = "srm_totals"
    totals(src, Seq(view))
    val recorded = meta(view).lastVersion
    sql(s"INSERT INTO $src VALUES (2, 20)")
    losePublication(view)
    // State the first refresh's commits do not describe, also never published.
    OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(() => throw new IOException("injected"))
    try MvCatalog.updateProperties(spark, TableIdentifier(view), meta(view).properties + ("srm.unpublished" -> "true"))
    finally OpenIvmStateSync.setBeforeSnapshotCommitHookForTesting(null)
    sql(s"INSERT INTO $src VALUES (1, 5)")
    losePublication(view)
    val live = mvDataVersion(view)
    live shouldBe recorded + 2

    coldStart()
    meta(view).properties.get("srm.unpublished") shouldBe None
    assertRefused(view, recorded, live)
  }

  it("refuses a foreign commit between two lost refreshes") {
    val src  = "default.srb_orders"
    val view = "srb_totals"
    totals(src, Seq(view))
    val recorded = meta(view).lastVersion
    sql(s"INSERT INTO $src VALUES (2, 20)")
    losePublication(view)
    sql(s"INSERT INTO $src VALUES (1, 5)")
    losePublication(view)
    val location = meta(view).location
    foreignWrite(location, "")
    val live = mvDataVersion(view)
    live shouldBe recorded + 3

    coldStart(interleave(location, recorded + 1L, live))
    commits(view, recorded).map(_._1) shouldBe Seq("MERGE", "WRITE", "MERGE")
    assertRefused(view, recorded, live)
  }

  it("refuses a lost refresh whose history or retired files are gone") {
    val cleaned  = "srh_cleaned"
    val vacuumed = "srh_vacuumed"
    totals("default.srh_cleaned_src", Seq(cleaned), "USING DELTA TBLPROPERTIES ('delta.checkpointInterval'='1')")
    totals("default.srh_vacuumed_src", Seq(vacuumed))
    val recorded = Seq(cleaned, vacuumed).map(view => view -> meta(view).lastVersion).toMap
    loseTwice("default.srh_cleaned_src", Seq(cleaned))
    sql("INSERT INTO default.srh_vacuumed_src VALUES (1, 5)")
    losePublication(vacuumed)
    cleanLog(meta(cleaned).location)
    vacuum(meta(vacuumed).location, recorded(vacuumed))
    val live = Seq(cleaned, vacuumed).map(view => view -> mvDataVersion(view)).toMap

    coldStart()
    Seq(cleaned, vacuumed).foreach(view => withClue(s"$view: ")(assertRefused(view, recorded(view), live(view))))
  }

  it("refuses when the target moves after its history was proven and before the restore") {
    val src  = "default.srr_orders"
    val view = "srr_totals"
    sql(s"CREATE TABLE $src(id INT, v INT) USING DELTA")
    sql(s"INSERT INTO $src VALUES (1, 10), (2, 20)")
    strict(view, s"SELECT id, SUM(v) AS total FROM $src GROUP BY id")
    val recorded = meta(view).lastVersion
    sql(s"INSERT INTO $src VALUES (1, 5)")
    losePublication(view)
    val live = mvDataVersion(view)

    coldStart()
    val location = meta(view).location
    val rows     = spark.read.format("delta").load(location).count()
    val error = intercept[IllegalStateException] {
      CommandConcurrencyInjection.withBeforeUnacknowledgedRestore(foreignCommit(location))(refreshMv(view))
    }
    error.getMessage should include("state_lag")
    mvDataVersion(view) shouldBe live + 1
    commits(view, live).map(_._1) shouldBe Seq("Manual Update")
    spark.read.format("delta").load(location).count() should be > rows
    meta(view).lastVersion shouldBe recorded
  }

  it("refuses to restore a lost refresh whose stated source interval has no acknowledged cursor") {
    val src  = "default.sru_bare_src"
    val view = "sru_uncursored"
    totals(src, Seq(view))
    // A published state that records no CDF cursor for its source, as a view created before CDF mode has.
    val created = meta(view)
    MvCatalog.upsert(
      spark,
      created.copy(properties = created.properties.filterNot(_._1.startsWith(MvMetadata.WatermarkKeyPrefix)))
    )
    OpenIvmStateSync.backupNow(spark)
    meta(view).changeWatermarks shouldBe empty
    cursors(view) shouldBe empty
    val recorded = meta(view).lastVersion
    sql(s"INSERT INTO $src VALUES (2, 20), (1, 5)")
    // Without a cursor only a strict repair refreshes the view, and its recompute states the source interval it read.
    spark.conf.set(FeatureGate.StrictRepairEnabledKey, "true")
    losePublication(view)
    val stated = commits(view, recorded).flatMap(commit => evidence(commit._2)._2.get("x"))
    stated.exists(_.nonEmpty) shouldBe true
    val live = mvDataVersion(view)

    coldStart()
    spark.conf.set(FeatureGate.StrictRepairEnabledKey, "true")
    assertRefused(view, recorded, live)
  }

  it("declines to restore while a source version cannot be read, then recovers once it can") {
    val src      = "default.sru_unreadable_src"
    val view     = "sru_unreadable"
    val body     = totals(src, Seq(view))
    val recorded = meta(view).lastVersion
    sql(s"INSERT INTO $src VALUES (2, 20), (1, 5)")
    losePublication(view)
    val live   = mvDataVersion(view)
    val log    = tableLog(src)
    val parked = new File(log.getParentFile, "_delta_log.parked")

    coldStart(log.renameTo(parked) shouldBe true)
    // Without its source the refresh cannot read its definition either, so Delta's error refuses it.
    assertUnchangedAfter(view, recorded, live) {
      intercept[Exception](refreshMv(view)).getMessage should include("sru_unreadable_src")
    }

    parked.renameTo(log) shouldBe true
    DeltaLog.clearCache()
    spark.catalog.refreshTable(src)
    refreshMv(view)
    assertMvCorrect(view, body)
    meta(view).lastVersion shouldBe mvDataVersion(view)
  }
}
