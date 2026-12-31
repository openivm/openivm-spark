package org.openivm.spark.streaming

import org.apache.hadoop.fs.{LocalFileSystem, Path}
import org.apache.spark.sql.AnalysisException
import org.openivm.spark.common.{FeatureGate, MvCatalog, StagingCatalog, StagingDelta, StreamingDependencyCatalog}
import org.openivm.spark.parity.base.{InterceptMode, IvmParitySpecBase}

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import java.io.{File, IOException}
import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.util.concurrent.atomic.AtomicBoolean

object StreamingDropTestFs {
  @volatile private[streaming] var cut: Option[(Path => Boolean, Boolean)] = None
  @volatile private[streaming] var rejectRename: Option[Path]              = None
}

class StreamingDropTestFs extends LocalFileSystem {
  override def rename(from: Path, to: Path): Boolean =
    !StreamingDropTestFs.rejectRename.contains(from) && super.rename(from, to)

  override def delete(path: Path, recursive: Boolean): Boolean = StreamingDropTestFs.cut match {
    case Some((matches, after)) if matches(path) =>
      if (after) super.delete(path, recursive)
      if (path.getName.startsWith("_openivm-streaming-retire-") && !after) false
      else throw new IOException(s"Interrupted test DROP at $path")
    case _ => super.delete(path, recursive)
  }
}

abstract class StreamingDropRecoveryCases(prefix: String, sync: Boolean)
    extends IvmParitySpecBase(prefix)
    with InterceptMode {
  private val archive = FeatureGate.StreamingCheckpointArchiveUriKey

  override protected def extraSparkConf: Map[String, String] = Map(
    archive                                              -> new File(warehouseDir, "archive").toURI.toString,
    StreamingTableMetadata.ManifestReadRetryTimeoutMsKey -> "500",
    "spark.hadoop.fs.file.impl"                          -> classOf[StreamingDropTestFs].getName,
    "spark.hadoop.fs.file.impl.disable.cache"            -> "true"
  ) ++ (if (sync)
          Map(
            FeatureGate.StateSyncUriKey          -> new File(warehouseDir, "remote").toURI.toString,
            FeatureGate.StateSyncAsyncEnabledKey -> "false"
          )
        else Map.empty[String, String])

  private def target(name: String) =
    StreamingTableMetadata.resolveDeltaTarget(spark, Seq(name), requireTableIdMarker = true)

  private def materializedTarget(name: String): StreamingTableCascadeTarget = {
    val ident = spark.sessionState.sqlParser.parseTableIdentifier(name)
    val meta  = MvCatalog.lookup(spark, ident).getOrElse(fail(s"Missing materialized view $name"))
    StreamingTableManager.resolveMaterializedCascadePlan(spark, meta).root
  }

  private def start(name: String, source: String, external: Boolean = false) = {
    val location = if (external) s"LOCATION '${new File(warehouseDir, s"${name}_data").toURI}'" else ""
    val id = sql(s"CREATE STREAMING TABLE $name $location AS SELECT id FROM STREAM $source")
      .head()
      .getAs[String]("query_id")
    val writer = Option(spark.streams.get(id)).getOrElse(fail("No streaming writer"))
    writer.processAllAvailable()
    writer
  }

  private def root(name: String) = {
    sql(s"CREATE TABLE ${name}_src USING DELTA AS SELECT 1 AS id").collect()
    start(name, s"${name}_src")
  }

  private def drop(name: String, ifExists: Boolean = false) =
    sql(s"DROP STREAMING TABLE ${if (ifExists) "IF EXISTS " else ""}$name").head().getAs[String]("status")

  private def interrupt(name: String, after: Boolean = false)(matches: String => Boolean): Unit = {
    val armed = new AtomicBoolean(true)
    StreamingDropTestFs.cut = Some(((path: Path) => matches(path.toUri.getPath) && armed.getAndSet(false)) -> after)
    try {
      intercept[Exception](drop(name))
      armed.get() shouldBe false
    } finally StreamingDropTestFs.cut = None
  }

  private def archives(t: StreamingTableTarget) = {
    val dir = StreamingTableMetadata.archivePath(spark, t, spark.conf.get(archive))
    val fs  = dir.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(dir)) Set.empty[String]
    else fs.listStatus(dir).iterator.map(_.getPath.getName).filter(_.startsWith("_openivm-checkpoint-")).toSet
  }

  private def pendingDelta(reader: String): Path = {
    val id   = spark.sessionState.sqlParser.parseTableIdentifier(reader)
    val meta = MvCatalog.lookup(spark, id).getOrElse(fail(s"Missing reader $reader"))
    val rows = StagingCatalog.collectFor(spark, reader, meta.sourceTables, meta.sourceWatermarks)
    rows should have size 1
    // An append-only projection publishes the inserted rows without a signed multiplicity column.
    Set(StagingDelta.OpTypes.Insert, StagingDelta.OpTypes.MvViewDelta) should contain(rows.head.opType)
    val delta = new Path(rows.head.stagingPath)
    delta.getFileSystem(spark.sessionState.newHadoopConf()).exists(delta) shouldBe true
    spark.read.format("delta").load(rows.head.stagingPath).select("id").collect().map(_.getInt(0)).toSeq shouldBe Seq(2)
    delta
  }

  private def removing(t: StreamingTableTarget)(path: String): Boolean = {
    val data = new Path(t.dataPath).toUri.getPath
    path == data || path.startsWith(new Path(data).getParent.toString + "/_openivm-streaming-retire-")
  }

  private def gone(t: StreamingTableTarget): Unit = {
    spark.catalog.tableExists(t.sqlIdentifier) shouldBe false
    val path = new Path(t.dataPath)
    path.getFileSystem(spark.sessionState.newHadoopConf()).exists(path) shouldBe false
    StreamingDependencyCatalog.lookup(spark, t.identity) shouldBe empty
    archives(t) should have size 1
    drop(t.name.last, ifExists = true) shouldBe "not_found"
  }

  it("finishes external child cleanup after catalog unlink and allows exactly one new generation") {
    val p = s"${prefix}_unlink"
    val c = s"${p}_c"
    root(p).stop()
    start(c, p, external = true).stop()
    val old = target(c)
    interrupt(c)(removing(old))
    spark.catalog.tableExists(c) shouldBe false
    archives(old) should have size 1
    intercept[AnalysisException](start(c, p, external = true)).getMessage should include("retry DROP")
    drop(c, ifExists = true) shouldBe "dropped"
    gone(old)
    start(c, p, external = true).stop()
    target(c).deltaTableId should not be old.deltaTableId
    assertMvCorrect(c, "SELECT 1 AS id")
    drop(p) shouldBe "dropped"
    spark.catalog.tableExists(c) shouldBe false
    archives(old) should have size 2
  }

  it("retries a managed DROP after the checkpoint moved but DROP TABLE failed") {
    val name = s"${prefix}_catalog"
    root(name).stop()
    val old = target(name)
    interrupt(name)(_ == new Path(old.dataPath).toUri.getPath)
    target(name) shouldBe old
    val moved = archives(old)
    moved should have size 1
    assertMvCorrect(name, "SELECT 1 AS id")
    drop(name) shouldBe "dropped"
    gone(old)
    archives(old) shouldBe moved
  }

  it("resumes an archived generation only from its original archive root") {
    val name = s"${prefix}_rename"
    root(name).stop()
    val old = target(name)
    StreamingTableMetadata.archiveCheckpoint(spark, old, StreamingArchiveContext("drop", "cut", old.identity))
    val original = spark.conf.get(archive)
    spark.conf.set(archive, new File(warehouseDir, "other").toURI.toString)
    try {
      intercept[AnalysisException](drop(name, ifExists = true))
      target(name) shouldBe old
    } finally spark.conf.set(archive, original)
    drop(name, ifExists = true) shouldBe "dropped"
    gone(old)
  }

  if (!sync) {
    it("retries the failed archive rename of a pristine table without adopting it as a first CREATE") {
      val name = s"${prefix}_empty"
      sql(s"CREATE TABLE ${name}_src (id INT) USING DELTA").collect()
      start(name, s"${name}_src").stop()
      val old = target(name)
      StreamingDropTestFs.rejectRename = Some(new Path(old.checkpointLocation))
      try intercept[AnalysisException](drop(name)).getMessage should include("Failed to archive")
      finally StreamingDropTestFs.rejectRename = None
      archives(old) shouldBe empty
      val eventPath = new Path(old.checkpointLocation, StreamingTableMetadata.ArchiveEventFile)
      val fs        = eventPath.getFileSystem(spark.sessionState.newHadoopConf())
      val legacy    = new ObjectMapper().readTree(fs.open(eventPath)).asInstanceOf[ObjectNode]
      legacy.remove("dropReceipt")
      val output = fs.create(eventPath, true)
      try output.write(new ObjectMapper().writeValueAsBytes(legacy))
      finally output.close()
      intercept[AnalysisException](start(name, s"${name}_src")).getMessage should include("retry DROP")
      drop(name) shouldBe "dropped"
      gone(old)
    }

    it("does not accept a rebuild archive as DROP authorization") {
      val name = s"${prefix}_other_action"
      root(name).stop()
      val old = target(name)
      StreamingTableMetadata.archiveCheckpoint(spark, old, StreamingArchiveContext("rebuild", "cut", old.identity))
      intercept[AnalysisException](drop(name)).getMessage should include("does not prove a DROP")
      target(name) shouldBe old
      assertMvCorrect(name, "SELECT 1 AS id")
    }
  }

  it("retries a parent DROP after child deletion but before dependency retirement") {
    val p = s"${prefix}_cascade"
    val c = s"${p}_c"
    root(p).stop()
    start(c, p, external = true).stop()
    val parent = target(p)
    val old    = target(c)
    interrupt(p, after = true)(removing(old))
    spark.catalog.tableExists(c) shouldBe false
    StreamingDependencyCatalog.lookup(spark, old.identity) should not be empty
    assertMvCorrect(p, "SELECT 1 AS id")
    drop(p) shouldBe "dropped"
    gone(old)
    gone(parent)
  }

  if (sync)
    Seq(false, true).foreach { cascade =>
      it(s"retires a failed witness deletion exactly once (cascade=$cascade)") {
        val p = s"${prefix}_marker_$cascade"
        val c = s"${p}_c"
        root(p).stop()
        start(c, p).stop()
        val parent = target(p)
        val old    = target(c)
        val name   = if (cascade) p else c
        interrupt(name)(_.contains("/_openivm-streaming-children-v1/child-"))
        spark.catalog.tableExists(c) shouldBe false
        drop(name, ifExists = true) shouldBe "dropped"
        gone(old)
        if (!cascade) {
          StreamingDependencyCatalog.directChildren(spark, parent.identity) shouldBe empty
          start(c, p).stop()
          drop(p) shouldBe "dropped"
        }
        gone(parent)
      }
    }

  if (sync)
    it("retries a cascading DROP handback after the parent marker is retired but reset clearing fails") {
      val p = s"${prefix}_handback"
      val c = s"${p}_c"
      root(p).stop()
      start(c, p).stop()
      val parent = target(p)
      val old    = target(c)
      val record = StreamingDependencyCatalog.lookup(spark, old.identity).get
      sql(s"CREATE MATERIALIZED VIEW ${c}_mv AS SELECT id FROM $c").collect()
      StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => throw new IllegalStateException("cut rebuild"))
      try
        intercept[IllegalStateException] {
          sql(s"CREATE STREAMING TABLE $c OPTIONS ('onQueryChange'='rebuild') AS SELECT id + 1 AS id FROM STREAM $p")
            .collect()
        }.getMessage should include("cut rebuild")
      finally StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => ())

      val index = StreamingTableMetadata.resetIndexPath(spark, old.identity)
      interrupt(p)(_ == index.toUri.getPath)
      val markers = new Path(parent.dataPath, "_openivm-streaming-children-v1")
      val fs      = markers.getFileSystem(spark.sessionState.newHadoopConf())
      fs.listStatus(markers).exists(_.getPath.getName.startsWith("child-")) shouldBe false
      fs.exists(index) shouldBe true
      StreamingDependencyCatalog.directChildren(spark, parent.identity) shouldBe Seq(record)
      assertMvCorrect(p, "SELECT 1 AS id")
      drop(p) shouldBe "dropped"
      fs.exists(index) shouldBe false
      gone(old)
      gone(parent)
    }

  if (sync)
    it("resumes after the marker is retired but the DROP receipt could not be removed") {
      val p = s"${prefix}_receipt"
      val c = s"${p}_c"
      root(p).stop()
      start(c, p).stop()
      val old = target(c)
      interrupt(p)(path => path.contains("/_openivm-streaming-drops-v1/") && path.endsWith(".json"))
      StreamingDependencyCatalog.lookup(spark, old.identity) should not be empty
      drop(p) shouldBe "dropped"
      gone(old)
      start(c, s"${p}_src").stop()
      assertMvCorrect(c, "SELECT 1 AS id")
    }

  it("does not treat an externally unlinked child as an interrupted DROP") {
    val p      = s"${prefix}_absent"
    val c      = s"${p}_c"
    val writer = root(p)
    try {
      start(c, p, external = true).stop()
      val old = target(c)
      sql(s"DROP TABLE $c").collect()
      intercept[AnalysisException](drop(p))
      writer.isActive shouldBe true
      StreamingDependencyCatalog.lookup(spark, old.identity) should not be empty
      archives(old) shouldBe empty
      assertMvCorrect(p, "SELECT 1 AS id")
    } finally writer.stop()
  }

  it("refuses a replacement binding on retry without touching either generation") {
    val p = s"${prefix}_rebound"
    val c = s"${p}_c"
    root(p).stop()
    start(c, p, external = true).stop()
    val old = target(c)
    interrupt(c)(removing(old))
    sql(s"CREATE TABLE ${c}_replacement USING DELTA LOCATION '${old.dataPath}' AS SELECT 88 AS id").collect()
    intercept[AnalysisException](drop(c, ifExists = true))
    sql(s"CREATE TABLE $c USING DELTA AS SELECT 77 AS id").collect()
    intercept[AnalysisException](drop(p))
    intercept[AnalysisException](drop(c, ifExists = true))
    assertMvCorrect(c, "SELECT 77 AS id")
    assertMvCorrect(s"${c}_replacement", "SELECT 88 AS id")
    assertMvCorrect(p, "SELECT 1 AS id")
    StreamingDependencyCatalog.lookup(spark, old.identity) should not be empty
    archives(old) should have size 1
  }

  (if (sync) Seq("mv", "root") else Seq("stream", "deep", "alias")).foreach { change =>
    it(s"rechecks live readers of an interrupted alias cascade before stopping writers ($change)") {
      val name  = s"${prefix}_closure_$change"
      val alias = s"${name}_alias"
      val mv    = s"${name}_mv"
      val child = s"${name}_child"
      val late  = s"${name}_late"
      root(name).stop()
      val parent = target(name)
      spark.sql(s"CREATE TABLE $alias USING DELTA LOCATION '${parent.dataPath}'").collect()
      sql(s"CREATE MATERIALIZED VIEW $mv REFRESH POLICY FULL AS SELECT id FROM $alias")
      start(child, mv).stop()
      val original = target(child)
      val rebuild = s"CREATE STREAMING TABLE $name OPTIONS ('onQueryChange'='rebuild') " +
        s"AS SELECT id + 1 AS id FROM STREAM ${name}_src"
      StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => throw new IllegalStateException("journal cut"))
      try {
        intercept[IllegalStateException](sql(rebuild).collect()).getMessage should include("journal cut")
        val pending = StreamingTableMetadata.pendingResetIntent(spark, parent).get
        pending.descendants.map(_.name.last) shouldBe Seq(child, mv)
        val writer = start(child, mv)
        try {
          if (change == "root") {
            val create = s"CREATE MATERIALIZED VIEW $late REFRESH POLICY FULL AS SELECT id FROM $alias"
            intercept[AnalysisException](sql(create).collect()).getMessage should include("has a pending rebuild")
            // An older binary admitted root readers while the journal was pending; hide it to model that.
            val copies = Seq(
              StreamingTableMetadata.resetIntentPath(spark, parent),
              StreamingTableMetadata.resetIndexPath(spark, parent.identity)
            )
            val fs = copies.head.getFileSystem(spark.sessionState.newHadoopConf())
            copies.foreach(copy => fs.rename(copy, copy.suffix(".held")) shouldBe true)
            try sql(create).collect()
            finally copies.foreach(copy => fs.rename(copy.suffix(".held"), copy) shouldBe true)
          }
          StreamingTableManager.setAfterRebuildPlanHookForTesting { () =>
            change match {
              case "stream" => start(late, mv).stop()
              case "deep"   => start(late, child).stop()
              case "mv"     => sql(s"CREATE MATERIALIZED VIEW $late AS SELECT id FROM $mv").collect()
              case "root"   => ()
              case "alias" =>
                spark.sql(s"DROP TABLE $alias").collect()
                sql(s"CREATE TABLE $alias USING DELTA AS SELECT 88 AS id").collect()
            }
            ()
          }
          val problem = intercept[AnalysisException](sql(rebuild).collect())
          // Configured generation markers expose the late reader before the closure walk.
          val expected =
            if (change == "alias") "stale or unverified source"
            else if (sync) "Incomplete streaming dependencies"
            else "changed during rebuild"
          problem.getMessage should include(expected)
          writer.isActive shouldBe true
          target(child) shouldBe original
          archives(original) shouldBe empty
          StreamingTableMetadata.pendingResetIntent(spark, parent) shouldBe Some(pending)
          assertMvCorrect(mv, "SELECT 1 AS id")
          if (change == "alias") assertMvCorrect(alias, "SELECT 88 AS id")
          else assertMvCorrect(late, "SELECT 1 AS id")
          if (change == "stream") {
            StreamingTableManager.setAfterRebuildPlanHookForTesting(() => ())
            StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => ())
            drop(late) shouldBe "dropped"
            val replacement = spark.streams.get(sql(rebuild).head().getAs[String]("query_id"))
            try replacement.processAllAvailable()
            finally replacement.stop()
            writer.isActive shouldBe false
            spark.catalog.tableExists(child) shouldBe false
            spark.catalog.tableExists(mv) shouldBe false
            StreamingTableMetadata.pendingResetIntent(spark, parent.identity) shouldBe empty
            assertMvCorrect(name, "SELECT 2 AS id")
          }
        } finally writer.stop()
      } finally {
        StreamingTableManager.setAfterRebuildPlanHookForTesting(() => ())
        StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => ())
      }
    }
  }

  if (!sync) {
    it("protects streaming and materialized destinations from a parked sibling before retirement") {
      val name  = s"${prefix}_parked"
      val child = s"${name}_z"
      val late  = s"${name}_a"
      val mv    = s"${name}_mv"
      sql(s"CREATE TABLE ${name}_src USING DELTA AS SELECT 1 AS id")
      sql(s"CREATE MATERIALIZED VIEW $name AS SELECT id FROM ${name}_src")
      start(child, name, external = true).stop()
      val old = target(child)
      interrupt(child)(removing(old))
      val parked = StreamingDropRecovery.resolve(spark, Seq(child)).get.parked
      val writer = start(late, name)
      try {
        sql(s"CREATE MATERIALIZED VIEW $mv AS SELECT id FROM $late")
        val rootMeta = MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(name)).get
        def plan     = StreamingTableManager.resolveMaterializedCascadePlan(spark, rootMeta)
        Seq(late, mv).foreach { reader =>
          val planned = plan.descendants.find(_.name.last == reader).get
          val dir   = StreamingTableMetadata.archivePath(spark, planned.name, planned.identity, spark.conf.get(archive))
          val route = Paths.get(dir.toUri)
          Files.createDirectories(route.getParent)
          Files.createSymbolicLink(route, Paths.get(parked.toUri))
          try intercept[AnalysisException](plan).getMessage should include("archive destination")
          finally Files.deleteIfExists(route)
          writer.isActive shouldBe true
          archives(old) should have size 1
        }
        sql(s"DROP MATERIALIZED VIEW $name CASCADE")
        gone(old)
      } finally writer.stop()
    }

    Seq(false, true).foreach { cascade =>
      it(s"rejects an unproven live rebuild event before issuing any DROP receipt (cascade=$cascade)") {
        val name  = s"${prefix}_event_$cascade"
        val child = s"${name}_z"
        root(name).stop()
        if (cascade) start(child, name).stop()
        val conflict = target(if (cascade) child else name)
        val rebuild = s"CREATE STREAMING TABLE $name OPTIONS ('onQueryChange'='rebuild') " +
          s"AS SELECT id + 1 AS id FROM STREAM ${name}_src"
        StreamingDropTestFs.rejectRename = Some(new Path(conflict.checkpointLocation))
        try intercept[AnalysisException](sql(rebuild).collect()).getMessage should include("Failed to archive")
        finally StreamingDropTestFs.rejectRename = None
        val pending = StreamingTableMetadata.pendingResetIntent(spark, target(name)).get
        // The journal hands off only its own operation's event to DROP.
        val event = new Path(conflict.checkpointLocation, StreamingTableMetadata.ArchiveEventFile)
        val proof = StreamingTableMetadata.readText(event.getFileSystem(spark.sessionState.newHadoopConf()), event)
        def write(text: String): Unit =
          StreamingTableMetadata.writeReplacingAtomically(spark, event, text.getBytes(StandardCharsets.UTF_8))
        write(proof.replace(pending.operationId, "unrelated-rebuild"))
        val refused = "does not prove a DROP or rebuild"
        intercept[AnalysisException](drop(name, ifExists = true)).getMessage should include(refused)
        if (cascade) intercept[AnalysisException](drop(child)).getMessage should include(refused)
        StreamingDropRecovery.requireNoPendingDrop(spark, conflict.identity)
        StreamingTableMetadata.pendingResetIntent(spark, target(name)) shouldBe Some(pending)
        write(proof)
        val query = spark.streams.get(sql(rebuild).head().getAs[String]("query_id"))
        try query.processAllAvailable()
        finally query.stop()
        assertMvCorrect(name, "SELECT 2 AS id")
        if (cascade) start(child, name).stop()
      }
    }

    Seq("rename", "parked", "reused").foreach { cut =>
      it(s"refuses an unfinished reset child with a pending DROP or a reused path ($cut)") {
        val name  = s"${prefix}_journal_$cut"
        val child = s"${name}_child"
        root(name).stop()
        val parent = target(name)
        spark.sql(s"CREATE TABLE ${name}_alias USING DELTA LOCATION '${parent.dataPath}'").collect()
        sql(s"CREATE MATERIALIZED VIEW ${name}_mv REFRESH POLICY FULL AS SELECT id FROM ${name}_alias")
        start(child, s"${name}_mv", external = true).stop()
        val old = target(child)
        val rebuild = s"CREATE STREAMING TABLE $name OPTIONS ('onQueryChange'='rebuild') " +
          s"AS SELECT id + 1 AS id FROM STREAM ${name}_src"
        StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => throw new IllegalStateException("journal cut"))
        try {
          intercept[IllegalStateException](sql(rebuild).collect()).getMessage should include("journal cut")
          val pending = StreamingTableMetadata.pendingResetIntent(spark, parent).get
          if (cut == "rename") {
            StreamingDropTestFs.rejectRename = Some(new Path(old.checkpointLocation))
            try intercept[AnalysisException](drop(child)).getMessage should include("Failed to archive")
            finally StreamingDropTestFs.rejectRename = None
          } else {
            if (cut == "parked") interrupt(child)(removing(old)) else drop(child) shouldBe "dropped"
            sql(s"CREATE TABLE ${name}_other USING DELTA LOCATION '${old.dataPath}' AS SELECT 88 AS id")
          }
          // Local recovery refuses a reused path in its journaled-residue check.
          val refused =
            if (cut != "reused") "pending"
            else if (sync) "not marked as OpenIVM-owned"
            else "Cannot prove the journaled generation"
          intercept[AnalysisException](sql(rebuild).collect()).getMessage should include(refused)
          StreamingTableMetadata.pendingResetIntent(spark, parent) shouldBe Some(pending)
          if (cut == "rename") target(child) shouldBe old else assertMvCorrect(s"${name}_other", "SELECT 88 AS id")
        } finally StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => ())
      }
    }

    it("preflights the resolved archive destination before stopping the streaming writer") {
      val name            = s"${prefix}_archive_destination"
      val writer          = root(name)
      val old             = target(name)
      val destination     = StreamingTableMetadata.archivePath(spark, old, spark.conf.get(archive))
      val destinationPath = Paths.get(destination.toUri)
      val targetPath      = Paths.get(new URI(old.dataPath))
      Files.createDirectories(destinationPath.getParent)
      Files.createSymbolicLink(destinationPath, targetPath)
      StreamingDropTestFs.rejectRename = Some(new Path(old.checkpointLocation))
      try {
        intercept[AnalysisException](drop(name)).getMessage should include("archive destination")
        writer.isActive shouldBe true
        target(name) shouldBe old
        archives(old) shouldBe empty
      } finally {
        StreamingDropTestFs.rejectRename = None
        Files.deleteIfExists(destinationPath)
        writer.stop()
      }
    }

    it("allows replacement, leaf DROP and an MV-only cascade with no streaming archive") {
      val name     = s"${prefix}_leaf"
      val original = spark.conf.get(archive)
      sql(s"CREATE TABLE ${name}_src USING DELTA AS SELECT 1 AS id").collect()
      sql(s"CREATE MATERIALIZED VIEW $name AS SELECT id FROM ${name}_src").collect()
      try {
        spark.conf.unset(archive)
        val query = s"SELECT id + 1 AS id FROM ${name}_src"
        sql(s"CREATE OR REPLACE MATERIALIZED VIEW $name AS $query").collect()
        assertMvCorrect(name, query)
        sql(s"CREATE MATERIALIZED VIEW ${name}_child AS SELECT id FROM $name").collect()
        spark.conf.set(archive, " ")
        sql(s"DROP MATERIALIZED VIEW IF EXISTS ${name}_child").collect() shouldBe empty
        sql(s"CREATE MATERIALIZED VIEW ${name}_child AS SELECT id FROM $name").collect()
        val root = materializedTarget(name)
        sql(s"DROP MATERIALIZED VIEW $name CASCADE")
          .head()
          .getAs[String]("dropped_dependent") shouldBe s"spark_catalog.default.${name}_child"
        StreamingDropRecovery.materializedRootArchive(spark, root) shouldBe empty
        spark.catalog.tableExists(s"${name}_child") shouldBe false
        spark.catalog.tableExists(name) shouldBe false
      } finally spark.conf.set(archive, original)
    }

    it("admits every materialized proof destination before dropping the first sibling") {
      val name     = s"${prefix}_proof"
      val children = Seq(s"${name}_a", s"${name}_b")
      val original = spark.conf.get(archive)
      sql(s"CREATE TABLE ${name}_src USING DELTA AS SELECT 1 AS id")
      sql(s"CREATE MATERIALIZED VIEW $name AS SELECT id FROM ${name}_src")
      children.foreach(c => sql(s"CREATE MATERIALIZED VIEW $c AS SELECT id FROM $name"))
      val metas =
        (name +: children).map(c => MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(c)).get)
      val dir = StreamingTableMetadata.archivePath(
        spark,
        Seq(children.last),
        StreamingDependencyCatalog.materializedIdentity(children.last),
        new File(warehouseDir, "_openivm-materialized-drops-v1").toURI.toString
      )
      val obstacle = Paths.get(dir.toUri)
      Files.createDirectories(obstacle.getParent)
      Files.createFile(obstacle)
      try {
        spark.conf.unset(archive)
        val refused = intercept[AnalysisException](sql(s"DROP MATERIALIZED VIEW IF EXISTS $name CASCADE").collect())
        children.foreach(c => refused.getMessage should include(c))
        metas.foreach { meta =>
          MvCatalog.lookupStored(spark, meta.name) shouldBe Some(meta)
          assertMvCorrect(meta.name.table, "SELECT 1 AS id")
        }
        Files.delete(obstacle)
        sql(s"DROP MATERIALIZED VIEW $name CASCADE").collect().map(_.getString(0)).toSeq shouldBe children.map(n =>
          s"spark_catalog.default.$n"
        )
      } finally {
        spark.conf.set(archive, original)
        if (Files.isRegularFile(obstacle)) Files.delete(obstacle)
      }
    }

    it("retires the original proofs when an interrupted cascade retries as a leaf DROP") {
      val name     = s"${prefix}_narrow"
      val child    = s"${name}_child"
      val original = spark.conf.get(archive)
      sql(s"CREATE TABLE ${name}_src USING DELTA AS SELECT 1 AS id")
      sql(s"CREATE MATERIALIZED VIEW $name AS SELECT id FROM ${name}_src")
      sql(s"CREATE MATERIALIZED VIEW $child AS SELECT id FROM $name")
      try {
        spark.conf.unset(archive)
        val parent = materializedTarget(name)
        val leaf   = materializedTarget(child)
        val data   = new Path(parent.dataPath)
        StreamingDropTestFs.cut = Some(((path: Path) => path.toUri.getPath == data.toUri.getPath) -> true)
        try
          intercept[IOException](sql(s"DROP MATERIALIZED VIEW $name CASCADE").collect()).getMessage should include(
            "Interrupted test DROP"
          )
        finally StreamingDropTestFs.cut = None
        MvCatalog.lookupStored(spark, spark.sessionState.sqlParser.parseTableIdentifier(child)) shouldBe empty
        StreamingDropRecovery.materializedRootArchive(spark, parent) should not be empty
        val proof = StreamingDropRecovery.materializedArchive(spark, leaf, parent).get
        val other = Files.createFile(Paths.get(proof.toUri).resolve("keep"))

        sql(s"DROP MATERIALIZED VIEW IF EXISTS $name CASCADE").collect() shouldBe empty
        MvCatalog.lookupStored(spark, spark.sessionState.sqlParser.parseTableIdentifier(name)) shouldBe empty
        spark.catalog.tableExists(name) shouldBe false
        StreamingDropRecovery.materializedRootArchive(spark, parent) shouldBe empty
        StreamingDropRecovery.materializedArchive(spark, leaf, parent) shouldBe empty
        Files.isRegularFile(other) shouldBe true
      } finally spark.conf.set(archive, original)
    }

    it("preflights cross-target rebuild destinations on both fresh and journal plans") {
      val name   = s"${prefix}_routing"
      val child  = s"${name}_child"
      val writer = root(name)
      val reader = start(child, name)
      val parent = target(name)
      val old    = target(child)
      val rebuild = s"CREATE STREAMING TABLE $name OPTIONS ('onQueryChange'='rebuild') " +
        s"AS SELECT id + 1 AS id FROM STREAM ${name}_src"
      def rejectDestination(t: StreamingTableTarget): Unit = {
        val route = Paths.get(StreamingTableMetadata.archivePath(spark, t, spark.conf.get(archive)).toUri)
        Files.createDirectories(route.getParent)
        Files.createSymbolicLink(route, Paths.get(new URI(parent.dataPath)))
        try intercept[AnalysisException](sql(rebuild).collect()).getMessage should include("archive destination")
        finally Files.deleteIfExists(route)
      }
      rejectDestination(old)
      rejectDestination(parent)
      writer.isActive shouldBe true
      reader.isActive shouldBe true
      StreamingTableMetadata.pendingResetIntent(spark, parent) shouldBe empty
      StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => throw new IllegalStateException("journal cut"))
      try intercept[IllegalStateException](sql(rebuild).collect()).getMessage should include("journal cut")
      finally StreamingTableManager.setBeforeCascadeDropHookForTesting(_ => ())
      val pending = StreamingTableMetadata.pendingResetIntent(spark, parent).get
      rejectDestination(old)
      StreamingTableMetadata.pendingResetIntent(spark, parent) shouldBe Some(pending)
      target(child) shouldBe old
      archives(old) shouldBe empty
    }
  }

  if (sync) {
    it("persists materialized root intent before child retirement and keeps live readers on retry") {
      val name  = s"${prefix}_materialized_root"
      val child = s"${name}_child"
      sql(s"CREATE TABLE ${name}_src USING DELTA AS SELECT 1 AS id").collect()
      sql(s"CREATE MATERIALIZED VIEW $name AS SELECT id FROM ${name}_src").collect()
      start(child, name).stop()
      val rootTarget = materializedTarget(name)
      val old        = target(child)
      StreamingDropTestFs.rejectRename = Some(new Path(old.checkpointLocation))
      try
        intercept[AnalysisException](
          sql(s"DROP MATERIALIZED VIEW default.$name CASCADE").collect()
        ).getMessage should include(
          "Failed to archive"
        )
      finally StreamingDropTestFs.rejectRename = None
      val proof = StreamingDropRecovery.materializedRootArchive(spark, rootTarget).get
      val late  = s"${name}_late"
      start(late, name).stop()
      sql(s"DROP MATERIALIZED VIEW default.$name CASCADE").collect()

      StreamingDropRecovery.materializedRootArchive(spark, rootTarget) shouldBe Some(proof)
      spark.catalog.tableExists(name) shouldBe false
      spark.catalog.tableExists(child) shouldBe false
      spark.catalog.tableExists(late) shouldBe false
      MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(name)) shouldBe empty
    }
  }

  if (!sync) {
    Seq(false, true).foreach { materialized =>
      it(s"upgrades a nested v1 root-as-cause event only for its original root (materialized=$materialized)") {
        val name   = s"${prefix}_nested_$materialized"
        val middle = s"${name}_a"
        val child  = s"${name}_c"
        val identity = if (materialized) {
          sql(s"CREATE TABLE ${name}_src USING DELTA AS SELECT 1 AS id").collect()
          sql(s"CREATE MATERIALIZED VIEW $name AS SELECT id FROM ${name}_src").collect()
          materializedTarget(name).identity
        } else {
          root(name).stop()
          target(name).identity
        }
        start(middle, name).stop()
        start(child, middle).stop()
        val old     = target(child)
        val context = StreamingArchiveContext("cascade", "legacy", identity, Some(identity))
        StreamingDropTestFs.rejectRename = Some(new Path(old.checkpointLocation))
        try
          intercept[AnalysisException](
            StreamingTableMetadata.archiveCheckpoint(spark, old, context)
          ).getMessage should include("Failed to archive")
        finally StreamingDropTestFs.rejectRename = None
        intercept[AnalysisException](drop(middle)).getMessage should include("Conflicting archive event")
        target(child) shouldBe old
        if (materialized) sql(s"DROP MATERIALIZED VIEW $name CASCADE").collect() else drop(name) shouldBe "dropped"
        gone(old)
      }
    }

    Seq(false, true).foreach { direct =>
      it(s"refuses a narrower diamond archive before stopping writers (direct=$direct)") {
        val name   = s"${prefix}_diamond_$direct"
        val left   = s"${name}_left"
        val right  = if (direct) name else s"${name}_right"
        val shared = s"${name}_shared"
        val writer = root(name)
        val reader = start(left, name)
        if (!direct) start(right, name).stop()
        sql(s"CREATE MATERIALIZED VIEW $shared AS SELECT l.id FROM $left l JOIN $right r ON l.id = r.id").collect()
        val mv     = materializedTarget(shared)
        val parent = target(left)
        val narrow = StreamingTableCascadeTarget(
          "streaming",
          parent.name,
          parent.identity,
          parent.dataPath,
          parent.deltaTableId,
          parent.tableId,
          StreamingTableMetadata.readManifest(spark, parent).sourcePaths
        )
        StreamingTableMetadata.archiveMaterializedTarget(
          spark,
          mv,
          StreamingArchiveContext("cascade", "narrow", parent.identity, Some(parent.identity)),
          Some(narrow)
        )
        try {
          intercept[AnalysisException](drop(name)).getMessage should include("Partial parent generation proof")
          writer.isActive shouldBe true
          reader.isActive shouldBe true
          materializedTarget(shared) shouldBe mv
          archives(parent) shouldBe empty
        } finally {
          writer.stop()
          reader.stop()
        }
        drop(left) shouldBe "dropped"
        drop(name) shouldBe "dropped"
      }
    }

    it("preflights mixed cascades before streaming DROP, rebuild or materialized DROP") {
      val parent = s"${prefix}_mixed"
      val mv     = s"${parent}_mv"
      val child  = s"${parent}_child"
      val reader = s"${parent}_reader"
      val writer = root(parent)
      sql(s"CREATE MATERIALIZED VIEW $mv AS SELECT id FROM $parent").collect()
      sql(s"CREATE MATERIALIZED VIEW $reader AS SELECT id FROM $mv").collect()
      sql(s"INSERT INTO ${parent}_src VALUES (2)").collect()
      writer.processAllAvailable()
      refreshMv(s"default.$mv")
      val delta = pendingDelta(reader)
      delta.getParent.getName shouldBe s"mv.$mv"
      val leaf     = start(child, mv)
      val original = spark.conf.get(archive)
      try {
        spark.conf.unset(archive)
        val refusal = intercept[AnalysisException](sql(s"DROP MATERIALIZED VIEW $mv CASCADE").collect())
        Seq(mv, reader, child, archive).foreach(n => refusal.getMessage should include(n))
        refusal.getMessage should include("streaming table")
        assertMvCorrect(reader, "SELECT 1 AS id")
        leaf.isActive shouldBe true
        spark.conf.set(archive, new Path(mvDataLocation(mv), "archive").toString)
        intercept[AnalysisException](drop(parent)).getMessage should include(archive)
        spark.conf.set(archive, new Path(delta.getParent, "archive").toString)
        intercept[AnalysisException](drop(parent)).getMessage should include(archive)
        intercept[AnalysisException] {
          sql(
            s"CREATE STREAMING TABLE $parent OPTIONS ('onQueryChange'='rebuild') " +
              s"AS SELECT id + 1 AS id FROM STREAM ${parent}_src"
          ).collect()
        }.getMessage should include(archive)
        StreamingTableMetadata.pendingResetIntent(spark, target(parent)) shouldBe empty
        intercept[AnalysisException](
          sql(s"DROP MATERIALIZED VIEW default.$mv CASCADE").collect()
        ).getMessage should include(
          archive
        )
        spark.conf.set(archive, new Path(target(child).dataPath, "archive").toString)
        intercept[AnalysisException](sql(s"DROP MATERIALIZED VIEW $mv CASCADE").collect()).getMessage should include(
          archive
        )
        writer.isActive shouldBe true
        leaf.isActive shouldBe true
        pendingDelta(reader) shouldBe delta
        assertMvCorrect(mv, s"SELECT id FROM ${parent}_src")
        assertMvCorrect(child, s"SELECT id FROM ${parent}_src")
      } finally {
        spark.conf.set(archive, original)
        writer.stop()
        leaf.stop()
      }
      drop(parent) shouldBe "dropped"
      spark.catalog.tableExists(child) shouldBe false
      delta.getFileSystem(spark.sessionState.newHadoopConf()).exists(delta.getParent) shouldBe false
    }

    it("protects the qualified writer namespace through an alias and preserves the same flattened name") {
      val left   = s"${prefix}_a_b"
      val right  = s"${prefix}_a"
      val keep   = s"$left.c"
      val remove = s"$right.b_c"
      Seq(left -> keep, right -> remove).foreach { case (db, mv) =>
        sql(s"CREATE DATABASE $db")
        sql(s"CREATE TABLE $db.src USING DELTA AS SELECT 1 AS id")
        sql(s"CREATE MATERIALIZED VIEW $mv AS SELECT id FROM $db.src")
        sql(s"CREATE MATERIALIZED VIEW $db.reader AS SELECT id FROM $mv")
        sql(s"INSERT INTO $db.src VALUES (2)")
        refreshMv(mv)
      }
      val survivor = pendingDelta(s"$left.reader")
      val owned    = pendingDelta(s"$right.reader")
      val fs       = owned.getFileSystem(spark.sessionState.newHadoopConf())
      owned.getParent.getName should startWith("id.")
      owned.getParent should not be survivor.getParent
      val child    = s"${prefix}_qualified_child"
      val leaf     = start(child, remove)
      val old      = target(child)
      val original = spark.conf.get(archive)
      val db       = spark.catalog.currentDatabase
      try {
        spark.catalog.setCurrentDatabase(right)
        spark.conf.set(archive, new Path(owned.getParent, "archive").toString)
        intercept[AnalysisException](sql("DROP MATERIALIZED VIEW b_c CASCADE").collect()).getMessage should include(
          archive
        )
        leaf.isActive shouldBe true
        pendingDelta(s"$right.reader") shouldBe owned
        val legacy = new Path(owned.getParent.getParent, s"${left}_c")
        spark.conf.set(archive, new Path(legacy, "archive").toString)
        sql("DROP MATERIALIZED VIEW b_c CASCADE").collect()
        leaf.isActive shouldBe false
        fs.exists(owned.getParent) shouldBe false
        archives(old) should have size 1
        pendingDelta(s"$left.reader") shouldBe survivor
        refreshMv(s"$left.reader")
        assertMvCorrect(s"$left.reader", s"SELECT id FROM $left.src")
      } finally {
        spark.catalog.setCurrentDatabase(db)
        spark.conf.set(archive, original)
        leaf.stop()
      }
    }
  }

  it("checks the root and every descendant for archive overlap before stopping any writer") {
    val p        = s"${prefix}_overlap"
    val a        = s"${p}_a"
    val b        = s"${p}_b"
    val leaf     = s"${p}_leaf"
    val writers  = Seq(root(p), start(a, p), start(b, p), start(leaf, b))
    val original = spark.conf.get(archive)
    val targets  = Seq(p, a, b, leaf).map(target)
    try {
      Seq(targets.head.dataPath, targets.last.dataPath + "/nested/archive").foreach { unsafe =>
        spark.conf.set(archive, unsafe)
        intercept[AnalysisException](drop(p)).getMessage should include(archive)
        writers.foreach(_.isActive shouldBe true)
        targets.foreach { t =>
          target(t.name.last) shouldBe t
          archives(t) shouldBe empty
        }
      }
    } finally {
      spark.conf.set(archive, original)
      writers.foreach(_.stop())
    }
    drop(p) shouldBe "dropped"
    targets.foreach(gone)
  }
}

class StreamingDropRecoverySpec     extends StreamingDropRecoveryCases("sdr_local", sync = false)
class StreamingDropSyncRecoverySpec extends StreamingDropRecoveryCases("sdr_sync", sync = true)
