package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{FeatureGate, StreamingDependencyCatalog}
import org.openivm.spark.common.rocksdb.{OpenIvmRocksDBRegistry, OpenIvmStateSync}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.{File, IOException}
import java.nio.file.Files

class StreamingCreationWitnessCdfSpec extends IvmParitySpecBase("stream-creation-witness") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StatePathKey                     -> new File(warehouseDir, "local").getAbsolutePath,
    FeatureGate.StateSyncUriKey                  -> new File(warehouseDir, "remote").toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey         -> "false",
    FeatureGate.StreamingCheckpointArchiveUriKey -> new File(warehouseDir, "archive").toURI.toString
  )

  private def declaration(name: String): String =
    s"CREATE STREAMING TABLE $name TBLPROPERTIES ('delta.enableChangeDataFeed'='true') " +
      s"AS SELECT id FROM STREAM(${name}_source) WITH ('changeFeedMode'='cdf')"

  private def createSource(name: String): Unit =
    sql(s"CREATE TABLE ${name}_source USING DELTA AS SELECT 1 AS id").collect()

  private def interrupt(name: String, bound: Boolean, statement: Option[String] = None): StreamingTableTarget = {
    val hook: Seq[String] => Unit = _ => throw new IllegalStateException("injected CREATE interruption")
    if (bound) StreamingTableMetadata.setAfterTargetBoundHookForTesting(hook)
    else StreamingTableMetadata.setAfterTargetCreatedHookForTesting(hook)
    try {
      val error = intercept[Exception](sql(statement.getOrElse(declaration(name))).collect())
      error.getMessage should include("injected CREATE interruption")
    } finally {
      StreamingTableMetadata.setAfterTargetCreatedHookForTesting(_ => ())
      StreamingTableMetadata.setAfterTargetBoundHookForTesting(_ => ())
    }
    StreamingTableMetadata.interruptedCreation(spark, Seq(name)).get
  }

  private def drain(name: String, statement: String): String = {
    val id     = sql(statement).head().getAs[String]("query_id")
    val writer = Option(spark.streams.get(id)).getOrElse(fail("Expected an active writer"))
    try writer.processAllAvailable()
    finally sql(s"ALTER STREAMING TABLE $name STOP").collect()
    id
  }

  private def markers(target: StreamingTableTarget): Set[String] = {
    val dir = new Path(target.dataPath, "_openivm-streaming-children-v1")
    val fs  = dir.getFileSystem(spark.sessionState.newHadoopConf())
    if (fs.exists(dir)) fs.listStatus(dir).iterator.map(_.getPath.getName).toSet else Set.empty
  }

  private def pending(target: StreamingTableTarget): Path =
    new Path(target.dataPath, "_openivm-pending-definition-v1.json")

  private def restart(names: String*): Unit = {
    val registrations = names.map { name =>
      val path = spark.sql(s"DESCRIBE DETAIL $name").head().getAs[String]("location")
      s"CREATE TABLE $name USING DELTA LOCATION '$path'"
    }
    stopSpark()
    OpenIvmRocksDBRegistry.closeAll()
    val local = new File(warehouseDir, "local").toPath
    if (Files.exists(local))
      Files.move(local, Files.createTempDirectory(new File(warehouseDir).toPath, "prior-").resolve("local"))
    startSpark(extraSparkConf)
    registrations.foreach(ddl => spark.sql(ddl).collect())
  }

  Seq(false, true).foreach { bound =>
    it(s"recovers a first CREATE interrupted ${if (bound) "after" else "before"} ownership binding") {
      val name  = if (bound) "scw_bound" else "scw_unbound"
      val child = s"${name}_child"
      createSource(name)
      val interrupted = interrupt(name, bound)
      val original    = DeltaLog.forTable(spark, new Path(interrupted.dataPath)).update()
      original.metadata.configuration.contains(StreamingTableMetadata.DeltaIdMarkerKey) shouldBe bound
      if (bound) {
        val directory = StreamingTableMetadata.definitionPath(interrupted).getParent
        directory.getFileSystem(spark.sessionState.newHadoopConf()).mkdirs(directory) shouldBe true
      } else {
        markers(interrupted) shouldBe empty
        restart(s"${name}_source", name)
      }
      val parentId = drain(name, declaration(name))
      val parent   = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(name), requireTableIdMarker = true)
      parent shouldBe interrupted
      pending(parent).getFileSystem(spark.sessionState.newHadoopConf()).exists(pending(parent)) shouldBe false
      val owner = "owner-" + StreamingTableDefinition.sha256(parent.deltaTableId)
      markers(parent) shouldBe Set(owner)
      val childSql  = s"CREATE STREAMING TABLE $child AS SELECT id FROM STREAM $name"
      val childId   = drain(child, childSql)
      val dependent = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(child), requireTableIdMarker = true)
      val mark = "child-" + StreamingTableDefinition.sha256(
        s"${dependent.identity}\n${dependent.tableId}\n${dependent.deltaTableId}"
      )
      markers(parent) shouldBe Set(owner, mark)
      restart(s"${name}_source", name, child)
      StreamingDependencyCatalog.directChildren(spark, parent.identity).map(_.identity) shouldBe Seq(dependent.identity)
      sql(s"INSERT INTO ${name}_source VALUES (2), (2)").collect()
      drain(name, declaration(name)) shouldBe parentId
      drain(child, childSql) shouldBe childId
      assertMvCorrect(name, s"SELECT id FROM ${name}_source")
      assertMvCorrect(child, s"SELECT id FROM ${name}_source")
      sql(s"DROP STREAMING TABLE $name").collect()
      spark.catalog.tableExists(child) shouldBe false
      spark.catalog.tableExists(name) shouldBe false
    }
  }

  Seq(false, true).foreach { bound =>
    it(s"retains the staged rebuild lookup baseline across an append ${if (bound) "after" else "before"} binding") {
      val name = if (bound) "scw_dim_bound" else "scw_dim_new"
      val dim  = s"${name}_dim"
      createSource(name)
      sql(s"INSERT INTO ${name}_source VALUES (2)").collect()
      sql(s"CREATE TABLE $dim USING DELTA AS SELECT 1 AS id").collect()
      drain(name, declaration(name))
      val rebuild = s"CREATE STREAMING TABLE $name OPTIONS ('onQueryChange'='rebuild') " +
        s"TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS SELECT e.id FROM STREAM(${name}_source) " +
        s"WITH ('changeFeedMode'='cdf') e JOIN $dim WITH ('changeFeedMode'='log','skipChangeCommits'='true') d " +
        "ON e.id = d.id"
      val next   = interrupt(name, bound, Some(rebuild))
      val intent = StreamingTableMetadata.pendingResetIntent(spark, next).get
      val file =
        new Path(next.dataPath, s"_openivm-pending-rebuild-${StreamingTableMetadata.resetBinding(intent)}.json")
      val fs     = file.getFileSystem(spark.sessionState.newHadoopConf())
      val staged = StreamingTableMetadata.parseManifest(StreamingTableMetadata.readText(fs, file), name)
      staged.lookupVersions should have size 1
      sql(s"INSERT INTO $dim VALUES (2)").collect()
      drain(name, rebuild)
      val live = StreamingTableMetadata.readOwnedManifest(spark, Seq(name))
      live.lookupVersions shouldBe staged.lookupVersions
      live.target.deltaTableId shouldBe next.deltaTableId
      StreamingTableMetadata.pendingResetIntent(spark, next) shouldBe None
      fs.exists(file) shouldBe false
      assertMvCorrect(name, "SELECT 1 AS id UNION ALL SELECT 2 AS id")
    }

    it(s"keeps an interrupted rebuild distinct from first CREATE ${if (bound) "after" else "before"} binding") {
      val name = if (bound) "scw_reset_bound" else "scw_reset_new"
      createSource(name)
      drain(name, declaration(name))
      val original = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(name), requireTableIdMarker = true)
      val rebuild = declaration(name)
        .replace(" TBLPROPERTIES", " OPTIONS ('onQueryChange'='rebuild') TBLPROPERTIES")
        .replace("SELECT id FROM", "SELECT id + 10 AS id FROM")
      val next   = interrupt(name, bound, Some(rebuild))
      val intent = StreamingTableMetadata.pendingResetIntent(spark, next).get
      intent.oldDeltaTableId shouldBe original.deltaTableId
      intent.replacementTableId shouldBe Some(next.tableId)
      val fs      = pending(next).getFileSystem(spark.sessionState.newHadoopConf())
      val version = DeltaLog.forTable(spark, new Path(next.dataPath)).update().version
      val before  = markers(next)
      if (bound) {
        val staged =
          new Path(next.dataPath, s"_openivm-pending-rebuild-${StreamingTableMetadata.resetBinding(intent)}.json")
        fs.rename(staged, pending(next)) shouldBe true
        intercept[AnalysisException](sql(rebuild).collect()).getMessage should include(
          "missing or mismatched pending definition"
        )
        fs.rename(pending(next), staged) shouldBe true
      } else {
        val copies = Seq(
          StreamingTableMetadata.resetIntentPath(spark, original),
          StreamingTableMetadata.resetIndexPath(spark, original.identity)
        )
        copies.foreach(path => fs.rename(path, path.suffix(".held")) shouldBe true)
        assertRefused(name, next, rebuild)
        copies.foreach(path => fs.rename(path.suffix(".held"), path) shouldBe true)
      }
      markers(next) shouldBe before
      DeltaLog.forTable(spark, new Path(next.dataPath)).update().version shouldBe version
      StreamingTableMetadata.pendingResetIntent(spark, next) shouldBe Some(intent)
      restart(s"${name}_source", name)
      sql(s"INSERT INTO ${name}_source VALUES (2), (2)").collect()
      drain(name, rebuild)
      StreamingTableMetadata.resolveDeltaTarget(spark, Seq(name), requireTableIdMarker = true) shouldBe next
      StreamingTableMetadata.pendingResetIntent(spark, next) shouldBe None
      assertMvCorrect(name, s"SELECT id + 10 AS id FROM ${name}_source")
    }
  }

  private def assertRefused(name: String, target: StreamingTableTarget, statement: String): Unit = {
    val log    = DeltaLog.forTable(spark, new Path(target.dataPath))
    val before = log.update()
    val prior  = markers(target)
    val root   = new Path(target.checkpointLocation)
    val fs     = root.getFileSystem(spark.sessionState.newHadoopConf())
    val record = StreamingDependencyCatalog.lookup(spark, target.identity)
    def staged = if (fs.exists(pending(target))) Some(StreamingTableMetadata.readText(fs, pending(target))) else None
    val proof  = staged
    val failed = intercept[AnalysisException](sql(statement).collect())
    failed.getMessage should include("first CREATE")
    log.update().version shouldBe before.version
    log.update().metadata shouldBe before.metadata
    StreamingTableMetadata.interruptedCreation(spark, Seq(name)) shouldBe Some(target)
    markers(target) shouldBe prior
    fs.exists(root) shouldBe false
    staged shouldBe proof
    StreamingDependencyCatalog.lookup(spark, target.identity) shouldBe record
    spark.streams.active shouldBe empty
  }

  it("does not bind a same-path Delta replacement carrying all the original unbound properties") {
    val name = "scw_replaced"
    createSource(name)
    val first = interrupt(name, bound = false)
    val fs    = pending(first).getFileSystem(spark.sessionState.newHadoopConf())
    val saved = new Path(new File(warehouseDir, "saved-proof").toURI)
    fs.rename(pending(first), saved) shouldBe true
    sql(s"DROP TABLE $name").collect()
    sql(
      s"""CREATE TABLE $name (id INT) USING DELTA TBLPROPERTIES (
         | 'openivm.streaming.owner'='v1', 'openivm.streaming.table-id'='${first.tableId}',
         | 'openivm.streaming.target-identity'='${first.identity}')""".stripMargin
    ).collect()
    val next = StreamingTableMetadata.interruptedCreation(spark, Seq(name)).get
    next.dataPath shouldBe first.dataPath
    next.tableId shouldBe first.tableId
    next.deltaTableId should not be first.deltaTableId
    fs.rename(saved, pending(next)) shouldBe true
    assertRefused(name, next, declaration(name))
  }

  it("does not treat a used Delta log restored to its empty creation snapshot as new") {
    val name = "scw_restored"
    createSource(name)
    val first = interrupt(name, bound = false)
    sql(s"INSERT INTO $name VALUES (9)").collect()
    sql(s"RESTORE TABLE $name TO VERSION AS OF 0").collect()
    assertRefused(name, first, declaration(name))
  }

  it("refuses a mismatched declaration before changing the interrupted target") {
    val name = "scw_mismatch"
    createSource(name)
    val first = interrupt(name, bound = false)
    assertRefused(name, first, declaration(name).replace("SELECT id", "SELECT id + 1 AS id"))
    drain(name, declaration(name))
    assertMvCorrect(name, s"SELECT id FROM ${name}_source")
  }

  it("does not regenerate missing witnesses for a bound generation") {
    val name = "scw_lost"
    createSource(name)
    val first = interrupt(name, bound = true)
    val dir   = new Path(first.dataPath, "_openivm-streaming-children-v1")
    val fs    = dir.getFileSystem(spark.sessionState.newHadoopConf())
    fs.rename(dir, new Path(dir.getParent, "_parked")) shouldBe true
    assertRefused(name, first, declaration(name))
  }

  it("rejects a lost creation receipt and conflicting child evidence even at Delta version zero") {
    val name = "scw_ambiguous"
    createSource(name)
    val first = interrupt(name, bound = false)
    val fs    = pending(first).getFileSystem(spark.sessionState.newHadoopConf())
    val saved = new Path(new File(warehouseDir, "parked-proof").toURI)
    fs.rename(pending(first), saved) shouldBe true
    assertRefused(name, first, declaration(name))
    fs.rename(saved, pending(first)) shouldBe true
    val stale = new Path(first.dataPath, "_openivm-streaming-children-v1/child-" + ("a" * 64))
    fs.create(stale, false).close()
    assertRefused(name, first, declaration(name))
  }

  it("does not re-admit a registered empty generation even if its pending definition is replayed") {
    val name = "scw_used"
    createSource(name)
    val error = new IOException("injected failure after dependency registration")
    OpenIvmStateSync.setBackupPassHookForTesting((_, _, _) => throw error)
    try {
      val failure = intercept[Exception](sql(declaration(name)).collect())
      Iterator.iterate[Throwable](failure)(_.getCause).takeWhile(_ != null).toList should contain(error)
    } finally OpenIvmStateSync.setBackupPassHookForTesting(null)
    val first = StreamingTableMetadata.resolveDeltaTarget(spark, Seq(name), requireTableIdMarker = true)
    val root  = new Path(first.checkpointLocation)
    val fs    = root.getFileSystem(spark.sessionState.newHadoopConf())
    StreamingDependencyCatalog.lookup(spark, first.identity) should not be empty
    fs.rename(StreamingTableMetadata.definitionPath(first), pending(first)) shouldBe true
    fs.rename(root, new Path(root.getParent, "_saved-checkpoint")) shouldBe true
    assertRefused(name, first, declaration(name))
  }
}
