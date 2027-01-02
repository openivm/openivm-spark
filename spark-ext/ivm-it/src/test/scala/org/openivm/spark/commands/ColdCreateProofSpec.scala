package org.openivm.spark.commands

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.UUID

import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{CreatePublicationLedger, DeltaTableVersion, FeatureGate, MvCatalog, RetainedDeltaRows}
import org.openivm.spark.common.rocksdb.StateSyncWriterLeaseSpec

import scala.jdk.CollectionConverters._

private[commands] object ColdCreateProof {
  val view                       = "default.ccp717_view"
  def source(root: Path): String = s"delta.`${root.resolve("source")}`"
  def query(root: Path, skipping: Boolean = false): String = {
    val options = if (skipping) " WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')" else ""
    s"SELECT v FROM ${source(root)}$options WHERE ok"
  }
  def declaration(root: Path, skipping: Boolean = false, extraProperties: String = ""): String =
    s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view " +
      s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'$extraProperties) " +
      s"REFRESH POLICY INCREMENTAL STRICT AS ${query(root, skipping)}"

  def start(root: Path, epoch: Int, incrementalSync: Option[Boolean] = None): SparkSession = {
    val spark = RetypeStopRestart.start(root, epoch, incrementalSync = incrementalSync.orElse(Some(false)))
    spark.conf.set("spark.openivm.lookupCache.enabled", "true")
    spark.sparkContext.setLogLevel("ERROR")
    spark.sparkContext.hadoopConfiguration.set("fs.file.impl", classOf[CreateProofPublicationLocalFs].getName)
    spark.sparkContext.hadoopConfiguration.setBoolean("fs.file.impl.disable.cache", true)
    spark
  }
  def main(args: Array[String]): Unit = {
    val root   = Paths.get(args(0))
    val phase  = args(1)
    val synced = phase.startsWith("synced")
    val spark =
      if (phase.startsWith("ledger")) RetypeStopRestart.start(root, 0, localState = true)
      else start(root, 0, if (synced) Some(!phase.endsWith("v2")) else None)
    spark
      .sql(
        s"CREATE TABLE ${source(root)} (v INT, ok BOOLEAN) USING DELTA " +
          "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
      )
      .collect()
    spark.sql(s"INSERT INTO ${source(root)} VALUES (7,true),(7,true),(8,false)").collect()
    val constrained = phase.contains("constrained")
    if (phase.startsWith("ledger")) spark.sql(s"INSERT INTO ${source(root)} VALUES (NULL,${!constrained})").collect()
    val required =
      if (constrained) s""", '${MvColumnContract.Property}'='["v"]'""" else ""
    val publication =
      if (!phase.contains("publisher")) ""
      else {
        spark.sql(s"CREATE TABLE default.ccp717_output USING DELTA AS ${query(root)}").collect()
        val target = DeltaTableVersion.registeredDeltaLogOption(spark, "default.ccp717_output").get.update()
        s", 'openivm.publish.table'='ccp717_output', " +
          s"'openivm.publish.takeover'='${target.metadata.id}@${target.version}'"
      }
    val ddl = declaration(root, args(2).toBoolean, required + publication)
    Files.write(root.resolve("ddl"), ddl.getBytes(UTF_8))
    val location = MvCommandHelper.mvLocation(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
    if (phase.startsWith("ledger")) {
      CommandConcurrencyInjection.withAfterCreatePublicationRecord { (name, data, id) =>
        val target = DeltaTableVersion.requireSnapshot(spark, data)
        require(target.metadata.id == id && target.version == (if (constrained) 2L else 0L))
        require(CreatePublicationLedger.published(spark, data, id) && MvCatalog.lookupStored(spark, name).isEmpty)
        Files.write(root.resolve("barrier"), Seq(data, id).asJava, UTF_8)
        Runtime.getRuntime.halt(73)
      }(spark.sql(ddl).collect())
      throw new IllegalStateException("CREATE did not reach the publication ledger")
    }
    val path  = new HadoopPath(location, CreateProofPublication.finalName)
    val fs    = path.getFileSystem(spark.sessionState.newHadoopConf()).asInstanceOf[CreateProofPublicationLocalFs]
    val fault = new CreateProofPublication.Fault(fs.pathToFile(path).toPath.toAbsolutePath.normalize())
    CreateProofPublication.watching(fault) {
      CreateRecoveryProof.withPublicationHook { (destination, promoted) =>
        if (destination == path && promoted == (phase.startsWith("after") || synced)) {
          val target = DeltaTableVersion.requireSnapshot(spark, location)
          if (synced) {
            require(target.metadata.configuration("_ivm_create_watermarks_v1") == "true")
            require(!CreatePublicationLedger.published(spark, location, target.metadata.id))
            spark.sql(s"CREATE MATERIALIZED VIEW ccp717_sibling AS ${query(root)}").collect()
            val incomplete =
              try {
                MvCatalog.lookupReadOnly(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
                false
              } catch {
                case error: IllegalStateException =>
                  error.getMessage.startsWith("Incomplete MV registration for ")
              }
            require(incomplete, "Sibling publication must capture an incomplete CREATE registration")
          }
          Files.write(
            root.resolve("barrier"),
            Seq(
              location,
              target.metadata.id,
              target.version.toString,
              DeltaTableVersion.requireSnapshot(spark, root.resolve("source").toString).version.toString,
              fault.temporaries.last.toString,
              fault.written.toString,
              fault.finalOpens.toString
            ).asJava,
            UTF_8
          )
          Runtime.getRuntime.halt(73)
        }
      }(spark.sql(ddl).collect())
    }
    throw new IllegalStateException(s"CREATE loss point $phase was not reached")
  }
}

abstract class ColdCreateProofFixture extends StoppedDriverFixture {
  protected def root(label: String): Path =
    Files.createDirectories(Paths.get("target").toAbsolutePath.resolve(s"ccp717-$label-${UUID.randomUUID()}"))
  protected def session[A](directory: Path, epoch: Int = 0)(body: SparkSession => A): A = {
    val spark = ColdCreateProof.start(directory, epoch)
    try body(spark)
    finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }
  protected def sameBag(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }
  protected def withoutSourceFiles[A](spark: SparkSession, directory: Path)(body: => A): A = {
    val snapshot = DeltaTableVersion.requireSnapshot(spark, directory.resolve("source").toString)
    val fs       = snapshot.deltaLog.dataPath.getFileSystem(spark.sessionState.newHadoopConf())
    val parked = snapshot.allFiles.collect().toSeq.map { add =>
      val file = new HadoopPath(snapshot.deltaLog.dataPath, add.path)
      file -> new HadoopPath(file.getParent, file.getName + ".withheld")
    }
    parked should not be empty
    parked.foreach { case (file, hidden) => fs.rename(file, hidden) shouldBe true }
    try body
    finally parked.foreach { case (file, hidden) => fs.rename(hidden, file) shouldBe true }
  }
  protected def cold(phase: String, skipping: Boolean)(body: (SparkSession, Path, Seq[String]) => Unit): Unit = {
    val directory = root(phase)
    stopDriver(directory, "org.openivm.spark.commands.ColdCreateProof", phase, skipping.toString)
    val barrier = Files.readAllLines(directory.resolve("barrier"), UTF_8).asScala.toVector
    barrier(2) shouldBe (if (phase == "after-constrained") "2" else "0")
    barrier(6) shouldBe "0"
    Files.exists(directory.resolve("state-1")) shouldBe false
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 1)(spark => body(spark, directory, barrier))
  }
}

class LedgerCreateRecoverySpec extends ColdCreateProofFixture {
  import ColdCreateProof._

  private def interrupted(phase: String)(body: (SparkSession, Path, String, String, String) => Unit): Unit = {
    val directory = root(phase)
    stopDriver(directory, "org.openivm.spark.commands.ColdCreateProof", phase, "false")
    val barrier = Files.readAllLines(directory.resolve("barrier"), UTF_8)
    val spark   = RetypeStopRestart.start(directory, 0, localState = true)
    try {
      CreatePublicationLedger.published(spark, barrier.get(0), barrier.get(1)) shouldBe true
      body(
        spark,
        directory,
        barrier.get(0),
        barrier.get(1),
        new String(Files.readAllBytes(directory.resolve("ddl")), UTF_8)
      )
    } finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }

  for (phase <- Seq("ledger", "ledger-publisher", "ledger-constrained"))
    it(s"finishes the same first CREATE after a driver dies between its publication record and catalog row ($phase)") {
      interrupted(phase) { (spark, directory, location, id, ddl) =>
        def run(sql: String): Unit = { spark.sql(sql).collect(); () }
        val publicId = Option("default.ccp717_output").filter(_ => phase == "ledger-publisher").map { out =>
          DeltaTableVersion.registeredDeltaLogOption(spark, out).get.update().metadata.id
        }
        def correct(): Unit = {
          val expected = spark.sql(query(directory))
          sameBag(spark.table(view).select("v"), expected)
          publicId.foreach { before =>
            DeltaTableVersion
              .registeredDeltaLogOption(spark, "default.ccp717_output")
              .get
              .update()
              .metadata
              .id shouldBe before
            sameBag(spark.table("default.ccp717_output"), expected)
          }
        }
        intercept[Exception](run(ddl.replace("WHERE ok", "WHERE NOT ok")))
        if (phase == "ledger") {
          run(s"DROP MATERIALIZED VIEW IF EXISTS $view")
          CreatePublicationLedger.published(spark, location, id) shouldBe true
          run(s"CREATE TABLE ccp717_other USING DELTA LOCATION '$location'")
          intercept[IllegalStateException](run(ddl)).getMessage should include("published by an earlier")
          run("DROP TABLE ccp717_other")
        }
        if (phase == "ledger") {
          MvCommandHelper.withSessionConf(spark, Map(DeltaInputPlan.RequireScope -> "true")) {
            val plan   = new com.fasterxml.jackson.databind.ObjectMapper().readTree(DeltaInputPlan.explain(spark, ddl))
            val ticket = DeltaInputPlan.approve(spark, ddl, plan.get("approval_sha256").asText())
            try run(ddl)
            finally DeltaInputPlan.release(spark, ticket)
          }
        } else run(ddl)
        if (phase == "ledger-constrained") run(ddl)
        val recovered = DeltaTableVersion.requireSnapshot(spark, location)
        recovered.metadata.id shouldBe id
        recovered.version shouldBe (if (phase == "ledger-constrained") 2L else 0L)
        correct()
        run(s"INSERT INTO ${source(directory)} VALUES (9,true)")
        run(s"REFRESH MATERIALIZED VIEW $view")
        DeltaTableVersion.requireSnapshot(spark, location).metadata.id shouldBe id
        correct()
      }
    }

  Seq((false, false), (true, false), (false, true)).foreach { case (skipping, constrained) =>
    it(s"retries a live publication failure (skipChangeCommits=$skipping, constrained=$constrained)") {
      val directory = root("cancel")
      val spark     = RetypeStopRestart.start(directory, 0, localState = true)
      try {
        def run(sql: String): Unit = { spark.sql(sql).collect(); () }
        run(
          s"CREATE TABLE ${source(directory)} USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS " +
            "SELECT * FROM VALUES (7, true), (9, false), (9, false) AS t(v, ok)"
        )
        spark.conf.set(FeatureGate.RetainedCopyEnabledKey, "true")
        val store    = Paths.get(RetainedDeltaRows.statePath(spark, view))
        val failure  = new IllegalStateException("publication cancelled")
        val required = if (constrained) s""", '${MvColumnContract.Property}'='["v"]'""" else ""
        val ddl      = declaration(directory, skipping, required)
        var written  = Option.empty[(String, String)]
        val thrown = intercept[Exception] {
          CommandConcurrencyInjection.withAfterCreatePublicationRecord { (_, location, id) =>
            if (constrained) DeltaTableVersion.requireSnapshot(spark, location).version shouldBe 2L
            written = Some(location -> id)
            throw failure
          } {
            run(ddl)
          }
        }
        if (!Iterator.iterate[Throwable](thrown)(_.getCause).takeWhile(_ != null).exists(_ eq failure)) throw thrown
        val (location, id) = written.get
        CreatePublicationLedger.published(spark, location, id) shouldBe false
        if (skipping) Files.notExists(store) shouldBe true
        if (constrained) {
          run(ddl)
          sameBag(spark.table(view).select("v"), spark.sql(query(directory)))
        } else {
          run(s"DROP MATERIALIZED VIEW IF EXISTS $view")
          Files.notExists(store) shouldBe true
          run(ddl.replace("WHERE ok", "WHERE NOT ok"))
          sameBag(spark.table(view).select("v"), spark.sql(query(directory).replace("WHERE ok", "WHERE NOT ok")))
        }
      } finally {
        spark.stop()
        SparkSession.clearActiveSession()
        SparkSession.clearDefaultSession()
      }
    }
  }

  it("does not resume a successfully published first load whose registration was subsequently lost") {
    val directory = root("completed")
    val spark     = RetypeStopRestart.start(directory, 0, localState = true)
    try {
      spark
        .sql(
          s"CREATE TABLE ${source(directory)} USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true') AS SELECT 7 AS v, true AS ok"
        )
        .collect()
      val ddl = declaration(directory)
      spark.sql(ddl).collect()
      val name       = spark.sessionState.sqlParser.parseTableIdentifier(view)
      val registered = MvCatalog.lookupStored(spark, name).get
      MvCatalog.removeStored(spark, name)
      intercept[IllegalStateException](spark.sql(ddl).collect()).getMessage should include("published by an earlier")
      DeltaTableVersion.requireSnapshot(spark, registered.location).version shouldBe 0L
      MvCatalog.lookupStored(spark, name) shouldBe empty
    } finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }

  it("refuses a later commit even if the pending publication still names the same table") {
    interrupted("ledger-edited") { (spark, _, location, id, ddl) =>
      spark.sql(s"ALTER TABLE delta.`$location` SET TBLPROPERTIES ('other.writer'='true')").collect()
      intercept[Exception](spark.sql(ddl).collect())
      val target = DeltaTableVersion.requireSnapshot(spark, location)
      target.metadata.id shouldBe id
      target.version shouldBe 1L
      MvCatalog.lookupStored(spark, spark.sessionState.sqlParser.parseTableIdentifier(view)) shouldBe empty
      CreatePublicationLedger.published(spark, location, id) shouldBe true
    }
  }
}

class ColdCreateProofSpec extends CreateProofAdoptionFixture {
  it("cold-adopts only the original declaration, bag and cut before publication")(adoption("before", skipping = false))

  it("does not silently adopt a rewritten CREATE source history") {
    for (phase <- Seq("before", "after")) cold(phase, skipping = false) { (spark, directory, barrier) =>
      val source = directory.resolve("source")
      val saved  = directory.resolve("source-original")
      val before = DeltaTableVersion.requireSnapshot(spark, source.toString)
      val target = DeltaTableVersion.requireSnapshot(spark, barrier(0))
      Files.move(source, saved)
      Files.createDirectories(source.resolve("_delta_log"))
      val first = "_delta_log/00000000000000000000.json"
      Files.copy(saved.resolve(first), source.resolve(first))
      DeltaLog.invalidateCache(spark, new HadoopPath(source.toUri))
      spark.sql(s"INSERT INTO ${ColdCreateProof.source(directory)} VALUES (9,true)").collect()
      val fork = DeltaTableVersion.requireSnapshot(spark, source.toString)
      (fork.metadata.id, fork.version) shouldBe ((before.metadata.id, barrier(3).toLong))
      val error = intercept[IllegalStateException](spark.sql(ColdCreateProof.declaration(directory)).collect())
      error.getMessage should include(CreateLoadInputs.Reason)
      MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(ColdCreateProof.view)) shouldBe None
      val unchanged = DeltaTableVersion.requireSnapshot(spark, barrier(0))
      (unchanged.metadata, unchanged.version) shouldBe ((target.metadata, target.version))
      sameBag(spark.read.format("delta").load(barrier(0)).select("v"), spark.sql("SELECT 7 AS v UNION ALL SELECT 7"))
      Files.move(source, directory.resolve("source-fork"))
      Files.move(saved, source)
      DeltaLog.invalidateCache(spark, new HadoopPath(source.toUri))
      spark.sql(ColdCreateProof.declaration(directory)).collect()
      spark.sql(s"INSERT INTO ${ColdCreateProof.source(directory)} VALUES (9,true)").collect()
      spark.sql(s"REFRESH MATERIALIZED VIEW ${ColdCreateProof.view}").collect()
      sameBag(spark.table(ColdCreateProof.view).select("v"), spark.sql(ColdCreateProof.query(directory)))
    }
  }
}

class ColdCreateRegistrationSpec extends ColdCreateProofFixture {
  Seq("synced-v2", "synced", "synced-constrained", "synced-constrained-publisher").foreach { phase =>
    it(s"retries the ordinary lifecycle after a sibling published an incomplete CREATE ($phase)") {
      val directory = root(phase)
      stopDriver(directory, "org.openivm.spark.commands.ColdCreateProof", phase, phase.contains("constrained").toString)
      Files.exists(directory.resolve("state-1")) shouldBe false
      StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
      val spark = ColdCreateProof.start(directory, 1, Some(!phase.endsWith("v2")))
      try {
        val probe = spark
          .sql(
            s"SHOW OPENIVM REFRESH ELIGIBILITY ${ColdCreateProof.view} " +
              "EXPECT QUERY HASH 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa'"
          )
          .head()
        probe.getAs[String]("status") shouldBe "lifecycle_required"
        probe.getAs[String]("reason") shouldBe "registration_missing"
        val ddl = new String(Files.readAllBytes(directory.resolve("ddl")), UTF_8)
        spark.sql(ddl).collect()
        spark.sql(s"REFRESH MATERIALIZED VIEW ${ColdCreateProof.view}").collect()
        sameBag(spark.table(ColdCreateProof.view), spark.sql(ColdCreateProof.query(directory)))
        spark.sql(s"INSERT INTO ${ColdCreateProof.source(directory)} VALUES (9,true)").collect()
        spark.sql(s"REFRESH MATERIALIZED VIEW ${ColdCreateProof.view}").collect()
        sameBag(spark.table(ColdCreateProof.view), spark.sql(ColdCreateProof.query(directory)))
        if (phase.contains("publisher"))
          sameBag(spark.table("default.ccp717_output"), spark.sql(ColdCreateProof.query(directory)))
      } finally {
        spark.stop()
        SparkSession.clearActiveSession()
        SparkSession.clearDefaultSession()
      }
    }
  }
}
