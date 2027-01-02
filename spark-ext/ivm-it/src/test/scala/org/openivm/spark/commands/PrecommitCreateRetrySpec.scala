package org.openivm.spark.commands

import java.io.IOException
import java.nio.file.{Files, Path, Paths}
import java.util.UUID

import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.hadoop.fs.local.FirstCommitStopFs
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTable, CatalogTableType}
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.{
  DeltaTableVersion,
  FeatureGate,
  LakehouseRoots,
  MvCatalog,
  OpenIvmCreateNotAdoptedException
}
import org.openivm.spark.common.rocksdb.{OpenIvmStateSync, StateSyncWriterLeaseSpec}
import org.openivm.spark.streaming.{StreamingDependencyWitness, StreamingPathFault, StreamingTableDefinition}

private[commands] object PrecommitCreateStop {
  val source        = "default.pc781_source"
  val aggregate     = TableIdentifier("pc781_sum", Some("default"))
  val aggView       = "default.pc781_sum"
  val aggQuery      = s"SELECT k, count(*) AS copies, sum(v) AS total FROM $source GROUP BY k"
  val aggDdl        = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $aggView REFRESH POLICY INCREMENTAL STRICT AS $aggQuery"
  val required      = TableIdentifier("pcr_rename", Some("default"))
  val requiredView  = "default.pcr_rename"
  val requiredQuery = s"SELECT k, v FROM $source"
  val requiredDdl = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $requiredView " +
    s"""TBLPROPERTIES ('${MvColumnContract.Property}'='["k"]', """ +
    s"'${MaterializedViewLifecycle.QueryHashKey}'='${RetypeStopRestart.Hash}') REFRESH POLICY INCREMENTAL STRICT AS $requiredQuery"
  val skipDb    = "pcr765_raw"
  val skipInput = s"$skipDb.source"
  val skipView  = "default.pcr765_view"
  val skipHash  = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
  val skipQuery = s"SELECT v FROM $skipInput WHERE ok"
  val skipDdl = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $skipView " +
    s"TBLPROPERTIES ('${MaterializedViewLifecycle.QueryHashKey}'='$skipHash') REFRESH POLICY INCREMENTAL STRICT AS $skipQuery"
  def skipLocation(spark: SparkSession): String =
    MvCommandHelper.mvLocation(spark, TableIdentifier("pcr765_view", Some("default")))

  def setup(spark: SparkSession): Unit = {
    spark.sql(s"CREATE TABLE $source (k INT, v INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    spark.sql(s"INSERT INTO $source VALUES (1, 2)")
    OpenIvmStateSync.backupNow(spark)
  }
  def tables(spark: SparkSession, root: Path): Unit =
    spark.conf.set(LakehouseRoots.ManagedTablesRootKey, root.resolve("Tables").toString)

  def discover(spark: SparkSession, id: TableIdentifier, path: HadoopPath): Unit = {
    val fs = path.getFileSystem(spark.sessionState.newHadoopConf())
    spark.sessionState.catalog.createTable(
      CatalogTable(
        identifier = id,
        tableType = CatalogTableType.MANAGED,
        storage = CatalogStorageFormat.empty.copy(locationUri = Some(fs.makeQualified(path).toUri)),
        schema = new StructType(),
        provider = Some("delta"),
        properties = Map("trident.autodiscovered.table" -> "true", "xCatalogTableType" -> "MANAGED")
      ),
      ignoreIfExists = false,
      validateLocation = false
    )
  }

  def beforeZero(spark: SparkSession, ddl: String)(cut: => Unit): Unit =
    CreateRecoveryProof.withPublicationHook { (file, written) =>
      if (written && file.getName == "00000000000000000000.declaration") cut
    }(spark.sql(ddl).collect())

  def main(args: Array[String]): Unit = {
    val root   = Paths.get(args(0))
    val rename = args.lift(1).contains("v0-rename")
    val second = args.lift(1).contains("skip-after-data")
    val epoch  = if (rename) args(2).toInt else if (second) 1 else 0
    if (rename)
      System.setProperty("spark.hadoop.fs.AbstractFileSystem.file.impl", classOf[FirstCommitStopFs].getName)
    val spark = ColdCreateProof.start(root, epoch)
    if (second) {
      spark.conf.set(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey, skipDb)
      CommandConcurrencyInjection.withAfterCreateDataWrite {
        val version = DeltaTableVersion.requireSnapshot(spark, skipLocation(spark)).version
        require(version == 0L && !spark.catalog.tableExists(skipView))
        Runtime.getRuntime.halt(73)
      }(spark.sql(skipDdl).collect())
      throw new IllegalStateException("Skipped-input CREATE did not reach its committed data")
    }
    if (args.lift(1).exists(Set("skip", "skip-reserved", "skip-published"))) {
      spark.conf.set(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey, skipDb)
      spark.sql(s"CREATE DATABASE $skipDb")
      spark.sql(
        s"CREATE TABLE $skipInput (v INT, ok BOOLEAN) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
      )
      spark.sql(s"INSERT INTO $skipInput VALUES (7,true),(7,true),(8,false)")
      OpenIvmStateSync.backupNow(spark)
      val target = new HadoopPath(skipLocation(spark))
      args(1) match {
        case "skip-reserved" =>
          StreamingPathFault.install(spark)
          StreamingPathFault.failAfterRename { destination =>
            if (destination.endsWith("/pending-v1") && destination.contains("/create-reservations/"))
              Runtime.getRuntime.halt(73)
            false
          }
        case "skip-published" =>
          StreamingPathFault.install(spark)
          StreamingPathFault.failNextDelete { destination =>
            if (
              destination.contains("/create-reservations/") &&
              (destination.endsWith("/pending-v1") || destination.endsWith(".files"))
            ) {
              require(MvCatalog.lookupStored(spark, TableIdentifier("pcr765_view", Some("default"))).nonEmpty)
              OpenIvmStateSync.backupNow(spark)
              Runtime.getRuntime.halt(73)
            }
            false
          }
        case _ =>
          val fs = target.getFileSystem(spark.sessionState.newHadoopConf()).asInstanceOf[CreateProofPublicationLocalFs]
          val privateRoot = new HadoopPath(LakehouseRoots.workRoot(spark), "_ivm/create-staging")
          CreateProofPublication.haltOnParquetBelow = Some(
            Seq(target, privateRoot).map(p => fs.pathToFile(p).toPath.toAbsolutePath.normalize()) -> root.resolve(
              "closed-part"
            )
          )
      }
      spark.sql(skipDdl).collect()
      throw new IllegalStateException("Skipped-input CREATE did not reach Parquet close")
    }
    tables(spark, root)
    if (epoch == 0) setup(spark)
    if (rename) {
      val path = MvCommandHelper.mvLocation(spark, required)
      FirstCommitStopFs.destination = Some(new HadoopPath(path, "_delta_log/00000000000000000000.json").toUri.getPath)
      spark.sql(requiredDdl).collect()
    } else if (args.drop(1).sameElements(Array("owner"))) {
      val path = new HadoopPath(MvCommandHelper.mvLocation(spark, MvCommandHelper.dataTableId(aggregate)))
      val dir  = new HadoopPath(path, "_openivm-streaming-children-v1").toUri.getPath
      StreamingPathFault.install(spark)
      StreamingPathFault.failNextRename { destination =>
        if (destination.startsWith(s"$dir/owner-")) Runtime.getRuntime.halt(73)
        false
      }
      spark.sql(aggDdl).collect()
    } else beforeZero(spark, aggDdl)(Runtime.getRuntime.halt(73))
  }
}

class PrecommitCreateRetrySpec extends ColdCreateProofFixture {
  import PrecommitCreateStop._

  it("allows an identical explicit CREATE after a stopped empty reservation, but not another declaration") {
    val directory = root("skip-reserved")
    stopDriver(directory, "org.openivm.spark.commands.PrecommitCreateStop", "skip-reserved")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 1) { spark =>
      spark.conf.set(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey, skipDb)
      ReservedCreate.emptyTarget(spark, new HadoopPath(skipLocation(spark))) shouldBe true
      intercept[IllegalArgumentException](
        spark.sql(skipDdl.replace("WHERE ok", "WHERE NOT ok")).collect()
      ).getMessage should include("does not match an unfinished precommit declaration")
      spark.sql(skipDdl.replace("IF NOT EXISTS ", "")).collect()
      sameBag(spark.table(skipView), spark.sql(skipQuery))
    }
  }

  it("retires the stopped published reservation on owned DROP before a corrected CREATE") {
    val directory = root("skip-published")
    stopDriver(directory, "org.openivm.spark.commands.PrecommitCreateStop", "skip-published")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 1) { spark =>
      spark.conf.set(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey, skipDb)
      sameBag(spark.table(skipView), spark.sql(skipQuery))
      val head  = DeltaTableVersion.requireSnapshot(spark, skipLocation(spark))
      val token = head.metadata.configuration(CreateCommitReceipt.TokenKey)
      val root  = new HadoopPath(LakehouseRoots.workRoot(spark), "_ivm/create-reservations")
      val fs    = root.getFileSystem(spark.sessionState.newHadoopConf()).asInstanceOf[CreateProofPublicationLocalFs]
      val files = fs.globStatus(new HadoopPath(root, s"*/$token"))
      files.length shouldBe 1
      val intent = fs.pathToFile(files.head.getPath).toPath
      val seal   = Files.readAllBytes(intent)
      val other  = seal.updated(0, (seal.head ^ 1).toByte)
      def replaceIntent(bytes: Array[Byte]): Unit = {
        val out = fs.create(files.head.getPath, true)
        try out.write(bytes)
        finally out.close()
      }
      replaceIntent(other)
      try {
        intercept[IllegalArgumentException](
          spark.sql(s"DROP MATERIALIZED VIEW $skipView").collect()
        ).getMessage should include("reservation changed before DROP")
        Files.readAllBytes(intent).toSeq shouldBe other.toSeq
      } finally replaceIntent(seal)
      spark.sql(s"DROP MATERIALIZED VIEW $skipView").collect()
      val corrected = skipQuery.replace("WHERE ok", "WHERE NOT ok")
      spark.sql(skipDdl.replace(skipQuery, corrected)).collect()
      sameBag(spark.table(skipView), spark.sql(corrected))
    }
  }

  it("rebuilds an identical skipped-input CREATE after the driver dies before Delta version zero") {
    val directory = root("skip-precommit")
    stopDriver(directory, "org.openivm.spark.commands.PrecommitCreateStop", "skip")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 1) { spark =>
      spark.conf.set(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey, skipDb)
      val target = new HadoopPath(skipLocation(spark))
      val fs     = target.getFileSystem(spark.sessionState.newHadoopConf()).asInstanceOf[CreateProofPublicationLocalFs]
      val path   = fs.pathToFile(target).toPath
      val part   = Paths.get(Files.readString(directory.resolve("closed-part")))
      val old    = Files.readAllBytes(part).toSeq
      old should not be empty
      Files.exists(path.resolve("_delta_log/00000000000000000000.json")) shouldBe false
      spark
        .sql(s"SHOW OPENIVM REFRESH ELIGIBILITY $skipView EXPECT QUERY HASH '$skipHash'")
        .head()
        .getAs[String]("reason") shouldBe "registration_missing"
      intercept[IllegalArgumentException](
        spark.sql(skipDdl.replace("WHERE ok", "WHERE NOT ok")).collect()
      ).getMessage should include("does not match an unfinished precommit declaration")
      Files.createDirectories(path)
      Seq("foreign.txt", s"part-00000-${UUID.randomUUID()}-c000.snappy.parquet").foreach { name =>
        val foreign = Files.copy(part, path.resolve(name))
        try
          intercept[IllegalArgumentException](spark.sql(skipDdl).collect()).getMessage should include(
            "Unmarked skipped-input CREATE location"
          )
        finally {
          Files.readAllBytes(foreign).toSeq shouldBe old
          Files.delete(foreign)
        }
      }
      spark.catalog.tableExists(skipView) shouldBe false
      spark.sql(skipDdl).collect()
      val committed = DeltaTableVersion.requireSnapshot(spark, target.toString)
      committed.version shouldBe 0L
      committed.allFiles.collect().map(_.path).toSet should not contain part.getFileName.toString
      Files.readAllBytes(part).toSeq shouldBe old
      sameBag(spark.table(skipView), spark.sql(skipQuery))
      spark.sql(s"INSERT INTO $skipInput VALUES (9,true)")
      spark.sql(s"REFRESH MATERIALIZED VIEW $skipView").collect()
      sameBag(spark.table(skipView), spark.sql(skipQuery))
    }
  }

  it("rebuilds skipped input after two stopped writers without touching the first closed part") {
    val directory = root("skip-twice")
    stopDriver(directory, "org.openivm.spark.commands.PrecommitCreateStop", "skip")
    val first = Paths.get(Files.readString(directory.resolve("closed-part")))
    val bytes = Files.readAllBytes(first).toSeq
    bytes should not be empty
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    stopDriver(directory, "org.openivm.spark.commands.PrecommitCreateStop", "skip-after-data")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 2) { spark =>
      spark.conf.set(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey, skipDb)
      spark.sql(skipDdl).collect()
      sameBag(spark.table(skipView), spark.sql(skipQuery))
      Files.readAllBytes(first).toSeq shouldBe bytes
    }
  }

  it("starts a fresh grouped load after a driver dies before the private CTAS commits") {
    val directory = root("backed-zero")
    stopDriver(directory, "org.openivm.spark.commands.PrecommitCreateStop")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 1) { spark =>
      tables(spark, directory)
      val backing = MvCommandHelper.dataTableId(aggregate)
      val public  = new HadoopPath(MvCommandHelper.mvLocation(spark, backing))
      val fs      = public.getFileSystem(spark.sessionState.newHadoopConf())
      fs.exists(public) shouldBe false
      spark.catalog.tableExists(aggView) shouldBe false
      spark.sql(s"INSERT INTO $source VALUES (1, 5), (2, 9)")
      spark.sql(aggDdl).collect()
      sameBag(spark.table(aggView), spark.sql(aggQuery))
      spark.sql(s"INSERT INTO $source VALUES (2, 9)")
      spark.sql(s"REFRESH MATERIALIZED VIEW $aggView").collect()
      sameBag(spark.table(aggView), spark.sql(aggQuery))
    }
  }

  it("finishes the original grouped CREATE after the driver stops before its owner marker rename") {
    val directory = root("owner-rename")
    stopDriver(directory, "org.openivm.spark.commands.PrecommitCreateStop", "owner")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 1) { spark =>
      tables(spark, directory)
      val target = MvCommandHelper.mvLocation(spark, MvCommandHelper.dataTableId(aggregate))
      val cut    = DeltaTableVersion.requireSnapshot(spark, target)
      val id     = cut.metadata.id
      val owner  = "owner-" + StreamingTableDefinition.sha256(id)
      val dir    = new HadoopPath(target, "_openivm-streaming-children-v1")
      val fs     = dir.getFileSystem(spark.sessionState.newHadoopConf())
      val files  = fs.listStatus(dir)
      files.length shouldBe 1
      files.head.getPath.getName should startWith(s".$owner.")
      files.head.getLen shouldBe 0L
      cut.version shouldBe 0L
      def uncertified =
        StreamingDependencyWitness.uncertifiedMaterializedCreate(spark, target, id, cut.metadata.configuration)
      uncertified shouldBe true
      val attempt = UUID.randomUUID()
      val foreign = StreamingTableDefinition.sha256(attempt.toString)
      for (
        (name, bytes) <- Seq(
          s"child-$foreign"               -> 0,
          s".owner-$foreign.$attempt.tmp" -> 0,
          s".$owner.invalid.tmp"          -> 0,
          s".$owner.$attempt.tmp"         -> 1
        )
      ) {
        val other = new HadoopPath(dir, name)
        val out   = fs.create(other, false)
        try out.write(new Array[Byte](bytes))
        finally out.close()
        try uncertified shouldBe false
        finally fs.delete(other, false) shouldBe true
      }
      spark.sql(aggDdl).collect()
      val restored = DeltaTableVersion.requireSnapshot(spark, target)
      (restored.metadata.id, restored.version) shouldBe ((id, cut.version))
      fs.getFileStatus(new HadoopPath(dir, owner)).getLen shouldBe 0L
      sameBag(spark.table(aggView), spark.sql(aggQuery))
      spark.sql(s"INSERT INTO $source VALUES (1, 2), (2, 9)")
      spark.sql(s"REFRESH MATERIALIZED VIEW $aggView").collect()
      sameBag(spark.table(aggView), spark.sql(aggQuery))
    }
  }

  it("keeps an interrupted external projection private until its first commit") {
    session(root("external-zero")) { spark =>
      setup(spark)
      val name = TableIdentifier("pcr_external", Some("default"))
      val body = s"SELECT k, v FROM $source"
      val ddl =
        s"CREATE MATERIALIZED VIEW IF NOT EXISTS default.pcr_external REFRESH POLICY INCREMENTAL STRICT AS $body"
      val path = new HadoopPath(MvCommandHelper.mvLocation(spark, name))
      val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
      intercept[IOException] {
        beforeZero(spark, ddl) {
          fs.exists(path) shouldBe false
          throw new IOException("unavailable before external projection commit")
        }
      }.getMessage shouldBe "unavailable before external projection commit"
      fs.exists(path) shouldBe false
      spark.sql(s"INSERT INTO $source VALUES (1, 2)")
      spark.sql(ddl).collect()
      sameBag(spark.table("default.pcr_external"), spark.sql(body))
    }
  }

  it("retries two interrupted schema commit renames without adopting their files or adjacent Parquet") {
    val directory = root("constrained-renames")
    for (epoch <- 0 to 1) {
      stopDriver(directory, "org.openivm.spark.commands.PrecommitCreateStop", "v0-rename", epoch.toString)
      StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    }
    session(directory, 2) { spark =>
      tables(spark, directory)
      val path                 = new HadoopPath(MvCommandHelper.mvLocation(spark, required))
      val fs                   = path.getFileSystem(spark.sessionState.newHadoopConf())
      val log                  = new HadoopPath(path, "_delta_log")
      val commit               = new HadoopPath(log, "00000000000000000000.json")
      def bytes(p: HadoopPath) = Files.readAllBytes(Paths.get(fs.makeQualified(p).toUri)).toVector
      val temps                = fs.listStatus(log).filter(_.isFile).map(_.getPath).toVector
      temps.length shouldBe 2
      all(temps.map(_.getName)) should startWith(".00000000000000000000.json.")
      val original = temps.map(bytes)
      val marker   = new HadoopPath(path, "metadata/conversion_history.json")
      fs.mkdirs(marker.getParent) shouldBe true
      Files.write(Paths.get(fs.makeQualified(marker).toUri), Array[Byte](7))
      val partial = CreateRecoveryProof.stagedPath(spark, path.toString, UUID.randomUUID().toString, 0L)
      CreateRecoveryProof.write(spark, partial, new Array[Byte](64))
      val extra = new HadoopPath(log, s".00000000000000000000.json.${UUID.randomUUID()}.tmp")
      Files.copy(Paths.get(fs.makeQualified(temps.head).toUri), Paths.get(fs.makeQualified(extra).toUri))
      intercept[OpenIvmCreateNotAdoptedException](spark.sql(requiredDdl).collect())
      bytes(extra) shouldBe original.head
      fs.delete(extra, false) shouldBe true
      fs.exists(commit) shouldBe false
      ReservedCreate.emptyTarget(spark, path) shouldBe false
      val sourceSnapshot = DeltaTableVersion.registeredDeltaLogOption(spark, source).get.update()
      val parquet        = new HadoopPath(sourceSnapshot.deltaLog.dataPath, sourceSnapshot.allFiles.head().path)
      val other          = new HadoopPath(path, "unclaimed.parquet")
      Files.copy(Paths.get(fs.makeQualified(parquet).toUri), Paths.get(fs.makeQualified(other).toUri))
      intercept[OpenIvmCreateNotAdoptedException](spark.sql(requiredDdl).collect())
      bytes(other) shouldBe bytes(parquet)
      temps.map(bytes) shouldBe original
      fs.exists(commit) shouldBe false
      fs.delete(other, false) shouldBe true
      val later = CreateRecoveryProof.stagedPath(spark, path.toString, UUID.randomUUID().toString, 1L)
      CreateRecoveryProof.write(spark, later, new Array[Byte](64))
      intercept[OpenIvmCreateNotAdoptedException](spark.sql(requiredDdl).collect())
      fs.exists(commit) shouldBe false
      temps.map(bytes) shouldBe original
      fs.delete(later.getParent, true) shouldBe true
      discover(spark, required, path)
      val catalog = spark.sessionState.catalog
      val alias   = required.copy(table = "pcr_foreign_claim")
      catalog.createTable(
        catalog.getTableMetadata(required).copy(identifier = alias, tableType = CatalogTableType.EXTERNAL),
        ignoreIfExists = false,
        validateLocation = false
      )
      intercept[IllegalArgumentException](spark.sql(requiredDdl).collect()).getMessage should include(
        "Declared CREATE location is claimed"
      )
      fs.exists(commit) shouldBe false
      catalog.dropTable(alias, ignoreIfNotExists = false, purge = false)
      spark.sql("CREATE DATABASE pcr_other_schema")
      val otherSchema = required.copy(database = Some("pcr_other_schema"))
      catalog.createTable(
        catalog.getTableMetadata(required).copy(identifier = otherSchema, tableType = CatalogTableType.EXTERNAL),
        ignoreIfExists = false,
        validateLocation = false
      )
      intercept[IllegalArgumentException](spark.sql(requiredDdl).collect()).getMessage should include(
        "Declared CREATE location is claimed"
      )
      fs.exists(commit) shouldBe false
      catalog.dropTable(otherSchema, ignoreIfNotExists = false, purge = false)
      spark.sql(s"INSERT INTO $source VALUES (1, 2)")
      spark.sql(requiredDdl).collect()
      sameBag(spark.table(requiredView), spark.sql(requiredQuery))
      temps.map(bytes) shouldBe original
      bytes(marker) shouldBe Vector[Byte](7)
      DeltaTableVersion.requireSnapshot(spark, path.toString).schema("k").nullable shouldBe false
      spark.sql(s"INSERT INTO $source VALUES (2, 3)")
      spark
        .sql(s"REFRESH MATERIALIZED VIEW $requiredView EXPECT QUERY HASH '${RetypeStopRestart.Hash}' IF EXISTS")
        .head()
        .getAs[String]("outcome") shouldBe "incremental_executed"
      sameBag(spark.table(requiredView), spark.sql(requiredQuery))
    }
  }

  it("retries an autodiscovered declaration listed under its expanded workspace spelling") {
    val directory = root("discovered-schema")
    session(directory) { spark =>
      tables(spark, directory)
      setup(spark)
      val db   = FabricLakehouseCatalog.schema(spark, "dbo")
      val name = required.copy(database = Some("dbo"))
      val path = new HadoopPath(MvCommandHelper.mvLocation(spark, name))
      val ddl  = requiredDdl.replace(requiredView, s"dbo.${name.table}")
      val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
      fs.create(new HadoopPath(path, "metadata/latest_conversion_log.txt"), false).close()
      intercept[IOException] {
        beforeZero(spark, ddl) {
          fs.create(new HadoopPath(path, s"_delta_log/.00000000000000000000.json.${UUID.randomUUID()}.tmp"), false)
            .close()
          throw new IOException("stop before version zero")
        }
      }.getMessage shouldBe "stop before version zero"
      discover(spark, name.copy(database = Some(db)), path)
      FabricLakehouseCatalog.listAs(spark, "dbo", "default.Contoso Workspace.Lakehouse.dbo", foldLookup = true)
      spark.sql(ddl).collect()
      sameBag(spark.table(s"dbo.${name.table}"), spark.sql(requiredQuery))
      DeltaTableVersion.requireSnapshot(spark, path.toString).schema("k").nullable shouldBe false
    }
  }

  it("declares a managed schema beside conversion metadata before the first commit or complete proof") {
    val directory = root("conversion-markers")
    session(directory) { spark =>
      tables(spark, directory)
      setup(spark)
      for (stage <- 0 until 5) {
        val name     = s"pcr_conversion_$stage"
        val view     = s"default.$name"
        val ddl      = requiredDdl.replace(requiredView, view)
        val target   = new HadoopPath(MvCommandHelper.mvLocation(spark, TableIdentifier(name, Some("default"))))
        val fs       = target.getFileSystem(spark.sessionState.newHadoopConf())
        val metadata = new HadoopPath(target, "metadata")
        val log      = new HadoopPath(target, "_delta_log")
        fs.mkdirs(metadata) shouldBe true
        if (stage != 0) fs.mkdirs(log) shouldBe true
        def write(p: HadoopPath, bytes: Array[Byte]): Unit = {
          val out = fs.create(p, false)
          try out.write(bytes)
          finally out.close()
        }
        val history = new HadoopPath(metadata, "conversion_history.json")
        val latest  = new HadoopPath(metadata, "latest_conversion_log.txt")
        write(history, Array[Byte](1, 2))
        write(latest, Array[Byte](3))
        ReservedCreate.emptyTarget(spark, target) shouldBe false
        val proof = CreateRecoveryProof.stagedPath(spark, target.toString, UUID.randomUUID().toString, 0L)
        if (stage >= 2) fs.mkdirs(proof.getParent) shouldBe true
        stage match {
          case 2 => write(proof, Array[Byte](1))
          case 3 =>
            write(new HadoopPath(proof.getParent, s".${proof.getName}.${UUID.randomUUID()}.tmp"), Array.emptyByteArray)
          case 4 =>
            write(proof, new Array[Byte](64))
            write(new HadoopPath(proof.getParent, proof.getName + ".declaration"), new Array[Byte](64))
          case _ => ()
        }
        if (stage == 2) {
          val foreign = new HadoopPath(metadata, "v1.metadata.json")
          write(foreign, Array[Byte](4))
          intercept[OpenIvmCreateNotAdoptedException](spark.sql(ddl).collect())
          Files.readAllBytes(Paths.get(fs.makeQualified(foreign).toUri)).toSeq shouldBe Seq[Byte](4)
          fs.exists(new HadoopPath(log, "00000000000000000000.json")) shouldBe false
          fs.delete(foreign, false) shouldBe true
        }
        spark.sql(ddl).collect()
        sameBag(spark.table(view), spark.sql(requiredQuery))
        DeltaTableVersion.requireSnapshot(spark, target.toString).schema("k").nullable shouldBe false
        Files.readAllBytes(Paths.get(fs.makeQualified(history).toUri)).toSeq shouldBe Seq[Byte](1, 2)
        Files.readAllBytes(Paths.get(fs.makeQualified(latest).toUri)).toSeq shouldBe Seq[Byte](3)
      }
    }
  }

  it("does not claim foreign metadata on an ordinary first managed CREATE") {
    val directory = root("converted-first")
    session(directory) { spark =>
      tables(spark, directory)
      setup(spark)
      val path     = new HadoopPath(MvCommandHelper.mvLocation(spark, required))
      val fs       = path.getFileSystem(spark.sessionState.newHadoopConf())
      val metadata = new HadoopPath(path, "metadata")
      fs.mkdirs(metadata) shouldBe true
      val foreign = new HadoopPath(metadata, "v1.metadata.json")
      fs.create(foreign, false).close()
      CreateRecoveryProof.hasAttempt(spark, path.toString) shouldBe false
      intercept[IllegalArgumentException](spark.sql(requiredDdl).collect()).getMessage should include(
        "unproven CREATE location"
      )
      fs.exists(foreign) shouldBe true
      fs.exists(new HadoopPath(path, "_delta_log")) shouldBe false
    }
  }

  it("initializes an unregistered directory-only constrained target after a handled precommit failure") {
    val directory = root("declared-zero")
    session(directory) { spark =>
      tables(spark, directory)
      StreamingPathFault.install(spark)
      setup(spark)
      val name = TableIdentifier("pcr_empty", Some("default"))
      val view = "default.pcr_empty"
      val body = s"SELECT k, v FROM $source"
      val ddl = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view " +
        s"""TBLPROPERTIES ('${MvColumnContract.Property}'='["k"]') REFRESH POLICY INCREMENTAL STRICT AS $body"""
      val target = new HadoopPath(MvCommandHelper.mvLocation(spark, name))
      try {
        intercept[Exception] {
          beforeZero(spark, ddl) {
            StreamingPathFault.failNextDelete(_ == target.toUri.getPath)
            throw new IOException("unavailable before first log commit")
          }
        }
      } finally StreamingPathFault.disarm()
      target
        .getFileSystem(spark.sessionState.newHadoopConf())
        .exists(new HadoopPath(target, "_delta_log")) shouldBe true
      ReservedCreate.emptyTarget(spark, target) shouldBe true
      spark.catalog.tableExists(view) shouldBe false
      MvCatalog.lookupStored(spark, name) shouldBe empty
      intercept[IOException] {
        beforeZero(spark, ddl)(throw new IOException("second loss before version zero"))
      }.getMessage shouldBe "second loss before version zero"
      ReservedCreate.emptyTarget(spark, target) shouldBe true
      spark.sql(s"INSERT INTO $source VALUES (1, 2)")
      spark.sql(ddl).collect()
      val filled = DeltaTableVersion.requireSnapshot(spark, target.toString)
      filled.schema("k").nullable shouldBe false
      filled.metadata.configuration.contains(ReservedCreate.Key) shouldBe false
      sameBag(spark.table(view), spark.sql(body))
      spark.sql(s"INSERT INTO $source VALUES (2, 3)")
      spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
      sameBag(spark.table(view), spark.sql(body))
    }
  }
}
