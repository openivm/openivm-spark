package org.openivm.spark.commands

import java.io.IOException
import java.nio.file.{Files, Path, Paths}
import java.util.UUID

import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaTableVersion, FeatureGate, LakehouseRoots, MvCatalog}
import org.openivm.spark.common.rocksdb.{OpenIvmStateSync, StateSyncWriterLeaseSpec}
import org.openivm.spark.streaming.{StreamingDependencyWitness, StreamingPathFault, StreamingTableDefinition}

import scala.jdk.CollectionConverters._

private[commands] object PrecommitCreateStop {
  val source    = "default.pc781_source"
  val aggregate = TableIdentifier("pc781_sum", Some("default"))
  val aggView   = "default.pc781_sum"
  val aggQuery  = s"SELECT k, count(*) AS copies, sum(v) AS total FROM $source GROUP BY k"
  val aggDdl    = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $aggView REFRESH POLICY INCREMENTAL STRICT AS $aggQuery"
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

  def beforeZero(spark: SparkSession, ddl: String)(cut: => Unit): Unit =
    CreateRecoveryProof.withPublicationHook { (file, written) =>
      if (written && file.getName == "00000000000000000000.declaration") cut
    }(spark.sql(ddl).collect())

  def main(args: Array[String]): Unit = {
    val root  = Paths.get(args(0))
    val spark = ColdCreateProof.start(root, 0)
    if (args.drop(1).sameElements(Array("skip"))) {
      spark.conf.set(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey, skipDb)
      spark.sql(s"CREATE DATABASE $skipDb")
      spark.sql(
        s"CREATE TABLE $skipInput (v INT, ok BOOLEAN) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
      )
      spark.sql(s"INSERT INTO $skipInput VALUES (7,true),(7,true),(8,false)")
      OpenIvmStateSync.backupNow(spark)
      val target = new HadoopPath(skipLocation(spark))
      val fs     = target.getFileSystem(spark.sessionState.newHadoopConf()).asInstanceOf[CreateProofPublicationLocalFs]
      CreateProofPublication.haltOnParquetBelow = Some(fs.pathToFile(target).toPath.toAbsolutePath.normalize())
      spark.sql(skipDdl).collect()
      throw new IllegalStateException("Skipped-input CREATE did not reach Parquet close")
    }
    tables(spark, root)
    setup(spark)
    if (args.drop(1).sameElements(Array("owner"))) {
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

  it("rebuilds an identical skipped-input CREATE after the driver dies before Delta version zero") {
    val directory = root("skip-precommit")
    stopDriver(directory, "org.openivm.spark.commands.PrecommitCreateStop", "skip")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 1) { spark =>
      spark.conf.set(FeatureGate.DeltaInputsSkipChangeCommitsDatabasesKey, skipDb)
      val target = new HadoopPath(skipLocation(spark))
      val fs     = target.getFileSystem(spark.sessionState.newHadoopConf()).asInstanceOf[CreateProofPublicationLocalFs]
      val path   = fs.pathToFile(target).toPath
      val stream = Files.list(path)
      val old =
        try {
          stream
            .iterator()
            .asScala
            .filter(_.getFileName.toString.endsWith(".parquet"))
            .map(file => file -> Files.readAllBytes(file).toSeq)
            .toMap
        } finally stream.close()
      old.valuesIterator.exists(_.nonEmpty) shouldBe true
      Files.exists(path.resolve("_delta_log/00000000000000000000.json")) shouldBe false
      spark
        .sql(s"SHOW OPENIVM REFRESH ELIGIBILITY $skipView EXPECT QUERY HASH '$skipHash'")
        .head()
        .getAs[String]("reason") shouldBe "registration_missing"
      intercept[IllegalArgumentException](
        spark.sql(skipDdl.replace("WHERE ok", "WHERE NOT ok")).collect()
      ).getMessage should include("does not match an unfinished precommit declaration")
      val foreign = Files.createFile(path.resolve("foreign.txt"))
      try
        intercept[IllegalArgumentException](spark.sql(skipDdl).collect()).getMessage should include(
          "Unmarked skipped-input CREATE location"
        )
      finally Files.delete(foreign)
      spark.catalog.tableExists(skipView) shouldBe false
      spark.sql(skipDdl).collect()
      val committed = DeltaTableVersion.requireSnapshot(spark, target.toString)
      committed.version shouldBe 0L
      committed.allFiles.collect().map(_.path).toSet.intersect(old.keySet.map(_.getFileName.toString)) shouldBe empty
      old.foreach { case (file, bytes) => Files.readAllBytes(file).toSeq shouldBe bytes }
      sameBag(spark.table(skipView), spark.sql(skipQuery))
      spark.sql(s"INSERT INTO $skipInput VALUES (9,true)")
      spark.sql(s"REFRESH MATERIALIZED VIEW $skipView").collect()
      sameBag(spark.table(skipView), spark.sql(skipQuery))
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
