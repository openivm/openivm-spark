package org.openivm.spark.commands

import java.nio.file.{Files, Path, Paths}

import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.DeltaTableVersion
import org.openivm.spark.common.rocksdb.StateSyncWriterLeaseSpec

private[commands] object PendingCreateReceiptStop {
  val view                     = "dbo.pcr_required"
  val options                  = " WITH ('changeFeedMode'='cdf','skipChangeCommits'='false')"
  def body(root: Path): String = s"SELECT id FROM ${ColdCreateProof.source(root)}"
  def ddl(root: Path, options: String = ""): String =
    s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view " +
      s"""TBLPROPERTIES ('${MvColumnContract.Property}'='["id"]') REFRESH POLICY INCREMENTAL STRICT AS """ +
      body(root) + options

  def smallFiles(spark: SparkSession): Unit = {
    spark.conf.set("spark.sql.files.maxRecordsPerFile", "1")
    spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")
    spark.conf.set("spark.databricks.delta.autoCompact.minNumFiles", "2")
  }

  def main(args: Array[String]): Unit = {
    val root  = Paths.get(args(0))
    val spark = ColdCreateProof.start(root, 0)
    Files.writeString(root.resolve("database"), FabricLakehouseCatalog.schema(spark, "dbo"))
    val source = ColdCreateProof.source(root)
    spark.sql(s"CREATE TABLE $source (id INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    spark.sql(s"INSERT INTO $source VALUES (7),(7)")
    val cut = if (args.drop(1).contains("append")) "00000000000000000002" else "00000000000000000001"
    if (!args.drop(1).contains("append")) smallFiles(spark)
    CreateRecoveryProof.withPublicationHook { (path, promoted) =>
      if (promoted && path.getName == cut) Runtime.getRuntime.halt(73)
    }(spark.sql(ddl(root, if (args.drop(1).contains("options")) options else "")).collect())
    throw new IllegalStateException(s"Expected driver loss before constrained commit $cut")
  }
}

class PendingCreateReceiptSpec extends ColdCreateProofFixture {
  it("fills a cold declared generation from its original cut without removing uncommitted Parquet") {
    import PendingCreateReceiptStop._
    val directory = root("pending-receipt")
    stopDriver(directory, "org.openivm.spark.commands.PendingCreateReceiptStop")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 1) { spark =>
      FabricLakehouseCatalog.alias(spark, "dbo", Files.readString(directory.resolve("database")))
      FabricLakehouseCatalog.listAs(spark, "dbo", "default.contoso.lakehouse.dbo")
      val name = spark.sessionState.sqlParser.parseTableIdentifier(view)
      val path = MvCommandHelper.mvLocation(spark, name)
      val old  = DeltaTableVersion.requireSnapshot(spark, path)
      old.version shouldBe 0L
      old.metadata.configuration(MvCommandHelper.CreateRecoveryWatermarksMarker) shouldBe "pending"
      old.allFiles.isEmpty shouldBe true
      val fs       = old.deltaLog.dataPath.getFileSystem(spark.sessionState.newHadoopConf())
      val orphaned = fs.listStatus(old.deltaLog.dataPath).map(_.getPath).filter(_.getName.endsWith(".parquet"))
      orphaned should not be empty
      spark.sql(s"CREATE TABLE $view USING DELTA LOCATION '$path'")
      spark.sql(s"INSERT INTO ${ColdCreateProof.source(directory)} VALUES (8)")
      smallFiles(spark)
      spark.sql(ddl(directory)).collect()
      val filled = DeltaTableVersion.requireSnapshot(spark, path)
      filled.metadata.id shouldBe old.metadata.id
      filled.version shouldBe 1L
      filled.numOfFiles shouldBe 2L
      orphaned.foreach { file =>
        fs.exists(file) shouldBe true
        filled.allFiles.filter(s"path = '${file.getName}'").isEmpty shouldBe true
      }
      sameBag(spark.table(view), spark.sql("SELECT 7 AS id UNION ALL SELECT 7"))
      spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
      sameBag(spark.table(view), spark.sql(body(directory)))
    }
  }

  it("does not seal a declared load for a retry with other source options") {
    import PendingCreateReceiptStop._
    val directory = root("pending-options")
    stopDriver(directory, "org.openivm.spark.commands.PendingCreateReceiptStop", "append", "options")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 1) { spark =>
      FabricLakehouseCatalog.alias(spark, "dbo", Files.readString(directory.resolve("database")))
      val path   = MvCommandHelper.mvLocation(spark, spark.sessionState.sqlParser.parseTableIdentifier(view))
      val before = DeltaTableVersion.requireSnapshot(spark, path)
      before.version shouldBe 1L
      before.metadata.configuration(MvCommandHelper.CreateRecoveryWatermarksMarker) shouldBe "pending"
      val changed = ddl(directory, options.replace("'cdf'", "'log'"))
      intercept[IllegalArgumentException](spark.sql(changed).collect()).getMessage should include(
        "Recovered Delta input definition changed"
      )
      val refused = DeltaTableVersion.requireSnapshot(spark, path)
      (refused.version, refused.metadata) shouldBe ((before.version, before.metadata))
      spark.sql(ddl(directory, options)).collect()
      DeltaTableVersion.requireSnapshot(spark, path).metadata.id shouldBe before.metadata.id
      sameBag(spark.table(view), spark.sql(body(directory)))
    }
  }

  it("finishes the original registered constrained append without accepting another claim or source history") {
    import PendingCreateReceiptStop._
    val directory = root("pending-seal")
    stopDriver(directory, "org.openivm.spark.commands.PendingCreateReceiptStop", "append")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 1) { spark =>
      FabricLakehouseCatalog.alias(spark, "dbo", Files.readString(directory.resolve("database")))
      val name   = spark.sessionState.sqlParser.parseTableIdentifier(view)
      val path   = MvCommandHelper.mvLocation(spark, name)
      val before = DeltaTableVersion.requireSnapshot(spark, path)
      before.version shouldBe 1L
      before.metadata.configuration(MvCommandHelper.CreateRecoveryWatermarksMarker) shouldBe "pending"
      spark.sql(s"CREATE TABLE $view USING DELTA LOCATION '$path'")
      spark.sql(s"CREATE TABLE default.pcr_required USING DELTA LOCATION '$path'")
      MvCommandHelper.unclaimedCreateData(spark, name, name, path, own = true) shouldBe false
      intercept[IllegalArgumentException](spark.sql(ddl(directory)).collect()).getMessage should include(
        "location is claimed"
      )
      DeltaTableVersion.requireSnapshot(spark, path).version shouldBe 1L
      spark.sql("DROP TABLE default.pcr_required")

      val source = directory.resolve("source")
      val saved  = directory.resolve("source-original")
      val first  = "_delta_log/00000000000000000000.json"
      Files.move(source, saved)
      Files.createDirectories(source.resolve("_delta_log"))
      Files.copy(saved.resolve(first), source.resolve(first))
      DeltaLog.invalidateCache(spark, new HadoopPath(source.toUri))
      spark.sql(s"INSERT INTO ${ColdCreateProof.source(directory)} VALUES (9)")
      intercept[IllegalStateException](spark.sql(ddl(directory)).collect()).getMessage should include(
        CreateLoadInputs.Reason
      )
      val refused = DeltaTableVersion.requireSnapshot(spark, path)
      (refused.version, refused.metadata) shouldBe ((before.version, before.metadata))
      Files.move(source, directory.resolve("source-fork"))
      Files.move(saved, source)
      DeltaLog.invalidateCache(spark, new HadoopPath(source.toUri))

      spark.sql(ddl(directory)).collect()
      val after = DeltaTableVersion.requireSnapshot(spark, path)
      after.version shouldBe 2L
      after.metadata.id shouldBe before.metadata.id
      after.metadata.configuration(MvCommandHelper.CreateRecoveryWatermarksMarker) shouldBe "true"
      sameBag(after.allFiles.select("path"), before.allFiles.select("path"))
      sameBag(spark.table(view), spark.sql(body(directory)))
      spark.sql(s"INSERT INTO ${ColdCreateProof.source(directory)} VALUES (8)")
      spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
      sameBag(spark.table(view), spark.sql(body(directory)))
    }
  }
}
