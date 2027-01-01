package org.openivm.spark.commands

import java.nio.file.{Path, Paths}

import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{DeltaTableVersion, LakehouseRoots}
import org.openivm.spark.common.rocksdb.StateSyncWriterLeaseSpec

private[commands] object PendingCreateReceiptStop {
  val view                     = "default.pcr_required"
  def body(root: Path): String = s"SELECT id FROM ${ColdCreateProof.source(root)}"
  def ddl(root: Path): String =
    s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view " +
      s"""TBLPROPERTIES ('${MvColumnContract.Property}'='["id"]') REFRESH POLICY INCREMENTAL STRICT AS ${body(root)}"""

  def smallFiles(spark: SparkSession): Unit = {
    spark.conf.set("spark.sql.files.maxRecordsPerFile", "1")
    spark.conf.set("spark.databricks.delta.autoCompact.enabled", "true")
    spark.conf.set("spark.databricks.delta.autoCompact.minNumFiles", "2")
  }

  def main(args: Array[String]): Unit = {
    val root   = Paths.get(args(0))
    val spark  = ColdCreateProof.start(root, 0)
    val source = ColdCreateProof.source(root)
    spark.sql(s"CREATE TABLE $source (id INT) USING DELTA TBLPROPERTIES ('delta.enableChangeDataFeed'='true')")
    spark.sql(s"INSERT INTO $source VALUES (7),(7)")
    val cut = if (args.drop(1).contains("append")) "00000000000000000002" else "00000000000000000001"
    if (!args.drop(1).contains("append")) smallFiles(spark)
    CreateRecoveryProof.withPublicationHook { (path, promoted) =>
      if (promoted && path.getName == cut) Runtime.getRuntime.halt(73)
    }(spark.sql(ddl(root)).collect())
    throw new IllegalStateException(s"Expected driver loss before constrained commit $cut")
  }
}

class PendingCreateReceiptSpec extends ColdCreateProofFixture {
  Seq("schema", "append").foreach { cut =>
    it(s"rebuilds an unclaimed pending $cut with a changed declaration") {
      import PendingCreateReceiptStop._
      val directory = root(s"pending-changed-$cut")
      stopDriver(directory, "org.openivm.spark.commands.PendingCreateReceiptStop", cut)
      StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
      session(directory, 1) { spark =>
        val name = spark.sessionState.sqlParser.parseTableIdentifier(view)
        val path = MvCommandHelper.mvLocation(spark, name)
        val old  = DeltaTableVersion.requireSnapshot(spark, path)
        old.version shouldBe (if (cut == "append") 1L else 0L)
        val fs      = old.deltaLog.dataPath.getFileSystem(spark.sessionState.newHadoopConf())
        val parquet = fs.listStatus(old.deltaLog.dataPath).map(_.getPath.getName).filter(_.endsWith(".parquet"))
        parquet should not be empty
        val changed = s"${ddl(directory)} WHERE id > 7"
        if (cut == "append") {
          spark.sql(s"CREATE TABLE pcr_other USING DELTA LOCATION '$path'")
          intercept[IllegalArgumentException](spark.sql(changed).collect()).getMessage should include(
            "location is claimed"
          )
          val kept = DeltaTableVersion.requireSnapshot(spark, path)
          (kept.metadata.id, kept.version) shouldBe ((old.metadata.id, old.version))
          spark.sql("DROP TABLE pcr_other")
        }
        val source = ColdCreateProof.source(directory)
        spark.sql(s"INSERT INTO $source VALUES (8)")
        spark.sql(changed).collect()
        DeltaTableVersion.requireSnapshot(spark, path).metadata.id should not be old.metadata.id
        val retained = new HadoopPath(LakehouseRoots.workRoot(spark), s"_ivm/create-residue/${old.metadata.id}")
        DeltaTableVersion.requireSnapshot(spark, retained.toString).version shouldBe old.version
        parquet.foreach(file => fs.exists(new HadoopPath(retained, file)) shouldBe true)
        sameBag(spark.table(view), spark.sql("SELECT 8 AS id"))
        spark.sql(s"INSERT INTO $source VALUES (9), (7)")
        spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
        sameBag(spark.table(view), spark.sql(s"${body(directory)} WHERE id > 7"))
      }
    }
  }

  it("fills a cold declared generation from its original cut without removing uncommitted Parquet") {
    import PendingCreateReceiptStop._
    val directory = root("pending-receipt")
    stopDriver(directory, "org.openivm.spark.commands.PendingCreateReceiptStop")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 1) { spark =>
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

  it("finishes the original registered constrained append without removing its rows or accepting another claim") {
    import PendingCreateReceiptStop._
    val directory = root("pending-seal")
    stopDriver(directory, "org.openivm.spark.commands.PendingCreateReceiptStop", "append")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 1) { spark =>
      val name   = spark.sessionState.sqlParser.parseTableIdentifier(view)
      val path   = MvCommandHelper.mvLocation(spark, name)
      val before = DeltaTableVersion.requireSnapshot(spark, path)
      before.version shouldBe 1L
      before.metadata.configuration(MvCommandHelper.CreateRecoveryWatermarksMarker) shouldBe "pending"
      spark.sql(s"CREATE TABLE $view USING DELTA LOCATION '$path'")
      spark.sql(s"CREATE TABLE pcr_other USING DELTA LOCATION '$path'")
      intercept[IllegalArgumentException](spark.sql(ddl(directory)).collect()).getMessage should include(
        "location is claimed"
      )
      DeltaTableVersion.requireSnapshot(spark, path).version shouldBe 1L
      spark.sql("DROP TABLE pcr_other")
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
