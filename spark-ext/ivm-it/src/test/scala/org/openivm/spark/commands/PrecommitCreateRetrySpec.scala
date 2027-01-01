package org.openivm.spark.commands

import java.io.IOException
import java.nio.file.{Path, Paths}

import org.apache.hadoop.fs.{Path => HadoopPath}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{DeltaTableVersion, LakehouseRoots, MvCatalog}
import org.openivm.spark.common.rocksdb.{OpenIvmStateSync, StateSyncWriterLeaseSpec}
import org.openivm.spark.streaming.StreamingPathFault

private[commands] object PrecommitCreateStop {
  val source    = "default.pc781_source"
  val aggregate = TableIdentifier("pc781_sum", Some("default"))
  val aggView   = "default.pc781_sum"
  val aggQuery  = s"SELECT k, count(*) AS copies, sum(v) AS total FROM $source GROUP BY k"
  val aggDdl    = s"CREATE MATERIALIZED VIEW IF NOT EXISTS $aggView REFRESH POLICY INCREMENTAL STRICT AS $aggQuery"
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
    tables(spark, root)
    setup(spark)
    beforeZero(spark, aggDdl)(Runtime.getRuntime.halt(73))
  }
}

class PrecommitCreateRetrySpec extends ColdCreateProofFixture {
  import PrecommitCreateStop._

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
