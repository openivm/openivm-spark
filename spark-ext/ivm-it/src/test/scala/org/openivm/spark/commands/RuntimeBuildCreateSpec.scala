package org.openivm.spark.commands

import java.io.File
import java.nio.file.{Files, Path, Paths}
import java.util.Properties

import org.apache.spark.sql.internal.SQLConf
import org.openivm.spark.common.{DeltaTableVersion, SparkRelease}
import org.openivm.spark.common.rocksdb.StateSyncWriterLeaseSpec

private[commands] object RuntimeBuildCreate {
  def main(args: Array[String]): Unit = {
    val root  = Paths.get(args(0))
    val phase = args(1)
    require(org.apache.spark.SPARK_VERSION == args(2))
    SQLConf.buildConf("spark.sql.openivm.test.createUnsetDefault").stringConf.createWithDefault(phase)
    if (phase == "create") ColdCreateProof.main(Array(args(0), "before", "false"))
    else {
      SQLConf.buildConf("spark.sql.openivm.test.createNewDefault").booleanConf.createWithDefault(true)
      val spark = ColdCreateProof.start(root, if (phase == "resume") 1 else 2)
      try {
        spark.conf.set("spark.sql.shuffle.partitions", "3")
        val barrier = Files.readAllLines(root.resolve("barrier"))
        if (phase == "resume") {
          spark.sql(ColdCreateProof.declaration(root)).collect()
          spark.sql(s"INSERT INTO ${ColdCreateProof.source(root)} VALUES (9,true)").collect()
        }
        require(DeltaTableVersion.requireSnapshot(spark, barrier.get(0)).metadata.id == barrier.get(1))
        val receipt = spark
          .sql(
            s"REFRESH MATERIALIZED VIEW ${ColdCreateProof.view} " +
              "EXPECT QUERY HASH 'aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa' IF EXISTS"
          )
          .head()
        require(receipt.getAs[String]("outcome") == "incremental_executed")
        val actual   = spark.table(ColdCreateProof.view)
        val expected = spark.sql(ColdCreateProof.query(root))
        require(actual.exceptAll(expected).count() == 0L && expected.exceptAll(actual).count() == 0L)
        if (phase == "resume")
          spark.sql(s"INSERT INTO ${ColdCreateProof.source(root)} VALUES (10,true)").collect()
      } finally spark.stop()
      Runtime.getRuntime.halt(73)
    }
  }
}

class RuntimeBuildCreateSpec extends ColdCreateProofFixture {
  private def onBuild(directory: Path, version: String, phase: String): Unit = {
    val properties = new Properties()
    val input      = getClass.getClassLoader.getResourceAsStream("spark-version-info.properties")
    try properties.load(input)
    finally input.close()
    properties.setProperty("version", version)
    val resources = Files.createDirectories(directory.resolve(phase))
    val output    = Files.newOutputStream(resources.resolve("spark-version-info.properties"))
    try properties.store(output, null)
    finally output.close()
    val previous = System.getProperty("java.class.path")
    System.setProperty("java.class.path", resources.toString + File.pathSeparator + previous)
    try stopDriver(directory, "org.openivm.spark.commands.RuntimeBuildCreate", phase, version)
    finally System.setProperty("java.class.path", previous)
  }

  it("adopts CREATE and cold-refreshes across patch builds despite irrelevant defaults and sizing changes") {
    val directory = root("runtime-build")
    val release   = SparkRelease(org.apache.spark.SPARK_VERSION)
    onBuild(directory, release + ".1.101", "create")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    onBuild(directory, release + ".2.202", "resume")
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    onBuild(directory, release + ".1.303", "restart")
  }
}
