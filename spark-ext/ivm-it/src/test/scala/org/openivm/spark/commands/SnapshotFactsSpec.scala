package org.openivm.spark.commands

import org.apache.spark.scheduler.{SparkListener, SparkListenerJobStart}
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.openivm.spark.common.{DeltaTableVersion, SnapshotFacts}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.util.concurrent.atomic.AtomicInteger

class SnapshotFactsSpec extends IvmParitySpecBase("snapshot-facts") with CdfMode {
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.databricks.delta.stats.collect"                      -> "true",
    "spark.databricks.delta.allFilesInCrc.enabled"              -> "true",
    "spark.databricks.delta.setTransactionsInCrc.writeOnCommit" -> "true"
  )

  private def facts(s: Snapshot) =
    (
      SnapshotFacts.bytes(s),
      SnapshotFacts.files(s),
      SnapshotFacts.transaction(s, "app"),
      SnapshotFacts.transaction(s, "x")
    )

  it("reads sizes, counts, transactions and files of a table as Delta does, from its checksum without a replay") {
    sql("CREATE TABLE sft_rows(k INT,v INT) USING DELTA TBLPROPERTIES ('delta.enableDeletionVectors'='true')")
    (1 to 4).foreach { n =>
      spark
        .range(n * 10L)
        .selectExpr("CAST(id AS INT) AS k", s"$n AS v")
        .write
        .format("delta")
        .mode("append")
        .option("txnAppId", "app")
        .option("txnVersion", n.toLong)
        .saveAsTable("sft_rows")
    }
    sql("DELETE FROM sft_rows WHERE k=3")
    val path               = DeltaTableVersion.deltaLogOption(spark, "sft_rows").get.dataPath
    def reload(): Snapshot = { DeltaLog.clearCache(); DeltaLog.forTable(spark, path).update() }

    val delta    = reload()
    val expected = (delta.sizeInBytes, delta.numOfFiles, Option(4L), None)
    delta.transactions.get("app") shouldBe Some(4L)
    val stored = delta.allFiles.collect().map(f => (f.path, f.size, f.stats, f.deletionVector)).toSet

    val jobs = new AtomicInteger
    val listener = new SparkListener {
      override def onJobStart(job: SparkListenerJobStart): Unit = jobs.incrementAndGet()
    }
    val fresh    = reload()
    val checksum = fresh.checksumOpt
    checksum.isDefined shouldBe true
    spark.sparkContext.addSparkListener(listener)
    try {
      val read = facts(fresh)
      SnapshotFacts.active(fresh).foreach {
        _.map(f => (f.path, f.size, f.stats, f.deletionVector)).toSet shouldBe stored
      }
      org.apache.spark.OpenIvmCostCountBus.drain(spark.sparkContext)
      read shouldBe expected
      if (checksum.exists(_.setTransactions.isDefined)) jobs.get shouldBe 0
    } finally spark.sparkContext.removeSparkListener(listener)

    new File(new File(path.toUri), "_delta_log").listFiles().filter(_.getName.endsWith(".crc")).foreach(_.delete())
    val bare = reload()
    bare.checksumOpt shouldBe None
    facts(bare) shouldBe expected
    SnapshotFacts.active(bare) shouldBe None
  }
}
