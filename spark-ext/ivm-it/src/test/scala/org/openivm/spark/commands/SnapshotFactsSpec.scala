package org.openivm.spark.commands

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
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

  it("reads sizes, counts and transactions of a table as Delta does, from its checksum without a replay") {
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

    val jobs = new AtomicInteger
    val listener = new SparkListener {
      override def onJobStart(job: SparkListenerJobStart): Unit = jobs.incrementAndGet()
    }
    val fresh    = reload()
    val checksum = fresh.checksumOpt
    if (spark.version.startsWith("4.")) checksum.isDefined shouldBe true
    spark.sparkContext.addSparkListener(listener)
    try {
      val read = facts(fresh)
      org.apache.spark.OpenIvmCostCountBus.drain(spark.sparkContext)
      read shouldBe expected
      if (checksum.exists(_.setTransactions.isDefined)) jobs.get shouldBe 0
    } finally spark.sparkContext.removeSparkListener(listener)

    new File(new File(path.toUri), "_delta_log").listFiles().filter(_.getName.endsWith(".crc")).foreach(_.delete())
    val bare = reload()
    bare.checksumOpt shouldBe None
    facts(bare) shouldBe expected
  }
  it("publishes the right rows when the checksum lists an outdated deletion vector") {
    val query = "SELECT k FROM sft_src"
    sql("CREATE TABLE sft_src USING DELTA AS SELECT CAST(id AS INT) AS k FROM range(0,40,1,1)")
    sql(
      "CREATE MATERIALIZED VIEW sft_mv TBLPROPERTIES ('openivm.publish.table'='sft_out'," +
        s"'delta.enableDeletionVectors'='true') REFRESH POLICY INCREMENTAL STRICT AS $query"
    )
    Seq(3, 5).foreach { k =>
      sql(s"DELETE FROM sft_src WHERE k=$k")
      refreshMv("sft_mv")
    }
    val head = DeltaTableVersion.deltaLogOption(spark, "sft_out").get.update()
    val logs = new File(new File(head.deltaLog.dataPath.toUri), "_delta_log")
    val json = new ObjectMapper
    def crc(version: Long): (File, ObjectNode) = {
      val file = new File(logs, f"$version%020d.crc")
      (file, json.readTree(file).asInstanceOf[ObjectNode])
    }
    if (head.checksumOpt.exists(_.allFiles.isDefined)) {
      val (file, newest) = crc(head.version)
      val outdated       = crc(head.version - 1L)._2.get("allFiles")
      outdated.findValue("deletionVector") should not be newest.findValue("deletionVector")
      newest.set[ObjectNode]("allFiles", outdated)
      json.writeValue(file, newest)
      new File(logs, s".${file.getName}.crc").delete()
    } else spark.version should startWith("3.")
    DeltaLog.clearCache()

    sql("DELETE FROM sft_src WHERE k=7")
    refreshMv("sft_mv")
    assertMvCorrect("sft_out", query)
  }
}
