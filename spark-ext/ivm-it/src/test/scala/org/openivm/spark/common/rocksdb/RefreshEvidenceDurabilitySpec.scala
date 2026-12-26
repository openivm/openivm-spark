package org.openivm.spark.common.rocksdb

import java.io.File
import java.util.concurrent.CopyOnWriteArrayList

import scala.jdk.CollectionConverters._

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** As production runs state sync: the query log on, the refresh profile off, and a local state root outside the
  * warehouse, so the generation that already covers a request acknowledges it. A command's refresh evidence is
  * published with the state that command changed, and a no-op refresh's waits for a later publication.
  */
class RefreshEvidenceDurabilitySpec extends IvmParitySpecBase("refresh-evidence-durability") with CdfMode {
  private val state  = new File(s"$warehouseDir-state")
  private val remote = new File(s"$warehouseDir-remote")

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey          -> remote.toURI.toString,
    FeatureGate.StateSyncAsyncEnabledKey -> "false",
    FeatureGate.StatePathKey             -> state.getPath,
    FeatureGate.QueryLogEnabledKey       -> "true",
    // A later application resolves the view through the catalog.
    "spark.sql.catalogImplementation"             -> "hive",
    "spark.hadoop.javax.jdo.option.ConnectionURL" -> s"jdbc:derby:;databaseName=$warehouseDir/metastore;create=true",
    // A maintenance pass that retires old manifests is a durable change of its own, published by the next command.
    OpenIvmRocksDBConf.MaintenanceIntervalKey -> "1h"
  )

  override def afterAll(): Unit =
    try super.afterAll()
    finally Seq(state, remote).foreach(deleteDir)

  private val json = new ObjectMapper()

  /** The evidence of each operation on `view`, in order. */
  private def evidence(view: String): Seq[JsonNode] =
    sql("SHOW OPENIVM REFRESH PROFILE").collect().toSeq.collect {
      case row if row.getAs[String]("view_name").split('.').last == view => json.readTree(row.getAs[String]("detail"))
    }

  private def commits: Seq[String] =
    Option(new File(remote, ".openivm-state-sync/commits").list()).toSeq.flatten.filter(_.endsWith(".commit")).sorted

  /** A driver whose local state is gone, so its next command restores the newest published generation. */
  private def newDriver(): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(state, "_openivm"))
    OpenIvmStateSync.resetForTesting()
  }

  it(
    "publishes a command's evidence with the state it acknowledges, and loses only a no-op refresh's to a lost driver"
  ) {
    val mv       = "rqd_lost_mv"
    val receipts = new CopyOnWriteArrayList[OpenIvmStateSync.StateSyncRequestReceipt]()
    sql("CREATE TABLE rqd_lost_src (k INT, v BIGINT) USING DELTA")
    sql("INSERT INTO rqd_lost_src VALUES (1, 10), (2, 20)")
    sql(s"CREATE MATERIALIZED VIEW $mv AS SELECT k, SUM(v) AS total, COUNT(*) AS n FROM rqd_lost_src GROUP BY k")
    sql("INSERT INTO rqd_lost_src VALUES (1, 1), (3, 30)")
    refreshMv(mv)
    val acknowledged = evidence(mv)
    acknowledged.map(_.get("operation").asText()) shouldBe Seq("create", "refresh")

    val published = commits
    OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(receipt => { receipts.add(receipt); () })
    try refreshMv(mv)
    finally OpenIvmStateSync.setStateSyncRequestReceiptHookForTesting(null)
    // Its only writes are diagnostic, so the generation that already covers it acknowledges it.
    commits shouldBe published
    receipts.asScala.map(_.outcome).toSet shouldBe Set("reused_committed_coverage")
    evidence(mv) should have size 3

    newDriver()
    evidence(mv) shouldBe acknowledged
    sql(s"VERIFY MATERIALIZED VIEW $mv").head().getAs[String]("status") shouldBe "PASS"
  }
}
