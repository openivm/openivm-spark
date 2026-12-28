package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

/** The Delta state a refresh loads has few partitions, unless the session sets their number. */
class RefreshSnapshotPartitionsCdfSpec extends IvmParitySpecBase("refresh-snapshot-partitions") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val partitionsKey = MvCommandHelper.SnapshotPartitionsKey
  private val body          = "SELECT id, v + 1 AS w FROM rsp_source WHERE v > 0"

  /** Delta reads the active session when it first reconstructs a snapshot, not when it commits a version. */
  private def refreshed(): Int = {
    val location   = sql("DESCRIBE DETAIL rsp_source").head().getAs[String]("location")
    var partitions = Option.empty[Int]
    CommandConcurrencyInjection.withBeforeRefreshApply {
      val active = SparkSession.getActiveSession.get
      val state  = DeltaLog.forTable(active, location).getSnapshotAt(0L).stateDS
      partitions = Some(state.rdd.getNumPartitions)
    } {
      sql("REFRESH MATERIALIZED VIEW rsp_view")
    }
    assertMvCorrect("rsp_view", body)
    partitions.getOrElse(fail("refresh did not reach the apply phase"))
  }

  it("loads table states over few partitions and keeps the number a session sets") {
    val inherited = spark.conf.getOption(partitionsKey)
    try {
      spark.conf.unset(partitionsKey)
      sql("CREATE TABLE rsp_source (id INT, v INT) USING DELTA")
      sql("INSERT INTO rsp_source VALUES (1, 1), (2, 2)")
      sql(s"CREATE MATERIALIZED VIEW rsp_view AS $body")
      sql("INSERT INTO rsp_source VALUES (3, 3)")
      refreshed() shouldBe MvCommandHelper.RefreshSnapshotPartitions.toInt
      spark.conf.getOption(partitionsKey) shouldBe None

      spark.conf.set(partitionsKey, "3")
      sql("INSERT INTO rsp_source VALUES (4, 4)")
      refreshed() shouldBe 3
    } finally inherited.fold(spark.conf.unset(partitionsKey))(spark.conf.set(partitionsKey, _))
  }
}
