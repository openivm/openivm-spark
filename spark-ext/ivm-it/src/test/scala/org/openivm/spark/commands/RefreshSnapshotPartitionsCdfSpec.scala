package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageSubmitted}
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters._

/** The Delta states a refresh loads have few partitions, unless the session sets their number. */
class RefreshSnapshotPartitionsCdfSpec extends IvmParitySpecBase("refresh-snapshot-partitions") with CdfMode {
  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val partitionsKey = MvCommandHelper.SnapshotPartitionsKey
  private val body          = "SELECT id, v + 1 AS w FROM rsp_source WHERE v > 0"

  /** Refreshes the view and returns the partition counts of the Delta states that ran stages meanwhile. */
  private def refreshed(): Set[Int] = {
    val counts = ConcurrentHashMap.newKeySet[Int]()
    val listener = new SparkListener {
      override def onStageSubmitted(e: SparkListenerStageSubmitted): Unit =
        e.stageInfo.rddInfos.filter(_.name.startsWith("Delta Table State")).foreach(r => counts.add(r.numPartitions))
    }
    // The refresh then loads every state itself.
    DeltaLog.clearCache()
    OpenIvmCostCountBus.drain(spark.sparkContext)
    spark.sparkContext.addSparkListener(listener)
    try {
      sql("REFRESH MATERIALIZED VIEW rsp_view")
      OpenIvmCostCountBus.drain(spark.sparkContext)
    } finally spark.sparkContext.removeSparkListener(listener)
    assertMvCorrect("rsp_view", body)
    counts.asScala.toSet
  }

  it("loads table states over few partitions and keeps the number a session sets") {
    val inherited = spark.conf.getOption(partitionsKey)
    val few       = MvCommandHelper.RefreshSnapshotPartitions.toInt
    try {
      spark.conf.unset(partitionsKey)
      sql("CREATE TABLE rsp_source (id INT, v INT) USING DELTA")
      sql("INSERT INTO rsp_source VALUES (1, 1), (2, 2)")
      sql(s"CREATE MATERIALIZED VIEW rsp_view AS $body")
      sql("INSERT INTO rsp_source VALUES (3, 3)")
      refreshed() should contain(few)
      spark.conf.getOption(partitionsKey) shouldBe None

      spark.conf.set(partitionsKey, "3")
      sql("INSERT INTO rsp_source VALUES (4, 4)")
      val chosen = refreshed()
      chosen should contain(3)
      chosen should not contain few
    } finally inherited.fold(spark.conf.unset(partitionsKey))(spark.conf.set(partitionsKey, _))
  }
}
