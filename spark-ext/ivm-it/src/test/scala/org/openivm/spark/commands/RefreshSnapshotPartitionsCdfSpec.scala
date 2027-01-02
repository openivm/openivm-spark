package org.openivm.spark.commands

import org.apache.spark.OpenIvmCostCountBus
import org.apache.spark.scheduler.{SparkListener, SparkListenerStageSubmitted}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.RemoveFile
import org.openivm.spark.common.{FeatureGate, SnapshotReplayPartitions, StatementSnapshots}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import java.io.File
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.util.{Base64, Random}
import java.util.concurrent.ConcurrentHashMap
import scala.jdk.CollectionConverters._

/** Replay follows the log size unless the session sets its width; snapshot lookup stays lazy. */
class RefreshSnapshotPartitionsCdfSpec extends IvmParitySpecBase("refresh-snapshot-partitions") with CdfMode {
  override protected def sparkMaster: String = "local[8]"

  override protected def extraSparkConf: Map[String, String] =
    Map(FeatureGate.StateSyncAsyncEnabledKey -> "false")

  private val partitionsKey = MvCommandHelper.SnapshotPartitionsKey
  private val body          = "SELECT id, v + 1 AS w FROM rsp_source WHERE v > 0"

  private def measured[A](body: => A): (A, Set[Int]) = {
    val counts = ConcurrentHashMap.newKeySet[Int]()
    val listener = new SparkListener {
      override def onStageSubmitted(e: SparkListenerStageSubmitted): Unit =
        e.stageInfo.rddInfos.filter(_.name.startsWith("Delta Table State")).foreach(r => counts.add(r.numPartitions))
    }
    OpenIvmCostCountBus.drain(spark.sparkContext)
    spark.sparkContext.addSparkListener(listener)
    try {
      val result = body
      OpenIvmCostCountBus.drain(spark.sparkContext)
      result -> counts.asScala.toSet
    } finally spark.sparkContext.removeSparkListener(listener)
  }

  private def refreshed(): Set[Int] = {
    DeltaLog.clearCache()
    val (_, counts) = measured(sql("REFRESH MATERIALIZED VIEW rsp_view"))
    assertMvCorrect("rsp_view", body)
    counts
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

  it("widens a large checkpoint replay within executor capacity without changing its actions or rows") {
    val location  = new File(warehouseDir, "large-replay").toPath
    val reference = new File(warehouseDir, "large-replay-reference").getAbsolutePath
    val inherited = spark.conf.getOption(partitionsKey)
    try {
      spark.conf.set(partitionsKey, "1")
      spark.range(4L).write.format("delta").save(location.toString)
      val commit    = location.resolve("_delta_log").resolve("00000000000000000001.json")
      val writer    = Files.newBufferedWriter(commit, UTF_8)
      val random    = new Random(731L)
      val bytes     = new Array[Byte](768)
      val deletedAt = Some(System.currentTimeMillis())
      try {
        (0 until 100000).foreach { i =>
          random.nextBytes(bytes)
          val path = s"removed-$i-${Base64.getUrlEncoder.withoutPadding().encodeToString(bytes)}"
          writer.write(RemoveFile(path, deletedAt, dataChange = false).json)
          writer.newLine()
        }
      } finally writer.close()
      val log    = DeltaLog.forTable(spark, new org.apache.hadoop.fs.Path(location.toUri))
      val before = log.update()
      log.checkpoint(before)
      before.stateDF.selectExpr("to_json(struct(*)) AS action").write.parquet(reference)

      DeltaLog.clearCache()
      spark.conf.unset(partitionsKey)
      val (_, widths) = measured {
        SnapshotReplayPartitions.withAutomatic(spark) {
          val cold            = DeltaLog.forTable(spark, new org.apache.hadoop.fs.Path(location.toUri))
          val snapshot        = StatementSnapshots.latest(cold)
          val checkpointBytes = snapshot.logSegment.checkpointProvider.topLevelFiles.map(_.getLen).sum
          checkpointBytes should be > (64L * 1024L * 1024L)
          val actual   = snapshot.stateDF.selectExpr("to_json(struct(*)) AS action")
          val expected = spark.read.parquet(reference)
          actual.exceptAll(expected).count() shouldBe 0L
          expected.exceptAll(actual).count() shouldBe 0L
        }
      }
      widths.exists(_ > 8) shouldBe true
      widths.forall(_ <= 2 * spark.sparkContext.defaultParallelism) shouldBe true
      spark.conf.getOption(partitionsKey) shouldBe None
      val actualRows   = spark.read.format("delta").load(location.toString)
      val expectedRows = spark.range(4L).toDF()
      actualRows.exceptAll(expectedRows).count() shouldBe 0L
      expectedRows.exceptAll(actualRows).count() shouldBe 0L
    } finally inherited.fold(spark.conf.unset(partitionsKey))(spark.conf.set(partitionsKey, _))
  }

  it("does not build a replay for version lookup and restores its setting when the scope fails") {
    val location  = new File(warehouseDir, "version-only-replay").toPath
    val inherited = spark.conf.getOption(partitionsKey)
    try {
      spark.conf.unset(partitionsKey)
      spark.range(2L).write.format("delta").save(location.toString)
      DeltaLog.clearCache()
      val log    = DeltaLog.forTable(spark, new org.apache.hadoop.fs.Path(location.toUri))
      val cached = spark.sparkContext.getPersistentRDDs.keySet
      val (_, widths) = measured {
        SnapshotReplayPartitions.withAutomatic(spark) {
          StatementSnapshots.latest(log).version shouldBe 0L
        }
      }
      widths shouldBe empty
      spark.sparkContext.getPersistentRDDs.keySet shouldBe cached
      spark.conf.getOption(partitionsKey) shouldBe None
      intercept[IllegalStateException] {
        SnapshotReplayPartitions.withAutomatic(spark) {
          throw new IllegalStateException("replay scope failed")
        }
      }
      spark.conf.getOption(partitionsKey) shouldBe None
    } finally inherited.fold(spark.conf.unset(partitionsKey))(spark.conf.set(partitionsKey, _))
  }
}
