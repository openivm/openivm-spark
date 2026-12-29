package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.streaming.Trigger
import org.openivm.spark.common.FeatureGate
import org.scalatest.funspec.AnyFunSpec

import java.io.File
import java.nio.file.Files

class StreamingStatePartitionsSpec extends AnyFunSpec with StreamingTableTestFixture {

  private val StateProviderKey = "spark.sql.streaming.stateStore.providerClass"
  private val RocksDbProvider =
    "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
  private val ShufflePartitionsKey = "spark.sql.shuffle.partitions"

  describe("streaming state partitions") {
    it("pins the default on a new checkpoint and keeps its count across restarts") {
      withConfig(FeatureGate.StreamingStatePartitionsKey, None) {
        withStateProvider(Some(RocksDbProvider)) {
          val source = "strt_partitions_resume_source"
          val target = "strt_partitions_resume_target"
          createSource(source)

          val first = createStreaming(
            target,
            readStream(source).groupBy("part").count(),
            s"SELECT part, count(*) AS count FROM STREAM $source GROUP BY part",
            options = Map("outputMode" -> "complete")
          )
          val queryId    = first.queryId.get
          val firstRunId = first.runId.get
          val native     = spark.streams.get(queryId)
          native should not be null
          native.id.toString shouldBe queryId
          native.runId.toString shouldBe firstRunId
          spark.streams.active.map(_.id.toString) should contain(queryId)
          insertRange(source, 64)
          native.processAllAvailable()

          statePartitionIds(target).size shouldBe 4
          spark.conf.get(ShufflePartitionsKey) shouldBe "1"
          assertBagEqual(target, fullRecompute(source))

          spark.streams.resetTerminated()
          native.stop()
          spark.streams.awaitAnyTermination(30000L) shouldBe true
          spark.streams.resetTerminated()
          spark.streams.awaitAnyTermination(10L) shouldBe false
          native.awaitTermination(30000L) shouldBe true
          spark.streams.get(queryId) shouldBe null
          spark.conf.set(FeatureGate.StreamingStatePartitionsKey, "2")
          spark.conf.set(ShufflePartitionsKey, "2")
          spark.sql(s"INSERT INTO `$source` VALUES (64, '64', '64')").collect()
          val resumed = createStreaming(
            target,
            readStream(source).groupBy("part").count(),
            s"SELECT part, count(*) AS count FROM STREAM $source GROUP BY part",
            options = Map("outputMode" -> "complete")
          )
          val resumedNative = spark.streams.get(queryId)
          resumedNative should not be null
          resumedNative.id.toString shouldBe queryId
          resumedNative.runId.toString shouldBe resumed.runId.get
          resumedNative.runId.toString should not be firstRunId
          spark.streams.active.map(_.id.toString) should contain(queryId)
          resumedNative.processAllAvailable()

          statePartitionIds(target).size shouldBe 4
          spark.conf.get(ShufflePartitionsKey) shouldBe "2"
          resumed.definitionHash shouldBe first.definitionHash
          assertBagEqual(target, fullRecompute(source))
          resumedNative.stop()
          resumedNative.awaitTermination(30000L) shouldBe true
        }
      }
    }

    it("uses an explicit positive partition count for a new checkpoint") {
      withConfig(FeatureGate.StreamingStatePartitionsKey, Some("2")) {
        withStateProvider(Some(RocksDbProvider)) {
          val source = "strt_partitions_config_source"
          val target = "strt_partitions_config_target"
          createSource(source)
          insertRange(source, 64)

          val status = createStreaming(
            target,
            readStream(source).groupBy("part").count(),
            s"SELECT part, count(*) AS count FROM STREAM $source GROUP BY part",
            options = Map("outputMode" -> "complete")
          )
          process(status)

          statePartitionIds(target).size shouldBe 2
          assertBagEqual(target, fullRecompute(source))
        }
      }
    }

    it("inherits Spark's configured count when asked") {
      withConfig(ShufflePartitionsKey, Some("1")) {
        withConfig(FeatureGate.StreamingStatePartitionsKey, Some("inherit")) {
          withStateProvider(Some(RocksDbProvider)) {
            val source = "strt_partitions_inherit_source"
            val target = "strt_partitions_inherit_target"
            createSource(source)
            insertRange(source, 64)

            val status = createStreaming(
              target,
              readStream(source).groupBy("part").count(),
              s"SELECT part, count(*) AS count FROM STREAM $source GROUP BY part",
              options = Map("outputMode" -> "complete")
            )
            process(status)

            statePartitionIds(target).size shouldBe 1
            assertBagEqual(target, fullRecompute(source))
          }
        }
      }
    }

    it("reduces state files written by one micro-batch from the 500-partition baseline") {
      withConfig(FeatureGate.StreamingStatePartitionsKey, None) {
        withStateProvider(Some(RocksDbProvider)) {
          val source = "strt_partitions_measure_source"
          val target = "strt_partitions_measure_target"
          createSource(source)
          insertRange(source, 4000)
          val temp                   = Files.createTempDirectory("openivm-state-partitions-").toFile
          val priorShufflePartitions = spark.conf.get(ShufflePartitionsKey)
          try {
            val baselineCheckpoint = new File(temp, "baseline-checkpoint")
            val baselineOutput     = new File(temp, "baseline-output")
            spark.conf.set(ShufflePartitionsKey, "500")
            val baseline = readStream(source)
              .groupBy("part")
              .count()
              .writeStream
              .format("delta")
              .outputMode("complete")
              .option("path", baselineOutput.toURI.toString)
              .option("checkpointLocation", baselineCheckpoint.toURI.toString)
              .trigger(Trigger.AvailableNow())
              .start()
            try baseline.awaitTermination()
            finally if (baseline.isActive) baseline.stop()

            val baselinePath  = new Path(baselineCheckpoint.toURI.toString)
            val baselineFiles = stateFileCount(new Path(baselinePath, "state"))
            statePartitionIds(baselinePath).size shouldBe 500

            spark.conf.set(ShufflePartitionsKey, priorShufflePartitions)
            val status = createStreaming(
              target,
              readStream(source).groupBy("part").count(),
              s"SELECT part, count(*) AS count FROM STREAM $source GROUP BY part",
              options = Map("outputMode" -> "complete", "trigger" -> "availableNow")
            )
            val query = status.queryId.flatMap(id => StreamingTableRegistry.queryById(spark, id)).getOrElse {
              fail(s"No native query for ${status.tableName}")
            }
            query.awaitTermination()
            val pinnedFiles = stateFileCount(new Path(targetPath(target), "_openivm-checkpoint/state"))

            baselineFiles should be > (pinnedFiles * 10L)
            statePartitionIds(target).size shouldBe 4
            assertBagEqual(target, fullRecompute(source))
          } finally {
            spark.conf.set(ShufflePartitionsKey, priorShufflePartitions)
            deleteRecursively(temp)
          }
        }
      }
    }
  }

  private def insertRange(source: String, rows: Int): Unit =
    spark
      .sql(
        s"INSERT INTO `$source` SELECT CAST(id AS INT), CAST(id AS STRING), CAST(id AS STRING) FROM range($rows)"
      )
      .collect()

  private def fullRecompute(source: String): String =
    s"SELECT part, count(*) AS count FROM `$source` GROUP BY part"

  private def statePartitionIds(target: String): Set[String] =
    statePartitionIds(new Path(targetPath(target), "_openivm-checkpoint"))

  private def statePartitionIds(checkpoint: Path): Set[String] = {
    val operator = new Path(new Path(checkpoint, "state"), "0")
    val fs       = operator.getFileSystem(spark.sessionState.newHadoopConf())
    if (!fs.exists(operator)) Set.empty
    else
      fs.listStatus(operator)
        .iterator
        .filter(_.isDirectory)
        .map(_.getPath.getName)
        .filter(_.matches("[0-9]+"))
        .toSet
  }

  private def stateFileCount(root: Path): Long = {
    val files = Files.walk(java.nio.file.Paths.get(root.toUri))
    try {
      val iterator = files.iterator()
      var count    = 0L
      while (iterator.hasNext) {
        if (Files.isRegularFile(iterator.next())) count += 1L
      }
      count
    } finally files.close()
  }

  private def withConfig[A](key: String, value: Option[String])(body: => A): A = {
    val previous = spark.conf.getOption(key)
    value match {
      case Some(configured) => spark.conf.set(key, configured)
      case None             => spark.conf.unset(key)
    }
    try body
    finally
      previous match {
        case Some(configured) => spark.conf.set(key, configured)
        case None             => spark.conf.unset(key)
      }
  }

  private def withStateProvider[A](provider: Option[String])(body: => A): A =
    withConfig(StateProviderKey, provider)(body)

  private def deleteRecursively(file: File): Unit = {
    if (file.isDirectory) Option(file.listFiles()).foreach(_.foreach(deleteRecursively))
    if (!file.delete()) throw new IllegalStateException(s"Could not delete '${file.getAbsolutePath}'")
  }
}
