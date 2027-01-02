package org.openivm.spark.commands

import java.util.UUID
import java.util.concurrent.{CountDownLatch, TimeUnit}

import org.apache.spark.{OpenIvmCancellationGate, OpenIvmCostCountBus, TaskContext}
import org.apache.spark.scheduler.{
  SparkListener,
  SparkListenerEvent,
  SparkListenerJobStart,
  SparkListenerStageCompleted,
  SparkListenerStageSubmitted
}
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.ui.SparkListenerSQLExecutionEnd
import org.apache.spark.sql.types.{IntegerType, StructField, StructType}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.collection.mutable
import scala.concurrent.{Await, ExecutionContext, Future, Promise}
import scala.concurrent.duration._
import scala.util.Try

class RowExistenceSpec extends IvmParitySpecBase("row-existence") with CdfMode {
  override protected def sparkMaster: String = "local[4]"
  override protected def extraSparkConf: Map[String, String] = Map(
    "spark.sql.adaptive.enabled"                              -> "false",
    "spark.sql.limit.initialNumPartitions"                    -> "1",
    "spark.sql.classic.shuffleDependency.fileCleanup.enabled" -> "true"
  )

  private def rows(partitions: Int)(make: Int => Iterator[Row]): DataFrame = {
    val data = spark.sparkContext.parallelize(0 until partitions, partitions).mapPartitionsWithIndex {
      case (index, _) => make(index)
    }
    spark.createDataFrame(data, StructType(Seq(StructField("value", IntegerType, nullable = false))))
  }

  private def measured(frame: DataFrame): (Boolean, Vector[SparkListenerJobStart]) = {
    val context = spark.sparkContext
    val jobs    = mutable.ArrayBuffer.empty[SparkListenerJobStart]
    val listener = new SparkListener {
      override def onJobStart(event: SparkListenerJobStart): Unit = jobs.synchronized(jobs += event)
    }
    OpenIvmCostCountBus.drain(context)
    context.addSparkListener(listener)
    try {
      val result = ClockedCdf.nonEmpty(frame)
      OpenIvmCostCountBus.drain(context)
      result -> jobs.synchronized(jobs.toVector)
    } finally context.removeSparkListener(listener)
  }

  it("checks every empty partition in one round") {
    val (present, jobs) = measured(rows(32)(_ => Iterator.empty))
    present shouldBe false
    jobs.size shouldBe 1
    jobs.head.stageInfos.last.numTasks shouldBe 32
    Option(jobs.head.properties.getProperty("spark.sql.execution.id")) should not be empty
  }

  it("finds a row in the last partition in one round") {
    val (present, jobs) = measured(rows(32)(index => if (index == 31) Iterator(Row(1)) else Iterator.empty))
    present shouldBe true
    jobs.size shouldBe 1
    jobs.head.stageInfos.last.numTasks shouldBe 32
  }

  it("keeps a single-partition probe to one job and stops at its first row") {
    val frame =
      rows(1)(_ => Iterator(Row(1)) ++ Iterator.continually(throw new IllegalStateException("read past witness")))
    val (present, jobs) = measured(frame)
    present shouldBe true
    jobs.size shouldBe 1
    jobs.head.stageInfos.last.numTasks shouldBe 1
    measured(rows(1)(_ => Iterator.empty))._1 shouldBe false
    ClockedCdf.nonEmpty(spark.emptyDataFrame) shouldBe false
  }

  it("keeps local rows and empty local inputs on the driver") {
    val (present, jobs) = measured(spark.sql("SELECT * FROM VALUES (1), (2) AS t(value)"))
    present shouldBe true
    jobs shouldBe empty
    val (emptyPresent, emptyJobs) = measured(spark.emptyDataFrame)
    emptyPresent shouldBe false
    emptyJobs shouldBe empty
  }

  it("propagates a partition failure rather than proving emptiness") {
    val frame = rows(8)(index =>
      if (index == 7) throw new IllegalStateException("row-existence-partition-failure") else Iterator.empty
    )
    val error = intercept[Exception](ClockedCdf.nonEmpty(frame))
    Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).exists { cause =>
      Option(cause.getMessage).exists(_.contains("row-existence-partition-failure"))
    } shouldBe true
  }

  it("cancels the remaining partitions after a witness without interrupting their threads") {
    val context = spark.sparkContext
    val tag     = "row-existence-hit-" + UUID.randomUUID()
    val frame = rows(8) { index =>
      if (index == 0) {
        val task = TaskContext.get()
        RowExistenceSpec.waiting.countDown()
        try {
          while (!task.isInterrupted()) Thread.sleep(10L)
          RowExistenceSpec.cancelled.countDown()
        } finally RowExistenceSpec.finished.countDown()
        Iterator.empty
      } else if (index == 1) {
        require(RowExistenceSpec.waiting.await(30L, TimeUnit.SECONDS), "Sibling partition never started")
        Iterator(Row(1))
      } else Iterator.empty
    }
    val result = Future {
      context.addJobTag(tag)
      context.setLocalProperty("spark.job.interruptOnCancel", "true")
      try ClockedCdf.nonEmpty(frame) -> context.getLocalProperty("spark.job.interruptOnCancel")
      finally {
        context.setLocalProperty("spark.job.interruptOnCancel", null)
        context.removeJobTag(tag)
      }
    }(ExecutionContext.global)
    try {
      Await.result(result, 30.seconds) shouldBe (true -> "true")
      RowExistenceSpec.finished.await(30L, TimeUnit.SECONDS) shouldBe true
      RowExistenceSpec.cancelled.getCount shouldBe 0L
    } finally context.cancelJobsWithTag(tag)
  }

  it("propagates external cancellation and preserves the caller's job tags") {
    val context = spark.sparkContext
    val tag     = "row-existence-" + UUID.randomUUID()
    val started = new CountDownLatch(1)
    val listener = new SparkListener {
      override def onJobStart(event: SparkListenerJobStart): Unit =
        if (Option(event.properties.getProperty("spark.job.tags")).exists(_.split(",").contains(tag)))
          started.countDown()
    }
    val frame = rows(8) { _ =>
      val task = TaskContext.get()
      while (!task.isInterrupted()) Thread.sleep(10L)
      Iterator.empty
    }
    context.addSparkListener(listener)
    val result = Future {
      context.addJobTag(tag)
      try Try(ClockedCdf.nonEmpty(frame))
      finally context.removeJobTag(tag)
    }(ExecutionContext.global)
    try {
      started.await(30L, TimeUnit.SECONDS) shouldBe true
      context.cancelJobsWithTag(tag)
      Await.result(result, 30.seconds).isFailure shouldBe true
    } finally {
      context.cancelJobsWithTag(tag)
      context.removeSparkListener(listener)
    }
  }

  it("ends a cancelled shuffle job before SQL cleanup without retrying a concurrent query") {
    import org.apache.spark.sql.functions.{spark_partition_id, udf}
    val context    = spark.sparkContext
    val executions = mutable.Map.empty[Int, Long]
    val cancelled  = Promise[(Long, Int, String)]()
    val events     = mutable.ArrayBuffer.empty[(String, Long)]
    val attempts   = mutable.ArrayBuffer.empty[Int]
    val gate       = new OpenIvmCancellationGate
    context.register(gate)
    val listener = new SparkListener {
      override def onJobStart(event: SparkListenerJobStart): Unit =
        Option(event.properties.getProperty("spark.sql.execution.id")).foreach { id =>
          executions.synchronized(executions(event.stageIds.max) = id.toLong)
        }
      // Spark wakes JobWaiter before posting JobEnd, but after posting the cancelled StageCompleted.
      override def onStageCompleted(event: SparkListenerStageCompleted): Unit =
        event.stageInfo.failureReason.foreach { reason =>
          val stage = event.stageInfo.stageId
          executions.synchronized(executions.get(stage)).foreach { id =>
            events.synchronized(events += "stage" -> stage.toLong)
            cancelled.trySuccess((id, stage, reason))
          }
        }
      override def onStageSubmitted(event: SparkListenerStageSubmitted): Unit =
        attempts.synchronized(attempts += event.stageInfo.attemptNumber())
      override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
        case end: SparkListenerSQLExecutionEnd => events.synchronized(events += "sql" -> end.executionId)
        case _                                 => ()
      }
    }
    val peerWait = udf((_: Int) => {
      RowExistenceSpec.peerStarted.countDown()
      require(RowExistenceSpec.peerRelease.await(30L, TimeUnit.SECONDS), "Concurrent query was not released")
      true
    }).asNondeterministic()
    val witness = udf((partition: Int) => {
      if (partition == 0) {
        val task = TaskContext.get()
        RowExistenceSpec.shuffleWaiting.countDown()
        while (!task.isInterrupted()) Thread.sleep(10L)
        false
      } else if (partition == 1) {
        require(RowExistenceSpec.shuffleWaiting.await(30L, TimeUnit.SECONDS), "Shuffle sibling never started")
        gate.add(1)
        true
      } else false
    }).asNondeterministic()
    val peer  = spark.range(0L, 64L, 1L, 4).repartition(2).where(peerWait(spark_partition_id()))
    val probe = spark.range(0L, 64L, 1L, 4).repartition(4).where(witness(spark_partition_id())).toDF()
    context.addSparkListener(listener)
    val concurrent = Future(peer.count())(ExecutionContext.global)
    try {
      RowExistenceSpec.peerStarted.await(30L, TimeUnit.SECONDS) shouldBe true
      val returned = new CountDownLatch(1)
      val result = Future {
        try ClockedCdf.nonEmpty(probe)
        finally returned.countDown()
      }(ExecutionContext.global)
      gate.holdCancellation(context, returned)
      Await.result(result, 30.seconds) shouldBe true
      val (executionId, stageId, reason) = Await.result(cancelled.future, 30.seconds)
      reason should include regex "(?i)cancel"
      RowExistenceSpec.peerRelease.countDown()
      Await.result(concurrent, 30.seconds) shouldBe 64L
      OpenIvmCostCountBus.drain(context)
      attempts.synchronized(attempts.toVector).forall(_ == 0) shouldBe true
      val observed = events.synchronized(events.toVector)
      val end      = observed.indexOf("sql" -> executionId)
      val stageEnd = observed.indexOf("stage" -> stageId.toLong)
      end should be >= 0
      stageEnd should be >= 0
      stageEnd should be < end
    } finally {
      gate.release()
      RowExistenceSpec.peerRelease.countDown()
      context.removeSparkListener(listener)
    }
  }
}

private object RowExistenceSpec {
  val waiting        = new CountDownLatch(1)
  val cancelled      = new CountDownLatch(1)
  val finished       = new CountDownLatch(1)
  val peerStarted    = new CountDownLatch(2)
  val peerRelease    = new CountDownLatch(1)
  val shuffleWaiting = new CountDownLatch(1)
}
