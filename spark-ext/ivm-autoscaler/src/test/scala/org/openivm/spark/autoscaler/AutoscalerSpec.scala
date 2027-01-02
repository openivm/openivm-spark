package org.openivm.spark.autoscaler

import com.fasterxml.jackson.databind.{JsonNode, ObjectMapper}
import org.apache.hadoop.fs.{FileStatus, Path => HadoopPath, RawLocalFileSystem}
import org.apache.spark.openivm.{ExecutorLimits, TaskEvents}
import org.apache.spark.openivm.ExecutorLimits.Range
import org.apache.spark.sql.SparkSession
import org.scalatest.concurrent.Eventually
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Millis, Seconds, Span}

import java.lang.management.ManagementFactory
import java.net.URI
import java.nio.file.{Files, Path}
import java.util.concurrent.CountDownLatch

/** A storage that never answers when a folder is listed. */
class SilentFileSystem extends RawLocalFileSystem {
  override def getUri: URI = URI.create("silent:///")
  override def listStatus(folder: HadoopPath): Array[FileStatus] = {
    new CountDownLatch(1).await()
    Array.empty
  }
}

/** Real executors that Spark's own dynamic allocation starts and retires. */
class AutoscalerSpec extends AnyFunSpec with Matchers with Eventually {

  implicit override val patienceConfig: PatienceConfig = PatienceConfig(Span(60, Seconds), Span(100, Millis))

  private def application[A](settings: (String, String)*)(body: SparkSession => A): A = {
    val jvm = ManagementFactory.getRuntimeMXBean.getInputArguments.toArray.map(_.toString)
    val builder = SparkSession
      .builder()
      .master("local-cluster[4,2,1024]")
      .appName("autoscaler")
      .config("spark.sql.extensions", classOf[OpenIvmAutoscalerExtension].getName)
      .config("spark.dynamicAllocation.enabled", "true")
      .config("spark.dynamicAllocation.shuffleTracking.enabled", "true")
      .config("spark.dynamicAllocation.minExecutors", "1")
      .config("spark.dynamicAllocation.maxExecutors", "4")
      .config("spark.dynamicAllocation.executorIdleTimeout", "2s")
      .config("spark.executor.cores", "2")
      .config("spark.executor.memory", "512m")
      .config("spark.openivm.autoscaler.arrivalTime", "15s")
      .config("spark.executor.extraClassPath", sys.props("java.class.path"))
      .config("spark.executor.extraJavaOptions", jvm.filter(_.startsWith("--add-")).mkString(" "))
      .config("spark.executorEnv.JAVA_HOME", sys.props("java.home"))
      .config("spark.executorEnv.SPARK_SQL_TESTING", "1")
      .config(
        "spark.executorEnv.SPARK_SCALA_VERSION",
        util.Properties.versionNumberString.split('.').take(2).mkString(".")
      )
    val spark = settings.foldLeft(builder) { case (b, (key, value)) => b.config(key, value) }.getOrCreate()
    try body(spark)
    finally spark.stop()
  }

  private def threads: Seq[String] = Thread.getAllStackTraces.keySet.toArray.toSeq.map(_.asInstanceOf[Thread].getName)

  private def executors(spark: SparkSession): Int = spark.sparkContext.statusTracker.getExecutorInfos.length - 1

  private def sleep(spark: SparkSession, tasks: Int, seconds: Int): Unit =
    spark.sparkContext.parallelize(0 until tasks, tasks).foreach(_ => Thread.sleep(seconds * 1000L))

  /** A quiet step, then one that needs all four executors. Returns how many were there when it started. */
  private def pipeline(spark: SparkSession): Int = {
    def begin(step: String): Unit = {
      spark.sparkContext.setJobDescription(s"model.project.$step")
      spark.sql("SELECT 1").collect()
    }
    begin("quiet")
    sleep(spark, tasks = 1, seconds = 25)
    val ready = executors(spark)
    begin("large")
    sleep(spark, tasks = 48, seconds = 2)
    ready
  }

  private def records(folder: Path): Seq[JsonNode] =
    Option(folder.resolve("runs").toFile.listFiles()).toSeq.flatten
      .filter(_.getName.endsWith(".json"))
      .sortBy(_.getName)
      .map(new ObjectMapper().readTree(_))

  it("has the executors ready before a step that needed them in the last run") {
    val folder = Files.createTempDirectory("autoscaler")
    val on = Seq("spark.openivm.autoscaler.enabled" -> "true", "spark.openivm.autoscaler.historyUri" -> folder.toString)
    application(on: _*)(pipeline) shouldBe 1
    val first = records(folder)
    first should have size 1
    first.head.path("finished").asBoolean() shouldBe true
    first.head.path("marks_ms").size() shouldBe 2
    first.head.path("core_hours").path("tasks_ran").asDouble() should be > 0.0
    application(on: _*)(pipeline) shouldBe 4
    records(folder) should have size 2
  }

  it("doesn't predict from a run with another setup") {
    val folder = Files.createTempDirectory("autoscaler")
    val on = Seq("spark.openivm.autoscaler.enabled" -> "true", "spark.openivm.autoscaler.historyUri" -> folder.toString)
    application(on: _*)(pipeline) shouldBe 1
    application(on :+ ("spark.default.parallelism" -> "7"): _*)(pipeline) shouldBe 1
  }

  it("hands over to Spark's own allocation when it fails") {
    application(
      "spark.openivm.autoscaler.enabled"        -> "true",
      "spark.openivm.autoscaler.maxExecutors"   -> "1",
      "spark.openivm.autoscaler.test.failAfter" -> "5s"
    ) { spark =>
      val job = new Thread(() => sleep(spark, tasks = 64, seconds = 2))
      job.start()
      // Only the configured maximum allows four; the autoscaler's own is one.
      eventually(executors(spark) shouldBe 4)
      job.join()
      eventually(executors(spark) shouldBe 1)
    }
  }

  it("ends when its stop file appears, also where its run records can't be read") {
    val folder = Files.createTempDirectory("autoscaler")
    Files.createDirectory(folder.resolve("runs"))
    application(
      "spark.hadoop.fs.silent.impl"           -> classOf[SilentFileSystem].getName,
      "spark.openivm.autoscaler.enabled"      -> "true",
      "spark.openivm.autoscaler.maxExecutors" -> "2",
      "spark.openivm.autoscaler.historyUri"   -> s"silent://$folder"
    ) { spark =>
      val job = new Thread(() => sleep(spark, tasks = 96, seconds = 2))
      job.start()
      eventually(executors(spark) shouldBe 2)
      Thread.sleep(5000L)
      executors(spark) shouldBe 2
      TaskEvents.listeners[DemandListener](spark.sparkContext) should have size 1
      Files.createFile(folder.resolve(RunHistory.StopFile))
      eventually(executors(spark) shouldBe 4)
      eventually(TaskEvents.listeners[DemandListener](spark.sparkContext) shouldBe empty)
      job.join()
    }
  }

  it("holds a fixed maximum and leaves the configured one to its readers") {
    application(
      "spark.openivm.autoscaler.enabled"      -> "true",
      "spark.openivm.autoscaler.limitOnly"    -> "true",
      "spark.openivm.autoscaler.maxExecutors" -> "2"
    ) { spark =>
      val job = new Thread(() => sleep(spark, tasks = 48, seconds = 2))
      job.start()
      eventually(executors(spark) shouldBe 2)
      Thread.sleep(8000L)
      executors(spark) shouldBe 2
      spark.sparkContext.getConf.get("spark.dynamicAllocation.maxExecutors") shouldBe "4"
      job.join()
      eventually(executors(spark) shouldBe 1)
    }
  }

  it("learns the maximum from the last run") {
    val folder = Files.createTempDirectory("autoscaler")
    val on = Seq("spark.openivm.autoscaler.enabled" -> "true", "spark.openivm.autoscaler.historyUri" -> folder.toString)
    application(on: _*) { spark =>
      spark.sparkContext.setJobDescription("model.project.step")
      spark.sql("SELECT 1").collect()
      sleep(spark, tasks = 4, seconds = 15)
    }
    records(folder) should have size 1
    application(
      on ++ Seq("spark.openivm.autoscaler.limitOnly" -> "true", "spark.openivm.autoscaler.slowdown" -> "0"): _*
    ) { spark =>
      Thread.sleep(8000L)
      val job = new Thread(() => sleep(spark, tasks = 48, seconds = 2))
      job.start()
      eventually(executors(spark) shouldBe 2)
      Thread.sleep(8000L)
      executors(spark) shouldBe 2
      job.join()
    }
  }

  it("orders executors before the application has run anything") {
    application() { spark =>
      ExecutorLimits.of(spark.sparkContext).get.set(Range(4, 4))
      eventually(executors(spark) shouldBe 4)
    }
  }

  it("starts nothing unless it's switched on") {
    application() { spark =>
      spark.sql("SELECT 1").collect()
      threads should not contain "openivm-autoscaler"
      TaskEvents.listeners[DemandListener](spark.sparkContext) shouldBe empty
    }
  }
}
