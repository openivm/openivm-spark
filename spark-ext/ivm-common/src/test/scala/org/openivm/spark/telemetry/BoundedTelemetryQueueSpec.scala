package org.openivm.spark.telemetry

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.util.UUID
import java.util.concurrent.{Callable, ConcurrentHashMap, CountDownLatch, Executors, TimeUnit}

import com.codahale.metrics.MetricRegistry
import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.conf.Configuration
import org.apache.spark.SparkConf
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

class BoundedTelemetryQueueSpec extends AnyFunSpec with Matchers {
  private val json = new ObjectMapper()
  private def remove(file: File): Unit = {
    if (file.isDirectory) Option(file.listFiles()).foreach(_.foreach(remove))
    file.delete()
    ()
  }

  describe("bounded telemetry queue") {
    it("is disabled by default and publishes valid JSONL and a UTC manifest when enabled") {
      val root = new File(s"target/queue-spec-${UUID.randomUUID()}")
      try {
        val conf = new SparkConf(false)
        BoundedTelemetryQueue.configured(conf, new Configuration()) shouldBe None
        root.exists() shouldBe false
        conf.set(BoundedTelemetryQueue.EnabledKey, "true")
        conf.set(BoundedTelemetryQueue.UriKey, root.toURI.toString)
        val q = BoundedTelemetryQueue.configured(conf, new Configuration()).get
        q.offer("OPENIVM_EXECUTION_SPAN {\"duration_ms\":3}") shouldBe true
        q.shutdown(10000) shouldBe true
        q.health.published shouldBe 1L
        val files   = root.listFiles().toSeq
        val records = files.filter(_.getName.endsWith(".jsonl"))
        records.size shouldBe 1
        val data = new String(Files.readAllBytes(records.head.toPath), StandardCharsets.UTF_8)
        json.readTree(data).get("duration_ms").asInt() shouldBe 3
        val manifest = files.find(_.getName.endsWith("-manifest.json")).get
        val m        = json.readTree(Files.readAllBytes(manifest.toPath))
        m.get("published").asLong() shouldBe 1L
        m.get("started_at").asText().endsWith("Z") shouldBe true
        m.get("finished_at").asText().endsWith("Z") shouldBe true
      } finally remove(root)
    }

    it("drops immediately when saturated and accounts for failures and shutdown") {
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val writer = new BoundedTelemetryQueue.Writer {
        override def record(line: String): Unit = {
          entered.countDown()
          release.await()
          throw new IllegalStateException("unavailable")
        }
        override def manifest(value: String): Unit = ()
      }
      val other = new BoundedTelemetryQueue.Writer {
        override def record(line: String): Unit    = ()
        override def manifest(value: String): Unit = ()
      }
      val conf = new Configuration(false)
      val q = new BoundedTelemetryQueue(
        1,
        100,
        writer,
        Some(BoundedTelemetryQueue.Destination("file:/local", conf)),
        Seq(other -> BoundedTelemetryQueue.Destination("abfss://fs@account/path", conf))
      )
      try {
        q.offer("{}") shouldBe true
        entered.await(10, TimeUnit.SECONDS) shouldBe true
        q.offer("{}") shouldBe true
        q.offer("{}") shouldBe false
        q.offer("x" * 101) shouldBe false
        q.shutdown(1) shouldBe false
        q.offer("{}") shouldBe false
      } finally release.countDown()
      q.shutdown(10000) shouldBe true
      val h = q.health
      h.accepted shouldBe 2L
      h.exportFailures shouldBe 2L
      h.droppedFull shouldBe 1L
      h.droppedOversized shouldBe 1L
      h.droppedClosed shouldBe 1L
      h.published shouldBe 0L
      h.destinations("local").dropped shouldBe 3L
      h.destinations("abfss").dropped shouldBe 3L
      h.destinations("local").exportFailures shouldBe 2L
      h.destinations("abfss").published shouldBe 2L
    }

    it("accepts racing producers without dropping records when capacity is available") {
      val producers = 8
      val perThread = 1000
      val received  = ConcurrentHashMap.newKeySet[String]()
      val writer = new BoundedTelemetryQueue.Writer {
        override def record(line: String): Unit    = { received.add(line); () }
        override def manifest(value: String): Unit = ()
      }
      val q       = new BoundedTelemetryQueue(producers * perThread, 100, writer)
      val pool    = Executors.newFixedThreadPool(producers)
      val ready   = new CountDownLatch(producers)
      val release = new CountDownLatch(1)
      try {
        val offers = (0 until producers).map { producer =>
          pool.submit(new Callable[Int] {
            override def call(): Int = {
              ready.countDown()
              release.await()
              (0 until perThread).count(i => q.offer(s"""{"id":${producer * perThread + i}}"""))
            }
          })
        }
        ready.await(10, TimeUnit.SECONDS) shouldBe true
        release.countDown()
        offers.map(_.get(10, TimeUnit.SECONDS)).sum shouldBe producers * perThread
        q.shutdown(10000) shouldBe true
        received.size() shouldBe producers * perThread
        q.health.accepted shouldBe producers.toLong * perThread
        q.health.published shouldBe q.health.accepted
        q.health.droppedContended shouldBe 0L
        q.health.droppedFull shouldBe 0L
        q.offer("{}") shouldBe false
        q.health.droppedClosed shouldBe 1L
      } finally {
        release.countDown()
        pool.shutdownNow()
        q.shutdown(10000)
      }
    }

    it("batches the available backlog in order and accounts for malformed records separately") {
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val objects = new java.util.concurrent.CopyOnWriteArrayList[String]()
      val writer = new BoundedTelemetryQueue.Writer {
        override def record(lines: String): Unit = {
          objects.add(lines)
          entered.countDown()
          release.await()
        }
        override def manifest(value: String): Unit = ()
      }
      val q = new BoundedTelemetryQueue(8, 100, writer, batchRecords = 3)
      try {
        q.offer("""{"id":0}""") shouldBe true
        entered.await(10, TimeUnit.SECONDS) shouldBe true
        Seq("""{"id":1}""", "invalid", """{"id":2}""", """{"id":3}""").foreach(line => q.offer(line) shouldBe true)
        q.awaitDrain(1) shouldBe false
      } finally release.countDown()
      q.shutdown(10000) shouldBe true
      objects.size() shouldBe 3
      (0 until objects.size()).map(i =>
        objects.get(i).trim.split("\\n").map(s => json.readTree(s).get("id").asInt()).toSeq
      ) shouldBe
        Seq(Seq(0), Seq(1, 2), Seq(3))
      q.health.published shouldBe 4L
      q.health.exportFailures shouldBe 1L
      q.health.destinations("local").exportFailures shouldBe 1L
    }

    it("splits a backlog by serialized UTF-8 bytes including line delimiters") {
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val objects = new java.util.concurrent.CopyOnWriteArrayList[String]()
      val writer = new BoundedTelemetryQueue.Writer {
        override def record(body: String): Unit = {
          objects.add(body)
          entered.countDown()
          release.await()
        }
        override def manifest(value: String): Unit = ()
      }
      val q     = new BoundedTelemetryQueue(8, 1200000, writer, batchRecords = 64)
      val large = """{"v":"""" + ("\u754c" * 174760) + """"}"""
      try {
        q.offer("{}") shouldBe true
        entered.await(10, TimeUnit.SECONDS) shouldBe true
        val oversized = """{"v":"""" + ("\u754c" * 350000) + """"}"""
        Seq(large, oversized, large, "{}").foreach(line => q.offer(line) shouldBe true)
      } finally release.countDown()
      q.shutdown(10000) shouldBe true
      val bodies = (0 until objects.size()).map(objects.get)
      bodies.map(_.getBytes(StandardCharsets.UTF_8).length).forall(_ <= 1048576) shouldBe true
      bodies.map(_.count(_ == '\n')) shouldBe Seq(1, 1, 2)
      bodies.flatMap(_.split("\\n").toSeq) shouldBe Seq("{}", large, large, "{}")
      q.health.published shouldBe 4L
      q.health.exportFailures shouldBe 1L
      q.health.destinations("local").exportFailures shouldBe 1L
    }

    it("counts malformed JSON and a failed manifest without exposing exception content") {
      val writer = new BoundedTelemetryQueue.Writer {
        override def record(line: String): Unit    = fail("invalid JSON was published")
        override def manifest(value: String): Unit = throw new IllegalStateException("secret")
      }

      val q = new BoundedTelemetryQueue(2, 100, writer)
      q.offer("not json") shouldBe true
      q.shutdown(10000) shouldBe true
      q.health.exportFailures shouldBe 1L
      q.health.manifestFailures shouldBe 1L
      q.health.toString.contains("secret") shouldBe false
    }

    it("waits for in-flight records without closing the queue") {
      intercept[IllegalArgumentException] { BoundedTelemetryRuntime.awaitDrain(-1L) }
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val writer = new BoundedTelemetryQueue.Writer {
        override def record(line: String): Unit    = { entered.countDown(); release.await(); () }
        override def manifest(value: String): Unit = ()
      }
      val q = new BoundedTelemetryQueue(2, 100, writer)
      try {
        q.offer("{}") shouldBe true
        entered.await(10, TimeUnit.SECONDS) shouldBe true
        q.health.queued shouldBe 0
        q.awaitDrain(10) shouldBe false
        release.countDown()
        q.awaitDrain(10000) shouldBe true
        q.offer("{}") shouldBe true
        q.awaitDrain(10000) shouldBe true
      } finally {
        release.countDown()
        q.shutdown(10000) shouldBe true
      }
    }
    it("validates opt-in settings without constructing a queue") {
      val conf = new SparkConf(false)
      conf.set(BoundedTelemetryQueue.EnabledKey, "invalid")
      intercept[IllegalArgumentException] {
        BoundedTelemetryQueue.configured(conf, new Configuration())
      }
      conf.set(BoundedTelemetryQueue.EnabledKey, "true")
      intercept[IllegalArgumentException] {
        BoundedTelemetryQueue.configured(conf, new Configuration())
      }
      conf.set(BoundedTelemetryQueue.UriKey, "abfss:///missing-authority")
      intercept[IllegalArgumentException] {
        BoundedTelemetryQueue.configured(conf, new Configuration())
      }
      conf.set(BoundedTelemetryQueue.UriKey, "file:/queue-test")
      conf.set(BoundedTelemetryQueue.CapacityKey, "0")
      intercept[IllegalArgumentException] {
        BoundedTelemetryQueue.configured(conf, new Configuration())
      }
    }

    it("makes the plugin-owned queue available to the span bridge until shutdown") {
      val root = new File(s"target/queue-runtime-${UUID.randomUUID()}")
      val conf = new SparkConf(false)
      conf.set(BoundedTelemetryQueue.EnabledKey, "true")
      conf.set(BoundedTelemetryQueue.UriKey, root.toURI.toString)
      try {
        val q = BoundedTelemetryRuntime.start(conf, new Configuration()).get
        try BoundedTelemetryRuntime.offer("{\"duration_ms\":5}")
        finally BoundedTelemetryRuntime.stop(q, 10000) shouldBe true
        BoundedTelemetryRuntime.offer("{\"duration_ms\":6}")
        BoundedTelemetryRuntime.health.get.accepted shouldBe 1L
        BoundedTelemetryRuntime.health.get.published shouldBe 1L
      } finally remove(root)
    }
    it("tracks timed-out workers and fences registration with a topology epoch") {
      val entered = new CountDownLatch(1)
      val release = new CountDownLatch(1)
      val writer = new BoundedTelemetryQueue.Writer {
        override def record(line: String): Unit    = { entered.countDown(); release.await(); () }
        override def manifest(value: String): Unit = ()
      }
      val conf = new Configuration(false)
      conf.set("openivm.test.marker", "copied")
      val q = new BoundedTelemetryQueue(
        1,
        100,
        writer,
        Some(BoundedTelemetryQueue.Destination("file:/queue-sink", conf)),
        Seq(writer -> BoundedTelemetryQueue.Destination("abfss://fs@account/queue-sink", conf))
      )
      val before = BoundedTelemetryRuntime.withSinkTopology((epoch: Long) => epoch)
      try {
        BoundedTelemetryRuntime.startWith(Some(q)) shouldBe Some(q)
        q.offer("{}") shouldBe true
        entered.await(10, TimeUnit.SECONDS) shouldBe true
        BoundedTelemetryRuntime.stop(q, 1) shouldBe false
        BoundedTelemetryRuntime.sinksDisjoint { (uri, actualConf) =>
          uri != "file:/queue-sink" || actualConf.get("openivm.test.marker") != "copied"
        } shouldBe false
        BoundedTelemetryRuntime.sinksDisjoint { (uri, _) => !uri.startsWith("abfss:") } shouldBe false
        BoundedTelemetryRuntime.sinksDisjoint { (_, _) => throw new IllegalStateException("bad check") } shouldBe false
        BoundedTelemetryRuntime.startWith(None) shouldBe None
        BoundedTelemetryRuntime.withSinkTopology((epoch: Long) => epoch) should be > before
      } finally {
        release.countDown()
        BoundedTelemetryRuntime.stop(q, 10000)
      }
      BoundedTelemetryRuntime.sinksDisjoint((_, _) => false) shouldBe true
    }
    it("exports to both destinations independently and reports partial failures in the manifest") {
      var cloudManifest = ""
      val failedLocal = new BoundedTelemetryQueue.Writer {
        override def record(line: String): Unit    = throw new IllegalStateException("local unavailable")
        override def manifest(value: String): Unit = throw new IllegalStateException("local unavailable")
      }
      val cloud = new BoundedTelemetryQueue.Writer {
        override def record(line: String): Unit    = ()
        override def manifest(value: String): Unit = { cloudManifest = value }
      }
      val conf = new Configuration(false)
      val q = new BoundedTelemetryQueue(
        1,
        100,
        failedLocal,
        Some(BoundedTelemetryQueue.Destination("file:/local", conf)),
        Seq(cloud -> BoundedTelemetryQueue.Destination("abfss://fs@account/path", conf))
      )
      q.offer("{}") shouldBe true
      q.shutdown(10000) shouldBe true
      val h = q.health
      h.accepted shouldBe 1L
      h.published shouldBe 0L
      h.exportFailures shouldBe 1L
      h.destinations("local").exportFailures shouldBe 1L
      h.destinations("local").manifestFailures shouldBe 1L
      h.destinations("abfss").published shouldBe 1L
      val m = json.readTree(cloudManifest)
      m.path("destinations").path("local").path("manifest_failures").asLong() shouldBe 1L
      m.path("destinations").path("abfss").path("published").asLong() shouldBe 1L
    }

    it("validates legacy versus explicit destination configuration") {
      val conf = new SparkConf(false)
      conf.set(BoundedTelemetryQueue.EnabledKey, "true")
      conf.set(BoundedTelemetryQueue.LocalUriKey, "file:/local")
      conf.set(BoundedTelemetryQueue.OneLakeUriKey, "abfss://fs@account/path")
      val paths = BoundedTelemetryQueue.configuredDestinationUris(conf)
      paths.size shouldBe 2
      paths.exists(_.startsWith("file:")) shouldBe true
      paths.exists(_.startsWith("abfss:")) shouldBe true
      conf.set(BoundedTelemetryQueue.UriKey, "file:/legacy")
      intercept[IllegalArgumentException] { BoundedTelemetryQueue.configuredDestinationUris(conf) }
      conf.remove(BoundedTelemetryQueue.UriKey)
      conf.set(BoundedTelemetryQueue.LocalUriKey, "abfss://fs@account/path")
      intercept[IllegalArgumentException] { BoundedTelemetryQueue.configuredDestinationUris(conf) }
    }
    it("exports destination counters and configuration failures through fixed registry names") {
      val registry = new MetricRegistry()
      BoundedTelemetryRuntime.registerMetrics(registry) shouldBe true
      def gauge(name: String): Long =
        registry.getGauges.get(s"openivm.telemetry.queue.$name").getValue.asInstanceOf[java.lang.Number].longValue()
      val before = gauge("configuration_failures")
      intercept[IllegalArgumentException] {
        BoundedTelemetryRuntime.startWith(throw new IllegalArgumentException("bad config"))
      }
      gauge("configuration_failures") shouldBe before + 1L
      val local = new BoundedTelemetryQueue.Writer {
        override def record(line: String): Unit    = ()
        override def manifest(value: String): Unit = ()
      }
      val cloud = new BoundedTelemetryQueue.Writer {
        override def record(line: String): Unit    = throw new IllegalStateException("unavailable")
        override def manifest(value: String): Unit = ()
      }
      val conf = new Configuration(false)
      val q = new BoundedTelemetryQueue(
        1,
        100,
        local,
        Some(BoundedTelemetryQueue.Destination("file:/local", conf)),
        Seq(cloud -> BoundedTelemetryQueue.Destination("abfss://fs@account/path", conf))
      )
      BoundedTelemetryRuntime.startWith(Some(q))
      try q.offer("{}") shouldBe true
      finally BoundedTelemetryRuntime.stop(q, 10000) shouldBe true
      gauge("accepted") shouldBe 1L
      gauge("published") shouldBe 0L
      gauge("export_failures") shouldBe 1L
      gauge("local_published") shouldBe 1L
      gauge("abfss_failures") shouldBe 1L
    }
  }
}
