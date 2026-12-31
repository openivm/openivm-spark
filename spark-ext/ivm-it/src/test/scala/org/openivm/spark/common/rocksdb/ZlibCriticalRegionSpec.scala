package org.openivm.spark.common.rocksdb

import java.io.File
import java.lang.management.ManagementFactory
import java.nio.file.Files
import java.time.Duration
import java.util.concurrent.atomic.AtomicBoolean

import jdk.jfr.Recording
import jdk.jfr.consumer.RecordingFile
import org.openivm.spark.common.RetainedDeltaRows
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}

import scala.jdk.CollectionConverters._
import scala.util.Random

/** No collection waits on the engine's zlib. A JNI critical region it held would delay a collection, which JFR
  * records as a jdk.GCLocker event whose stack holds both a java.util.zip frame and an engine frame. Allocating
  * threads keep collections coming while the codec runs.
  */
class ZlibCriticalRegionSpec extends IvmParitySpecBase("zlib-critical-region") with CdfMode {

  private def collections: Long = ManagementFactory.getGarbageCollectorMXBeans.asScala.map(_.getCollectionCount).sum

  private def engineZlibWait(stack: Seq[String]): Boolean = {
    val (callee, engine) = stack.span { f =>
      !f.startsWith("org.openivm.spark.common.RetainedDeltaRows") &&
      !f.startsWith("org.openivm.spark.common.rocksdb.OpenIvmSnapshotArchive")
    }
    // Spark 3.5 opens a .class resource, then copies it after ClassLoader has returned. That inflater
    // belongs to the closure cleaner, not to the retained-row operation that submitted the Spark job.
    engine.nonEmpty && callee.exists(_.startsWith("java.util.zip.")) && !callee.exists { f =>
      f.startsWith("java.lang.ClassLoader.") || f.startsWith("jdk.internal.loader.") ||
      f == "org.apache.spark.util.ClosureCleaner$.getClassReader"
    }
  }

  // The collections `body` caused, and the stacks of those that waited on zlib called by the engine.
  private def zlibWaits(body: => Unit): (Long, Seq[String]) = {
    val recording = new Recording()
    recording.enable("jdk.GCLocker").withThreshold(Duration.ZERO).withStackTrace()
    val stop = new AtomicBoolean(false)
    val churn = (0 until 2).map { _ =>
      new Thread(() => {
        val ring = new Array[Array[Byte]](16)
        var i    = 0
        while (!stop.get()) {
          ring(i & 15) = new Array[Byte](256 * 1024)
          i += 1
        }
      })
    }
    val before = collections
    recording.start()
    churn.foreach(_.start())
    try body
    finally {
      stop.set(true)
      churn.foreach(_.join())
      recording.stop()
    }
    val caused = collections - before
    val file   = Files.createTempFile("zcr_", ".jfr")
    try {
      recording.dump(file)
      val stacks = RecordingFile.readAllEvents(file).asScala.toSeq.flatMap { event =>
        Option(event.getStackTrace)
          .map(_.getFrames.asScala.toList.map(f => s"${f.getMethod.getType.getName}.${f.getMethod.getName}"))
      }
      caused -> stacks.filter(engineZlibWait).distinct.map(_.mkString(" < "))
    } finally {
      recording.close()
      Files.deleteIfExists(file)
    }
  }

  it("attributes an inflater wait to the code reading the compressed bytes") {
    val inflate = List("java.util.zip.Inflater.inflateBytesBytes", "java.util.zip.InflaterInputStream.read")
    val resource = List(
      "org.apache.spark.util.Utils$.$anonfun$copyStream$1",
      "org.apache.spark.util.ClosureCleaner$.getClassReader"
    )
    val rows = "org.openivm.spark.common.RetainedDeltaRows$"
    engineZlibWait(inflate ++ resource :+ s"$rows.append") shouldBe false
    val heapDecode = inflate ++ List("java.io.DataInputStream.readFully", s"$rows.decode")
    engineZlibWait(heapDecode) shouldBe true
    engineZlibWait(heapDecode ++ resource) shouldBe true
  }

  it("packs a state archive without pinning its blocks") {
    val root   = new File(warehouseDir, "zcr_state")
    val random = new Random(7)
    val words = Array("east", "west", "north", "south", "updated", "deleted", "created", "machines", "servers", "sites")
    // Log-like lines of ids, paths and words, which zlib takes about as long to compress as real state files.
    val files = (0 until 8).map { i =>
      val file = new File(root, s"db/00000$i.log")
      val text = new StringBuilder(9 << 20)
      while (text.length < (8 << 20))
        text
          .append("/tenants/")
          .append(new java.util.UUID(random.nextLong(), random.nextLong()))
          .append("/groups/g-")
          .append(random.nextInt(5000))
          .append(' ')
          .append(words(random.nextInt(words.length)))
          .append('|')
          .append(random.nextInt(1000000))
          .append('\n')
      Files.createDirectories(file.getParentFile.toPath)
      Files.write(file.toPath, text.toString.getBytes("UTF-8"))
      file
    }
    val archive = new File(warehouseDir, "zcr_state.zip")
    // Repack for a few seconds, so that several collections fall inside the packing.
    val (caused, waits) = zlibWaits {
      val until = System.nanoTime() + 4000000000L
      OpenIvmSnapshotArchive.pack(root, files, archive, _ => ())
      while (System.nanoTime() < until) OpenIvmSnapshotArchive.pack(root, files, archive, _ => ())
    }
    caused should be > 0L
    waits shouldBe empty
    // Restore reads the archive through the JDK's ZipFile, which checks every entry's size and CRC.
    val restored = new File(warehouseDir, "zcr_restored")
    OpenIvmSnapshotArchive.extract(archive, restored)
    files.foreach { file =>
      val copy = new File(restored, root.toPath.relativize(file.toPath).toString)
      java.util.Arrays.equals(Files.readAllBytes(copy.toPath), Files.readAllBytes(file.toPath)) shouldBe true
    }
  }

  it("appends and reads retained input rows without pinning them") {
    def rows(count: Long) = spark
      .range(0L, count, 1L, 4)
      .selectExpr(
        "id",
        "concat('tenant-', id % 977, '/group-', id % 89, '/resource-', id) AS path",
        "sha2(CAST(id AS STRING), 256) AS token",
        "CAST(id % 1000 AS INT) AS bucket"
      )
    // A first use opens state and unpacks native libraries from jars; do that before measuring.
    val small = rows(1000L)
    val seed  = RetainedDeltaRows.append(small, "zcr_warm", "zcr", 1L, None)
    RetainedDeltaRows.read(spark, "zcr_warm", seed, "zcr", "zcr_warm_proof", small.schema).count() shouldBe 1000L
    val input                                = rows(300000L)
    var read: org.apache.spark.sql.DataFrame = null
    val (caused, waits) = zlibWaits {
      val head = RetainedDeltaRows.append(input, "zcr_retained", "zcr", 1L, None)
      read = RetainedDeltaRows.read(spark, "zcr_retained", head, "zcr", "zcr_proof", input.schema)
      read.count() shouldBe 300000L
    }
    caused should be > 0L
    waits shouldBe empty
    read.exceptAll(input).count() shouldBe 0L
    input.exceptAll(read).count() shouldBe 0L
  }
}
