package org.openivm.spark.common.rocksdb

import org.rocksdb.{ColumnFamilyDescriptor, ColumnFamilyHandle, ColumnFamilyOptions, DBOptions, Options, RocksDB}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.nio.file.{Files, Paths}
import java.util.concurrent.TimeUnit
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters._

object OpenIvmRocksDBMemoryFixture {
  def main(args: Array[String]): Unit = {
    val root   = Paths.get(args(0))
    val stores = ArrayBuffer.empty[OpenIvmRocksDB]
    val limit  = args(1).toLong
    require(OpenIvmRocksDBMemory.capacityBytes == limit)
    val retained                  = OpenIvmRocksDB.RetainedBlocks
    def key(id: Int): Array[Byte] = RocksDBCodec.utf8(f"$id%04d")
    def value(seed: Int): Array[Byte] = {
      val bytes = new Array[Byte](32768)
      new java.util.Random(seed.toLong).nextBytes(bytes)
      bytes
    }
    try {
      (0 until 64).foreach { index =>
        val db = new OpenIvmRocksDB(root.resolve(index.toString).toString, OpenIvmRocksDBConf.default, Seq("meta"))
        stores += db
        db.withBatch { batch =>
          (0 until 24).foreach(id => db.put(batch, "meta", key(id), value(index * 24 + id)))
          if (index == 0) {
            db.ensureColumnFamilyInBatch(retained)
            db.put(batch, retained, key(0), value(2000))
          }
        }
      }
      // Finished WAL commits leave cold stores open; their memtables cannot each keep a private budget.
      val memtables = stores.iterator.map(_.memtableBytes).sum
      require(memtables < limit, "memtables grew with the number of stores")
      stores.zipWithIndex.foreach { case (db, index) =>
        val rows = db.multiGet("meta", (0 until 24).map(key) :+ key(24))
        require(rows.last.isEmpty && rows.dropRight(1).zipWithIndex.forall { case (row, id) =>
          row.exists(_.sameElements(value(index * 24 + id)))
        })
      }
      val first = stores.head
      first.compactFamily(retained)
      require(first.get(retained, key(0)).exists(_.sameElements(value(2000))))
      first.close()
      val reopened = new OpenIvmRocksDB(root.resolve("0").toString, OpenIvmRocksDBConf.default, Seq("meta", retained))
      try require(reopened.get(retained, key(0)).exists(_.sameElements(value(2000))))
      finally reopened.close()
      val snapshot = OpenIvmRocksDB.readCommitted(root.resolve("0").toString, Set(retained)) { reader =>
        val results = reader.multiGet(retained, Seq(key(0), key(1)))
        results.head.exists(_.sameElements(value(2000))) && results.last.isEmpty
      }
      require(snapshot == OpenIvmRocksDB.CommittedRead.Read(true))
      val path         = root.resolve("0").toString
      val options      = new Options()
      val dbOptions    = new DBOptions()
      val legacyFamily = new ColumnFamilyOptions()
      val handles      = new java.util.ArrayList[ColumnFamilyHandle]()
      try {
        val families    = RocksDB.listColumnFamilies(options, path).asScala.toVector
        val descriptors = families.map(name => new ColumnFamilyDescriptor(name, legacyFamily))
        val legacy      = RocksDB.openReadOnly(dbOptions, path, descriptors.asJava, handles)
        try {
          val index = families.indexWhere(name => RocksDBCodec.fromUtf8(name) == retained)
          require(index >= 0 && legacy.get(handles.get(index), key(0)).sameElements(value(2000)))
        } finally {
          handles.asScala.foreach(_.close())
          legacy.close()
        }
      } finally {
        legacyFamily.close()
        dbOptions.close()
        options.close()
      }
      val cacheBytes = OpenIvmRocksDBMemory.cacheUsageBytes
      require(cacheBytes > 0 && cacheBytes <= limit, "shared cache was unused or exceeded its budget")
    } finally stores.reverseIterator.foreach(_.close())
  }
}

class OpenIvmRocksDBMemorySpec extends AnyFunSpec with Matchers {
  it("uses one quarter of the available memory with a 512 MiB floor") {
    OpenIvmRocksDBMemory.budgetFor(16L << 30, None) shouldBe 4L << 30
    OpenIvmRocksDBMemory.budgetFor(16L << 30, Some(8L << 30)) shouldBe 2L << 30
    OpenIvmRocksDBMemory.budgetFor(1L << 30, None) shouldBe 512L << 20
  }

  it("keeps the cache and write-buffer manager inside the total budget") {
    val budget = 2L << 30
    OpenIvmRocksDBMemory.cacheCapacityBytes(budget) + OpenIvmRocksDBMemory.writeBufferCapacityBytes(
      budget
    ) shouldBe budget
  }

  it("bounds cache and memtables across many stores with the safe default") {
    verifyMemory(limit = OpenIvmRocksDBMemory.DefaultCapacityBytes, overrideCapacity = false)
  }

  it("honors a smaller startup override across many stores") {
    verifyMemory(limit = 16L << 20, overrideCapacity = true)
  }

  private def verifyMemory(limit: Long, overrideCapacity: Boolean): Unit = {
    val root    = Files.createTempDirectory("openivm-rocks-budget-")
    val log     = root.resolve("fixture.log")
    val javaBin = Paths.get(sys.props("java.home"), "bin", "java").toString
    val options = if (overrideCapacity) Seq(s"-D${OpenIvmRocksDBMemory.BudgetProperty}=16m") else Seq.empty
    val args = Seq(
      "-cp",
      sys.props("java.class.path"),
      OpenIvmRocksDBMemoryFixture.getClass.getName.stripSuffix("$"),
      root.toString,
      limit.toString
    )
    val process = new ProcessBuilder((Seq(javaBin) ++ options ++ args): _*)
      .redirectErrorStream(true)
      .redirectOutput(log.toFile)
      .start()
    try {
      if (!process.waitFor(180L, TimeUnit.SECONDS)) fail("RocksDB memory fixture timed out")
      withClue(new String(Files.readAllBytes(log), java.nio.charset.StandardCharsets.UTF_8)) {
        process.exitValue() shouldBe 0
      }
    } finally {
      if (process.isAlive) process.destroyForcibly().waitFor()
      val paths = Files.walk(root)
      try paths.iterator().asScala.toVector.reverse.foreach(Files.delete)
      finally paths.close()
    }
  }
}
