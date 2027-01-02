package org.openivm.spark.common.rocksdb

import org.rocksdb.{
  ColumnFamilyDescriptor,
  ColumnFamilyHandle,
  ColumnFamilyOptions,
  CompressionType,
  DBOptions,
  FlushOptions,
  Options,
  RocksDB,
  RocksDBException,
  Status
}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.Inspectors.forEvery

import java.io.RandomAccessFile
import java.lang.reflect.InvocationTargetException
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
  it("leaves the shared memory budget disabled by default") {
    OpenIvmRocksDBMemory.enabled shouldBe false
  }

  it("keeps the cache and write-buffer manager inside the total budget") {
    val budget = 2L << 30
    OpenIvmRocksDBMemory.cacheCapacityBytes(budget) + OpenIvmRocksDBMemory.writeBufferCapacityBytes(
      budget
    ) shouldBe budget
  }

  it("propagates an unreadable data block instead of reporting a missing key") {
    RocksDB.loadLibrary()
    val root    = Files.createTempDirectory("openivm-rocks-read-error-")
    val options = new Options().setCreateIfMissing(true)
    val key     = RocksDBCodec.utf8("present")
    try {
      val writer = RocksDB.open(options, root.toString)
      try {
        writer.put(key, RocksDBCodec.utf8("value"))
        val flush = new FlushOptions().setWaitForFlush(true)
        try writer.flush(flush)
        finally flush.close()
      } finally writer.close()

      val files = Files.newDirectoryStream(root, "*.sst")
      val sst =
        try {
          val paths = files.iterator().asScala.toVector
          paths should have size 1
          paths.head
        } finally files.close()
      val block = new RandomAccessFile(sst.toFile, "rw")
      try {
        val first = block.readUnsignedByte()
        block.seek(0L)
        block.writeByte(first ^ 1)
      } finally block.close()

      val reader = RocksDB.openReadOnly(options, root.toString)
      try {
        val handle = reader.getDefaultColumnFamily
        intercept[RocksDBException](reader.get(handle, key)).getStatus.getCode shouldBe Status.Code.Corruption
        val err = intercept[RocksDBException] {
          OpenIvmRocksDBMemory.multiGet(reader, "default", Seq(handle).asJava, Seq(key).asJava)
        }
        err.getStatus.getCode shouldBe Status.Code.Corruption
      } finally reader.close()
    } finally {
      try RocksDB.destroyDB(root.toString, options)
      finally options.close()
    }
  }

  it("bounds cache and memtables across many stores with an explicit budget") {
    verifyMemory(limit = 16L << 20, overrideCapacity = true)
  }

  it("propagates iterator block errors without losing undo or deleting unrecorded rows") {
    RocksDB.loadLibrary()
    forEvery(Seq("rollback", "recovery", "range", "prefix", "prefix-seek", "expire")) { operation =>
      withClue(s"$operation: ") {
        val root                      = Files.createTempDirectory("openivm-rocks-iterator-error-")
        val internal                  = OpenIvmRocksDB.InternalTxnColumnFamilyName
        val names                     = Vector("default", internal, "scan")
        val undo                      = operation == "rollback" || operation == "recovery"
        val target                    = if (undo) internal else "scan"
        val txn                       = "unpublished"
        def key(id: Int): Array[Byte] = RocksDBCodec.utf8(f"$id%04d")
        def value(id: Int): Array[Byte] = {
          val bytes = new Array[Byte](16384)
          new java.util.Random(id.toLong).nextBytes(bytes)
          bytes
        }
        def undoKey(id: Int): Array[Byte] = RocksDBCodec.compositeKey(
          Seq(RocksDBCodec.utf8(txn), RocksDBCodec.encodeLongBE(Long.MaxValue - id), RocksDBCodec.utf8("scan"), key(id))
        )
        def raw[A](body: (RocksDB, Map[String, ColumnFamilyHandle]) => A): A = {
          val options = new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true)
          val familyOptions = new ColumnFamilyOptions()
            .setDisableAutoCompactions(true)
            .setCompressionType(CompressionType.NO_COMPRESSION)
          val handles     = new java.util.ArrayList[ColumnFamilyHandle]()
          val descriptors = names.map(name => new ColumnFamilyDescriptor(RocksDBCodec.utf8(name), familyOptions))
          val native      = RocksDB.open(options, root.toString, descriptors.asJava, handles)
          try body(native, names.zip(handles.asScala).toMap)
          finally {
            handles.asScala.foreach(_.close())
            native.close()
            familyOptions.close()
            options.close()
          }
        }
        def ssts(): Set[java.nio.file.Path] = {
          val files = Files.newDirectoryStream(root, "*.sst")
          try files.iterator().asScala.toSet
          finally files.close()
        }
        val store = new OpenIvmRocksDB(
          root.toString,
          OpenIvmRocksDBConf.default.copy(maxWriteBatchBytes = 1024L),
          Seq("scan")
        )
        try {
          val damaged = raw { (native, handles) =>
            val flush = new FlushOptions().setWaitForFlush(true)
            try {
              (0 until 64).foreach { id =>
                native.put(handles("scan"), key(id), if (undo) RocksDBCodec.utf8("uncommitted") else value(id))
                if (undo)
                  native.put(
                    handles(internal),
                    undoKey(id),
                    RocksDBCodec.compositeKey(Seq(RocksDBCodec.utf8("put"), value(id)))
                  )
              }
              val before = ssts()
              native.flush(flush, handles(target))
              val created = ssts() -- before
              created should have size 1
              created.head
            } finally flush.close()
          }
          // Undo keys sort in reverse sequence order, so row zero is in the last data block.
          val damagedId = if (undo || operation == "prefix-seek" || operation == "expire") 0 else 32
          val offset    = Files.readAllBytes(damaged).indexOfSlice(value(damagedId).take(32))
          offset should be >= 0
          val block = new RandomAccessFile(damaged.toFile, "rw")
          val first =
            try { block.seek(offset.toLong); block.readUnsignedByte() }
            finally block.close()
          def writeByte(byte: Int): Unit = {
            val file = new RandomAccessFile(damaged.toFile, "rw")
            try { file.seek(offset.toLong); file.writeByte(byte) }
            finally file.close()
          }
          writeByte(first ^ 1)
          if (operation == "rollback") store.setAfterRawOpenHookForTesting(() => {
            val method = classOf[OpenIvmRocksDB].getDeclaredMethod("rollbackTxn", classOf[String])
            method.setAccessible(true)
            try { method.invoke(store, txn); () }
            catch { case error: InvocationTargetException => throw error.getCause }
          })
          var seen = 0
          try {
            val error = intercept[RocksDBException] {
              operation match {
                case "rollback" | "recovery" => store.load()
                case "range" => store.withBatch(batch => store.deleteRange(batch, "scan", key(0), key(64)))
                case "prefix" | "prefix-seek" => store.prefixScan("scan", Array.emptyByteArray).foreach(_ => seen += 1)
                case "expire"                 => store.expireUnsynced("scan", key(64), 0L)
              }
            }
            error.getStatus.getCode shouldBe Status.Code.Corruption
            if (operation == "prefix") { seen should be > 0; seen should be < 64 }
            if (operation == "range") store.withBatch(batch => store.put(batch, "scan", key(0), value(64)))
          } finally {
            store.close()
            writeByte(first)
          }
          if (undo) raw { (native, handles) =>
            (0 until 64).foreach { id =>
              native
                .get(handles(internal), undoKey(id))
                .sameElements(
                  RocksDBCodec.compositeKey(Seq(RocksDBCodec.utf8("put"), value(id)))
                ) shouldBe true
              if (operation == "rollback" && id >= 32)
                native.get(handles("scan"), key(id)).sameElements(value(id)) shouldBe true
              if (operation == "recovery")
                RocksDBCodec.fromUtf8(native.get(handles("scan"), key(id))) shouldBe "uncommitted"
            }
          }
          val repaired = new OpenIvmRocksDB(root.toString, OpenIvmRocksDBConf.default, Seq("scan"))
          try {
            repaired.load()
            (0 until 64).foreach { id =>
              val expected = value(if (operation == "range" && id == 0) 64 else id)
              repaired.get("scan", key(id)).exists(_.sameElements(expected)) shouldBe true
            }
            repaired.prefixScan(internal, Array.emptyByteArray).toVector shouldBe empty
          } finally repaired.close()
        } finally {
          store.close()
          val paths = Files.walk(root)
          try paths.iterator().asScala.toVector.reverse.foreach(Files.delete)
          finally paths.close()
        }
      }
    }
  }

  it("serves no read or commit over a batch it could not roll back") {
    val root                      = Files.createTempDirectory("openivm-rocks-rollback-error-")
    val conf                      = OpenIvmRocksDBConf.default.copy(maxWriteBatchBytes = 1024L)
    def key(id: Int): Array[Byte] = RocksDBCodec.utf8(f"$id%04d")
    def value(id: Int): Array[Byte] = {
      val bytes = new Array[Byte](16384)
      new java.util.Random(id.toLong).nextBytes(bytes)
      bytes
    }
    def ssts(): Set[java.nio.file.Path] = {
      val files = Files.newDirectoryStream(root, "*.sst")
      try files.iterator().asScala.toSet
      finally files.close()
    }
    def flipByte(file: java.nio.file.Path, offset: Long): Unit = {
      val block = new RandomAccessFile(file.toFile, "rw")
      try {
        block.seek(offset)
        val byte = block.readUnsignedByte()
        block.seek(offset)
        block.writeByte(byte ^ 1)
      } finally block.close()
    }
    val store = new OpenIvmRocksDB(root.toString, conf, Seq("scan"))
    try {
      store.withBatch(batch => (0 until 64).foreach(id => store.put(batch, "scan", key(id), value(id))))
      var damaged = Option.empty[(java.nio.file.Path, Long)]
      val stopped = intercept[IllegalStateException](store.withBatch { batch =>
        store.deleteRange(batch, "scan", key(0), key(64))
        val before = ssts()
        val handle = classOf[OpenIvmRocksDB].getDeclaredFields.find(_.getName.endsWith("dbHandle")).get
        handle.setAccessible(true)
        val flush = classOf[OpenIvmRocksDB].getDeclaredMethods.find(_.getName.endsWith("flushColumnFamilies")).get
        flush.setAccessible(true)
        flush.invoke(store, handle.get(store), Seq(OpenIvmRocksDB.InternalTxnColumnFamilyName))
        damaged = (ssts() -- before).toSeq
          .map(file => file -> Files.readAllBytes(file).indexOfSlice(value(32).take(32)).toLong)
          .find(_._2 >= 0L)
        damaged should not be empty
        damaged.foreach { case (file, offset) => flipByte(file, offset) }
        throw new IllegalStateException("stopped batch")
      })
      stopped.getSuppressed.map(_.getClass) shouldBe Array(classOf[RocksDBException])
      def commit(): Long = store.withBatch(batch => store.put(batch, "scan", key(0), value(64)))
      for (use <- Seq(() => store.get("scan", key(1)), () => commit()))
        intercept[RocksDBException](use()).getStatus.getCode shouldBe Status.Code.Corruption
      damaged.foreach { case (file, offset) => flipByte(file, offset) }
      (0 until 64).foreach(id => store.get("scan", key(id)).exists(_.sameElements(value(id))) shouldBe true)
      commit()
      store.close()
      val reopened = new OpenIvmRocksDB(root.toString, conf, Seq("scan"))
      try {
        (0 until 64).foreach { id =>
          reopened.get("scan", key(id)).exists(_.sameElements(value(if (id == 0) 64 else id))) shouldBe true
        }
      } finally reopened.close()
    } finally {
      store.close()
      val paths = Files.walk(root)
      try paths.iterator().asScala.toVector.reverse.foreach(Files.delete)
      finally paths.close()
    }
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
