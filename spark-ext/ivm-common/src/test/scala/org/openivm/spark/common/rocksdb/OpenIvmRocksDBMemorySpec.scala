package org.openivm.spark.common.rocksdb

import org.rocksdb.{ColumnFamilyDescriptor, ColumnFamilyHandle, ColumnFamilyOptions, DBOptions, FlushOptions, RocksDB}
import org.scalatest.concurrent.Eventually
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}

import java.io.File
import java.util.UUID
import scala.jdk.CollectionConverters._
import scala.util.Random

class OpenIvmRocksDBMemorySpec extends AnyFunSpec with Matchers with Eventually {
  private val Families = Seq("meta", "properties")
  private val All = OpenIvmRocksDB.DefaultColumnFamilyName +: OpenIvmRocksDB.InternalTxnColumnFamilyName +: Families

  private def newDir(prefix: String): String = {
    val dir = new File(s"target/test-rocksdb-memory-$prefix-${UUID.randomUUID().toString.take(8)}")
    dir.mkdirs()
    dir.getAbsolutePath
  }

  private def withMemory[A](capacity: Long)(body: OpenIvmRocksDBMemory => A): A = {
    val memory = new OpenIvmRocksDBMemory(capacity)
    try body(memory)
    finally memory.close()
  }

  private def open(path: String, memory: OpenIvmRocksDBMemory): OpenIvmRocksDB = {
    val db = new OpenIvmRocksDB(path, OpenIvmRocksDBConf.default, Families, memory = memory)
    db.load()
    db
  }

  private def key(i: Int): Array[Byte] = RocksDBCodec.utf8(f"k$i%05d")

  private def value(bytes: Int, seed: Int): Array[Byte] = {
    val out = new Array[Byte](bytes)
    new Random(seed.toLong).nextBytes(out)
    out
  }

  private def put(db: OpenIvmRocksDB, rows: Seq[(Array[Byte], Array[Byte])]): Unit =
    db.withBatch(batch => rows.foreach { case (k, v) => db.put(batch, "meta", k, v) })

  private def assertRows(db: OpenIvmRocksDB, rows: Seq[(Array[Byte], Array[Byte])]): Unit =
    rows.foreach { case (k, v) => db.get("meta", k).map(_.toSeq) shouldBe Some(v.toSeq) }

  /** The store at `path` opened as RocksDB's defaults open it, as a build without shared memory did. */
  private def withDefaults[A](path: String, readOnly: Boolean)(
      body: (RocksDB, Map[String, ColumnFamilyHandle]) => A
  ): A = {
    val options     = new DBOptions().setCreateIfMissing(true).setCreateMissingColumnFamilies(true)
    val family      = new ColumnFamilyOptions()
    val handles     = new java.util.ArrayList[ColumnFamilyHandle]()
    val descriptors = All.map(name => new ColumnFamilyDescriptor(RocksDBCodec.utf8(name), family)).asJava
    val db =
      if (readOnly) RocksDB.openReadOnly(options, path, descriptors, handles)
      else RocksDB.open(options, path, descriptors, handles)
    try body(db, All.zip(handles.asScala).toMap)
    finally {
      handles.asScala.foreach(_.close())
      db.close()
      family.close()
      options.close()
    }
  }

  it("reads every column family of every store through one block cache") {
    withMemory(8L << 20) { memory =>
      val first  = newDir("one")
      val writer = open(first, memory)
      val rows   = (0 until 64).map(i => key(i) -> value(1024, i))
      try put(writer, rows)
      finally writer.close()
      val one   = open(first, memory)
      val other = open(newDir("other"), memory)
      try {
        for (db <- Seq(one, other); family <- All)
          db.propertyForTesting(family, "rocksdb.block-cache-capacity") shouldBe (8L << 20)
        assertRows(one, rows)
        val used = one.propertyForTesting("meta", "rocksdb.block-cache-usage")
        used should be >= (64L << 10)
        other.propertyForTesting("default", "rocksdb.block-cache-usage") shouldBe used
      } finally {
        one.close()
        other.close()
      }
    }
  }

  it("flushes the store being written once the write buffers pass half the shared cache") {
    withMemory(4L << 20) { memory =>
      val db   = open(newDir("buffers"), memory)
      val rows = (0 until 32).map(i => key(i) -> value(256 << 10, i))
      try {
        rows.grouped(4).foreach(put(db, _))
        eventually(timeout(Span(30, Seconds))) {
          db.sstFileCount should be > 0
          db.propertyForTesting("meta", "rocksdb.cur-size-all-mem-tables") should be <= (4L << 20)
        }
        assertRows(db, rows)
      } finally db.close()
    }
  }

  it("reads a value once without keeping its block in the shared cache") {
    withMemory(OpenIvmRocksDBMemory.DefaultCapacity) { memory =>
      val path   = newDir("uncached")
      val rows   = (0 until 2).map(i => key(i) -> value(1 << 20, 100 + i))
      val writer = open(path, memory)
      try put(writer, rows)
      finally writer.close()
      val db = open(path, memory)
      try {
        def used   = db.propertyForTesting("meta", "rocksdb.block-cache-usage")
        val before = used
        db.getUncached("meta", rows.head._1).map(_.toSeq) shouldBe Some(rows.head._2.toSeq)
        val uncached = used
        uncached - before should be < (64L << 10)
        db.get("meta", rows(1)._1).map(_.toSeq) shouldBe Some(rows(1)._2.toSeq)
        used - uncached should be >= (1L << 20)
      } finally db.close()
    }
  }

  it("opens state that RocksDB's defaults wrote, and RocksDB's defaults open what it writes") {
    val path    = newDir("compat")
    val written = (0 until 100).map(i => key(i) -> value(100, i))
    val fresh   = (100 until 200).map(i => key(i) -> value(100, i))
    withDefaults(path, readOnly = false) { (db, handles) =>
      written.foreach { case (k, v) => db.put(handles("meta"), k, v) }
      val flush = new FlushOptions().setWaitForFlush(true)
      try db.flush(flush, handles("meta"))
      finally flush.close()
    }
    withMemory(8L << 20) { memory =>
      val db = open(path, memory)
      try {
        assertRows(db, written)
        put(db, fresh)
      } finally db.close()
    }
    withDefaults(path, readOnly = true) { (db, handles) =>
      (written ++ fresh).foreach { case (k, v) =>
        Option(db.get(handles("meta"), k)).map(_.toSeq) shouldBe Some(v.toSeq)
      }
      val files = db.getPropertiesOfAllTables(handles("meta")).asScala.values.toSeq
      files.map(file => Option(file.getFilterPolicyName).exists(_.nonEmpty)).sorted shouldBe Seq(false, true)
      files.map(_.getFormatVersion).distinct should have size 1
    }
  }
}
