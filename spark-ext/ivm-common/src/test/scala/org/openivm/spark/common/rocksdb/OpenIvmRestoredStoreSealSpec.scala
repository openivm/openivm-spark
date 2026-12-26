package org.openivm.spark.common.rocksdb

import org.rocksdb.{ColumnFamilyDescriptor, ColumnFamilyHandle, DBOptions, Options, RocksDB}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.IOException
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path}
import java.util.Comparator
import scala.collection.mutable
import scala.jdk.CollectionConverters._

/** A store this build committed to and published, then opened by a release before native heads, as in a rollback,
  * and restored by this build once more.
  */
class OpenIvmRestoredStoreSealSpec extends AnyFunSpec with Matchers with BeforeAndAfterAll {
  private val store = "streaming/dependencies/rocksdb"
  private val roots = mutable.Buffer.empty[Path]

  override def afterAll(): Unit = {
    roots.foreach { root =>
      val walk = Files.walk(root)
      try walk.sorted(Comparator.reverseOrder[Path]()).forEach(path => Files.deleteIfExists(path))
      finally walk.close()
    }
    super.afterAll()
  }

  private def newRoot(): Path = {
    val root = Files.createTempDirectory("openivm-restored-seal").toRealPath()
    roots += root
    Files.createDirectories(root.resolve(store))
    root
  }

  private def open(root: Path): OpenIvmRocksDB =
    new OpenIvmRocksDB(root.resolve(store).toString, OpenIvmRocksDBConf.default, Seq("meta"))

  /** Commits as this build does on a root it published: with its own transaction ID and a native head. */
  private def commit(root: Path, value: String): Unit =
    OpenIvmStateBarrier.withRootForTesting(root) {
      OpenIvmStateBarrier.verifiedPublication(null, Some("published"))
      val db = open(root)
      try db.withBatch(batch => db.put(batch, "meta", RocksDBCodec.utf8("key"), RocksDBCodec.utf8(value)))
      finally db.close()
    }

  /** What a release before native heads does to each store it opens: its recovery deletes the native head. */
  private def openWithEarlierRelease(root: Path): Unit = {
    RocksDB.loadLibrary()
    val path    = root.resolve(store).toString
    val names   = RocksDB.listColumnFamilies(new Options(), path).asScala.toVector
    val handles = new java.util.ArrayList[ColumnFamilyHandle]()
    val db      = RocksDB.open(new DBOptions(), path, names.map(new ColumnFamilyDescriptor(_)).asJava, handles)
    try {
      val internal = names.indexWhere(RocksDBCodec.fromUtf8(_) == OpenIvmRocksDB.InternalTxnColumnFamilyName)
      db.delete(handles.get(internal), RocksDBCodec.utf8("state-sync-head"))
    } finally {
      handles.asScala.foreach(_.close())
      db.close()
    }
  }

  private def head(root: Path): Seq[String] = {
    val db = open(root)
    try
      db.get(OpenIvmRocksDB.InternalTxnColumnFamilyName, RocksDBCodec.utf8("state-sync-head"))
        .toSeq
        .flatMap(RocksDBCodec.splitComposite(_).map(RocksDBCodec.fromUtf8))
    finally db.close()
  }

  private def txn(root: Path, version: Long): String = {
    val manifest = new String(Files.readAllBytes(root.resolve(s"$store/openivm-manifests/MANIFEST-$version")), UTF_8)
    """"txnId"\s*:\s*"([^"]+)"""".r.findFirstMatchIn(manifest).get.group(1)
  }

  describe("a store this build committed to that a release before native heads then opened") {
    it("seals this build's newest commit again when restored from a published generation") {
      val root = newRoot()
      commit(root, "first")
      head(root) shouldBe Seq("1", txn(root, 1), store, "published")
      openWithEarlierRelease(root)
      head(root) shouldBe empty

      OpenIvmRocksDB.sealRestoredStore(root, store, Some("rolled-back"))
      head(root) shouldBe Seq("1", txn(root, 1), store, "rolled-back")
    }

    it("refuses it outside a published generation, and leaves it without a head") {
      val root = newRoot()
      commit(root, "first")
      openWithEarlierRelease(root)

      intercept[IOException](OpenIvmRocksDB.sealRestoredStore(root, store, None)).getMessage should include(
        "incomplete local state"
      )
      head(root) shouldBe empty
    }
  }
}
