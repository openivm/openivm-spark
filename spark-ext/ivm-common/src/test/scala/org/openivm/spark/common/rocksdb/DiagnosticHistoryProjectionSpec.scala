package org.openivm.spark.common.rocksdb

import org.openivm.spark.common.{RefreshProfileCatalog, RefreshSqlLogCatalog}
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.{File, IOException}
import java.nio.file.{Files, Path, Paths}
import java.util.{Comparator, UUID}

class DiagnosticHistoryProjectionSpec extends AnyFunSpec with Matchers {
  import RocksDBCodec.{compositeKey, encodeLongBE, utf8}

  private def fixture(f: (Path, Path, File) => Unit): Unit = {
    val root = Paths.get("target", s"diagnostic-projection-${UUID.randomUUID()}").toAbsolutePath
    Files.createDirectories(root)
    try f(root.resolve("live"), root.resolve("capture"), root.resolve("history").toFile)
    finally {
      val walk = Files.walk(root)
      try walk.sorted(Comparator.reverseOrder[Path]()).forEach(Files.delete(_))
      finally walk.close()
    }
  }

  private def store[A](root: Path, name: String, families: Seq[String])(use: OpenIvmRocksDB => A): A = {
    val db = new OpenIvmRocksDB(root.resolve(name).resolve("rocksdb").toString, OpenIvmRocksDBConf.default, families)
    try db.withSession(use(db))
    finally db.close()
  }

  private def checkpoint(db: OpenIvmRocksDB, capture: Path, name: String): Unit = {
    val dir = Files.createDirectories(capture.resolve(name))
    db.checkpointTo(dir.resolve("rocksdb"))
    ()
  }

  it("projects a native checkpoint, carries sparse references, and restores exact legacy and export bytes") {
    fixture { (live, capture, history) =>
      val name     = RefreshSqlLogCatalog.CfName
      val export   = RefreshSqlLogCatalog.ExportCfName
      val families = RefreshSqlLogCatalog.ColumnFamilies :+ "other"
      val key      = compositeKey(Seq(encodeLongBE(1), utf8("legacy"), encodeLongBE(0), encodeLongBE(1)))
      val bytes    = new Array[Byte](2 * 1024 * 1024 + 123)
      new java.util.Random(698).nextBytes(bytes)
      val raw = utf8("openivm-history:1:not-a-ref") ++ Array[Byte](0) ++ bytes
      val exported = compositeKey(Seq(key, utf8("preserved exactly")))
      store(live, name, families) { db =>
        db.withBatch { batch =>
          db.put(batch, name, key, raw)
          db.put(batch, export, key, exported)
          db.put(batch, "other", key, utf8("not a composite"))
        }
        checkpoint(db, capture, name)
      }
      val needed = DiagnosticHistoryProjection.project(capture.toFile, history)
      needed.size should be >= 3
      history.listFiles().map(_.getName).toSet shouldBe needed
      history.listFiles().foreach(_.length() should be <= 1024L * 1024)
      store(live, name, families)(_.get(name, key).get) shouldBe raw
      val sparse = new File(history.getParentFile, "sparse")
      DiagnosticHistoryProjection.project(capture.toFile, sparse) shouldBe needed
      sparse.list() shouldBe empty
      val ref = store(capture, name, families)(_.get(name, key).get)
      ref should not contain 0.toByte
      val first = needed.head
      intercept[IOException] {
        DiagnosticHistoryProjection.rehydrate(capture.toFile, n => new File(if (n == first) sparse else history, n))
      }
      DiagnosticHistoryProjection.rehydrate(capture.toFile, n => new File(history, n))
      store(capture, name, families) { db =>
        db.get(name, key).get shouldBe raw
        db.get(export, key).get shouldBe exported
        db.get("other", key).get shouldBe utf8("not a composite")
      }
    }
  }

  it("indexes an old profile before thinning and never reconstructs a forgotten latest receipt") {
    fixture { (live, capture, history) =>
      val name   = RefreshProfileCatalog.CfName
      val latest = RefreshProfileCatalog.LatestEvidenceCfName
      val view   = utf8("db.view")
      def key(ts: Long): Array[Byte] = compositeKey(Seq(encodeLongBE(ts), utf8("refresh"), encodeLongBE(1)))
      val raw = compositeKey(Seq(view, utf8(RefreshProfileCatalog.EvidenceStep), encodeLongBE(1), utf8("""{"view":"db.view"}""")))
      store(live, name, Seq(name)) { db =>
        db.appendUnsynced(name, Seq(key(1000) -> raw, key(2000) -> raw))
        checkpoint(db, capture, name)
      }
      DiagnosticHistoryProjection.project(capture.toFile, history)
      store(capture, name, RefreshProfileCatalog.ColumnFamilies) { db =>
        db.get(latest, view).get shouldBe compositeKey(Seq(key(2000), raw))
        db.get(latest, RefreshProfileCatalog.IndexedKey).isDefined shouldBe true
        db.withBatch(batch => OpenIvmRocksDBBatchOps.delete(db, batch, latest, view))
      }
      DiagnosticHistoryProjection.project(capture.toFile, history)
      store(capture, name, RefreshProfileCatalog.ColumnFamilies)(_.get(latest, view)) shouldBe None
    }
  }

  it("rejects malformed references, truncated slices and substituted same-length segments") {
    fixture { (_, _, history) =>
      Files.createDirectories(history.toPath)
      val bytes = Array[Byte](65, 0, 66)
      val name  = java.security.MessageDigest.getInstance("SHA-256").digest(bytes).map(b => f"${b & 255}%02x").mkString
      val path  = history.toPath.resolve(name)
      Files.write(path, bytes)
      def expand(stub: String): Array[Byte] = DiagnosticHistoryProjection.expand(utf8(stub), n => new File(history, n))
      intercept[IOException](expand(s"openivm-history:1:$name:-1:3"))
      intercept[IOException](expand(s"openivm-history:1:$name:0:4"))
      Files.write(path, Array[Byte](66, 0, 65))
      intercept[IOException](expand(s"openivm-history:1:$name:0:3"))
    }
  }
}
