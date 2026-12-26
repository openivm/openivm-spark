package org.openivm.spark.common.rocksdb

import java.io.{File, IOException}
import java.nio.file.{Files, Path}

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, FileUtil, Path => RemotePath}

/** Local storage stress probe. Replays two IVM-DS mutation patterns on synthetic bytes, without executing SQL.
  * Both encoders see the same immutable RocksDB cut. Run manually with ivmCommon / Test / runMain.
  */
object StateSyncGrowthProbe {
  import OpenIvmSnapshotObjects._
  import RocksDBCodec.utf8

  def main(args: Array[String]): Unit = {
    val maxKiB = args.headOption.fold(4096)(_.toInt)
    require(maxKiB >= 64 && maxKiB <= 65536 && (maxKiB & (maxKiB - 1)) == 0, "use a power of two from 64 to 65536 KiB")
    val work     = Files.createTempDirectory("ivm-growth-")
    val fs       = FileSystem.getLocal(new Configuration()).getRawFileSystem
    val control  = new RemotePath(work.resolve("control").toUri)
    val receipts = new Receipts
    val names    = Vector("latest", "rolling", "neighbor")
    val stores =
      names.map(name => new OpenIvmRocksDB(work.resolve(name).toString, OpenIvmRocksDBConf.default, Seq("control")))
    val random = new java.util.Random(510L)
    def bytes(size: Int): Array[Byte] = {
      val data = new Array[Byte](size)
      random.nextBytes(data)
      data
    }
    def path(dir: Path, index: Int): Path = dir.resolve(names(index)).resolve("rocksdb")
    def inventory(root: File): Map[String, String] = OpenIvmStateSync
      .backupFiles(root)
      .map { file =>
        root.toPath.relativize(file.toPath).toString -> OpenIvmSnapshotArchive.sha256(file)
      }
      .toMap

    println("history_KiB,step,logical_B,v2_B,v3_B,v3_writes,reused_B,read_back_B,compact_us,restore_us,verified")
    try {
      var prior = 0
      var size  = 64
      while (size <= maxKiB) {
        val history = size
        def publish(label: String, compactUs: Long = 0L): Unit = {
          val cut      = Files.createTempDirectory(work, "cut")
          val restore  = Files.createTempDirectory(work, "restore")
          val manifest = work.resolve(OpenIvmIncrementalSnapshot.ManifestName).toFile
          val zip      = work.resolve("snapshot.zip").toFile
          stores.indices.foreach { i =>
            Files.createDirectories(path(cut, i).getParent)
            stores(i).checkpointTo(path(cut, i))
          }
          val files   = OpenIvmStateSync.backupFiles(cut.toFile)
          val logical = files.iterator.map(_.length()).sum
          OpenIvmSnapshotArchive.pack(cut.toFile, files, zip, _ => ())
          val writer  = new Writer(fs, control, receipts)
          val proof   = OpenIvmIncrementalSnapshot.pack(cut.toFile, files, manifest, writer, _ => ())
          val started = System.nanoTime()
          OpenIvmIncrementalSnapshot.extract(
            fs,
            control,
            new RemotePath(work.toUri),
            proof,
            restore.toFile,
            full = true
          )(_ => true)
          val restoreUs = (System.nanoTime() - started) / 1000
          require(inventory(cut.toFile) == inventory(restore.toFile), "restored bytes or names differ")
          writer.committed()
          println(
            Seq(
              history,
              label,
              logical,
              zip.length(),
              writer.uploadedBytes + manifest.length(),
              writer.uploadedObjects + 1,
              writer.reusedBytes,
              writer.readBackBytes,
              compactUs,
              restoreUs,
              "OK"
            ).mkString(",")
          )
          Files.delete(zip.toPath)
          Files.delete(manifest.toPath)
          require(FileUtil.fullyDelete(cut.toFile) && FileUtil.fullyDelete(restore.toFile))
        }

        // Grow each owner's history. A marker in the control family can change independently of retained blocks.
        stores.foreach { db =>
          db.withBatch { batch =>
            (prior until history by 16).foreach(k => db.put(batch, "default", utf8("history/" + k), bytes(16384)))
          }
        }
        publish("backfill")
        val latest = stores(0)
        latest.withBatch { batch =>
          latest.put(batch, "default", utf8("receipt/" + history), bytes(512))
          latest.put(batch, "control", utf8("winner/engagement/customer"), utf8(history.toString))
        }
        publish("one_winner")
        val rolling = stores(1)
        rolling.withBatch { batch =>
          // A late eligibility correction fans out across the reporting dates of one 28-day window.
          (0 until 28).foreach(day => rolling.put(batch, "default", utf8("report/" + day), bytes(512)))
        }
        publish("late_28d")
        publish("no_change")
        val start = System.nanoTime()
        stores.take(2).foreach(_.compactRange())
        publish("forced_compaction", (System.nanoTime() - start) / 1000)
        prior = history
        size *= 2
      }

      // Demonstrate fail-closed recovery on a missing dependency without touching any external namespace.
      val probe    = new Writer(fs, control, receipts)
      val payload  = bytes(16384)
      val source   = Files.createTempDirectory(work, "missing")
      val file     = Files.write(source.resolve("block"), payload)
      val manifest = work.resolve(OpenIvmIncrementalSnapshot.ManifestName).toFile
      val proof    = OpenIvmIncrementalSnapshot.pack(source.toFile, Seq(file.toFile), manifest, probe, _ => ())
      require(fs.delete(Ref(payload.length, sha256(payload)).path(control), false))
      try {
        OpenIvmIncrementalSnapshot.extract(
          fs,
          control,
          new RemotePath(work.toUri),
          proof,
          work.resolve("missing-restore").toFile,
          full = true
        )(_ => true)
        sys.error("missing block unexpectedly restored")
      } catch {
        case _: IOException => System.err.println("Missing block refused")
      }
    } finally {
      stores.foreach(_.close())
      require(FileUtil.fullyDelete(work.toFile))
    }
  }
}
