package org.openivm.spark.common.rocksdb

import java.io.{File, FileNotFoundException}
import java.nio.file.{Files, Path}

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, FileUtil, FilterFileSystem, FSDataInputStream, Path => RemotePath}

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
    var previous = Option.empty[Writer]
    def newWriter(base: Option[Writer], trusted: Boolean): Writer = new Writer(
      fs,
      control,
      Some(f"${System.currentTimeMillis()}%019d-${java.util.UUID.randomUUID()}"),
      receipts,
      base.fold(Iterable.empty[Ref])(_.references),
      trusted
    )
    val names = Vector("latest", "rolling", "neighbor")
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

    println(
      "history_KiB,step,logical_B,v2_B,v3_B,v3_writes,reused_B,read_back_B,compact_us,checkpoint_us,v2_pack_us,v3_pack_us,restore_us,verified"
    )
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
          val startCut = System.nanoTime()
          stores.indices.foreach { i =>
            Files.createDirectories(path(cut, i).getParent)
            stores(i).checkpointTo(path(cut, i))
          }
          val checkpointUs = (System.nanoTime() - startCut) / 1000
          val files        = OpenIvmStateSync.backupFiles(cut.toFile)
          val logical      = files.iterator.map(_.length()).sum
          val startZip     = System.nanoTime()
          OpenIvmSnapshotArchive.pack(cut.toFile, files, zip, _ => ())
          val zipUs     = (System.nanoTime() - startZip) / 1000
          val startTree = System.nanoTime()
          val writer    = newWriter(previous, trusted = true)
          var proof     = OpenIvmIncrementalSnapshot.pack(cut.toFile, files, manifest, writer, _ => ())
          val treeUs    = (System.nanoTime() - startTree) / 1000
          writer.committed()
          previous = Some(writer)
          def extract(from: FileSystem, into: Path): Unit =
            OpenIvmIncrementalSnapshot.extract(
              from,
              control,
              new RemotePath(work.toUri),
              proof,
              into.toFile,
              full = true
            )(_ => true)

          // Break a real dependency on the last idle cut, then publish the same checkpoint again.
          val inject = history == maxKiB && label == "no_change"
          if (inject) {
            val fault = new FilterFileSystem(fs) {
              override def open(path: RemotePath, bufferSize: Int): FSDataInputStream = {
                if (getFileStatus(path).getLen > 8192) require(delete(path, false))
                super.open(path, bufferSize)
              }
            }
            try {
              extract(fault, Files.createTempDirectory(work, "broken"))
              sys.error("missing block unexpectedly restored")
            } catch {
              case _: FileNotFoundException => ()
            }
            Files.delete(manifest.toPath)
            // The retry checks what it keeps, and uploads the missing block, and what references it, afresh.
            val retry = newWriter(previous, trusted = false)
            proof = OpenIvmIncrementalSnapshot.pack(cut.toFile, files, manifest, retry, _ => ())
            require(retry.uploadedObjects >= 1, "expected to repair the missing object")
            retry.committed()
            previous = Some(retry)
          }

          val started = System.nanoTime()
          extract(fs, restore)
          val restoreUs = (System.nanoTime() - started) / 1000
          require(inventory(cut.toFile) == inventory(restore.toFile), "restored bytes or names differ")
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
              checkpointUs,
              zipUs,
              treeUs,
              restoreUs,
              if (inject) "REPAIRED" else "OK"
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
    } finally {
      stores.foreach(_.close())
      require(FileUtil.fullyDelete(work.toFile))
    }
  }
}
