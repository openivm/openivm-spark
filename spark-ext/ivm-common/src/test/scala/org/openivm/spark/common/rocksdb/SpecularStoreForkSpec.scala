package org.openivm.spark.common.rocksdb

import java.io.File
import java.nio.file.{Files, Path, StandardCopyOption}
import org.openivm.spark.common.{FeatureGate, OpenIvmStatePaths}
import scala.jdk.CollectionConverters._

class SpecularStoreForkSpec extends IncrementalStateSyncFixtures {
  private def copy(from: Path, to: Path): Unit = {
    val walk = Files.walk(from)
    try
      walk.iterator().asScala.foreach { path =>
        val target = to.resolve(from.relativize(path))
        if (Files.isDirectory(path)) Files.createDirectories(target)
        else Files.copy(path, target, StandardCopyOption.REPLACE_EXISTING)
      }
    finally walk.close()
  }

  for (reuse <- Seq(false, true)) {
    it(s"captures a replaced same-identity diagnostics store that advanced to the same sequence (reuse=$reuse)") {
      val spark = newSpark(newDir("remote"), FeatureGate.StateSyncConfirmedReuseEnabledKey -> reuse.toString)
      val local = OpenIvmStatePaths.openIvmRoot(spark)
      val path  = new File(storePath(local, "diagnostics")).toPath
      val fork  = newDir("fork").toPath.resolve("rocksdb")
      def append(key: String, value: String): Unit = {
        val db = OpenIvmRocksDBRegistry.getOrOpen(spark, path.toString, Seq(Family))
        db.appendUnsynced(Family, Seq(RocksDBCodec.utf8(key) -> RocksDBCodec.utf8(value)))
      }
      append("seed", "same")
      OpenIvmRocksDBRegistry.close(path.toString)
      copy(path, fork)
      append("branch", "original")
      OpenIvmStateSync.backupNow(spark)
      val sequence = OpenIvmRocksDBRegistry.openState(path.toString).get
      OpenIvmRocksDBRegistry.closeAndDelete(path.toString)(deleted => deleteRecursively(new File(deleted)))
      copy(fork, path)
      append("branch", "replacement")
      OpenIvmRocksDBRegistry.openState(path.toString).get shouldBe sequence
      read(spark, local, "diagnostics") shouldBe Map("seed" -> "same", "branch" -> "replacement")
      OpenIvmStateSync.backupNow(spark)
      read(spark, restoreInto(spark), "diagnostics") shouldBe Map("seed" -> "same", "branch" -> "replacement")
    }
  }
}
