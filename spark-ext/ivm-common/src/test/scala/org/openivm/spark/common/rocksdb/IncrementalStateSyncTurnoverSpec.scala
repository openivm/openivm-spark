package org.openivm.spark.common.rocksdb

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.FeatureGate

import java.io.File
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.attribute.FileTime
import java.util.concurrent.atomic.AtomicLong

/** V3 collection under frequent driver replacement: each application publishes a few generations and stops before a
  * mark it made could mature. An object that stayed unreferenced across all of them keeps the age its first mark gave
  * it, through the root's collection record, and goes once that age passes the grace period (#730). A record that no
  * retained generation vouches for, or that is torn or altered, gives no age, and no record makes a referenced object
  * go.
  */
class IncrementalStateSyncTurnoverSpec extends IncrementalStateSyncFixtures {
  private val Grace    = 60000L
  private val Step     = 15000L
  private val Deletion = FeatureGate.StateSyncObjectDeletionEnabledKey -> "true"

  private def collectionClock(now: AtomicLong): Unit = {
    OpenIvmStateSync.setCollectionClockForTesting(() => now.get())
    OpenIvmStateSync.setObjectGraceMsForTesting(Some(Grace))
  }

  // One publication at `now`, whose commit record the store dates then.
  private def publish(spark: SparkSession, remote: File, now: AtomicLong, round: Int): Unit = {
    write(spark, "a", rows("a", round))
    OpenIvmStateSync.backupNow(spark)
    val commit = new File(control(remote), s"commits/${commits(remote).last}.commit").toPath
    Files.setLastModifiedTime(commit, FileTime.fromMillis(now.get()))
    referenced(remote, commits(remote).last).diff(stored(remote)) shouldBe empty
    now.addAndGet(Step)
    ()
  }

  // Three generations, the first of whose objects no retained generation references any more.
  private def orphaned(label: String): (File, SparkSession, AtomicLong, Set[String]) = {
    val remote = newDir(label)
    val spark  = newSpark(remote, FeatureGate.StateSyncRetainGenerationsKey -> "2", Deletion)
    val now    = new AtomicLong(System.currentTimeMillis())
    collectionClock(now)
    (1 to 3).foreach(round => publish(spark, remote, now, round))
    val cohort = stored(remote).diff(commits(remote).flatMap(referenced(remote, _)).toSet)
    cohort should not be empty
    (remote, spark, now, cohort)
  }

  private def record(remote: File): java.nio.file.Path =
    new File(control(remote), "collection-marks").toPath

  private def writeRecord(remote: File, generation: String, marks: Set[String]): Unit =
    OpenIvmStateSync.writeCollectionRecord(
      FileSystem.getLocal(new Configuration()),
      new HadoopPath(control(remote).toURI),
      OpenIvmStateSync.CollectionRecord(generation, marks.map(_ -> 0L).toMap)
    )

  it("collects what stayed unreferenced while short-lived writers kept replacing the retained generations") {
    val (remote, spark, now, cohort) = orphaned("turnover")
    val unreferencedAt               = now.get()
    var round                        = 3
    // Each application publishes three generations over 45 seconds, less than the grace period, and stops.
    (1 to 12).foreach { _ =>
      newApplication(spark)
      collectionClock(now)
      (1 to 3).foreach { _ =>
        round += 1
        publish(spark, remote, now, round)
        // A reader that began restoring a replaced generation keeps the whole grace period.
        if (now.get() - unreferencedAt <= Grace) cohort.subsetOf(stored(remote)) shouldBe true
      }
    }
    stored(remote).intersect(cohort) shouldBe empty
    read(spark, restoreInto(spark), "a") shouldBe rows("a", round)
  }

  it("takes a recorded age only from an intact record whose generation is still retained, never for a live object") {
    val (remote, spark, now, cohort) = orphaned("record")
    var round                        = 3
    def nextApplication(): Unit = {
      newApplication(spark)
      collectionClock(now)
      round += 1
      publish(spark, remote, now, round)
    }
    // A generation that left retention vouches for nothing since.
    writeRecord(remote, commits(remote).head.take(19) + "-00000000-0000-0000-0000-000000000000", cohort)
    nextApplication()
    cohort.subsetOf(stored(remote)) shouldBe true
    // A torn or altered record counts for nothing either.
    writeRecord(remote, commits(remote).last, cohort)
    val intact = Files.readAllBytes(record(remote))
    Files.write(record(remote), intact.take(intact.length - 10))
    nextApplication()
    cohort.subsetOf(stored(remote)) shouldBe true
    writeRecord(remote, commits(remote).last, cohort)
    val text = new String(Files.readAllBytes(record(remote)), StandardCharsets.UTF_8)
    Files.write(record(remote), text.replaceFirst(" 0\n", " 1\n").getBytes(StandardCharsets.UTF_8))
    nextApplication()
    cohort.subsetOf(stored(remote)) shouldBe true
    // An intact record whose generation stays retained gives its age, but only to objects that are unreferenced.
    val newest = referenced(remote, commits(remote).last)
    writeRecord(remote, commits(remote).last, cohort ++ newest)
    nextApplication()
    stored(remote).intersect(cohort) shouldBe empty
    newest.subsetOf(stored(remote)) shouldBe true
    read(spark, restoreInto(spark), "a") shouldBe rows("a", round)
  }
}
