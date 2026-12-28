package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.{FileSystem, Path => HadoopPath}
import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{FeatureGate, OpenIvmStatePaths}
import org.scalatest.BeforeAndAfterEach
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import java.io.File
import java.nio.file.Files
import java.util.UUID
import scala.jdk.CollectionConverters._

/** Applications, stores and remote inspection for V3 publication specs. */
trait IncrementalStateSyncFixtures extends AnyFunSpec with BeforeAndAfterEach with Matchers {
  protected val Family = "rows"
  protected val dirs   = scala.collection.mutable.ArrayBuffer.empty[File]
  protected val sparks = scala.collection.mutable.ArrayBuffer.empty[SparkSession]

  override def beforeEach(): Unit = {
    OpenIvmStateSync.resetForTesting()
    OpenIvmSnapshotArchive.setV2LimitsForTesting(None, None)
    super.beforeEach()
  }

  override def afterEach(): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    sparks.reverse.foreach { spark =>
      try spark.stop()
      catch { case _: Throwable => () }
    }
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()
    OpenIvmStateSync.resetForTesting()
    OpenIvmSnapshotArchive.setV2LimitsForTesting(None, None)
    sparks.clear()
    dirs.reverse.foreach(deleteRecursively)
    dirs.clear()
    super.afterEach()
  }

  protected def newDir(prefix: String): File = {
    val dir = new File(s"target/test-v3-cost-$prefix-${UUID.randomUUID().toString.take(8)}").getAbsoluteFile
    dir.mkdirs()
    dirs += dir
    dir
  }

  protected def deleteRecursively(file: File): Unit = {
    if (file.isDirectory) Option(file.listFiles()).foreach(_.foreach(deleteRecursively))
    file.delete()
    ()
  }

  protected def newSpark(remote: File, extra: (String, String)*): SparkSession = {
    SparkSession.clearActiveSession()
    SparkSession.clearDefaultSession()
    val builder = SparkSession
      .builder()
      .master("local[1]")
      .appName("openivm-v3-cost")
      .config("spark.ui.enabled", "false")
      .config("spark.driver.host", "localhost")
      .config("spark.driver.bindAddress", "127.0.0.1")
      .config("spark.sql.warehouse.dir", newDir("warehouse").getPath)
      .config(FeatureGate.StatePathKey, newDir("state").getPath)
      .config(FeatureGate.StateSyncUriKey, remote.toURI.toString)
      .config(FeatureGate.StateSyncAsyncEnabledKey, "false")
      .config(FeatureGate.StateSyncIncrementalEnabledKey, "true")
      .config(FeatureGate.StateSyncCheckpointEnabledKey, "false")
    extra.foreach { case (key, value) => builder.config(key, value) }
    val spark = builder.getOrCreate()
    sparks += spark
    spark
  }

  // Random values, so table files are larger than inline files and do not compress away.
  protected def rows(store: String, round: Int): Map[String, String] = {
    val random = new java.util.Random((store + round).hashCode.toLong)
    (0 until 200).map { i =>
      f"k$i%05d" -> (s"$store-$round-" + Iterator.fill(1000)(('a' + random.nextInt(26)).toChar).mkString)
    }.toMap
  }

  protected def storePath(root: java.nio.file.Path, store: String): String =
    root.resolve("stores").resolve(store).resolve("rocksdb").toString

  protected def write(spark: SparkSession, store: String, values: Map[String, String]): Unit = {
    val db =
      OpenIvmRocksDBRegistry.getOrOpen(spark, storePath(OpenIvmStatePaths.openIvmRoot(spark), store), Seq(Family))
    db.withBatch { batch =>
      values.foreach { case (key, value) =>
        OpenIvmRocksDBBatchOps.put(db, batch, Family, RocksDBCodec.utf8(key), RocksDBCodec.utf8(value))
      }
    }
    ()
  }

  protected def read(spark: SparkSession, root: java.nio.file.Path, store: String): Map[String, String] =
    OpenIvmRocksDBRegistry
      .read(spark, storePath(root, store), Set(Family), cacheKey = None)(_.scan(Family, Array.emptyByteArray))
      .getOrElse(Vector.empty)
      .map { case (key, value) => RocksDBCodec.fromUtf8(key) -> RocksDBCodec.fromUtf8(value) }
      .toMap

  /** A new application: no open stores, no state in memory, and an empty local root restored from `remote`. */
  protected def newApplication(spark: SparkSession): Unit = {
    OpenIvmRocksDBRegistry.closeAll()
    OpenIvmStateSync.resetForTesting()
    deleteRecursively(OpenIvmStatePaths.openIvmRoot(spark).toFile)
    OpenIvmStateSync.maybeRestore(spark)
  }

  /** Restores the newest committed generation into a new local root, as a new application would. */
  protected def restoreInto(spark: SparkSession): java.nio.file.Path = {
    val root = newDir("restore").toPath.resolve("_openivm")
    OpenIvmStateBarrier.withRootForTesting(root)(OpenIvmStateSync.maybeRestore(spark))
    root
  }

  protected def control(remote: File): File = new File(remote, ".openivm-state-sync")

  protected def commits(remote: File): Seq[String] =
    Option(new File(control(remote), "commits").listFiles()).toSeq.flatten
      .map(_.getName)
      .filter(_.endsWith(".commit"))
      .map(_.stripSuffix(".commit"))
      .sorted

  protected def stored(remote: File): Set[String] = {
    val root = new File(control(remote), "objects-v3").toPath
    if (!Files.isDirectory(root)) Set.empty
    else {
      val files = Files.walk(root)
      try
        files
          .iterator()
          .asScala
          .filter(path => Files.isRegularFile(path) && !path.getFileName.toString.startsWith("."))
          .map(path => root.relativize(path).toString.replace(File.separatorChar, '/'))
          .toSet
      finally files.close()
    }
  }

  /** The directories under `objects-v3`: publications' namespaces, and digest prefixes of the shared namespace. */
  protected def objectDirectories(remote: File): Set[String] =
    Option(new File(control(remote), "objects-v3").listFiles()).toSeq.flatten
      .filter(_.isDirectory)
      .map(_.getName)
      .toSet

  /** The objects the committed generation `generation` references. */
  protected def referenced(remote: File, generation: String): Set[String] = {
    val lines   = Files.readAllLines(new File(control(remote), s"commits/$generation.commit").toPath).asScala
    val fs      = FileSystem.getLocal(new org.apache.hadoop.conf.Configuration())
    val objects = scala.collection.mutable.HashSet.empty[String]
    OpenIvmIncrementalSnapshot.references(
      fs,
      new HadoopPath(control(remote).toURI),
      new HadoopPath(new File(control(remote), s"snapshots/$generation").toURI),
      lines(3)
    )(ref => objects += ref.name)
    objects.toSet
  }

  protected def objects: OpenIvmStateSync.ObjectMetrics = OpenIvmStateSync.lastObjectsForTestingSnapshot.get
}
