package org.openivm.spark.common.rocksdb

import org.apache.hadoop.fs.{FSDataInputStream, FSDataOutputStream, FSInputStream, FileStatus, Path, RawLocalFileSystem}
import org.apache.hadoop.fs.permission.FsPermission
import org.apache.hadoop.util.Progressable
import org.apache.spark.sql.catalyst.TableIdentifier
import org.openivm.spark.common.{
  FeatureGate,
  MvCatalog,
  MvMetadata,
  OpenIvmStatePaths,
  RefreshProfileCatalog,
  StagingCatalog,
  StagingDelta
}
import org.openivm.spark.parity.base.{CdfMode, IvmParitySpecBase}
import org.openivm.spark.perf.StateGuardPerfTag

import java.io.{File, FilterOutputStream, OutputStream}
import java.net.URI
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.sql.Timestamp
import java.util.UUID
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration._
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.jdk.CollectionConverters._

/** Object-store-like cost for the state-sync destination: a fixed latency per call and a bandwidth cap on written
  * bytes. Relative local evidence for publication cost, not a OneLake measurement.
  */
object PublicationCostFileSystem {
  val written                = new AtomicLong()
  val read                   = new AtomicLong()
  val creates                = new AtomicLong()
  val deleted                = new AtomicLong()
  val deletes                = new AtomicLong()
  val commits                = new AtomicLong()
  val statuses               = new AtomicLong()
  val lists                  = new AtomicLong()
  def opMs: Long             = sys.env.getOrElse("SSCOST_OP_MS", "40").toLong
  def bytesPerSecond: Double = sys.env.getOrElse("SSCOST_MBPS", "250").toDouble * 1000000d

  def pause(ms: Long): Unit = if (ms > 0L) Thread.sleep(ms)

  def bytesUnder(file: File): Long =
    if (file.isFile) file.length()
    else if (!file.isDirectory) 0L
    else {
      val files = Files.walk(file.toPath)
      try files.iterator().asScala.filter(Files.isRegularFile(_)).map(Files.size).sum
      finally files.close()
    }
}

/** Counts the bytes read from one object and charges their transfer time when it is closed. */
private final class CostedInput(in: FSDataInputStream) extends FSInputStream {
  private var bytes                                   = 0L
  override def seek(pos: Long): Unit                  = in.seek(pos)
  override def getPos: Long                           = in.getPos
  override def seekToNewSource(target: Long): Boolean = in.seekToNewSource(target)
  override def read(): Int = {
    val value = in.read()
    if (value >= 0) bytes += 1
    value
  }
  override def read(b: Array[Byte], off: Int, len: Int): Int = {
    val count = in.read(b, off, len)
    if (count > 0) bytes += count
    count
  }
  override def close(): Unit = {
    in.close()
    PublicationCostFileSystem.read.addAndGet(bytes)
    PublicationCostFileSystem.pause((bytes / PublicationCostFileSystem.bytesPerSecond * 1000d).toLong)
  }
}

class PublicationCostFileSystem extends RawLocalFileSystem {
  import PublicationCostFileSystem._

  override def getUri(): URI       = URI.create("sscost:///")
  override def getScheme(): String = "sscost"

  private def counted(stream: FSDataOutputStream): FSDataOutputStream = {
    creates.incrementAndGet()
    pause(opMs)
    val sink = new FilterOutputStream(stream) {
      private var bytes                                            = 0L
      override def write(b: Int): Unit                             = { stream.write(b); bytes += 1 }
      override def write(b: Array[Byte], off: Int, len: Int): Unit = { stream.write(b, off, len); bytes += len }
      override def close(): Unit = {
        stream.close()
        written.addAndGet(bytes)
        pause((bytes / bytesPerSecond * 1000d).toLong)
      }
    }
    new FSDataOutputStream(sink: OutputStream, null)
  }

  override def create(
      f: Path,
      permission: FsPermission,
      overwrite: Boolean,
      bufferSize: Int,
      replication: Short,
      blockSize: Long,
      progress: Progressable
  ): FSDataOutputStream =
    counted(super.create(f, permission, overwrite, bufferSize, replication, blockSize, progress))

  override def create(
      f: Path,
      overwrite: Boolean,
      bufferSize: Int,
      replication: Short,
      blockSize: Long,
      progress: Progressable
  ): FSDataOutputStream = counted(super.create(f, overwrite, bufferSize, replication, blockSize, progress))

  override def rename(src: Path, dst: Path): Boolean = {
    pause(opMs)
    val renamed = super.rename(src, dst)
    // A generation commits by renaming its completion record into place.
    if (renamed && dst.getName.endsWith(".commit")) commits.incrementAndGet()
    renamed
  }
  override def delete(f: Path, recursive: Boolean): Boolean = {
    pause(opMs)
    val bytes = bytesUnder(pathToFile(f))
    val gone  = super.delete(f, recursive)
    if (gone) {
      deleted.addAndGet(bytes)
      deletes.incrementAndGet()
    }
    gone
  }
  override def getFileStatus(f: Path): FileStatus = {
    statuses.incrementAndGet()
    pause(opMs / 2)
    val s = super.getFileStatus(f)
    // RawLocalFileSystem's lazy permissions require a file: URI when listFiles builds located statuses.
    new FileStatus(s.getLen, s.isDirectory, s.getReplication, s.getBlockSize, s.getModificationTime, s.getPath)
  }
  override def listStatus(f: Path): Array[FileStatus] = {
    lists.incrementAndGet()
    pause(opMs / 2)
    super.listStatus(f)
  }
  override def open(f: Path, bufferSize: Int): FSDataInputStream = {
    pause(opMs / 2)
    new FSDataInputStream(new CostedInput(super.open(f, bufferSize)))
  }
}

/** Publication cost of refresh cycles over a DAG of views beside a large retained state, before and after a change.
  * Opt-in: run with `-- -n org.openivm.spark.tags.StateGuardPerf`. Parameters come from SSCOST_* variables.
  */
class StateSyncPublicationCostHarness extends IvmParitySpecBase("ss-cost") with CdfMode {
  private def env(key: String, default: String): String = sys.env.getOrElse(key, default)
  private val label                                     = env("SSCOST_LABEL", "head")
  private val ballastMb                                 = env("SSCOST_BALLAST_MB", "1024").toInt
  private val depth                                     = env("SSCOST_DEPTH", "4").toInt
  private val width                                     = env("SSCOST_WIDTH", "3").toInt
  private val noOps                                     = env("SSCOST_NOOP_CYCLES", "3").toInt
  // Random decimal digits: RocksDB's block compression finds no repeats in them, but DEFLATE still shrinks them.
  private val textBallast = env("SSCOST_BALLAST_TEXT", "0") == "1"
  private val tag         = UUID.randomUUID().toString.take(8)
  private val state       = new File(s"target/ss-cost-state-$tag").getAbsoluteFile
  private val remote      = new File(s"target/ss-cost-remote-$tag").getAbsoluteFile

  override protected def extraSparkConf: Map[String, String] = Map(
    FeatureGate.StateSyncUriKey                 -> s"sscost:${remote.getPath}",
    "spark.hadoop.fs.sscost.impl"               -> classOf[PublicationCostFileSystem].getName,
    "spark.hadoop.fs.sscost.impl.disable.cache" -> "true",
    FeatureGate.StateSyncAsyncEnabledKey        -> "false",
    FeatureGate.StatePathKey                    -> state.getPath,
    FeatureGate.ProfileRefreshKey               -> "true"
  ) ++ env("SSCOST_EXTRA_CONF", "").split(";").filter(_.contains("=")).map { pair =>
    val Array(key, value) = pair.split("=", 2)
    key.trim -> value.trim
  }

  private def size(dir: File): Long =
    if (!dir.exists()) 0L
    else {
      val files = Files.walk(dir.toPath)
      try files.iterator().asScala.filter(Files.isRegularFile(_)).map(Files.size).sum
      finally files.close()
    }

  /** A consumed staging location that a view's metadata still names, so every GC plan has to read the catalog. */
  private def referencedTombstone(): Unit = {
    val warehouse = spark.sessionState.conf.warehousePath
    val root      = if (warehouse.startsWith("file:")) new File(new URI(warehouse)) else new File(warehouse)
    val location  = new File(root, "_ivm/staging/default_ssc_gc/INSERT/kept")
    location.mkdirs()
    MvCatalog.upsert(
      spark,
      MvMetadata(
        TableIdentifier("ssc_gc_mv", Some("default")),
        "SELECT 1",
        0,
        "SIMPLE_PROJECTION",
        0L,
        Seq("default.ssc_gc"),
        "",
        root.getPath,
        new Timestamp(0L),
        Map("kept" -> location.getAbsolutePath)
      )
    )
    StagingCatalog.record(
      spark,
      StagingDelta("default.ssc_gc", "INSERT", location.getAbsolutePath, new Timestamp(1000L), Seq.empty)
    )
    StagingCatalog.markConsumed(spark, "default.ssc_gc_mv", Seq(location.getAbsolutePath))
    StagingCatalog.pruneFullyConsumed(spark, Map("default.ssc_gc" -> Seq("default.ssc_gc_mv")))
  }

  private def stepMs(step: String): Long =
    RefreshProfileCatalog.scanAll(spark).iterator.filter(_.stepName == step).map(_.durationMs).sum

  private def count(dir: File): Long =
    if (!dir.exists()) 0L
    else {
      val files = Files.walk(dir.toPath)
      try files.iterator().asScala.count(Files.isRegularFile(_)).toLong
      finally files.close()
    }

  private def view(level: Int, index: Int): String = s"ssc_l${level}_v$index"

  private def ballast(): Unit = {
    val db = OpenIvmRocksDBRegistry.getOrOpen(
      spark,
      OpenIvmStatePaths.openIvmRoot(spark).resolve("ballast/rocksdb").toString,
      Seq("b")
    )
    val random = new scala.util.Random(7L)
    (0 until ballastMb / 16).foreach { batchIndex =>
      db.withBatch { batch =>
        (0 until 64).foreach { i =>
          val value = new Array[Byte](256 * 1024)
          if (textBallast) value.indices.foreach(index => value(index) = ('0' + random.nextInt(10)).toByte)
          else random.nextBytes(value)
          OpenIvmRocksDBBatchOps.put(db, batch, "b", s"b-$batchIndex-$i".getBytes(StandardCharsets.UTF_8), value)
        }
      }
    }
  }

  it("measures publication cost of no-op and small-change refresh cycles", StateGuardPerfTag) {
    sql("CREATE TABLE ssc_src (id INT, k INT, v INT) USING DELTA")
    sql("INSERT INTO ssc_src SELECT CAST(id AS INT), CAST(id % 97 AS INT), CAST(id % 1000 AS INT) FROM range(20000)")
    (0 until width).foreach { index =>
      val query =
        if (index % 2 == 0) s"SELECT k, SUM(v) AS s, COUNT(*) AS c FROM ssc_src WHERE k % $width = $index GROUP BY k"
        else s"SELECT id, k, v FROM ssc_src WHERE k % $width = $index"
      sql(s"CREATE MATERIALIZED VIEW ${view(1, index)} AS $query")
    }
    (2 to depth).foreach { level =>
      (0 until width).foreach { index =>
        sql(s"CREATE MATERIALIZED VIEW ${view(level, index)} AS SELECT * FROM ${view(level - 1, index)} WHERE k >= 0")
      }
    }
    ballast()
    if (env("SSCOST_TOMBSTONE", "0") == "1") referencedTombstone()
    sql(s"REFRESH MATERIALIZED VIEW ${view(1, 0)}")

    val pool                          = Executors.newFixedThreadPool(width)
    implicit val ec: ExecutionContext = ExecutionContext.fromExecutor(pool)
    val results                       = scala.collection.mutable.ArrayBuffer.empty[String]
    // Local bytes publication reads and hashes: every captured file it does not carry or reuse.
    val hashed = new java.util.concurrent.atomic.AtomicLong()
    OpenIvmStateSync.setBeforeLocalFileCopyHookForTesting(file => { hashed.addAndGet(file.length()); () })
    def measured(kind: String, number: Int, refreshes: Int)(body: => Unit): Unit = {
      val gc0       = stepMs("gc_prepare")
      val backup0   = stepMs("state_backup")
      val hashed0   = hashed.get()
      val bytes0    = PublicationCostFileSystem.written.get()
      val read0     = PublicationCostFileSystem.read.get()
      val creates0  = PublicationCostFileSystem.creates.get()
      val deleted0  = PublicationCostFileSystem.deleted.get()
      val deletes0  = PublicationCostFileSystem.deletes.get()
      val commits0  = PublicationCostFileSystem.commits.get()
      val statuses0 = PublicationCostFileSystem.statuses.get()
      val lists0    = PublicationCostFileSystem.lists.get()
      val started   = System.nanoTime()
      body
      val wallMs  = (System.nanoTime() - started) / 1000000L
      val objects = new File(remote, ".openivm-state-sync/objects-v3")
      results += s"""{"label":"$label","kind":"$kind","cycle":$number,"refreshes":$refreshes,""" +
        s""""wall_ms":$wallMs,"hashed_bytes":${hashed.get() - hashed0},""" +
        s""""uploaded_bytes":${PublicationCostFileSystem.written.get() - bytes0},""" +
        s""""read_bytes":${PublicationCostFileSystem.read.get() - read0},""" +
        s""""remote_creates":${PublicationCostFileSystem.creates.get() - creates0},""" +
        s""""status_calls":${PublicationCostFileSystem.statuses.get() - statuses0},""" +
        s""""list_calls":${PublicationCostFileSystem.lists.get() - lists0},""" +
        s""""deleted_bytes":${PublicationCostFileSystem.deleted.get() - deleted0},""" +
        s""""remote_deletes":${PublicationCostFileSystem.deletes.get() - deletes0},""" +
        s""""publications":${PublicationCostFileSystem.commits.get() - commits0},"remote_bytes":${size(remote)},""" +
        s""""gc_prepare_ms":${stepMs("gc_prepare") - gc0},"state_backup_ms":${stepMs("state_backup") - backup0},""" +
        s""""object_bytes":${size(objects)},"objects":${count(objects)}}"""
    }
    def cycle(kind: String, number: Int): Unit = measured(kind, number, depth * width) {
      (1 to depth).foreach { level =>
        val refreshes = (0 until width).map(index => Future(sql(s"REFRESH MATERIALIZED VIEW ${view(level, index)}")))
        Await.result(Future.sequence(refreshes), 30.minutes)
      }
    }
    try {
      (1 to noOps).foreach(number => cycle("noop", number))
      sql("INSERT INTO ssc_src VALUES (1000001, 1, 5)")
      cycle("small_change", 1)
      (1 to noOps).foreach(number => cycle("noop_after_change", number))
    } finally pool.shutdown()

    OpenIvmRocksDBRegistry.closeAll()
    deleteDir(new File(state, "_openivm"))
    OpenIvmStateSync.resetForTesting()
    OpenIvmStateSync.setBeforeLocalFileCopyHookForTesting(file => { hashed.addAndGet(file.length()); () })
    val read0   = PublicationCostFileSystem.read.get()
    val started = System.nanoTime()
    OpenIvmStateSync.maybeRestore(spark)
    val restore =
      s"""{"label":"$label","kind":"restore","wall_ms":${(System.nanoTime() - started) / 1000000L},""" +
        s""""read_bytes":${PublicationCostFileSystem.read.get() - read0}}"""
    // A new application's first publication, after the restore above.
    measured("first_after_restore", 1, 1)(sql(s"REFRESH MATERIALIZED VIEW ${view(1, 0)}"))
    val budget = if (OpenIvmRocksDBMemory.enabled) Some(OpenIvmRocksDBMemory.capacityBytes) else None
    val summary =
      s"""{"label":"$label","ballast_mb":$ballastMb,"text_ballast":$textBallast,"depth":$depth,"width":$width,""" +
        s""""rocksdb_memory_budget_bytes":${budget.fold("null")(_.toString)},""" +
        s""""rocksdb_cache_capacity_bytes":${budget
            .map(OpenIvmRocksDBMemory.cacheCapacityBytes)
            .fold("null")(_.toString)},""" +
        s""""rocksdb_write_buffer_capacity_bytes":${budget
            .map(OpenIvmRocksDBMemory.writeBufferCapacityBytes)
            .fold("null")(_.toString)},""" +
        s""""state_root_bytes":${size(new File(state, "_openivm"))},"remote_bytes":${size(remote)},""" +
        s""""op_ms":${PublicationCostFileSystem.opMs},"mbps":${PublicationCostFileSystem.bytesPerSecond / 1000000d}}"""
    Files.write(
      new File(s"target/ss-cost-$label.json").toPath,
      (summary +: restore +: results).mkString("", "\n", "\n").getBytes(StandardCharsets.UTF_8)
    )
    OpenIvmStateSync.setBeforeLocalFileCopyHookForTesting(null)
    (0 until width).foreach(index => assertMvCorrect(view(depth, index), s"SELECT * FROM ${view(depth - 1, index)}"))
  }
}
