package org.openivm.spark.commands

import java.io.{IOException, OutputStream}
import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.UUID
import java.util.concurrent.TimeUnit

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.{FSDataOutputStream, LocalFileSystem, Path => HadoopPath}
import org.apache.hadoop.fs.permission.FsPermission
import org.apache.hadoop.util.Progressable
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{
  ChangeWatermark,
  DeltaTableVersion,
  MvCatalog,
  MvMetadata,
  OpenIvmCreateNotAdoptedException,
  OpenIvmCreateProofConflictException
}
import org.openivm.spark.common.rocksdb.StateSyncWriterLeaseSpec
import org.scalatest.funspec.AnyFunSpec
import org.scalatest.matchers.should.Matchers

import scala.jdk.CollectionConverters._

final class CreateProofPublicationLocalFs extends LocalFileSystem {
  override def create(
      path: HadoopPath,
      permission: FsPermission,
      overwrite: Boolean,
      bufferSize: Int,
      replication: Short,
      blockSize: Long,
      progress: Progressable
  ): FSDataOutputStream = {
    val stream = super.create(path, permission, overwrite, bufferSize, replication, blockSize, progress)
    val actual = pathToFile(path).toPath.toAbsolutePath.normalize()
    CreateProofPublication.armed match {
      case Some(fault) if actual == fault.target =>
        stream.close()
        fault.finalOpens += 1
        throw new IOException("CREATE proof opened its final pathname instead of a hidden sibling")
      case Some(fault)
          if actual.getParent == fault.target.getParent &&
            actual.getFileName.toString.startsWith(s".${fault.target.getFileName}.") &&
            actual.getFileName.toString.endsWith(".tmp") =>
        fault.temporaries :+= actual
        fault.trip("open")
        val output = new OutputStream {
          override def write(value: Int): Unit = write(Array(value.toByte), 0, 1)

          override def write(bytes: Array[Byte], offset: Int, length: Int): Unit = {
            val accepted = fault.boundary.fold(length)(limit => math.min(length, limit - fault.written))
            if (accepted > 0) {
              stream.write(bytes, offset, accepted)
              fault.written += accepted
            }
            if (fault.boundary.contains(fault.written)) {
              // LocalFileSystem's checksum stream retains partial checksum chunks across hflush.
              stream.close()
              require(Files.size(actual) == fault.written.toLong, "Injected proof prefix was not persisted")
              fault.trip("write")
            }
          }

          override def flush(): Unit = stream.flush()

          override def close(): Unit = {
            stream.close()
            fault.trip("close")
          }
        }
        new FSDataOutputStream(output, null) {
          override def hflush(): Unit = {
            stream.hflush()
            fault.trip("flush")
          }
        }
      case _ => stream
    }
  }
}

private[commands] object CreateProofPublication {
  val view            = "cpp717_view"
  val name            = TableIdentifier(view)
  val finalName       = "_openivm-direct-create-v1"
  @volatile var armed = Option.empty[Fault]

  final class Fault(
      val target: Path,
      val phase: String = "",
      val boundary: Option[Int] = None,
      stop: () => Unit = () => throw new IOException("cpp717 injected publication loss")
  ) {
    var temporaries = Vector.empty[Path]
    var written     = 0
    var finalOpens  = 0
    var tripped     = false

    def trip(at: String): Unit =
      if (!tripped && at == phase) {
        tripped = true
        stop()
      }
  }

  def watching[A](fault: Fault)(body: => A): A = {
    val previous = armed
    armed = Some(fault)
    try body
    finally armed = previous
  }

  def source(root: Path): String = s"delta.`${root.resolve("source")}`"
  def declaration(root: Path, skipping: Boolean = false): String = {
    val options = if (skipping) " WITH ('changeFeedMode'='log', 'skipChangeCommits'='true')" else ""
    s"CREATE MATERIALIZED VIEW IF NOT EXISTS $view REFRESH POLICY INCREMENTAL STRICT AS " +
      s"SELECT v FROM ${source(root)}$options"
  }

  def start(root: Path, epoch: Int): SparkSession = {
    val spark = ColdCreateProof.start(root, epoch)
    spark.sparkContext.hadoopConfiguration.set("fs.file.impl", classOf[CreateProofPublicationLocalFs].getName)
    spark.sparkContext.hadoopConfiguration.setBoolean("fs.file.impl.disable.cache", true)
    spark
  }

  def main(args: Array[String]): Unit = {
    val root     = Paths.get(args(0))
    val phase    = args(1)
    val skipping = args(2).toBoolean
    val spark    = start(root, 0)
    spark
      .sql(
        s"CREATE TABLE ${source(root)} (v INT) USING DELTA " +
          "TBLPROPERTIES ('delta.enableChangeDataFeed'='true')"
      )
      .collect()
    spark.sql(s"INSERT INTO ${source(root)} VALUES (1),(1),(1)").collect()
    val location  = MvCommandHelper.mvLocation(spark, name)
    val finalPath = new HadoopPath(location, finalName)
    val fs        = finalPath.getFileSystem(spark.sessionState.newHadoopConf())
    require(fs.isInstanceOf[CreateProofPublicationLocalFs])
    val target = fs.asInstanceOf[CreateProofPublicationLocalFs].pathToFile(finalPath).toPath.toAbsolutePath.normalize()
    def halt(): Unit = {
      val snapshot = DeltaTableVersion.requireSnapshot(spark, location)
      val cut      = DeltaTableVersion.requireSnapshot(spark, root.resolve("source").toString).version
      val fault    = armed.get
      Files.write(
        root.resolve("barrier"),
        Seq(
          location,
          snapshot.metadata.id,
          snapshot.version.toString,
          cut.toString,
          fault.temporaries.last.toString,
          fault.written.toString,
          fault.finalOpens.toString
        ).asJava,
        UTF_8
      )
      Runtime.getRuntime.halt(73)
    }
    val fault = new Fault(target, phase, if (phase == "write") Some(32) else None, () => halt())
    watching(fault) {
      CreateRecoveryProof.withPublicationHook { (path, promoted) =>
        if (path.getName == finalName && ((phase == "before" && !promoted) || (phase == "after" && promoted)))
          halt()
      } {
        spark.sql(declaration(root, skipping)).collect()
      }
    }
    throw new IllegalStateException(s"Publication loss point $phase was not reached")
  }
}

class CreateProofPublicationSpec extends AnyFunSpec with Matchers {
  import CreateProofPublication._

  private def root(label: String): Path =
    Files.createDirectories(Paths.get("target").toAbsolutePath.resolve(s"cpp717-$label-${UUID.randomUUID()}"))

  private def session[A](directory: Path, epoch: Int = 0)(body: SparkSession => A): A = {
    val spark = start(directory, epoch)
    try body(spark)
    finally {
      spark.stop()
      SparkSession.clearActiveSession()
      SparkSession.clearDefaultSession()
    }
  }

  private def sameBag(actual: DataFrame, expected: DataFrame): Unit = {
    actual.exceptAll(expected).count() shouldBe 0L
    expected.exceptAll(actual).count() shouldBe 0L
  }

  private def expected(spark: SparkSession): DataFrame =
    spark.sql("SELECT 1 AS v UNION ALL SELECT 1 UNION ALL SELECT 1")

  private def read(spark: SparkSession, path: HadoopPath): Array[Byte] = {
    val fs    = path.getFileSystem(spark.sessionState.newHadoopConf())
    val bytes = new Array[Byte](fs.getFileStatus(path).getLen.toInt)
    val in    = fs.open(path)
    try {
      in.readFully(bytes)
      in.read() shouldBe -1
      bytes
    } finally in.close()
  }

  private def replace(spark: SparkSession, path: HadoopPath, bytes: Array[Byte]): Unit = {
    val out = path.getFileSystem(spark.sessionState.newHadoopConf()).create(path, true)
    try out.write(bytes)
    finally out.close()
  }

  private def preservingFailure[A](body: => A)(restore: => Unit): A = {
    var failure: Throwable = null
    try body
    catch {
      case error: Throwable =>
        failure = error
        throw error
    } finally {
      try restore
      catch {
        case restoreError: Throwable =>
          if (failure == null) throw restoreError
          else failure.addSuppressed(restoreError)
      }
    }
  }

  private def entries(spark: SparkSession, directory: Path): Set[String] =
    new HadoopPath(directory.toString)
      .getFileSystem(spark.sessionState.newHadoopConf())
      .listStatus(new HadoopPath(directory.toString))
      .map(_.getPath.getName)
      .toSet

  it("publishes no prefix at any digest byte boundary and keeps an old wrapper through write, flush and close loss") {
    val directory = root("sweep")
    session(directory) { spark =>
      val digest   = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".getBytes(UTF_8)
      val previous = digest.reverse
      for (
        (filename, overwrite) <-
          Seq(finalName -> false, "00000000000000000000" -> false, "_openivm-wrapper-v1" -> true);
        (phase, boundary) <- (0 to digest.length).map(byte => "write" -> Some(byte)) ++
          Seq("flush" -> None, "close" -> None)
      ) {
        withClue(s"$filename $phase at $boundary: ") {
          val folder = Files.createDirectories(directory.resolve(s"$filename-$phase-${boundary.getOrElse(-1)}"))
          val target = folder.resolve(filename)
          val path   = new HadoopPath(target.toString)
          if (overwrite) replace(spark, path, previous)
          val fault = new Fault(target, phase, boundary)
          watching(fault) {
            intercept[IOException] {
              CreateRecoveryProof.write(spark, path, digest, overwrite)
            }
          }
          fault.tripped shouldBe true
          fault.finalOpens shouldBe 0
          fault.temporaries.size shouldBe 1
          fault.written shouldBe boundary.getOrElse(digest.length)
          if (overwrite) {
            read(spark, path).toSeq shouldBe previous.toSeq
            entries(spark, folder) shouldBe Set(filename)
          } else {
            Files.exists(target) shouldBe false
            entries(spark, folder) shouldBe empty
          }
          CreateRecoveryProof.write(spark, path, digest, overwrite)
          read(spark, path).toSeq shouldBe digest.toSeq
          entries(spark, folder) shouldBe Set(filename)
        }
      }
    }
  }

  it("loses a no-replace destination race without overwriting the winner or deleting another writer's temporary") {
    val directory = root("race")
    session(directory) { spark =>
      val folder    = Files.createDirectories(directory.resolve("proofs"))
      val target    = folder.resolve(finalName)
      val path      = new HadoopPath(target.toString)
      val loser     = ("a" * 64).getBytes(UTF_8)
      val winner    = ("b" * 64).getBytes(UTF_8)
      val unrelated = new HadoopPath(folder.resolve(".other-writer.tmp").toString)
      replace(spark, unrelated, loser.take(17))
      val fault    = new Fault(target)
      var promoted = false
      watching(fault) {
        intercept[OpenIvmCreateProofConflictException] {
          CreateRecoveryProof.withPublicationHook { (destination, completed) =>
            destination shouldBe path
            if (completed) promoted = true
            else {
              Files.exists(target) shouldBe false
              read(spark, new HadoopPath(fault.temporaries.last.toString)).toSeq shouldBe loser.toSeq
              CreateRecoveryProof.withPublicationHook((_, _) => ()) {
                CreateRecoveryProof.write(spark, path, winner)
              }
            }
          } {
            CreateRecoveryProof.write(spark, path, loser)
          }
        }.condition shouldBe "OPENIVM_CREATE_PROOF_CONFLICT"
      }
      promoted shouldBe false
      fault.finalOpens shouldBe 0
      fault.temporaries.distinct.size shouldBe 2
      read(spark, path).toSeq shouldBe winner.toSeq
      read(spark, unrelated).toSeq shouldBe loser.take(17).toSeq
      entries(spark, folder) shouldBe Set(finalName, ".other-writer.tmp")
      intercept[OpenIvmCreateProofConflictException](
        CreateRecoveryProof.write(spark, path, loser)
      ).location shouldBe path.toString
      read(spark, path).toSeq shouldBe winner.toSeq
      CreateRecoveryProof.write(spark, path, loser, overwrite = true)
      read(spark, path).toSeq shouldBe loser.toSeq
      entries(spark, folder) shouldBe Set(finalName, ".other-writer.tmp")
    }
  }

  it("accepts identical no-replace publishers and repeated publication without leaving their temporaries") {
    val directory = root("identical-race")
    session(directory) { spark =>
      val folder    = Files.createDirectories(directory.resolve("proofs"))
      val target    = folder.resolve(finalName)
      val path      = new HadoopPath(target.toString)
      val digest    = ("a" * 64).getBytes(UTF_8)
      val unrelated = new HadoopPath(folder.resolve(".other-writer.tmp").toString)
      replace(spark, unrelated, digest.take(17))
      val fault    = new Fault(target)
      var promoted = false
      watching(fault) {
        CreateRecoveryProof.withPublicationHook { (destination, completed) =>
          destination shouldBe path
          if (completed) promoted = true
          else {
            Files.exists(target) shouldBe false
            read(spark, new HadoopPath(fault.temporaries.last.toString)).toSeq shouldBe digest.toSeq
            CreateRecoveryProof.withPublicationHook((_, _) => ()) {
              CreateRecoveryProof.write(spark, path, digest)
            }
          }
        } {
          CreateRecoveryProof.write(spark, path, digest)
        }
        CreateRecoveryProof.write(spark, path, digest)
      }
      promoted shouldBe true
      fault.finalOpens shouldBe 0
      fault.temporaries.distinct.size shouldBe 3
      read(spark, path).toSeq shouldBe digest.toSeq
      read(spark, unrelated).toSeq shouldBe digest.take(17).toSeq
      entries(spark, folder) shouldBe Set(finalName, ".other-writer.tmp")
    }
  }

  private def cold(phase: String, skipping: Boolean)(body: (SparkSession, Path, Seq[String]) => Unit): Unit = {
    val directory = root(s"$phase-skipping-$skipping")
    val modules = ManagementFactory.getRuntimeMXBean.getInputArguments.asScala
      .filter(arg => arg.startsWith("--add-opens=") || arg.startsWith("--add-exports="))
    val options = sys.props.toSeq.collect { case (key, value) if key.startsWith("spark.") => s"-D$key=$value" }
    val process = new ProcessBuilder(
      (Seq(Paths.get(sys.props("java.home"), "bin", "java").toString, "-Xmx2g") ++ modules ++ options ++ Seq(
        "-Dspark.hadoop.fs.file.impl=org.openivm.spark.commands.CreateProofPublicationLocalFs",
        "-Dspark.hadoop.fs.file.impl.disable.cache=true",
        "-cp",
        sys.props("java.class.path"),
        "org.openivm.spark.commands.CreateProofPublication",
        directory.toString,
        phase,
        skipping.toString
      )): _*
    )
      .redirectErrorStream(true)
      .redirectOutput(directory.resolve("writer.log").toFile)
      .start()
    try {
      process.waitFor(300, TimeUnit.SECONDS) shouldBe true
      withClue(s"see ${directory.resolve("writer.log")}: ") { process.exitValue() shouldBe 73 }
    } finally if (process.isAlive) process.destroyForcibly()
    val barrier = Files.readAllLines(directory.resolve("barrier"), UTF_8).asScala.toVector
    barrier(2) shouldBe "0"
    barrier(6) shouldBe "0"
    Files.exists(directory.resolve("state-1")) shouldBe false
    StateSyncWriterLeaseSpec.awaitExpiry(directory.resolve("sync"))
    session(directory, 1)(spark => body(spark, directory, barrier))
  }

  private def withoutSourceFiles[A](spark: SparkSession, directory: Path)(body: => A): A = {
    val snapshot = DeltaTableVersion.requireSnapshot(spark, directory.resolve("source").toString)
    val fs       = snapshot.deltaLog.dataPath.getFileSystem(spark.sessionState.newHadoopConf())
    val parked = snapshot.allFiles.collect().toSeq.map { add =>
      val file = new HadoopPath(snapshot.deltaLog.dataPath, add.path)
      file -> new HadoopPath(file.getParent, file.getName + ".withheld")
    }
    parked should not be empty
    parked.foreach { case (file, hidden) => fs.rename(file, hidden) shouldBe true }
    preservingFailure(body) {
      parked.foreach { case (file, hidden) => fs.rename(hidden, file) shouldBe true }
    }
  }

  private def invalidEvidence(
      spark: SparkSession,
      directory: Path,
      location: String,
      finalPath: HadoopPath,
      complete: Array[Byte],
      skipping: Boolean
  ): Unit = {
    val original = DeltaTableVersion.requireSnapshot(spark, location)
    original.metadata.configuration.contains(ReservedCreate.Key) shouldBe skipping
    val statement   = declaration(directory, skipping)
    val token       = original.metadata.configuration(CreateCommitReceipt.TokenKey)
    val staged      = CreateRecoveryProof.stagedPath(spark, location, token, original.version)
    val stagedBytes = read(spark, staged)
    val fs          = staged.getFileSystem(spark.sessionState.newHadoopConf())
    val partial     = complete.take(31)
    def unchanged(): Unit = {
      MvCatalog.lookup(spark, name) shouldBe None
      val current = DeltaTableVersion.requireSnapshot(spark, location)
      (current.metadata.id, current.version, current.metadata.configuration) shouldBe
        ((original.metadata.id, original.version, original.metadata.configuration))
      sameBag(spark.read.format("delta").load(location).select("v"), expected(spark))
    }
    def refuse(): Unit = {
      intercept[OpenIvmCreateNotAdoptedException](spark.sql(statement).collect())
      unchanged()
      read(spark, finalPath).toSeq shouldBe partial.toSeq
    }
    val hidden = new HadoopPath(staged.getParent, "withheld-cpp717-proof")
    fs.rename(staged, hidden) shouldBe true
    preservingFailure(refuse()) {
      fs.rename(hidden, staged) shouldBe true
    }
    val differentStaged = stagedBytes.updated(0, (stagedBytes(0) ^ 1).toByte)
    for (invalid <- Seq(stagedBytes.take(0), stagedBytes.take(63), differentStaged, stagedBytes :+ 0.toByte)) {
      replace(spark, staged, invalid)
      preservingFailure(refuse()) {
        replace(spark, staged, stagedBytes)
      }
    }
    for (invalid <- Seq(complete.updated(0, (complete(0) ^ 1).toByte), complete :+ 0.toByte)) {
      replace(spark, finalPath, invalid)
      preservingFailure {
        intercept[OpenIvmCreateNotAdoptedException](spark.sql(statement).collect())
        read(spark, finalPath).toSeq shouldBe invalid.toSeq
        read(spark, staged).toSeq shouldBe stagedBytes.toSeq
        unchanged()
      } {
        replace(spark, finalPath, partial)
      }
    }
    fs.delete(finalPath, false) shouldBe true
    fs.mkdirs(finalPath) shouldBe true
    val sentinel = new HadoopPath(finalPath, "unrelated-child")
    replace(spark, sentinel, stagedBytes)
    preservingFailure {
      intercept[OpenIvmCreateNotAdoptedException](spark.sql(statement).collect())
      fs.getFileStatus(finalPath).isDirectory shouldBe true
      read(spark, sentinel).toSeq shouldBe stagedBytes.toSeq
      read(spark, staged).toSeq shouldBe stagedBytes.toSeq
      unchanged()
    } {
      fs.delete(finalPath, true) shouldBe true
      replace(spark, finalPath, partial)
    }
    val logFile = new HadoopPath(original.deltaLog.logPath, f"${original.version}%020d.json")
    val commit  = read(spark, logFile)
    val json    = new ObjectMapper()
    val changed = new String(commit, UTF_8).linesIterator
      .map { line =>
        val action = json.readTree(line)
        val info   = action.path("commitInfo")
        if (info.isObject) {
          info.asInstanceOf[ObjectNode].put("txnId", UUID.randomUUID().toString)
          json.writeValueAsString(action)
        } else line
      }
      .mkString("", "\n", "\n")
      .getBytes(UTF_8)
    changed.toSeq should not be commit.toSeq
    replace(spark, logFile, changed)
    DeltaLog.invalidateCache(spark, new HadoopPath(location))
    preservingFailure(refuse()) {
      replace(spark, logFile, commit)
      DeltaLog.invalidateCache(spark, new HadoopPath(location))
    }
    val unmarked = new String(commit, UTF_8).linesIterator
      .map { line =>
        val action        = json.readTree(line)
        val configuration = action.path("metaData").path("configuration")
        if (configuration.isObject) {
          configuration.asInstanceOf[ObjectNode].remove(CreateRecoveryProof.PrecommitProperty)
          json.writeValueAsString(action)
        } else line
      }
      .mkString("", "\n", "\n")
      .getBytes(UTF_8)
    val checksum       = new HadoopPath(logFile.getParent, f"${original.version}%020d.crc")
    val hiddenChecksum = new HadoopPath(logFile.getParent, "withheld-cpp717-checksum")
    val checksumBytes  = if (fs.exists(checksum)) Some(read(spark, checksum)) else None
    for (length <- Seq(0, partial.length)) {
      val prefix = complete.take(length)
      replace(spark, finalPath, prefix)
      checksumBytes.foreach(_ => fs.rename(checksum, hiddenChecksum) shouldBe true)
      preservingFailure {
        replace(spark, logFile, unmarked)
        DeltaLog.invalidateCache(spark, new HadoopPath(location))
        val legacy = DeltaTableVersion.requireSnapshot(spark, location)
        legacy.metadata.configuration.contains(CreateRecoveryProof.PrecommitProperty) shouldBe false
        val error = intercept[OpenIvmCreateNotAdoptedException](spark.sql(statement).collect())
        error.getMessage should include("Missing a complete original CREATE proof")
        val after = DeltaTableVersion.requireSnapshot(spark, location)
        (after.metadata.id, after.version, after.metadata.configuration) shouldBe
          ((original.metadata.id, original.version, legacy.metadata.configuration))
        MvCatalog.lookup(spark, name) shouldBe None
        read(spark, finalPath).toSeq shouldBe prefix.toSeq
        read(spark, staged).toSeq shouldBe stagedBytes.toSeq
        sameBag(spark.read.format("delta").load(location).select("v"), expected(spark))
      } {
        replace(spark, logFile, commit)
        replace(spark, finalPath, partial)
        checksumBytes.foreach { bytes =>
          fs.rename(hiddenChecksum, checksum) shouldBe true
          read(spark, checksum).toSeq shouldBe bytes.toSeq
        }
        DeltaLog.invalidateCache(spark, new HadoopPath(location))
      }
    }
    val hiddenCommit = new HadoopPath(logFile.getParent, "withheld-cpp717-commit")
    for (hasFinal <- Seq(true, false)) {
      withClue(s"missing original commit, partial final present=$hasFinal: ") {
        if (!hasFinal) fs.delete(finalPath, false) shouldBe true
        fs.rename(logFile, hiddenCommit) shouldBe true
        preservingFailure {
          intercept[CreateCommitReceipt.Unverified](CreateCommitReceipt.read(spark, location, token))
          intercept[OpenIvmCreateNotAdoptedException](spark.sql(statement).collect())
          MvCatalog.lookup(spark, name) shouldBe None
          if (hasFinal) read(spark, finalPath).toSeq shouldBe partial.toSeq
          else fs.exists(finalPath) shouldBe false
          read(spark, staged).toSeq shouldBe stagedBytes.toSeq
          read(spark, hiddenCommit).toSeq shouldBe commit.toSeq
          fs.exists(logFile) shouldBe false
        } {
          fs.rename(hiddenCommit, logFile) shouldBe true
          DeltaLog.invalidateCache(spark, new HadoopPath(location))
        }
        unchanged()
        read(spark, staged).toSeq shouldBe stagedBytes.toSeq
      }
    }
    replace(spark, finalPath, partial)
  }

  for (
    (phase, partialLength, skipping) <- Seq(
      ("open", None, false),
      ("write", Some(0), false),
      ("before", Some(31), false),
      ("before", Some(31), true),
      ("after", None, false)
    )
  ) {
    it(s"cold-adopts the original bag and cut after $phase loss (final prefix=$partialLength, skipping=$skipping)") {
      cold(phase, skipping) { (spark, directory, barrier) =>
        val location  = barrier(0)
        val tableId   = barrier(1)
        val version   = barrier(2).toLong
        val cut       = barrier(3).toLong
        val temporary = Paths.get(barrier(4))
        val finalPath = new HadoopPath(location, finalName)
        val fs        = finalPath.getFileSystem(spark.sessionState.newHadoopConf())
        val before    = DeltaTableVersion.requireSnapshot(spark, location)
        (before.metadata.id, before.version) shouldBe ((tableId, version))
        MvCatalog.lookup(spark, name) shouldBe None
        sameBag(spark.read.format("delta").option("versionAsOf", version).load(location).select("v"), expected(spark))
        if (phase == "after") {
          Files.exists(temporary) shouldBe false
          read(spark, finalPath).length shouldBe 64
        } else {
          fs.exists(finalPath) shouldBe false
          Files.size(temporary) shouldBe (if (phase == "open") 0L else if (phase == "write") 32L else 64L)
        }
        val complete = if (phase == "before") read(spark, new HadoopPath(temporary.toString)) else Array.emptyByteArray
        partialLength.foreach { length =>
          replace(spark, finalPath, if (length == 0) Array.emptyByteArray else complete.take(length))
        }
        val finalBefore = if (fs.exists(finalPath)) Some(read(spark, finalPath).toSeq) else None
        spark.sql(s"INSERT INTO ${source(directory)} VALUES (9)").collect()
        DeltaTableVersion.requireSnapshot(spark, directory.resolve("source").toString).version should be > cut
        withoutSourceFiles(spark, directory) {
          if (phase == "before") invalidEvidence(spark, directory, location, finalPath, complete, skipping)
          spark.sql(declaration(directory, skipping)).collect()
          val after = DeltaTableVersion.requireSnapshot(spark, location)
          (after.metadata.id, after.version, after.metadata.configuration) shouldBe
            ((tableId, version, before.metadata.configuration))
          val meta = MvCatalog.lookup(spark, name).get
          meta.lastVersion shouldBe version
          meta.sourceTables.size shouldBe 1
          meta.changeWatermarks.get(meta.sourceTables.head) shouldBe Some(ChangeWatermark.DeltaVersion(cut))
          val watermarks = before.metadata.configuration.filter(_._1.startsWith(MvMetadata.WatermarkKeyPrefix))
          watermarks should not be empty
          watermarks.foreach { case (key, value) => meta.properties.get(key) shouldBe Some(value) }
          sameBag(spark.table(view).select("v"), expected(spark))
          val finalAfter = if (fs.exists(finalPath)) Some(read(spark, finalPath).toSeq) else None
          finalAfter shouldBe finalBefore
        }
      }
    }
  }

  it("does not let legacy client-hash compatibility authorize an empty or truncated final proof") {
    val directory = root("legacy")
    session(directory) { spark =>
      val location   = directory.resolve("legacy-load").toString
      val hash       = MaterializedViewLifecycle.QueryHashKey
      val properties = Map(hash -> "cccccccccccccccccccccccccccccccc")
      spark
        .sql(
          s"CREATE TABLE delta.`$location` USING DELTA TBLPROPERTIES ('$hash'='${properties(hash)}') " +
            "AS SELECT 1 AS v UNION ALL SELECT 1 UNION ALL SELECT 1"
        )
        .collect()
      val query = "SELECT 1 AS v UNION ALL SELECT 1 UNION ALL SELECT 1"
      val plan  = spark.sql(query).queryExecution.analyzed
      val command = CreateMaterializedViewCommand(
        TableIdentifier("cpp717_legacy"),
        plan,
        properties,
        ifNotExists = true,
        provider = None,
        originalQueryText = query
      )
      val proof     = new CreateRecoveryProof(spark, command, plan, "legacy", location, backed = false)
      val snapshot  = DeltaTableVersion.requireSnapshot(spark, location)
      val finalPath = new HadoopPath(location, finalName)
      proof.verify(snapshot, registered = false)
      for (length <- Seq(0, 1, 31, 63)) {
        val bytes = Array.fill[Byte](length)('a'.toByte)
        replace(spark, finalPath, bytes)
        intercept[OpenIvmCreateNotAdoptedException](proof.verify(snapshot, registered = false))
        read(spark, finalPath).toSeq shouldBe bytes.toSeq
        val after = DeltaTableVersion.requireSnapshot(spark, location)
        (after.metadata.id, after.version, after.metadata.configuration) shouldBe
          ((snapshot.metadata.id, snapshot.version, snapshot.metadata.configuration))
        MvCatalog.lookup(spark, command.name) shouldBe None
        sameBag(spark.read.format("delta").load(location).select("v"), expected(spark))
      }
    }
  }
}
