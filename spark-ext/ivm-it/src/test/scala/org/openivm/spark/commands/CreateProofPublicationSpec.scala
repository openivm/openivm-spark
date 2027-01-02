package org.openivm.spark.commands

import java.io.{IOException, OutputStream}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, Path, Paths}
import java.util.UUID

import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.{FSDataOutputStream, LocalFileSystem, Path => HadoopPath}
import org.apache.hadoop.fs.permission.FsPermission
import org.apache.hadoop.util.Progressable
import org.apache.spark.sql.SparkSession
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
    if (
      path.getName.endsWith(".parquet") && CreateProofPublication.haltOnParquetBelow
        .exists { case (roots, _) => roots.exists(root => actual.startsWith(root)) }
    )
      return new FSDataOutputStream(
        new OutputStream {
          override def write(value: Int): Unit                                   = stream.write(value)
          override def write(bytes: Array[Byte], offset: Int, length: Int): Unit = stream.write(bytes, offset, length)
          override def flush(): Unit                                             = stream.flush()
          override def close(): Unit = {
            stream.close()
            Files.writeString(CreateProofPublication.haltOnParquetBelow.get._2, actual.toString)
            Runtime.getRuntime.halt(73)
          }
        },
        null
      )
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
        new FSDataOutputStream(
          new OutputStream {
            override def write(value: Int): Unit = write(Array(value.toByte), 0, 1)
            override def write(bytes: Array[Byte], offset: Int, length: Int): Unit = {
              val accepted = fault.boundary.fold(length)(limit => math.min(length, limit - fault.written))
              if (accepted > 0) stream.write(bytes, offset, accepted)
              fault.written += accepted
              if (fault.boundary.contains(fault.written)) {
                // Closing persists the partial checksum chunk that LocalFileSystem retains across hflush.
                stream.close()
                require(Files.size(actual) == fault.written.toLong, "Injected prefix was not persisted")
                fault.fail()
              }
            }
            override def flush(): Unit = stream.flush()
            override def close(): Unit = {
              stream.close()
              if (fault.closeLoss) fault.fail()
            }
          },
          null
        )
      case _ => stream
    }
  }
}

private[commands] object CreateProofPublication {
  val finalName                    = "_openivm-direct-create-v1"
  @volatile var armed              = Option.empty[Fault]
  @volatile var haltOnParquetBelow = Option.empty[(Seq[Path], Path)]
  final class Fault(val target: Path, val boundary: Option[Int] = None, val closeLoss: Boolean = false) {
    var temporaries = Vector.empty[Path]
    var written     = 0
    var finalOpens  = 0
    var tripped     = false
    def fail(): Nothing = {
      tripped = true
      throw new IOException("cpp717 injected publication loss")
    }
  }
  def watching[A](fault: Fault)(body: => A): A = {
    val previous = armed
    armed = Some(fault)
    try body
    finally armed = previous
  }
}

abstract class CreateProofAdoptionFixture extends ColdCreateProofFixture {
  import ColdCreateProof._
  import CreateProofPublication._

  private val name = TableIdentifier("ccp717_view", Some("default"))
  private val bag  = "SELECT 7 AS v UNION ALL SELECT 7"
  protected def read(spark: SparkSession, path: HadoopPath): Seq[Byte] = {
    val in = path.getFileSystem(spark.sessionState.newHadoopConf()).open(path)
    try in.readAllBytes().toSeq
    finally in.close()
  }
  protected def replace(spark: SparkSession, path: HadoopPath, bytes: Seq[Byte]): Unit = {
    val out = path.getFileSystem(spark.sessionState.newHadoopConf()).create(path, true)
    try out.write(bytes.toArray)
    finally out.close()
  }
  protected def entries(spark: SparkSession, path: HadoopPath): Set[String] =
    path.getFileSystem(spark.sessionState.newHadoopConf()).listStatus(path).map(_.getPath.getName).toSet

  private def invalidEvidence(
      spark: SparkSession,
      directory: Path,
      location: String,
      finalPath: HadoopPath,
      complete: Seq[Byte],
      skipping: Boolean
  ): Unit = {
    val original       = DeltaTableVersion.requireSnapshot(spark, location)
    val token          = original.metadata.configuration(CreateCommitReceipt.TokenKey)
    val staged         = CreateRecoveryProof.stagedPath(spark, location, token, original.version)
    val stagedBytes    = read(spark, staged)
    val fs             = staged.getFileSystem(spark.sessionState.newHadoopConf())
    val logFile        = new HadoopPath(original.deltaLog.logPath, f"${original.version}%020d.json")
    val commit         = read(spark, logFile)
    val checksum       = new HadoopPath(logFile.getParent, f"${original.version}%020d.crc")
    val hiddenChecksum = new HadoopPath(logFile.getParent, "withheld-checksum")
    val checksumBytes  = if (fs.exists(checksum)) Some(read(spark, checksum)) else None
    checksumBytes.foreach(_ => fs.rename(checksum, hiddenChecksum) shouldBe true)
    val hiddenCommit = new HadoopPath(logFile.getParent, "withheld-commit")
    val sentinel     = new HadoopPath(finalPath, "unrelated-child")
    val plan         = spark.sql(bag).queryExecution.analyzed
    val command = CreateMaterializedViewCommand(
      TableIdentifier("cpp717_legacy"),
      plan,
      original.metadata.configuration.filter(_._1.equalsIgnoreCase(MaterializedViewLifecycle.QueryHashKey)),
      ifNotExists = true,
      provider = None,
      originalQueryText = bag
    )
    val legacy = new CreateRecoveryProof(spark, command, plan, "legacy", location, backed = false)
    def editCommit(key: String)(mutate: ObjectNode => Unit): Unit = {
      val json = new ObjectMapper()
      val changed = new String(commit.toArray, UTF_8).linesIterator
        .map { line =>
          val action = json.readTree(line).asInstanceOf[ObjectNode]
          if (action.has(key)) mutate(action.get(key).asInstanceOf[ObjectNode])
          json.writeValueAsString(action)
        }
        .mkString("", "\n", "\n")
        .getBytes(UTF_8)
        .toSeq
      changed should not be commit
      replace(spark, logFile, changed)
      DeltaLog.invalidateCache(spark, new HadoopPath(location))
    }
    def mutation(label: String)(change: => Unit): (String, () => Unit) = label -> (() => change)
    val mutations = Seq(
      mutation("missing staged")(fs.delete(staged, false) shouldBe true),
      mutation("short staged")(replace(spark, staged, stagedBytes.take(31))),
      mutation("wrong staged")(replace(spark, staged, stagedBytes.updated(0, (stagedBytes.head ^ 1).toByte))),
      mutation("wrong final")(replace(spark, finalPath, complete.updated(0, (complete.head ^ 1).toByte))),
      mutation("directory final") {
        fs.delete(finalPath, false) shouldBe true
        fs.mkdirs(finalPath) shouldBe true
        replace(spark, sentinel, stagedBytes)
      },
      mutation("foreign transaction")(editCommit("commitInfo")(_.put("txnId", UUID.randomUUID().toString))),
      mutation("foreign identity")(editCommit("metaData")(_.put("id", UUID.randomUUID().toString)))
    ) ++ Seq(0, 31).map { length =>
      mutation(s"unmarked prefix $length") {
        editCommit("metaData") { metadata =>
          val properties = metadata.path("configuration").asInstanceOf[ObjectNode]
          properties.remove(CreateRecoveryProof.PrecommitProperty)
          properties.remove(CreateRecoveryProof.RequiredProperty)
        }
        val target = DeltaTableVersion.requireSnapshot(spark, location)
        fs.delete(finalPath, false) shouldBe true
        legacy.verify(target, registered = false)
        replace(spark, finalPath, complete.take(length))
        intercept[OpenIvmCreateNotAdoptedException](legacy.verify(target, registered = false))
      }
    } ++ Seq(true, false).map { present =>
      mutation(s"missing commit, final=$present") {
        if (!present) fs.delete(finalPath, false) shouldBe true
        fs.rename(logFile, hiddenCommit) shouldBe true
      }
    }
    def evidence = Seq(staged, finalPath, logFile, hiddenCommit, hiddenChecksum, sentinel)
      .filter(fs.exists)
      .map { path =>
        path -> (if (fs.getFileStatus(path).isDirectory) None else Some(read(spark, path)))
      }
      .toMap
    for ((label, mutate) <- mutations) withClue(s"$label: ") {
      DeltaTableVersion.requireSnapshot(spark, location)
      mutate()
      val before     = evidence
      val logEntries = entries(spark, logFile.getParent)
      if (!fs.exists(logFile))
        intercept[CreateCommitReceipt.Unverified](CreateCommitReceipt.read(spark, location, token))
      intercept[OpenIvmCreateNotAdoptedException](spark.sql(declaration(directory, skipping = skipping)).collect())
      MvCatalog.lookup(spark, name) shouldBe None
      evidence shouldBe before
      entries(spark, logFile.getParent) shouldBe logEntries
      if (fs.exists(hiddenCommit)) fs.rename(hiddenCommit, logFile) shouldBe true
      fs.delete(finalPath, true)
      replace(spark, finalPath, complete.take(31))
      replace(spark, staged, stagedBytes)
      replace(spark, logFile, commit)
      DeltaLog.invalidateCache(spark, new HadoopPath(location))
    }
    checksumBytes.foreach { bytes =>
      fs.rename(hiddenChecksum, checksum) shouldBe true
      read(spark, checksum) shouldBe bytes
    }
  }

  protected def adoption(phase: String, skipping: Boolean): Unit =
    cold(phase = phase, skipping = skipping) { (spark, directory, barrier) =>
      val location  = barrier(0)
      val version   = barrier(2).toLong
      val cut       = barrier(3).toLong
      val temporary = Paths.get(barrier(4))
      val finalPath = new HadoopPath(location, finalName)
      val fs        = finalPath.getFileSystem(spark.sessionState.newHadoopConf())
      val before    = DeltaTableVersion.requireSnapshot(spark, location)
      (before.metadata.id, before.version) shouldBe ((barrier(1), version))
      before.metadata.configuration.contains(ReservedCreate.Key) shouldBe skipping
      MvCatalog.lookup(spark, name) shouldBe None
      sameBag(spark.read.format("delta").load(location).select("v"), spark.sql(bag))
      val ddl = Files.readString(directory.resolve("ddl"), UTF_8)
      val complete = if (phase.startsWith("after")) {
        Files.exists(temporary) shouldBe false
        read(spark, finalPath)
      } else {
        fs.exists(finalPath) shouldBe false
        Files.size(temporary) shouldBe 64L
        read(spark, new HadoopPath(temporary.toString))
      }
      complete.size shouldBe 64
      if (phase == "before") replace(spark, finalPath, complete.take(31))
      val finalBefore = read(spark, finalPath)
      if (phase == "after-constrained") {
        val append = new HadoopPath(before.deltaLog.logPath, "00000000000000000001.json")
        val bytes  = read(spark, append)
        try {
          // Legal JSON whitespace changes no rows, Delta ID, version, actions or properties, only the commit bytes.
          replace(spark, append, ' '.toByte +: bytes)
          intercept[OpenIvmCreateNotAdoptedException](spark.sql(ddl).collect())
          MvCatalog.lookup(spark, name) shouldBe None
          read(spark, finalPath) shouldBe finalBefore
        } finally replace(spark, append, bytes)
      }
      spark.sql(s"INSERT INTO ${source(directory)} VALUES (9,true)").collect()
      DeltaTableVersion.requireSnapshot(spark, directory.resolve("source").toString).version should be > cut
      withoutSourceFiles(spark, directory) {
        if (phase == "before" && !skipping) invalidEvidence(spark, directory, location, finalPath, complete, skipping)
        intercept[OpenIvmCreateNotAdoptedException] {
          spark.sql(ddl.replace("WHERE ok", "WHERE ok AND v > 7")).collect()
        }
        if (spark.version.startsWith("4.1.")) {
          val setting = "spark.sql.collation.allowInMapKeys"
          spark.conf.getOption(setting).foreach(_ shouldBe "false")
          MvCommandHelper.withSessionConf(spark, Map(setting -> "true")) {
            intercept[OpenIvmCreateNotAdoptedException](spark.sql(ddl).collect())
          }
        }
        spark.sql(ddl).collect()
        val after = DeltaTableVersion.requireSnapshot(spark, location)
        (after.metadata.id, after.version, after.metadata.configuration) shouldBe
          ((barrier(1), version, before.metadata.configuration))
        val meta = MvCatalog.lookup(spark, name).get
        meta.lastVersion shouldBe version
        meta.sourceTables.size shouldBe 1
        meta.changeWatermarks.get(meta.sourceTables.head) shouldBe Some(ChangeWatermark.DeltaVersion(cut))
        val watermarks = before.metadata.configuration.filter(_._1.startsWith(MvMetadata.WatermarkKeyPrefix))
        watermarks should not be empty
        watermarks.foreach { case (key, value) => meta.properties.get(key) shouldBe Some(value) }
        sameBag(spark.table(view).select("v"), spark.sql(bag))
        read(spark, finalPath) shouldBe finalBefore
      }
      spark.sql(s"REFRESH MATERIALIZED VIEW $view").collect()
      sameBag(spark.table(view).select("v"), spark.sql(query(directory)))
    }
}

class CreateProofPublicationSpec extends CreateProofAdoptionFixture {
  import CreateProofPublication._

  for ((phase, skipping) <- Seq("before" -> true, "after" -> false, "after-constrained" -> false)) {
    it(s"cold-adopts the original bag and cut after $phase loss (skipping=$skipping)")(adoption(phase, skipping))
  }
  it(
    "publishes no prefix at zero/middle/full boundaries or close loss, preserving old wrappers and recovering cleanup"
  ) {
    val directory = root("sweep")
    session(directory) { spark =>
      val digest   = ("a" * 64).getBytes(UTF_8).toSeq
      val previous = ("b" * 64).getBytes(UTF_8).toSeq
      for (
        (filename, overwrite) <- Seq(finalName -> false, "_openivm-wrapper-v1" -> true);
        boundary              <- Seq(Some(0), Some(32), Some(64), None)
      ) withClue(s"$filename boundary=$boundary: ") {
        val folder = Files.createDirectories(directory.resolve(s"$filename-${boundary.getOrElse(-1)}"))
        val target = folder.resolve(filename)
        val path   = new HadoopPath(target.toString)
        if (overwrite) replace(spark, path, previous)
        val fault = new Fault(target, boundary, closeLoss = boundary.isEmpty)
        watching(fault)(intercept[IOException](CreateRecoveryProof.write(spark, path, digest.toArray, overwrite)))
        fault.tripped shouldBe true
        fault.finalOpens shouldBe 0
        fault.temporaries.size shouldBe 1
        fault.written shouldBe boundary.getOrElse(64)
        if (overwrite) read(spark, path) shouldBe previous
        else Files.exists(target) shouldBe false
        entries(spark, path.getParent) shouldBe (if (overwrite) Set(filename) else Set.empty)
        CreateRecoveryProof.write(spark, path, digest.toArray, overwrite)
        read(spark, path) shouldBe digest
        entries(spark, path.getParent) shouldBe Set(filename)
      }
    }
  }
  it("handles equal/different-byte publisher races without clobbering the winner or another writer's temporary") {
    session(root("races")) { spark =>
      for (identical <- Seq(true, false)) {
        val target    = root(s"race-$identical").resolve(finalName)
        val path      = new HadoopPath(target.toString)
        val loser     = ("a" * 64).getBytes(UTF_8)
        val winner    = if (identical) loser else ("b" * 64).getBytes(UTF_8)
        val unrelated = new HadoopPath(path.getParent, ".other-writer.tmp")
        replace(spark, unrelated, loser.take(17).toSeq)
        val fault           = new Fault(target)
        var promoted        = false
        def publish(): Unit = CreateRecoveryProof.write(spark, path, loser)
        watching(fault) {
          def race(): Unit = CreateRecoveryProof.withPublicationHook { (destination, completed) =>
            destination shouldBe path
            if (completed) promoted = true
            else {
              Files.exists(target) shouldBe false
              read(spark, new HadoopPath(fault.temporaries.last.toString)) shouldBe loser.toSeq
              CreateRecoveryProof.withPublicationHook((_, _) => ())(CreateRecoveryProof.write(spark, path, winner))
            }
          }(publish())
          if (identical) race()
          else intercept[OpenIvmCreateProofConflictException](race()).condition shouldBe "OPENIVM_CREATE_PROOF_CONFLICT"
          if (identical) publish()
          else intercept[OpenIvmCreateProofConflictException](publish()).location shouldBe path.toString
        }
        promoted shouldBe identical
        fault.finalOpens shouldBe 0
        fault.temporaries.distinct.size shouldBe 3
        read(spark, path) shouldBe winner.toSeq
        read(spark, unrelated) shouldBe loser.take(17).toSeq
        entries(spark, path.getParent) shouldBe Set(finalName, ".other-writer.tmp")
        CreateRecoveryProof.write(spark, path, loser, overwrite = true)
        read(spark, path) shouldBe loser.toSeq
      }
    }
  }
}
