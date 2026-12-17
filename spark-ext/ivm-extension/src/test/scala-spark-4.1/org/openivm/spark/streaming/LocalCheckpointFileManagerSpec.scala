package org.openivm.spark.streaming

import org.apache.hadoop.fs.{FileAlreadyExistsException, Path}
import org.apache.spark.sql.execution.streaming.checkpointing.{CheckpointFileManager, ChecksumCheckpointFileManager}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.scalatest.funspec.AnyFunSpec

import java.nio.file.Files

class LocalCheckpointFileManagerSpec extends AnyFunSpec with StreamingTableTestFixture {
  import LocalCheckpointFileManager.ManagerKey

  it("only installs on the running OpenIVM query's private local session") {
    val source = "checkpoint_source"
    createSource(source)
    appendRows(source, "(1, 'first', 'p')")
    val status  = createStreaming("checkpoint_stream", readStream(source), s"SELECT * FROM STREAM $source")
    val query   = process(status)
    val session = StreamingDatasetAccess.streamSession(query).get
    session.conf.get(ManagerKey) shouldBe classOf[LocalCheckpointFileManager].getName
    spark.conf.getOption(ManagerKey) shouldBe None
    spark.sessionState
      .newHadoopConf()
      .get("fs.AbstractFileSystem.file.impl") shouldBe "org.apache.hadoop.fs.local.LocalFs"
    query.stop()
  }

  it("leaves non-local paths and user-supplied managers and filesystems alone") {
    val session = spark.newSession()
    val local   = new Path("file:/tmp/checkpoints")
    LocalCheckpointFileManager.install(session, new Path("hdfs://cluster/checkpoints"))
    session.conf.getOption(ManagerKey) shouldBe None
    session.conf.set("fs.AbstractFileSystem.file.impl", "example.LocalFs")
    LocalCheckpointFileManager.install(session, local)
    session.conf.getOption(ManagerKey) shouldBe None
    session.conf.unset("fs.AbstractFileSystem.file.impl")
    session.conf.set(ManagerKey, "example.CheckpointManager")
    LocalCheckpointFileManager.install(session, local)
    session.conf.get(ManagerKey) shouldBe "example.CheckpointManager"
  }

  it("resumes default checkpoints in either direction and preserves atomic publish and cancel") {
    val session  = spark.newSession()
    val dir      = Files.createTempDirectory("local-checkpoints")
    val root     = new Path(dir.toUri)
    val original = CheckpointFileManager.create(root, session.sessionState.newHadoopConf())
    try {
      LocalCheckpointFileManager.install(session, root)
      val local = CheckpointFileManager.create(root, session.sessionState.newHadoopConf())
      local shouldBe a[LocalCheckpointFileManager]
      local.isLocal shouldBe true
      val path = new Path(root, "first")
      def read(manager: CheckpointFileManager): Int = {
        val in = manager.open(path)
        try in.readInt()
        finally in.close()
      }
      val initial = original.createAtomic(path, false)
      initial.writeInt(7)
      initial.close()
      read(local) shouldBe 7
      val cancelled = local.createAtomic(path, true)
      cancelled.writeInt(10)
      cancelled.cancel()
      read(original) shouldBe 7
      val update = local.createAtomic(path, true)
      update.writeInt(11)
      read(original) shouldBe 7
      update.close()
      read(original) shouldBe 11
      original.list(root).map(_.getPath.getName).toList shouldBe List("first")
      // Spark can leave a hidden temp file when a conflicting close fails.
      val conflict = local.createAtomic(path, false)
      conflict.writeInt(9)
      intercept[FileAlreadyExistsException](conflict.close())
      read(original) shouldBe 11
      // Exercise Spark's state-store checksum in addition to Hadoop's own file format.
      def checked(manager: CheckpointFileManager) =
        new ChecksumCheckpointFileManager(manager, numThreads = 2, skipCreationIfFileMissingChecksum = false)
      val writer = checked(local)
      val reader = checked(original)
      try {
        val batch = writer.createAtomic(path, true)
        batch.writeInt(12)
        batch.close()
        read(reader) shouldBe 12
        val corrupt = original.createAtomic(path, true)
        corrupt.writeInt(13)
        corrupt.close()
        Seq(reader, writer).foreach { manager =>
          intercept[Exception](read(manager)).getMessage should include("CHECKPOINT_FILE_CHECKSUM_VERIFICATION_FAILED")
        }
      } finally {
        writer.close()
        reader.close()
      }
      session.sessionState
        .newHadoopConf()
        .get("fs.AbstractFileSystem.file.impl") shouldBe "org.apache.hadoop.fs.local.LocalFs"
    } finally original.delete(root)
  }
}
