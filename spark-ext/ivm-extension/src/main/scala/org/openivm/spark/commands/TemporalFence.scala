package org.openivm.spark.commands

import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{FileAlreadyExistsException, Files, Path, StandardOpenOption}
import java.util.Base64

private[commands] object TemporalFence {
  final case class Record(generation: String, token: String, phase: String, binding: String, receipt: String) {
    def readable: Boolean = phase == "complete"
  }

  private def encode(value: String): String    = Base64.getEncoder.encodeToString(value.getBytes(UTF_8))
  private def decode(value: String): String    = new String(Base64.getDecoder.decode(value), UTF_8)
  private def filename(revision: Long): String = f"$revision%020d.record"

  def read(directory: Path): Option[(Long, Record)] = {
    if (Files.notExists(directory)) return None
    require(
      Files.isDirectory(directory) && !Files.isSymbolicLink(directory),
      s"Invalid temporal fence directory $directory"
    )
    val files = Files.list(directory)
    val last =
      try {
        val iterator = files.iterator()
        var newest   = Option.empty[String]
        while (iterator.hasNext) {
          val name = iterator.next().getFileName.toString
          if (name.endsWith(".record")) {
            require(name.matches("[0-9]{20}\\.record"), s"Invalid temporal fence revision $name in $directory")
            if (newest.forall(_ < name)) newest = Some(name)
          }
        }
        newest
      } finally files.close()
    last.map { file =>
      val revision = file.stripSuffix(".record").toLong
      val parts    = new String(Files.readAllBytes(directory.resolve(file)), UTF_8).split("\n", -1)
      require(parts.length == 6 && parts.head == "1", s"Corrupt OpenIVM temporal fence at $directory")
      val record = Record(parts(1), parts(2), parts(3), decode(parts(4)), decode(parts(5)))
      require(
        Set("initializing", "pending", "complete", "dropping", "removed")(record.phase) &&
          record.generation.nonEmpty && record.token.nonEmpty,
        s"Invalid OpenIVM temporal fence at $directory"
      )
      revision -> record
    }
  }

  private def syncDirectory(path: Path): Unit = {
    val channel = FileChannel.open(path, StandardOpenOption.READ)
    try channel.force(true)
    finally channel.close()
  }

  // A forced temporary inode and an atomic create-if-absent hard link form a compare-and-set
  // on the next revision. Never fall back to overwrite/rename or steal an unfinished token.
  def write(directory: Path, expected: Option[(Long, Record)], next: Record): Unit = {
    Files.createDirectories(directory)
    syncDirectory(directory.getParent.getParent)
    syncDirectory(directory.getParent)
    require(read(directory) == expected, s"OpenIVM temporal fence changed at $directory")
    val revision = expected.fold(0L)(_._1 + 1L)
    val record =
      Seq("1", next.generation, next.token, next.phase, encode(next.binding), encode(next.receipt)).mkString("\n")
    val temp = Files.createTempFile(directory, ".prepare-", ".tmp")
    try {
      val channel = FileChannel.open(temp, StandardOpenOption.WRITE)
      try {
        val bytes = ByteBuffer.wrap(record.getBytes(UTF_8))
        while (bytes.hasRemaining) channel.write(bytes)
        channel.force(true)
      } finally channel.close()
      try Files.createLink(directory.resolve(filename(revision)), temp)
      catch {
        case e: FileAlreadyExistsException =>
          throw new IllegalStateException(s"OpenIVM temporal writer conflict at $directory", e)
      }
      syncDirectory(directory)
      require(read(directory).contains(revision -> next), s"Cannot verify OpenIVM temporal fence at $directory")
    } finally Files.deleteIfExists(temp)
  }
}
