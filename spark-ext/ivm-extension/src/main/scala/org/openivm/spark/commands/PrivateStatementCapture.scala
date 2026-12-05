package org.openivm.spark.commands

import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, LinkOption, Path, Paths, StandardCopyOption}
import java.nio.file.attribute.PosixFilePermissions
import java.util.UUID
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}

import scala.util.control.NonFatal

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.spark.sql.SparkSession
import org.slf4j.LoggerFactory

private[commands] object PrivateStatementCapture {
  val DirectoryKey            = "spark.openivm.telemetry.privateStatementDir"
  private val MaxTextBytes    = 65536
  private val MaxFiles        = 8192
  private val dirPermissions  = PosixFilePermissions.fromString("rwx------")
  private val filePermissions = PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------"))
  private val requestPattern  = """dbt-bench-[a-f0-9]{32}""".r.pattern
  private val statements      = """(?is)^\s*(?:WITH|SELECT|INSERT|MERGE|DELETE|UPDATE|CREATE|ALTER|DROP)\b""".r
  private val sensitive = (
    """(?is)(?<![\p{L}\p{N}])(?:password|passphrase|passwd|secret|token|credential|authorization|bearer|(?:access|private|client|api)[_-]?key|connection[_-]?string|jdbc|oauth|sas|options?)(?![\p{L}\p{N}])""" +
      """|://[^/\s]+@|[?&](?:sig|key|code)=|-----BEGIN |--|/\*"""
  ).r
  private val mapper             = new ObjectMapper()
  private val log                = LoggerFactory.getLogger(getClass)
  private val warned             = new AtomicBoolean()
  private var sink: Option[Sink] = None

  def start(spark: SparkSession, refreshId: String): Option[Invocation] =
    spark.sparkContext.getConf.getOption(DirectoryKey).filter(_.nonEmpty).flatMap { directory =>
      val requestId =
        Option(spark.sparkContext.getLocalProperty("openivm.request_id"))
          .orElse(spark.conf.getOption("spark.openivm.request_id"))
      requestId.filter(id => requestPattern.matcher(id).matches()).flatMap { id =>
        bestEffort(new Invocation(open(directory), id, refreshId))
      }
    }

  private def bestEffort[A](run: => A): Option[A] =
    try Some(run)
    catch {
      case NonFatal(_) =>
        if (warned.compareAndSet(false, true))
          log.warn("OpenIVM private statement capture could not write all records; check private directory and limits.")
        None
    }

  private def open(directory: String): Sink = synchronized {
    val path = Paths.get(directory)
    require(path.isAbsolute && path == path.normalize())
    sink match {
      case Some(existing) =>
        require(existing.path == path, "Private statement capture directory is fixed for this driver")
        existing
      case None =>
        require(Files.isDirectory(path, LinkOption.NOFOLLOW_LINKS) && path.toRealPath() == path)
        require(Files.getPosixFilePermissions(path) == dirPermissions)
        val entries = Files.list(path)
        val count =
          try entries.limit(MaxFiles.toLong).count().toInt
          finally entries.close()
        val created = new Sink(path, new AtomicInteger(count))
        sink = Some(created)
        created
    }
  }

  private final class Sink(val path: Path, count: AtomicInteger) {
    def write(bytes: Array[Byte]): Unit = {
      require(count.getAndUpdate(n => if (n < MaxFiles) n + 1 else n) < MaxFiles)
      val temporary = Files.createTempFile(path, ".statement-", ".tmp", filePermissions)
      try {
        require(Files.getOwner(temporary) == Files.getOwner(path))
        Files.write(temporary, bytes)
        Files.move(temporary, path.resolve(s"${UUID.randomUUID()}.json"), StandardCopyOption.ATOMIC_MOVE)
        ()
      } finally Files.deleteIfExists(temporary)
    }
  }

  final class Invocation private[PrivateStatementCapture] (out: Sink, requestId: String, refreshId: String) {
    private var sequence = 0

    def record(sql: String, timing: Option[(String, Long)] = None): Unit = {
      val order = sequence
      sequence += 1
      bestEffort {
        val row = mapper.createObjectNode()
        row.put("schema_version", 1)
        row.put("kind", "executed")
        row.put("request_id", requestId)
        row.put("refresh_id", refreshId)
        row.put("sequence", order)
        timing.foreach { case (kind, elapsedMs) =>
          row.put("stmt_kind", kind)
          row.put("elapsed_ms", elapsedMs)
        }
        if (sql.length > MaxTextBytes || sql.getBytes(UTF_8).length > MaxTextBytes) {
          row.putNull("sql")
          row.put("text_status", "truncated")
        } else if (statements.findPrefixOf(sql).isEmpty || sensitive.findFirstIn(sql).nonEmpty) {
          row.putNull("sql")
          row.put("text_status", "unavailable")
        } else {
          row.put("sql", sql)
          row.put("text_status", "available")
        }
        out.write(mapper.writeValueAsBytes(row))
      }
      ()
    }
  }
}
