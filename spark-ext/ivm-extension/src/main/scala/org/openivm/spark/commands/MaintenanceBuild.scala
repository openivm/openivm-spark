package org.openivm.spark.commands

import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.{MvMetadata, SparkRelease}
import org.openivm.spark.compiler.OpenIvmCompiler

import java.io.{File, FileInputStream}
import java.nio.ByteBuffer
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path}
import java.security.MessageDigest
import java.util.zip.{CRC32, ZipFile}

import scala.jdk.CollectionConverters._
import scala.util.control.NonFatal

/** The build that derives a view's rows: OpenIVM's classes, the native compiler its refreshes run, which a deployment
  * replaces together with them, and the Spark that evaluates the definition. Another build can derive other rows from
  * the same definition (#363), so a recorded proof of a view's rows holds only for the build that recorded it (#481).
  */
private[commands] object MaintenanceBuild extends Logging {

  /** Test-only session setting: a build this driver claims to be, as a deployment that replaced OpenIVM's JAR is. */
  private[spark] val TestBuildKey = "spark.openivm.test.maintenanceBuild"

  // Every driver of one deployment reads the same code, so it is identified once per JVM.
  private lazy val deployed: Option[String] =
    try Some(identify())
    catch {
      case NonFatal(e) =>
        logWarning(s"[openivm-mv] cannot identify this build, so no refresh records or reuses a proof of rows: $e")
        None
    }

  /** This driver's build, or `None` when its code cannot be identified. */
  def fingerprint(spark: SparkSession): Option[String] =
    deployed.map(build => spark.conf.getOption(TestBuildKey).fold(build)(claimed => sha256(Seq(build, claimed))))

  /** SHA-256 of `parts`, each prefixed with its length, in hex. */
  def sha256(parts: Seq[String]): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    parts.foreach(add(digest, _))
    digest.digest().map(b => f"${b & 0xff}%02x").mkString
  }

  private def add(digest: MessageDigest, value: String): Unit = {
    val bytes = value.getBytes(StandardCharsets.UTF_8)
    digest.update(ByteBuffer.allocate(4).putInt(bytes.length).array())
    digest.update(bytes)
  }

  private def identify(): String = {
    val digest = MessageDigest.getInstance("SHA-256")
    add(digest, "openivm-maintenance-build-v1")
    add(digest, SparkRelease(org.apache.spark.SPARK_VERSION))
    // The assembly holds every module; a build directory holds one.
    Seq(getClass, classOf[MvMetadata], classOf[OpenIvmCompiler])
      .map(c => new File(c.getProtectionDomain.getCodeSource.getLocation.toURI))
      .distinct
      .foreach { location =>
        val files = if (location.isDirectory) directory(location.toPath) else archive(location)
        files.foreach { case (name, crc) => add(digest, name); add(digest, crc) }
      }
    // Binaries on disk take the place of the ones the assembly bundles, as the compiler bridge resolves them.
    val extension =
      new File(sys.env.getOrElse("OPENIVM_EXTENSION_PATH", "/opt/openivm/openivm.duckdb_extension"))
    val cli = new File(
      sys.env.getOrElse(
        "OPENIVM_CLI_PATH",
        Option(extension.getParentFile).fold("/opt/openivm/duckdb")(dir => new File(dir, "duckdb").getPath)
      )
    )
    if (extension.exists() && cli.exists()) Seq(extension, cli).foreach(file => add(digest, crc(file)))
    digest.digest().map(b => f"${b & 0xff}%02x").mkString
  }

  // Each entry's checksum and size, as the archive's directory records them.
  private def archive(file: File): Seq[(String, String)] = {
    val zip = new ZipFile(file)
    try
      zip
        .entries()
        .asScala
        .filterNot(_.isDirectory)
        .map(entry => entry.getName -> s"${entry.getCrc}:${entry.getSize}")
        .toVector
        .sortBy(_._1)
    finally zip.close()
  }

  private def directory(root: Path): Seq[(String, String)] = {
    val walk = Files.walk(root)
    try
      walk
        .iterator()
        .asScala
        .filter(Files.isRegularFile(_))
        .map(path => root.relativize(path).toString.replace(File.separatorChar, '/') -> crc(path.toFile))
        .toVector
        .sortBy(_._1)
    finally walk.close()
  }

  private def crc(file: File): String = {
    val checksum = new CRC32()
    val buffer   = new Array[Byte](1 << 16)
    val in       = new FileInputStream(file)
    try {
      var read = in.read(buffer)
      while (read >= 0) {
        checksum.update(buffer, 0, read)
        read = in.read(buffer)
      }
    } finally in.close()
    s"${checksum.getValue}:${file.length()}"
  }
}
