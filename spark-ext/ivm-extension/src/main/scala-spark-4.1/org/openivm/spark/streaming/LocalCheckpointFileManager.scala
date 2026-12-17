package org.openivm.spark.streaming

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{ChecksumFs, DelegateToFileSystem, FileStatus, FileSystem, Path, RawLocalFileSystem}
import org.apache.hadoop.fs.local.{LocalConfigKeys, LocalFs}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.streaming.checkpointing.FileContextBasedCheckpointFileManager

import java.io.IOException
import java.net.URI
import java.nio.file.{Files, LinkOption, NoSuchFileException}
import java.nio.file.attribute.BasicFileAttributes

/** Hadoop's default local link check forks readlink even for regular files and missing
  * destinations. Spark checks both kinds repeatedly for every state partition. Keep its
  * FileContext, atomic rename, permission and checksum code, changing only that lookup.
  */
private[streaming] final class LocalCheckpointFileManager(root: Path, conf: Configuration)
    extends FileContextBasedCheckpointFileManager(root, LocalCheckpointFileManager.forPath(root, conf)) {
  override def isLocal: Boolean = fc.getDefaultFileSystem.isInstanceOf[LocalCheckpointFs] || super.isLocal
}

private[streaming] object LocalCheckpointFileManager {
  val ManagerKey            = "spark.sql.streaming.checkpointFileManagerClass"
  private val FileSystemKey = "fs.AbstractFileSystem.file.impl"

  def install(session: SparkSession, root: Path): Unit = {
    val conf = session.sessionState.newHadoopConf()
    if (conf.get(ManagerKey) == null && supports(root, conf))
      session.conf.set(ManagerKey, classOf[LocalCheckpointFileManager].getName)
  }

  private def supports(root: Path, conf: Configuration): Boolean = {
    val uri = Option(root.toUri.getScheme).fold(FileSystem.getDefaultUri(conf))(_ => root.toUri)
    uri.getScheme == "file" && uri.getAuthority == null &&
    conf.get(FileSystemKey) == classOf[LocalFs].getName &&
    Option(conf.get("fs.file.impl")).forall(_ == classOf[org.apache.hadoop.fs.LocalFileSystem].getName)
  }

  private def forPath(root: Path, conf: Configuration): Configuration =
    if (!supports(root, conf)) conf
    else {
      val local = new Configuration(conf)
      local.set(FileSystemKey, classOf[LocalCheckpointFs].getName)
      local
    }
}

// LocalFs and RawLocalFs have package-private constructors. Use the same Hadoop wrappers.
private[streaming] final class LocalCheckpointFs(uri: URI, conf: Configuration)
    extends ChecksumFs(new DelegateToFileSystem(uri, new CheckpointDisk, conf, "file", false) {
      override def getUriDefaultPort: Int            = -1
      override def getServerDefaults(path: Path)     = LocalConfigKeys.getServerDefaults()
      override def getServerDefaults()               = LocalConfigKeys.getServerDefaults()
      override def isValidName(src: String): Boolean = true
    })

private[streaming] final class CheckpointDisk extends RawLocalFileSystem {
  override def getFileLinkStatus(path: Path): FileStatus = {
    val link =
      try {
        Files
          .readAttributes(pathToFile(path).toPath, classOf[BasicFileAttributes], LinkOption.NOFOLLOW_LINKS)
          .isSymbolicLink
      } catch {
        case _: NoSuchFileException => false
        case _: IOException         => true
      }
    if (link) super.getFileLinkStatus(path) else super.getFileStatus(path)
  }
}
