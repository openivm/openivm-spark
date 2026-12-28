package org.openivm.spark.commands

import java.net.URI
import java.nio.file.{Files, Paths, StandardCopyOption}

import io.delta.storage.HDFSLogStore
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, Path}
import org.apache.spark.sql.SparkSession
import org.openivm.spark.common.StatementSnapshots

import scala.jdk.CollectionConverters._

/** Runs an armed action during the next Delta log listing of one table, after the listing was taken. */
class ListingTriggerLogStore(conf: Configuration) extends HDFSLogStore(conf) {
  override def listFrom(path: Path, hadoopConf: Configuration): java.util.Iterator[FileStatus] = {
    val listed = super.listFrom(path, hadoopConf)
    SourceRebinding.take(path.getParent) match {
      case Some(action) =>
        val files = listed.asScala.toVector
        action()
        files.iterator.asJava
      case None => listed
    }
  }
}

/** Arms an action for the next look at one table: a listing of its log, or a statement's read of the snapshot it
  * already holds, which lists nothing.
  */
object SourceRebinding {
  val logStore: (String, String) = "spark.delta.logStore.class" -> classOf[ListingTriggerLogStore].getName

  private var armed: Option[(String, () => Unit)] = None
  private var fired                               = false

  StatementSnapshots.afterReadForTesting = log => take(log.logPath).foreach(_())

  def onNextListing(table: String)(action: => Unit): Unit = synchronized {
    armed = Some(key(new Path(new Path(table), "_delta_log")) -> (() => action))
    fired = false
  }

  /** Disarms the listing action and reports whether it ran. */
  def disarm(): Boolean = synchronized {
    armed = None
    val ran = fired
    fired = false
    ran
  }

  private[commands] def take(log: Path): Option[() => Unit] = synchronized {
    armed.filter(_._1 == key(log)).map { case (_, action) =>
      armed = None
      fired = true
      action
    }
  }

  private def key(path: Path): String = path.toUri.normalize().getPath.stripSuffix("/")

  /** Points a catalog table at another location without touching any Delta log. */
  def repoint(spark: SparkSession, table: String, location: URI): Unit = {
    val catalog = spark.sessionState.catalog
    val id      = spark.sessionState.sqlParser.parseTableIdentifier(table)
    val current = catalog.getTableMetadata(id)
    catalog.alterTable(current.copy(storage = current.storage.copy(locationUri = Some(location))))
    catalog.refreshTable(id)
  }

  /** Byte-copies a Delta table directory, keeping its table ID. */
  def copyTable(from: String, to: String): Unit = {
    val source = Paths.get(from)
    val stream = Files.walk(source)
    try
      stream.iterator().asScala.foreach { file =>
        val copy = Paths.get(to).resolve(source.relativize(file).toString)
        if (Files.isDirectory(file)) Files.createDirectories(copy)
        else Files.copy(file, copy, StandardCopyOption.REPLACE_EXISTING)
      }
    finally stream.close()
  }

  /** Publishes `staged`'s commit `version` into `table`: its new data files first, then the commit file. */
  def publishCommit(staged: String, table: String, version: Long): Unit = {
    val source = Paths.get(staged)
    val commit = f"_delta_log/$version%020d.json"
    val stream = Files.walk(source)
    try
      stream.iterator().asScala.foreach { file =>
        val relative = source.relativize(file).toString
        val copy     = Paths.get(table).resolve(relative)
        if (
          Files.isRegularFile(file) && !relative.startsWith("_delta_log") && !relative.endsWith(".crc") &&
          !Files.exists(copy)
        ) {
          Files.createDirectories(copy.getParent)
          Files.copy(file, copy)
        }
      }
    finally stream.close()
    Files.copy(source.resolve(commit), Paths.get(table).resolve(commit))
  }
}
