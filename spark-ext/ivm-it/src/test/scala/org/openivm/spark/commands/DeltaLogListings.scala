package org.openivm.spark.commands

import org.apache.hadoop.fs.{FileStatus, LocalFileSystem, Path}

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters._

/** The local file system, counting how often each Delta table's log is listed. Reading a table's latest snapshot lists
  * its log once, so the counts show how many times a statement looked for new commits of each table.
  */
class DeltaLogListings extends LocalFileSystem {
  override def listStatus(f: Path): Array[FileStatus] = {
    if (f.getName == "_delta_log") DeltaLogListings.record(f.getParent.getName)
    super.listStatus(f)
  }
}

object DeltaLogListings {

  /** Spark settings that route the session's local files through [[DeltaLogListings]]. */
  val SparkConf: Map[String, String] = Map(
    "spark.hadoop.fs.file.impl"               -> classOf[DeltaLogListings].getName,
    "spark.hadoop.fs.file.impl.disable.cache" -> "true"
  )

  private val listings = new ConcurrentHashMap[String, AtomicInteger]()

  private def record(table: String): Unit = {
    listings.computeIfAbsent(table, _ => new AtomicInteger()).incrementAndGet()
    ()
  }

  /** `body`'s result and how many times it listed each table's log, by the table's directory name. */
  def counted[T](body: => T): (T, Map[String, Int]) = {
    listings.clear()
    val result = body
    result -> listings.asScala.map { case (table, count) => table -> count.get() }.toMap
  }
}
