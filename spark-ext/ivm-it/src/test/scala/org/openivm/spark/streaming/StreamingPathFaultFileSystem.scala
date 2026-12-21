package org.openivm.spark.streaming

import org.apache.hadoop.fs.{LocalFileSystem, Path}
import org.apache.spark.sql.SparkSession

import java.io.IOException
import java.util.concurrent.atomic.AtomicReference

/** Local file system that fails the next armed rename into, or delete of, a matching path. */
class StreamingPathFaultFileSystem extends LocalFileSystem {

  override def rename(src: Path, dst: Path): Boolean = {
    StreamingPathFault.trip(StreamingPathFault.renames, dst)
    val moved = super.rename(src, dst)
    if (moved) StreamingPathFault.trip(StreamingPathFault.moved, dst)
    moved
  }

  override def delete(f: Path, recursive: Boolean): Boolean = {
    StreamingPathFault.trip(StreamingPathFault.deletes, f)
    super.delete(f, recursive)
  }
}

private[spark] object StreamingPathFault {

  private[streaming] val renames = new AtomicReference[String => Boolean]()
  private[streaming] val moved   = new AtomicReference[String => Boolean]()
  private[streaming] val deletes = new AtomicReference[String => Boolean]()

  /** Routes the session's Hadoop `file:` access through [[StreamingPathFaultFileSystem]]. */
  def install(spark: SparkSession): Unit = {
    spark.conf.set("fs.file.impl", classOf[StreamingPathFaultFileSystem].getName)
    spark.conf.set("fs.file.impl.disable.cache", "true")
  }

  def failNextRename(matches: String => Boolean): Unit = renames.set(matches)

  def failAfterRename(matches: String => Boolean): Unit = moved.set(matches)

  def failNextDelete(matches: String => Boolean): Unit = deletes.set(matches)

  def disarm(): Unit = {
    renames.set(null)
    moved.set(null)
    deletes.set(null)
  }

  private[streaming] def trip(armed: AtomicReference[String => Boolean], path: Path): Unit = {
    val matches = armed.get()
    if (matches != null && matches(path.toUri.getPath.stripSuffix("/")) && armed.compareAndSet(matches, null))
      throw new IOException(s"Injected failure for $path")
  }
}
