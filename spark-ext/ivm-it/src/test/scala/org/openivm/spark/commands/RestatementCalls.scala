package org.openivm.spark.commands

import java.lang.reflect.{InvocationHandler, InvocationTargetException, Method, Proxy}
import java.util.concurrent.atomic.AtomicInteger

import org.apache.hadoop.fs.{FSDataInputStream, FileStatus, LocalFileSystem, Path}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.catalog.{ExternalCatalog, ExternalCatalogWithListener}

/** Test only. The local file system, counting the calls a statement makes while [[MaterializedViewReplacement]] runs,
  * where a restating CREATE IF NOT EXISTS checks the view it restates before its existence check, and every call on one
  * view's Delta log.
  */
class RestatementCalls extends LocalFileSystem {
  override def listStatus(f: Path): Array[FileStatus] = {
    RestatementCalls.file(f)
    super.listStatus(f)
  }

  override def getFileStatus(f: Path): FileStatus = {
    RestatementCalls.file(f)
    super.getFileStatus(f)
  }

  override def open(f: Path, bufferSize: Int): FSDataInputStream = {
    RestatementCalls.file(f)
    super.open(f, bufferSize)
  }
}

object RestatementCalls {

  /** Spark settings that route the session's local files through [[RestatementCalls]]. */
  val SparkConf: Map[String, String] = Map(
    "spark.hadoop.fs.file.impl"               -> classOf[RestatementCalls].getName,
    "spark.hadoop.fs.file.impl.disable.cache" -> "true"
  )

  /** The file and catalog calls a statement made while [[MaterializedViewReplacement]] ran, and its calls on the
    * watched view's log.
    */
  final case class Counts(replacement: Int, viewLog: Int)

  private val Owner = "org.openivm.spark.commands.MaterializedViewReplacement"

  @volatile private var statement: Thread = null
  @volatile private var log: String       = null
  private val replacement                 = new AtomicInteger()
  private val onLog                       = new AtomicInteger()

  private def inReplacement(): Boolean =
    (Thread.currentThread() eq statement) && Thread.currentThread().getStackTrace.exists { frame =>
      frame.getClassName == Owner || frame.getClassName.startsWith(Owner + "$")
    }

  private def file(path: Path): Unit = if (statement != null) {
    if (inReplacement()) replacement.incrementAndGet()
    val watched = log
    if (watched != null && path.toUri.getPath.startsWith(watched)) onLog.incrementAndGet()
  }

  private final class Catalog(delegate: ExternalCatalog) extends InvocationHandler {
    override def invoke(proxy: AnyRef, method: Method, args: Array[AnyRef]): AnyRef = {
      if (statement != null && inReplacement()) replacement.incrementAndGet()
      try method.invoke(delegate, Option(args).getOrElse(Array.empty[AnyRef]): _*)
      catch { case failure: InvocationTargetException => throw failure.getCause }
    }
  }

  // Routes the session catalog's calls through Catalog, once per shared state.
  private def install(spark: SparkSession): Unit = synchronized {
    val listener = spark.sharedState.externalCatalog
    val field    = classOf[ExternalCatalogWithListener].getDeclaredField("delegate")
    field.setAccessible(true)
    field.get(listener) match {
      case installed if Proxy.isProxyClass(installed.getClass) => ()
      case delegate: ExternalCatalog =>
        field.set(
          listener,
          Proxy.newProxyInstance(
            classOf[ExternalCatalog].getClassLoader,
            Array(classOf[ExternalCatalog]),
            new Catalog(delegate)
          )
        )
    }
  }

  /** `body`'s result, the file and catalog calls it made while [[MaterializedViewReplacement]] ran, and its calls on
    * the Delta log of the table at `location`.
    */
  def counted[T](spark: SparkSession, location: String)(body: => T): (T, Counts) = {
    install(spark)
    replacement.set(0)
    onLog.set(0)
    log = new Path(new Path(location), "_delta_log").toUri.getPath
    statement = Thread.currentThread()
    try {
      val result = body
      result -> Counts(replacement.get, onLog.get)
    } finally {
      statement = null
      log = null
    }
  }
}
