package org.openivm.spark.common.rocksdb

import java.util.concurrent.CompletableFuture
import scala.collection.mutable
import scala.util.control.NonFatal

/** Share the cost of opening a diagnostic store among overlapping writers.
  * The first writer closes registration as soon as the handle opens. Later
  * arrivals use a fresh opening, so a busy app cannot keep the lock forever.
  */
private[rocksdb] object DiagnosticWriters {
  private type Write = OpenIvmRocksDB => Unit
  private case class Key(app: String, path: String, families: Seq[String], conf: OpenIvmRocksDBConf)
  private final class Request(val write: Write) {
    var failure: Throwable = null
  }
  private final class Group {
    val requests = mutable.ArrayBuffer.empty[Request]
    val done     = new CompletableFuture[Throwable]()
  }
  private val opening = mutable.Map.empty[Key, Group]

  private[rocksdb] def waitingForTesting(path: String): Int = opening.synchronized {
    opening.iterator.collect { case (key, group) if key.path == path => group.requests.size }.sum
  }

  def apply(
      app: String,
      path: String,
      families: Seq[String],
      conf: OpenIvmRocksDBConf,
      open: Write => Unit,
      write: Write
  ): Unit = {
    val key     = Key(app, path, families, conf)
    val request = new Request(write)
    val (group, first) = opening.synchronized {
      val g = opening.getOrElseUpdate(key, new Group)
      g.requests += request
      g -> (g.requests.size == 1)
    }
    if (first) {
      def detach(): Unit = opening.synchronized {
        if (opening.get(key).contains(group)) opening.remove(key)
      }
      try {
        open { db =>
          detach()
          group.requests.foreach { req =>
            try req.write(db)
            catch { case NonFatal(e) => req.failure = e }
          }
        }
        group.done.complete(null)
      } catch {
        case e: Throwable =>
          detach()
          group.done.complete(e)
          throw e
      }
    }
    // Completion includes closing the native handle. A failed operation
    // belongs to its caller, while an open or close failure affects all.
    val failure = group.done.join()
    if (failure != null) throw failure
    if (request.failure != null) throw request.failure
  }
}
