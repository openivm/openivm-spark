package org.openivm.spark.common

import org.apache.hadoop.fs.{EtagSource, FileStatus}
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.openivm.SparkSessionAccess

import java.util.concurrent.{CompletableFuture, ExecutionException, LinkedBlockingQueue, ThreadPoolExecutor, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.util.control.NonFatal

/** What this driver already read of Delta tables, kept in memory with `spark.openivm.lookupCache.enabled`, and the
  * threads that look things up at the same time.
  *
  * On object storage each look at a table is a remote round trip, and a refresh looks at the same tables many times,
  * one call after the other. Only the content of finished commits outlives a refresh: a log is listed again after each
  * lock a refresh takes, and a file's content stands in only for a file that listing names with the same path, length,
  * modification time and ETag. Storage without ETags keeps nothing here. An error is never kept.
  */
private[spark] object LookupCache {

  /** A file as a listing names it. */
  final case class FileKey(path: String, length: Long, modified: Long, etag: String)

  /** The key of `file`, or None when its storage reports no strong ETag, without which another file can look the same.
    * A listing can name an ETag without the quotes that a look at the file itself gives it.
    */
  def key(file: FileStatus): Option[FileKey] = file match {
    case tagged: EtagSource =>
      Option(tagged.getEtag)
        .map(_.stripPrefix("\"").stripSuffix("\""))
        .filter(etag => etag.nonEmpty && !etag.startsWith("W/"))
        .map(FileKey(file.getPath.toString, file.getLen, file.getModificationTime, _))
    case _ => None
  }

  /** Whether a refresh that starts on this thread now may use the cache. */
  private[common] def enabled: Boolean =
    SparkSession.getActiveSession.exists(FeatureGate.lookupCacheEnabled)

  /** A look that runs once: on a reader thread, or on the thread that waits for it when no reader took it yet. So a
    * busy pool never makes a statement slower than looking itself.
    */
  final class Lookup[T] private[LookupCache] (private[this] var look: () => T) extends Runnable {
    private val taken  = new AtomicBoolean
    private val result = new CompletableFuture[T]

    override def run(): Unit = if (taken.compareAndSet(false, true)) {
      val once = look
      look = null // A kept answer does not keep what it was read with.
      try result.complete(once())
      catch {
        case failure: Throwable =>
          result.completeExceptionally(failure)
          if (!NonFatal(failure)) throw failure
      }
    }

    /** The answer, or the failure, of the look. */
    def await(): T = {
      run()
      try result.get()
      catch { case failed: ExecutionException => throw Option(failed.getCause).getOrElse(failed) }
    }

    /** The answer, or None when the look failed, also because the engine's Delta or Spark has another interface. */
    def answer(): Option[T] =
      try Some(await())
      catch { case NonFatal(_) | _: LinkageError => None }
  }

  private val threadIds = new AtomicInteger
  private lazy val readers: ThreadPoolExecutor = {
    val pool = new ThreadPoolExecutor(
      FeatureGate.LookupCacheThreads,
      FeatureGate.LookupCacheThreads,
      30L,
      TimeUnit.SECONDS,
      new LinkedBlockingQueue[Runnable](),
      (task: Runnable) => {
        val thread = new Thread(task, s"openivm-lookup-${threadIds.incrementAndGet()}")
        thread.setDaemon(true)
        thread
      }
    )
    pool.allowCoreThreadTimeOut(true)
    pool
  }

  private def submit[T](lookup: Lookup[T]): Lookup[T] = {
    readers.execute(lookup)
    lookup
  }

  /** `look` on a reader thread, as `spark` and with the job group and the other Spark properties of this thread. */
  def start[T](spark: SparkSession)(look: => T): Lookup[T] =
    submit(new Lookup(SparkSessionAccess.captured(spark)(look)))

  /** `look` at each of `items`, at the same time where the statement uses the cache. */
  def each[A, T](spark: SparkSession, items: Seq[A])(look: A => T): Seq[T] =
    if (!StatementSnapshots.remembers || items.size < 2) items.map(look)
    else items.toVector.map(item => start(spark)(look(item))).map(_.await())

  private final class Entry(val value: Lookup[AnyRef], val weight: Long)

  private val entries = new java.util.LinkedHashMap[AnyRef, Entry](256, 0.75f, true)
  private var held    = 0L

  private lazy val budget: Long = math.min(256L << 20, Runtime.getRuntime.maxMemory / 50L)

  /** The value of `key`, looked up as [[start]] does unless it is kept or being read already, and whether it was.
    * `weight` is its size in bytes; a value over an eighth of the budget is not kept.
    */
  def once[T <: AnyRef](key: AnyRef, weight: Long)(look: => T): (Lookup[T], Boolean) = {
    val (entry, kept) = entries.synchronized {
      Option(entries.get(key)).map(_ -> true).getOrElse {
        lazy val added: Entry = new Entry(
          new Lookup[AnyRef](() => {
            val value =
              try look
              catch { case failure: Throwable => forget(key, added); throw failure }
            if (weight > budget / 8L) forget(key, added)
            value
          }),
          weight
        )
        entries.put(key, added)
        held += weight
        trim(key)
        added -> false
      }
    }
    if (!kept) submit(entry.value)
    entry.value.asInstanceOf[Lookup[T]] -> kept
  }

  private def forget(key: AnyRef, entry: Entry): Unit = entries.synchronized {
    if (entries.get(key) eq entry) {
      entries.remove(key)
      held -= entry.weight
    }
  }

  // Least recently used first, never the entry just added.
  private def trim(added: AnyRef): Unit = {
    val oldest = entries.entrySet().iterator()
    while (held > budget && oldest.hasNext) {
      val entry = oldest.next()
      if (entry.getKey ne added) {
        oldest.remove()
        held -= entry.getValue.weight
      }
    }
  }

  private[spark] def clearForTesting(): Unit = entries.synchronized {
    entries.clear()
    held = 0L
  }

  private[spark] def sizeForTesting: (Int, Long) = entries.synchronized(entries.size() -> held)
}
