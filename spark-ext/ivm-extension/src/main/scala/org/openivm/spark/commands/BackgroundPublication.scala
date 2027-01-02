package org.openivm.spark.commands

import org.apache.spark.SparkContext
import org.apache.spark.internal.Logging
import org.apache.spark.openivm.RefreshShuffleScope
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.execution.command.LeafRunnableCommand
import org.apache.spark.sql.openivm.SparkSessionAccess
import org.apache.spark.sql.types.{LongType, StringType}
import org.openivm.spark.common.{LakehouseRoots, LogInputs, MvCatalog, MvMetadata, StatementSnapshots}

import java.util.Locale
import java.util.concurrent.{CompletableFuture, LinkedBlockingQueue, ThreadPoolExecutor, TimeUnit, TimeoutException}
import java.util.concurrent.atomic.AtomicInteger

import scala.collection.mutable
import scala.util.control.NonFatal

/** Publications that run after their refresh has returned, with `spark.openivm.publish.background.enabled`. Refreshes
  * that read the view run meanwhile; the next refresh of the view, and what drops or replaces it, waits.
  */
private[spark] object BackgroundPublication extends Logging {
  private val Threads = 8

  @volatile private[commands] var waitMs: Long = TimeUnit.HOURS.toMillis(1L)

  /** One publication, which is `done` with the reason why it failed, if it did. */
  final class Publication private[BackgroundPublication] (
      spark: SparkSession,
      val name: TableIdentifier,
      generation: Option[String],
      refreshId: String,
      val view: String,
      val table: String,
      properties: Map[String, String]
  ) extends Runnable {
    val done                       = new CompletableFuture[Option[Throwable]]
    @volatile var durationMs: Long = 0L

    override def run(): Unit = {
      val started = System.nanoTime()
      val failure =
        try {
          publish()
          None
        } catch { case failure: Throwable => Some(failure) }
      durationMs = (System.nanoTime() - started) / 1000000L
      done.complete(failure)
    }

    private def publish(): Unit =
      SparkSessionAccess.withActiveSession(spark) {
        SparkSessionAccess.withOwnProperties(spark, s"openivm-publish-$refreshId", properties) {
          RefreshShuffleScope(spark.sparkContext) {
            LakehouseRoots.command(spark) {
              try statement(shared = true)
              catch { case PublishedTable.NeedsViewLock => statement(shared = false) }
            }
          }
        }
      }

    // The registered version is the one to publish, whichever refresh committed it. A view that was dropped has none,
    // and one that was replaced published its own.
    private def statement(shared: Boolean): Unit = StatementSnapshots {
      LogInputs.scoped {
        if (MvCatalog.lookupForRelation(spark, name).exists(BackgroundPublication.generation(_) == generation))
          PublishedTable.publish(spark, name, None, refreshId, rebuild = false, shared = shared)
      }
    }
  }

  private def generation(meta: MvMetadata): Option[String] =
    meta.properties.get(MvMetadata.TargetDeltaTableIdKey).filter(_ => meta.properties.contains(PublishedTable.Table))

  private val started = new java.util.WeakHashMap[SparkContext, mutable.ArrayBuffer[Publication]]()

  private def of(spark: SparkSession): Seq[Publication] =
    started.synchronized(Option(started.get(spark.sparkContext)).fold(Seq.empty[Publication])(_.toList))

  private val threadIds = new AtomicInteger
  private val inside    = ThreadLocal.withInitial[java.lang.Boolean](() => false)
  private lazy val workers: ThreadPoolExecutor = {
    val pool = new ThreadPoolExecutor(
      Threads,
      Threads,
      30L,
      TimeUnit.SECONDS,
      new LinkedBlockingQueue[Runnable](),
      (task: Runnable) => {
        val marked: Runnable = () => {
          inside.set(true)
          task.run()
        }
        val thread = new Thread(marked, s"openivm-publish-${threadIds.incrementAndGet()}")
        thread.setDaemon(true)
        thread
      }
    )
    pool.allowCoreThreadTimeOut(true)
    pool
  }

  private def publication(
      spark: SparkSession,
      name: TableIdentifier,
      meta: MvMetadata,
      refreshId: String
  ): Publication = {
    val kept = Seq("openivm.node_id", "openivm.request_id", "spark.scheduler.pool", "spark.job.description")
    new Publication(
      SparkSessionAccess.cloneSession(spark),
      name,
      generation(meta),
      refreshId,
      MvCommandHelper.metaName(meta.name),
      meta.properties(PublishedTable.Table),
      kept.flatMap(key => Option(spark.sparkContext.getLocalProperty(key)).map(key -> _)).toMap
    )
  }

  /** Publishes what the refresh `refreshId` of `name` committed, with the settings that `spark` has now. */
  def start(spark: SparkSession, name: TableIdentifier, meta: MvMetadata, refreshId: String): Unit = {
    val next = publication(spark, name, meta, refreshId)
    started.synchronized {
      started.computeIfAbsent(spark.sparkContext, (_: SparkContext) => mutable.ArrayBuffer.empty) += next
    }
    workers.execute(next)
  }

  /** Waits for the publications of those of `tables` that are being published, by the last part of their names. */
  def awaitTables(spark: SparkSession, tables: Seq[String]): Unit = {
    def last(table: String) = table.split('.').last.stripPrefix("`").stripSuffix("`").toLowerCase(Locale.ROOT)
    val open                = of(spark).filterNot(_.done.isDone)
    if (open.nonEmpty) {
      val asked = tables.map(last).toSet
      open.filter(publication => asked(last(publication.table))).foreach(_.done.join())
    }
  }

  /** Before a command that rewrites or deletes files of any table, waits for every publication that has started. */
  object BeforeMaintenance extends (LogicalPlan => Unit) {
    private val Maintenance = Set("OptimizeTableCommand", "VacuumTableCommand")

    override def apply(plan: LogicalPlan): Unit =
      if (!inside.get && Maintenance(plan.getClass.getSimpleName))
        SparkSession.getActiveSession.foreach(of(_).foreach(_.done.join()))
  }

  /** Waits for the publications that `concerns` accepts before `statement` changes what they publish. It refuses if one
    * of them failed, as nothing would publish what its table lacks later.
    */
  def finish(spark: SparkSession, statement: String)(concerns: Publication => Boolean): Unit =
    of(spark).filter(concerns).foreach { publication =>
      publication.done.join().filter(_ => lacks(spark, publication.name)).foreach { failure =>
        throw new IllegalStateException(
          s"$statement refuses: ${publication.view} is not published into ${publication.table} yet " +
            s"(${failure.getMessage}). REFRESH MATERIALIZED VIEW ${publication.view} and WAIT FOR PUBLICATIONS first.",
          failure
        )
      }
    }

  // After a failed publication a table that is no longer the view's own lacks its rows as well.
  private def lacks(spark: SparkSession, name: TableIdentifier): Boolean =
    MvCatalog.lookupForRelation(spark, name).filter(generation(_).isDefined).exists { meta =>
      !PublishedTable.publishedVersion(spark, meta).exists(_ >= meta.lastVersion)
    }

  /** Waits for every publication, then publishes each registered view whose publication failed or whose table lacks a
    * version because the driver that refreshed it stopped, and fails if that fails or takes too long.
    */
  def await(spark: SparkSession): Seq[Row] = {
    val until = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(waitMs)
    def finished(open: Seq[(String, CompletableFuture[_])]): Unit =
      try CompletableFuture.allOf(open.map(_._2): _*).get(math.max(0L, until - System.nanoTime()), TimeUnit.NANOSECONDS)
      catch {
        case _: TimeoutException =>
          val views = open.collect { case (view, work) if !work.isDone => view }
          throw new IllegalStateException(
            s"Publications still run after ${waitMs / 1000L} seconds, of ${views.mkString(", ")}"
          )
      }
    val all = of(spark)
    finished(all.map(publication => publication.view -> publication.done))
    val failed = all.flatMap(publication => publication.done.join().map(publication.view -> _))
    failed.foreach { case (view, failure) => logWarning(s"[openivm] the publication of $view failed", failure) }
    val retried = failed.map(_._1).toSet
    val views   = LakehouseRoots.command(spark, dryRun = true)(MvCatalog.list(spark))
    val looks = views.filter(PublishedTable.ordinary).map { meta =>
      val look = new CompletableFuture[Boolean]
      // A table that cannot be read fails where it is published.
      workers.execute { () =>
        look.complete(
          try
            SparkSessionAccess.withActiveSession(spark) {
              PublishedTable
                .publishedVersion(spark, meta)
                .fold(retried(MvCommandHelper.metaName(meta.name)))(_ < meta.lastVersion)
            }
          catch { case NonFatal(_) | _: LinkageError => true }
        )
      }
      meta -> look
    }
    finished(looks.map { case (meta, look) => MvCommandHelper.metaName(meta.name) -> look })
    val again = looks.collect {
      case (meta, look) if look.join() =>
        publication(spark, meta.name, meta, s"${MvCommandHelper.metaName(meta.name)}_catch_up")
    }
    again.foreach(workers.execute(_))
    finished(again.map(publication => publication.view -> publication.done))
    val lacking = again.flatMap(publication => publication.done.join().map(publication -> _))
    started.synchronized(Option(started.get(spark.sparkContext)).foreach(_ --= all))
    if (lacking.nonEmpty) {
      val reasons = lacking.map { case (publication, failure) =>
        s"${publication.view} into ${publication.table}: ${failure.getMessage}"
      }
      throw new IllegalStateException(
        s"${lacking.size} published tables lack rows that their views have. The next refresh of each view publishes " +
          s"them. ${reasons.mkString("; ")}",
        lacking.head._2
      )
    }
    (all.filter(_.done.join().isEmpty) ++ again).map { publication =>
      Row(publication.view, publication.table, publication.durationMs)
    }
  }

  /** What another driver knows of this one's publications. */
  private[commands] def forgetForTesting(spark: SparkSession): Unit =
    started.synchronized(Option(started.get(spark.sparkContext)).foreach(_.clear()))
}

/** `WAIT FOR PUBLICATIONS` (see [[BackgroundPublication]]). */
case class WaitForPublicationsCommand(
    override val output: Seq[Attribute] = WaitForPublicationsCommand.schema
) extends LeafRunnableCommand {
  override def run(spark: SparkSession): Seq[Row] = {
    LakehouseRoots.requireRestoredState(spark, "WAIT FOR PUBLICATIONS")
    BackgroundPublication.await(spark)
  }
}

object WaitForPublicationsCommand {
  def schema: Seq[Attribute] = Seq(
    AttributeReference("view_name", StringType, nullable = false)(),
    AttributeReference("published_table", StringType, nullable = false)(),
    AttributeReference("duration_ms", LongType, nullable = false)()
  )
}
