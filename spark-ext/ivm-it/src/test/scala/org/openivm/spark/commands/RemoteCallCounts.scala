package org.openivm.spark.commands

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.AtomicBoolean

import scala.collection.mutable

import org.apache.hadoop.fs.{FileStatus, LocalFileSystem, Path, RemoteIterator}
import org.apache.spark.sql.SparkSessionExtensions
import org.apache.spark.sql.catalyst.catalog.HiveTableRelation
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.openivm.spark.common.RefreshProfileRow

/** Test only. Counts, while a block runs, what costs a remote call each on OneLake: a Delta log lookup, which lists a
  * table's `_delta_log`, and a query plan that reads a table, for which Fabric fetches a query ID. Every thread and
  * session counts, including the isolated session a refresh runs in. A suite adds [[RemoteCallCounts.conf]] to its
  * session configuration.
  */
object RemoteCallCounts {
  final case class Event(thread: String, epochMs: Long, kind: String)

  val Lookup = "lookup"
  val Plan   = "plan"

  private val recording = new AtomicBoolean(false)
  private val events    = new ConcurrentLinkedQueue[Event]()

  def conf: Map[String, String] = Map(
    "spark.sql.extensions" ->
      Seq(
        "io.delta.sql.DeltaSparkSessionExtension",
        "org.openivm.spark.OpenIvmSparkExtensions",
        classOf[RemoteCallCountsExtension].getName
      ).mkString(","),
    "spark.hadoop.fs.file.impl"               -> classOf[CountingLocalFileSystem].getName,
    "spark.hadoop.fs.file.impl.disable.cache" -> "true"
  )

  private[commands] def record(kind: String): Unit =
    if (recording.get()) events.add(Event(
      Thread.currentThread.getStackTrace.toSeq
        .filter(f => f.getClassName.startsWith("org.openivm") && !f.getClassName.contains("RemoteCall") && !f.getClassName.contains("CountingLocal") && !f.getClassName.contains("Spec"))
        .map(f => f.getClassName.split("\\.").last.stripSuffix("$") + "." + f.getMethodName.split("\\$").filter(_.nonEmpty).filterNot(x => x == "anonfun" || x == "adapted" || x.forall(_.isDigit)).headOption.getOrElse("?") + ":" + f.getLineNumber).distinct.take(9).mkString(" < "), System.currentTimeMillis(), kind))

  /** The result of `body` and the calls made while it ran. */
  def during[A](body: => A): (A, Seq[Event]) = {
    events.clear()
    recording.set(true)
    try {
      val result = body
      recording.set(false)
      val seen = mutable.ArrayBuffer.empty[Event]
      val it   = events.iterator()
      while (it.hasNext) seen += it.next()
      (result, seen.toList)
    } finally recording.set(false)
  }

  /** Lookups and plans of `view`'s latest refresh by profile step. Each call on the refresh's thread belongs to the
    * first step recorded after it, as the driver-log attribution of a Fabric run assigns it; later calls to "(end)".
    */
  def bySteps(calls: Seq[Event], rows: Seq[RefreshProfileRow], view: String): Map[String, (Int, Int)] = {
    val ofView = rows.filter(_.viewName.endsWith(view))
    if (ofView.isEmpty) return Map.empty
    val latest = ofView.maxBy(_.profileTimestamp.getTime).refreshId
    val steps  = ofView.filter(_.refreshId == latest)
    val thread = steps
      .find(_.stepName == "command_span")
      .flatMap(_.detail.split(';').collectFirst { case d if d.startsWith("thread=") => d.stripPrefix("thread=") })
    val marks = steps
      .filterNot(r => r.stepName == "command_span" || r.stepName == "query_span")
      .sortBy(r => (r.profileTimestamp.getTime, r.stepOrder))
    calls
      .filter(c => thread.forall(_ == c.thread))
      .groupBy(c => marks.find(_.profileTimestamp.getTime >= c.epochMs).fold("(end)")(_.stepName))
      .map { case (step, cs) => step -> (cs.count(_.kind == Lookup), cs.count(_.kind == Plan)) }
  }

  private[commands] def readsTable(plan: LogicalPlan): Boolean =
    plan.collectWithSubqueries {
      case r: LogicalRelation      => r
      case r: DataSourceV2Relation => r
      case r: HiveTableRelation    => r
    }.nonEmpty
}

/** Test only. Counts each analyzed plan that reads a table. */
final class RemoteCallCountsExtension extends (SparkSessionExtensions => Unit) {
  override def apply(extensions: SparkSessionExtensions): Unit =
    extensions.injectCheckRule { _ => (plan: LogicalPlan) =>
      if (RemoteCallCounts.readsTable(plan)) RemoteCallCounts.record(RemoteCallCounts.Plan)
    }
}

/** Test only. Counts each listing of a Delta log, which every lookup of a table's latest version makes. */
final class CountingLocalFileSystem extends LocalFileSystem {
  private def lists(f: Path): Unit = if (f.getName == "_delta_log") RemoteCallCounts.record(RemoteCallCounts.Lookup)

  override def listStatus(f: Path): Array[FileStatus] = {
    lists(f)
    super.listStatus(f)
  }

  override def listStatusIterator(f: Path): RemoteIterator[FileStatus] = {
    lists(f)
    super.listStatusIterator(f)
  }
}
