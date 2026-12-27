package org.apache.spark.openivm

import org.apache.spark.{SparkContext, SparkEnv}
import org.apache.spark.scheduler.{
  SparkListener,
  SparkListenerEvent,
  SparkListenerJobEnd,
  SparkListenerJobStart,
  SparkListenerStageSubmitted
}
import org.apache.spark.sql.openivm.OpenIvmListenerQueue

import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import scala.collection.mutable
import scala.util.control.NonFatal

/** Deletes the shuffle files a REFRESH wrote once the refresh has ended.
  *
  * Spark deletes shuffle files only after the driver garbage-collects the shuffle's
  * dependency. On a large driver heap that can be minutes after the statement that
  * wrote them finished, and in the meantime the kernel writes their dirty pages to
  * disk. A refresh's plans are not executed again after the refresh ends, so the
  * shuffles its jobs wrote can be deleted then.
  *
  * Only the files are deleted: the map outputs stay registered until the context
  * cleaner removes them as before. If a later job still reads one of these shuffles,
  * the read fails as a fetch failure and Spark recomputes the map stage, so results
  * cannot change. A shuffle is left alone while any job is using it, and while an
  * RDD persisted from it is still cached. Deletion runs only in local mode, where the
  * driver's shuffle manager owns the files.
  */
object RefreshShuffleScope {

  private val ScopeProperty = "openivm.refresh.shuffleScope"

  /** Scopes opened on some thread and not yet ended; lets nested refreshes join the outer one. */
  private val openScopes = ConcurrentHashMap.newKeySet[String]()

  @volatile private var installed: Option[(SparkContext, Tracker)] = None

  /** Run `body` as one shuffle scope; a refresh nested in an open scope joins it. */
  def apply[A](context: SparkContext)(body: => A): A = {
    val outer = Option(context.getLocalProperty(ScopeProperty))
    if (!context.isLocal || outer.exists(openScopes.contains) || tracker(context).isEmpty) body
    else {
      val token = UUID.randomUUID().toString
      OpenIvmSchedulerCapacity.post(context, ScopeStarted(token))
      openScopes.add(token)
      context.setLocalProperty(ScopeProperty, token)
      try body
      finally {
        context.setLocalProperty(ScopeProperty, outer.orNull)
        openScopes.remove(token)
        // Posted behind the scope's own job and stage events, so the tracker has seen them all.
        try OpenIvmSchedulerCapacity.post(context, ScopeEnded(token))
        catch { case NonFatal(_) => () }
      }
    }
  }

  private def tracker(context: SparkContext): Option[Tracker] = synchronized {
    installed match {
      case Some((ctx, t)) if ctx eq context => Some(t)
      case _ =>
        try {
          val t = new Tracker(context)
          OpenIvmListenerQueue.add(context, t)
          installed = Some((context, t))
          Some(t)
        } catch { case NonFatal(_) => None }
    }
  }

  private final case class ScopeStarted(token: String) extends SparkListenerEvent {
    override def logEvent: Boolean = false
  }

  private final case class ScopeEnded(token: String) extends SparkListenerEvent {
    override def logEvent: Boolean = false
  }

  /** All state is touched only on the listener thread. */
  private final class Tracker(context: SparkContext) extends SparkListener {

    /** Shuffles whose map stage a scope's jobs ran, with the cached RDDs built on them. */
    private final class Scope {
      val written   = mutable.HashSet.empty[Int]
      val consumers = mutable.HashMap.empty[Int, mutable.Set[Int]]
    }

    private val scopes  = mutable.HashMap.empty[String, Scope]
    private val jobUses = mutable.HashMap.empty[Int, Seq[Int]]
    private val inUse   = mutable.HashMap.empty[Int, Int]
    private val pending = mutable.HashMap.empty[Int, collection.Set[Int]]

    private def scopeOf(properties: java.util.Properties): Option[Scope] =
      Option(properties).flatMap(p => Option(p.getProperty(ScopeProperty))).flatMap(scopes.get)

    override def onOtherEvent(event: SparkListenerEvent): Unit = event match {
      case ScopeStarted(token) => scopes(token) = new Scope
      case ScopeEnded(token) =>
        scopes.remove(token).foreach { scope =>
          scope.written.foreach { shuffle =>
            val cachedFrom = scope.consumers.getOrElse(shuffle, Set.empty[Int])
            if (inUse.contains(shuffle)) pending(shuffle) = cachedFrom
            else release(shuffle, cachedFrom)
          }
        }
      case _ => ()
    }

    override def onJobStart(event: SparkListenerJobStart): Unit = {
      val shuffles = event.stageInfos.flatMap(_.shuffleDepId).distinct
      jobUses(event.jobId) = shuffles
      shuffles.foreach(s => inUse(s) = inUse.getOrElse(s, 0) + 1)
      scopeOf(event.properties).foreach { scope =>
        val shuffleOfStage = event.stageInfos.flatMap(s => s.shuffleDepId.map(s.stageId -> _)).toMap
        event.stageInfos.foreach { stage =>
          val cached = stage.rddInfos.filter(_.storageLevel.isValid).map(_.id)
          if (cached.nonEmpty)
            stage.parentIds.flatMap(shuffleOfStage.get).foreach { shuffle =>
              scope.consumers.getOrElseUpdate(shuffle, mutable.HashSet.empty[Int]) ++= cached
            }
        }
      }
    }

    override def onStageSubmitted(event: SparkListenerStageSubmitted): Unit =
      event.stageInfo.shuffleDepId.foreach(shuffle => scopeOf(event.properties).foreach(_.written += shuffle))

    override def onJobEnd(event: SparkListenerJobEnd): Unit =
      jobUses
        .remove(event.jobId)
        .foreach(_.foreach { shuffle =>
          val left = inUse.getOrElse(shuffle, 1) - 1
          if (left > 0) inUse(shuffle) = left
          else {
            inUse.remove(shuffle)
            pending.remove(shuffle).foreach(release(shuffle, _))
          }
        })

    private def release(shuffle: Int, cachedFrom: collection.Set[Int]): Unit =
      try {
        val persisted = context.getPersistentRDDs
        if (!cachedFrom.exists(persisted.contains)) {
          val env = SparkEnv.get
          if (env != null) env.shuffleManager.unregisterShuffle(shuffle)
        }
      } catch { case NonFatal(_) => () }
  }
}
