package org.openivm.spark.commands

import org.apache.spark.internal.Logging
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.actions.{Action, Metadata, Protocol}
import org.apache.spark.sql.delta.commands.DeletionVectorUtils
import org.apache.spark.sql.delta.skipping.clustering.ClusteredTableUtils
import org.openivm.spark.common.{
  CdfWatermarkCatalog,
  ChangeFeedMode,
  ChangePropagationFactory,
  ChangeWatermark,
  DeltaCommitClassifier,
  DeltaSourcePolicy,
  DeltaTableVersion,
  FeatureGate,
  MvCatalog,
  MvMetadata,
  RefreshPolicy,
  RefreshTypeCode,
  StatementSnapshots
}
import org.openivm.spark.compiler.SparkTimeTravelSql

import scala.collection.mutable
import scala.util.control.{ControlThrowable, NonFatal}

/** Chooses between refreshing a view and computing it whole. */
private[commands] object RefreshCostGuard extends Logging {
  val RatioKey = "spark.openivm.refresh.costGuard.ratio"
  val Reason   = "refresh_cost_guard"

  def configured(spark: SparkSession): Boolean =
    spark.conf.getOption(RatioKey).orElse(spark.sparkContext.getConf.getOption(RatioKey)).exists(_.toDouble != 0)

  /** The version of a view's table that its last rebuild wrote. */
  val RebuiltProperty = "_ivm_rebuilt_version"

  /** The engine build whose rebuild of the view failed. */
  private val FailedProperty = "_ivm_rebuild_failed"

  /** Whether a refresh whose rebuild of `view` failed goes on as it would have without it. This build does not rebuild
    * the view again.
    */
  def givesUp(spark: SparkSession, view: TableIdentifier, failure: Throwable): Boolean = failure match {
    case _: CommandConcurrencyInjection.SimulatedCrash => false
    case NonFatal(_) if !cancelled(failure) =>
      logWarning(s"[openivm-mv] refresh view='$view' cost_guard='rebuild_failed'", failure)
      for (stored <- MvCatalog.lookupForRelation(spark, view); build <- MaintenanceBuild.fingerprint(spark))
        MvCatalog.updateProperties(spark, stored.name, stored.properties + (FailedProperty -> build))
      true
    case _ => false
  }

  object GaveUp extends ControlThrowable

  private def cancelled(failure: Throwable): Boolean =
    Iterator.iterate(failure)(_.getCause).takeWhile(_ != null).take(32).exists {
      case _: InterruptedException => true
      case cause                   => Option(cause.getMessage).exists(_.contains("SPARK_JOB_CANCELLED"))
    }

  /** The view that a refresh of `view` computes whole and overwrites, if it does. That changes every row for the views
    * that read it, so they are computed whole as well, and it is only chosen where it costs less time than refreshing
    * along all views behind it. Where anything it reads is missing, the ordinary refresh decides, and says so.
    */
  def rebuilds(spark: SparkSession, view: TableIdentifier): Option[MvMetadata] =
    if (
      !FeatureGate.costGuardRebuildEnabled(spark) ||
      ChangePropagationFactory.forSession(spark).mode != ChangeFeedMode.Cdf ||
      spark.sessionState.conf.ignoreMissingFiles || spark.sessionState.conf.ignoreCorruptFiles
    ) None
    else
      try
        MvCatalog.lookupForRelation(spark, view).filter { meta =>
          val branch    = new Branch(spark)
          lazy val read = versionsRead(spark, meta)
          !recomputes(meta) && branch.rebuild(meta).isDefined &&
          (branch.pays(meta) || behindRebuild(spark, meta, read)) &&
          latest(spark, meta.location).contains(meta.lastVersion) && changed(spark, meta, read)
        }
      catch {
        case NonFatal(unknown) =>
          logWarning(s"[openivm-mv] refresh view='$view' cost_guard='unknown'", unknown)
          None
      }

  // Such a view is computed whole whenever an input changed, whatever this decides.
  private def recomputes(meta: MvMetadata): Boolean =
    meta.refreshPolicy == RefreshPolicy.Full || meta.refreshType == RefreshTypeCode.FullRefresh

  // A cursor can lag behind the cut the view records until its next refresh.
  private def versionsRead(spark: SparkSession, meta: MvMetadata): Map[String, Long] =
    meta.changeWatermarks.foldLeft(
      CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(meta.name), meta.sourceTables)
    ) {
      case (read, (source, ChangeWatermark.DeltaVersion(version))) =>
        read.updated(source, version.max(read.getOrElse(source, version)))
      case (read, _) => read
    }

  private def latest(spark: SparkSession, table: String): Option[Long] =
    DeltaTableVersion.deltaLogOption(spark, table).map(StatementSnapshots.latest(_).version)

  // Reading more commits than this takes longer than a refresh that reads so many small changes.
  private val MaxCommits = 100L

  // Whether the rows of an input changed since the view read it. The ordinary refresh decides on an input that was
  // replaced or altered, or whose cut is unknown.
  private def changed(spark: SparkSession, meta: MvMetadata, read: Map[String, Long]): Boolean = {
    val inputs = meta.sourceTables.distinct.map { source =>
      for {
        from <- read.get(source)
        log  <- DeltaTableVersion.deltaLogOption(spark, source)
        head = StatementSnapshots.latest(log)
        if head.version >= from && head.version - from <= MaxCommits
        if CdfCreateSnapshots.trackedAtCreate(meta.properties, source, log.dataPath.toString, head.metadata.id, from)
        commits = if (head.version == from) Vector.empty else commitsAfter(log, from, head.version)
        if !commits.exists(_.exists {
          case _: Metadata | _: Protocol => true
          case _                         => false
        })
      } yield commits.exists(!DeltaCommitClassifier.maintains(_))
    }
    inputs.forall(_.isDefined) && inputs.exists(_.contains(true))
  }

  private def commitsAfter(log: DeltaLog, from: Long, to: Long): Vector[Vector[Action]] =
    log
      .getChanges(from + 1L, failOnDataLoss = true)
      .takeWhile(_._1 <= to)
      .map { case (version, actions) => DeltaCommitClassifier.evidenceActions(log, version, actions.toVector) }
      .toVector

  private def behindRebuild(spark: SparkSession, meta: MvMetadata, read: Map[String, Long]): Boolean = {
    val views = MvCommandHelper
      .upstreamMvDependencies(MvCommandHelper.metaName(meta.name), Some(meta))
      .flatMap(dep => MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(dep.key)))
    val named = MvCommandHelper.upstreamMvsByQualifiedSource(spark, meta.sourceTables, views)
    (named ++ MvCommandHelper.entryBoundUpstreams(spark, meta.sourceTables, views, named)).exists {
      case (source, upstream) =>
        upstream.properties.get(RebuiltProperty).exists(version => read.get(source).exists(_ < version.toLong))
    }
  }

  /** Recorded times along the views behind one, which refreshes them one after another. */
  private final class Branch(spark: SparkSession) {
    private lazy val readers: Option[Map[String, Seq[MvMetadata]]] = {
      val views = MvCatalog.list(spark).map(view => view -> MvCommandHelper.readMvDependencyMap(view.properties))
      if (views.exists(_._2.isLeft)) None
      else
        Some(
          views
            .flatMap { case (view, deps) => deps.toSeq.flatten.map(_.key -> view) }
            .groupBy(_._1)
            .map { case (key, pairs) => key -> pairs.map(_._2) }
        )
    }
    private def behind(meta: MvMetadata) = readers.get.getOrElse(MvCommandHelper.metaName(meta.name), Nil)
    private val rebuilt                  = mutable.Map.empty[String, Option[Long]]
    private val cheapest                 = mutable.Map.empty[String, Long]

    /** What rebuilding the view took and a quarter, where REFRESH ... FULL can. */
    def rebuild(meta: MvMetadata): Option[Long] =
      if (recomputes(meta)) Some(0L)
      else if (
        AnyRowsLimit.recorded(meta) || SparkTimeTravelSql.hasSnapshotPin(meta.querySql) ||
        !meta.properties.get(DeltaSourcePolicy.Property).forall(DeltaInputs.holdsHistory) ||
        meta.properties.get(FailedProperty).exists(MaintenanceBuild.fingerprint(spark).contains)
      ) None
      else RepairLimit.loadMs(spark, meta).map(ms => ms + ms / 4L)

    private def rebuiltAll(meta: MvMetadata): Option[Long] =
      rebuilt.getOrElseUpdate(
        MvCommandHelper.metaName(meta.name),
        behind(meta)
          .foldLeft(Option(0L))((longest, view) => longest.flatMap(ms => rebuiltAll(view).map(_ max ms)))
          .flatMap(ms => rebuild(meta).map(_ + ms))
      )

    private def best(meta: MvMetadata): Long =
      cheapest.getOrElseUpdate(
        MvCommandHelper.metaName(meta.name), {
          // A refresh nobody measured counts as free.
          val own = if (recomputes(meta)) 0L else new RepairLimit.Costs(spark, meta).refreshMs.getOrElse(0L)
          own + behind(meta).map(view => rebuiltAll(view).fold(best(view))(_ min best(view))).foldLeft(0L)(_ max _)
        }
      )

    def pays(meta: MvMetadata): Boolean =
      new RepairLimit.Costs(spark, meta).refreshMs.exists(ms => rebuild(meta).exists(_ < ms)) &&
        readers.isDefined && rebuiltAll(meta).exists(_ < best(meta))
  }

  /** Whether a plain overwrite keeps the layout of `head`'s table. One that replaces the rows where true holds always
    * does, but Fabric's Delta handles every row twice for it.
    */
  def overwritable(head: Snapshot): Boolean = !ClusteredTableUtils.isSupported(head.protocol)

  /** Writes `rows`, all rows of `head`'s table, in files as large as those of its first load. */
  def sized[A](rows: DataFrame, head: Snapshot)(write: => A): A =
    MvCommandHelper.withSessionConf(
      rows.sparkSession,
      WriteSizing.loadConf(rows.sparkSession, head.metadata.configuration, rows.queryExecution.analyzed)
    )(write)

  /** What a view records that [[rebuilds]] had rebuilt in `ms`. */
  def rebuilt(spark: SparkSession, meta: MvMetadata, ms: Long, version: Long): Map[String, String] =
    new RepairLimit.Costs(spark, meta).rebuilt(ms) + (RebuiltProperty -> version.toString)

  /** Compare scan and copy bytes at the captured cut using Delta file metadata, not data scans. */
  def chooseFull(
      spark: SparkSession,
      meta: MvMetadata,
      profile: RefreshProfile,
      sources: => Seq[Snapshot],
      target: => Snapshot,
      domains: Int,
      terminal: => Boolean
  ): Boolean = {
    val ratio =
      spark.conf.getOption(RatioKey).orElse(spark.sparkContext.getConf.getOption(RatioKey)).fold(0.0)(_.toDouble)
    require(ratio >= 0 && java.lang.Double.isFinite(ratio), s"$RatioKey must be finite and non-negative")
    if (ratio == 0 || domains == 0) return false
    val inputs = sources
    val head   = target
    if (inputs.isEmpty || inputs.size != meta.sourceTables.distinct.size) {
      profile.appendStep(Reason, "path=incremental;reason=missing_stats", 0L)
      return false
    }
    def bytes(s: Snapshot) = BigInt(s.checksumOpt.fold(s.sizeInBytes)(_.tableSizeBytes))
    val read               = inputs.map(bytes).sum
    val stored             = bytes(head)
    val files              = head.checksumOpt.fold(head.numOfFiles)(_.numFiles)
    // Estimate one mixed file per domain, capped at the target.
    val touched   = stored * math.min(domains.toLong, files) / math.max(1L, files)
    val survivors = if (DeletionVectorUtils.deletionVectorsWritable(head)) BigInt(0) else touched
    // Domain staging, selection and comparison have a fixed startup cost even for a single changed row.
    val jobs        = domains.toLong + 2
    val incremental = read + touched + survivors * 2 + BigInt(jobs) * spark.sessionState.conf.filesOpenCostInBytes
    val full        = read + stored
    // An overwrite has the right signed net, but replaces an append-only child feed with all old and new rows.
    val allowed = meta.refreshPolicy == RefreshPolicy.Auto && terminal
    val chosen  = allowed && full > 0 && incremental.toDouble > full.toDouble * ratio
    val path    = if (chosen) "full" else "incremental"
    profile.appendStep(
      Reason,
      s"path=$path;incremental_bytes=$incremental;full_bytes=$full;domains=$domains;survivor_bytes=$survivors;staging_jobs=$jobs;ratio=$ratio;allowed=$allowed",
      0L
    )
    chosen
  }
}
