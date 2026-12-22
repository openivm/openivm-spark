package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, Expression}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Max, Min}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Distinct, Filter, LogicalPlan, Project, SubqueryAlias, Window}
import org.apache.spark.sql.functions.{col, count, lit}
import org.apache.spark.sql.types.StringType
import org.openivm.spark.common._
import org.openivm.spark.compiler.SparkExpressionPrepass

import java.util.concurrent.ConcurrentHashMap

/** STRING inputs must stay in Catalyst until the projection, key or extremum has been evaluated. */
private[commands] object ExactTextCdf {
  private def text(e: Expression): Boolean = e match {
    case a: Attribute           => a.dataType == StringType
    case Alias(a: Attribute, _) => a.dataType == StringType
    case _                      => false
  }

  def applies(meta: MvMetadata, query: => LogicalPlan): Boolean = {
    // Local subscriptions can have pending positives under the legacy expression decoder.
    val ordinary = !meta.properties.contains(DeltaSourcePolicy.Property)
    def readsText(e: Expression): Boolean =
      ordinary && e.references.exists(text) && AppendOnlyProjection.rowLocal(e)
    def extrema(e: Expression): Boolean = e.exists {
      case m: Min => readsText(m.child)
      case m: Max => readsText(m.child)
      case _      => false
    }
    def source(plan: LogicalPlan): Boolean = plan match {
      case a: SubqueryAlias => source(a.child)
      case f: Filter        => source(f.child)
      case other            => WindowRefreshSources.identifier(other).nonEmpty
    }
    def projection(p: Project): Boolean =
      source(p.child) && (p.projectList.exists(e => text(e) || readsText(e)) || p.child.exists {
        case f: Filter => f.condition.references.exists(text)
        case _         => false
      })
    meta.sourceTables.size == 1 && !meta.queryHasJoin && (meta.refreshType match {
      case RefreshTypeCode.SimpleProjection =>
        query match {
          case p: Project => projection(p)
          case _          => false
        }
      case RefreshTypeCode.AggregateGroup | RefreshTypeCode.GroupRecompute =>
        query match {
          case Distinct(p: Project) => projection(p)
          case a: Aggregate =>
            source(a.child) && a.groupingExpressions.nonEmpty &&
            (a.groupingExpressions.exists(e => text(e) || readsText(e)) || a.aggregateExpressions.exists(extrema))
          case _ => false
        }
      case _ => false
    }) && !EvaluationClock.dependsOn(query) && query.output.forall(a => CdfNetChangeGrouping.supports(a.dataType))
  }

  def window(meta: MvMetadata, query: => LogicalPlan): Boolean =
    meta.refreshType == RefreshTypeCode.WindowPartition && meta.sourceTables.size == 1 && !meta.queryHasJoin &&
      query.exists {
        case w: Window => w.partitionSpec.exists(_.dataType == StringType)
        case _         => false
      } && !EvaluationClock.dependsOn(query)

  // No durable decoder tag exists. A cold driver must prove an advanced cut from its two immutable
  // snapshots. Remember only exact physical cuts, never trust a table name or a cursor by itself.
  private final case class Key(
      target: String,
      id: String,
      version: Long,
      sources: Seq[CdfCreateSnapshots.Source],
      sql: String,
      clock: Option[String] = None,
      subscription: Option[String] = None
  )
  private val verified = ConcurrentHashMap.newKeySet[Key]()

  private def record(key: Key): Unit = {
    if (verified.size() >= 4096) verified.clear()
    verified.add(key)
    ()
  }

  // The same physical input versions can represent different retained bags or different clock ticks.
  final class ClockedWindow(
      meta: MvMetadata,
      inputs: CdfCreateSnapshots.Captured,
      clock: String,
      subscription: Option[String] = None
  ) {
    private val key = Key(
      meta.location,
      meta.properties(MvMetadata.TargetDeltaTableIdKey),
      meta.lastVersion,
      inputs.sources,
      meta.querySql,
      Some(clock),
      subscription.map(RewriteLineage.sha256Utf8)
    )
    def known: Boolean                = verified.contains(key)
    def remember(version: Long): Unit = record(key.copy(version = version))
  }

  final class Cut(meta: MvMetadata, captured: CdfCreateSnapshots.Captured) {
    require(captured.sources.size == 1 && captured.sources.head.tracked, "Expected one tracked CDF source")
    val source = captured.sources.head
    private val targetId = meta.properties.getOrElse(
      MvMetadata.TargetDeltaTableIdKey,
      throw new IllegalStateException("Unverifiable CDF text target identity")
    )
    private def key(targetVersion: Long, sourceVersion: Long): Key =
      Key(
        meta.location,
        targetId,
        targetVersion,
        Seq(source.copy(version = sourceVersion)),
        meta.querySql
      )

    def remember(targetVersion: Long, sourceVersion: Long): Unit =
      record(key(targetVersion, sourceVersion))

    def verify(spark: SparkSession, query: LogicalPlan, targetVersion: Long, sourceVersion: Long): Unit = {
      require(sourceVersion >= 0L && sourceVersion <= source.version, "Unverifiable CDF text cursor")
      val prior = captured.atVersions(Map(source.name -> sourceVersion))
      if (meta.properties.get(CdfCreateSnapshots.Property) == prior.properties.get(CdfCreateSnapshots.Property)) return
      require(
        CdfCreateSnapshots
          .trackedAtCreate(meta.properties, source.name, source.dataPath, source.tableId, sourceVersion),
        "Unverifiable CDF text source identity"
      )
      if (verified.contains(key(targetVersion, sourceVersion))) return
      val rows = StatementClockProjection.previousRows(spark, meta.copy(lastVersion = targetVersion))
      // A legacy retraction can shift a count between two still-present keys. Presence-only
      // views recheck membership against the source and do not consume the backing count.
      val (expected, stored) = query match {
        case Distinct(input)
            if meta.refreshType == RefreshTypeCode.AggregateGroup &&
              !meta.properties.get(DistinctPresence.Property).contains("true") =>
          val keys = prior.initialRows(spark, input)
          val counts = keys
            .groupBy(keys.columns.toSeq.map(k => col(DistinctPresence.quote(k))): _*)
            .agg(count(lit(1)).as(DistinctPresence.CountColumn))
          counts -> MvProjectionSource.project(
            rows,
            query.schema,
            Seq(DistinctPresence.CountColumn),
            PublicOutputNames.of(meta.properties)
          )
        case a: Aggregate if meta.usesBackingDataTable && !a.groupingExpressions.exists(text) =>
          // Public rows can hide a derived group key or its count. Replay CREATE's physical projection.
          val sql = meta.properties.getOrElse(
            SparkExpressionPrepass.RestoredInitialLoadProperty,
            throw new IllegalArgumentException("Unverifiable historical CDF text cut: missing grouping state")
          )
          prior.initialRows(spark, spark.sql(sql).queryExecution.analyzed) -> rows
        case _ =>
          prior.initialRows(spark, query) -> MvProjectionSource.project(
            rows,
            query.schema,
            names = PublicOutputNames.of(meta.properties)
          )
      }
      ClockedCdf.requireComplete(
        stored,
        expected,
        "Incompatible historical CDF text cut; recreate the materialized view"
      )
      remember(targetVersion, sourceVersion)
    }
  }
}
