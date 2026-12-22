package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, Expression}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Distinct, Filter, LogicalPlan, Project, SubqueryAlias}
import org.apache.spark.sql.functions.{col, count, lit}
import org.apache.spark.sql.types.StringType
import org.openivm.spark.common._

import java.util.concurrent.ConcurrentHashMap

/** Direct STRING keys commute with a signed change only while both images stay in Catalyst. */
private[commands] object ExactTextCdf {
  def applies(meta: MvMetadata, query: => LogicalPlan): Boolean = {
    def text(e: Expression): Boolean = e match {
      case a: Attribute           => a.dataType == StringType
      case Alias(a: Attribute, _) => a.dataType == StringType
      case _                      => false
    }
    def source(plan: LogicalPlan): Boolean = plan match {
      case a: SubqueryAlias => source(a.child)
      case f: Filter        => source(f.child)
      case other            => WindowRefreshSources.identifier(other).nonEmpty
    }
    def projection(p: Project): Boolean =
      source(p.child) && (p.projectList.exists(text) || p.child.exists {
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
          case a: Aggregate         => source(a.child) && a.groupingExpressions.exists(text)
          case _                    => false
        }
      case _ => false
    }) && !EvaluationClock.dependsOn(query) && query.output.forall(a => CdfNetChangeGrouping.supports(a.dataType))
  }

  // No durable decoder tag exists. A cold driver must prove an advanced cut from its two immutable
  // snapshots. Remember only exact physical cuts, never trust a table name or a cursor by itself.
  private final case class Key(
      target: String,
      id: String,
      version: Long,
      source: CdfCreateSnapshots.Source,
      sql: String
  )
  private val verified = ConcurrentHashMap.newKeySet[Key]()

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
        source.copy(version = sourceVersion),
        meta.querySql
      )

    def remember(targetVersion: Long, sourceVersion: Long): Unit = {
      if (verified.size() >= 4096) verified.clear()
      verified.add(key(targetVersion, sourceVersion))
      ()
    }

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
      // A legacy retraction can shift a count between two still-present keys. Presence-only
      // views recheck membership against the source and do not consume the backing count.
      val (expected, hidden) = query match {
        case Distinct(input)
            if meta.refreshType == RefreshTypeCode.AggregateGroup &&
              !meta.properties.get(DistinctPresence.Property).contains("true") =>
          val keys = prior.initialRows(spark, input)
          val counts = keys
            .groupBy(keys.columns.toSeq.map(k => col(DistinctPresence.quote(k))): _*)
            .agg(count(lit(1)).as(DistinctPresence.CountColumn))
          counts -> Seq(DistinctPresence.CountColumn)
        case _ => prior.initialRows(spark, query) -> Nil
      }
      val rows   = StatementClockProjection.previousRows(spark, meta.copy(lastVersion = targetVersion))
      val stored = MvProjectionSource.project(rows, query.schema, hidden, PublicOutputNames.of(meta.properties))
      ClockedCdf.requireComplete(
        stored,
        expected,
        "Incompatible historical CDF text cut; recreate the materialized view"
      )
      remember(targetVersion, sourceVersion)
    }
  }
}
