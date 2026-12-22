package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, Expression}
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter}
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Filter, Join, LogicalPlan, Project, SubqueryAlias, Union}
import org.apache.spark.sql.types.StringType
import org.openivm.spark.common._

import java.util.concurrent.ConcurrentHashMap

/** Direct STRING keys commute with a signed change only while both images stay in Catalyst. */
private[commands] object ExactTextCdf {
  def applies(meta: MvMetadata, query: => LogicalPlan): Boolean = {
    val multiple = meta.sourceTables.size > 1
    if (!multiple && (meta.sourceTables.isEmpty || meta.queryHasJoin)) return false

    def text(e: Expression): Boolean = e match {
      case a: Attribute           => a.dataType == StringType
      case Alias(a: Attribute, _) => a.dataType == StringType
      case _                      => false
    }
    def source(plan: LogicalPlan): Boolean = plan match {
      case a: SubqueryAlias                                             => source(a.child)
      case f: Filter                                                    => source(f.child)
      case Join(left, right, Inner | LeftOuter, Some(_), _) if multiple => source(left) && source(right)
      case other => WindowRefreshSources.identifier(other).nonEmpty
    }
    def projection(plan: LogicalPlan): Boolean = plan match {
      case p: Project =>
        source(p.child) && (p.projectList.exists(text) || p.child.exists {
          case f: Filter           => f.condition.references.exists(text)
          case j: Join if multiple => j.condition.exists(_.references.exists(text))
          case _                   => false
        })
      case u: Union if multiple && !u.byName && !u.allowMissingCol => u.children.forall(projection)
      case _                                                       => false
    }
    val candidate = meta.refreshType match {
      case RefreshTypeCode.SimpleProjection           => projection(query)
      case RefreshTypeCode.GroupRecompute if multiple => false
      case RefreshTypeCode.AggregateGroup | RefreshTypeCode.GroupRecompute =>
        query match {
          case a: Aggregate => source(a.child) && a.groupingExpressions.exists(text)
          case _            => false
        }
      case _ => false
    }
    candidate && !EvaluationClock.dependsOn(query) &&
    query.output.forall(a => CdfNetChangeGrouping.supports(a.dataType)) &&
    (!multiple || query.find(node => !node.expressions.forall(AppendOnlyProjection.rowLocal)).isEmpty)
  }

  // A quiet peer can affect every signed row. Its identity and version are part of the proof
  // even if neither the active source's start nor the target version changed.
  private final case class Key(
      target: String,
      id: String,
      version: Long,
      sources: Seq[CdfCreateSnapshots.Source],
      sql: String
  )
  private val verified = ConcurrentHashMap.newKeySet[Key]()

  final class Cut(meta: MvMetadata, captured: CdfCreateSnapshots.Captured) {
    private val inputs = captured.sources.map(s => s.name -> s).toMap
    require(
      inputs.nonEmpty && inputs.size == captured.sources.size && inputs.keySet == meta.sourceTables.toSet &&
        captured.sources.forall(_.tracked),
      "Incomplete CDF text input cut"
    )
    private val targetId = meta.properties.getOrElse(
      MvMetadata.TargetDeltaTableIdKey,
      throw new IllegalStateException("Unverifiable CDF text target identity")
    )
    private def key(targetVersion: Long, cut: CdfCreateSnapshots.Captured): Key =
      Key(meta.location, targetId, targetVersion, cut.sources, meta.querySql)

    private def cache(k: Key): Unit = {
      if (verified.size() >= 4096) verified.clear()
      verified.add(k)
      ()
    }

    def remember(targetVersion: Long): Unit = cache(key(targetVersion, captured))

    def source(batch: CdfChangeBatch): CdfCreateSnapshots.Source = {
      require(
        inputs.get(batch.baseTable).exists(_.version == batch.endVersionInclusive) &&
          batch.startVersionExclusive >= 0L && batch.startVersionExclusive < batch.endVersionInclusive,
        "CDF text feed differs from the collected cut"
      )
      inputs(batch.baseTable)
    }

    def verifyBatches(spark: SparkSession, query: LogicalPlan, view: String, batches: Seq[CdfChangeBatch]): Unit = {
      val changed = batches.map(b => source(b).name -> b.startVersionExclusive).toMap
      require(changed.size == batches.size, "Duplicate CDF text input range")
      // A quiet input has no batch. Its collected end must still equal its effective starting cursor.
      val quiet = captured.versions -- changed.keySet
      if (quiet.nonEmpty) {
        val saved   = meta.changeWatermarks
        val offsets = CdfWatermarkCatalog.getAll(spark, view, quiet.keys.toSeq)
        require(
          quiet.forall { case (name, start) =>
            saved.get(name).exists {
              case ChangeWatermark.DeltaVersion(v) =>
                v >= 0L && offsets.get(name).forall(_ >= 0L) && math.max(v, offsets.getOrElse(name, v)) == start
              case _ => false
            }
          },
          "CDF text input does not match the collected watermark"
        )
      }
      verify(spark, query, meta.lastVersion, quiet ++ changed)
    }

    def verify(spark: SparkSession, query: LogicalPlan, targetVersion: Long, versions: Map[String, Long]): Unit = {
      require(
        versions.keySet == inputs.keySet && versions.forall { case (name, v) =>
          v >= 0L && v <= inputs(name).version
        },
        "Unverifiable CDF text cursor"
      )
      val prior = captured.atVersions(versions)
      if (meta.properties.get(CdfCreateSnapshots.Property) == prior.properties.get(CdfCreateSnapshots.Property)) return
      require(
        prior.sources.forall(s =>
          CdfCreateSnapshots.trackedAtCreate(meta.properties, s.name, s.dataPath, s.tableId, s.version)
        ),
        "Unverifiable CDF text source identity"
      )
      val proof = key(targetVersion, prior)
      if (verified.contains(proof)) return
      val expected = prior.initialRows(spark, query)
      val rows     = StatementClockProjection.previousRows(spark, meta.copy(lastVersion = targetVersion))
      val stored   = MvProjectionSource.project(rows, expected.schema, names = PublicOutputNames.of(meta.properties))
      ClockedCdf.requireComplete(
        stored,
        expected,
        "Incompatible historical CDF text cut; recreate the materialized view"
      )
      cache(proof)
    }
  }
}
