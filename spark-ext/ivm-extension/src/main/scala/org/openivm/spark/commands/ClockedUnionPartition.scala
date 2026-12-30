package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{StringType, TimestampType}
import org.openivm.spark.common.{MvMetadata, RefreshTypeCode}
import org.openivm.spark.optimizer.FixedDurationAdd

import java.time.Instant
import scala.util.Try

/** A clock can be confined to a tagged UNION ALL arm. Replacing the complete
  * tag also retains other arms' rows with the same tag. The other arms use
  * both images of changes, so corrections and tag moves are symmetric.
  */
private[commands] object ClockedUnionPartition {
  private final case class Arm(source: String, key: Expression, timed: Boolean)

  // Timed tags and changes to other arms can cover the entire old bag.
  // Read only the key from the pinned target to prove no row would be lost
  // by skipping Delta's row-level delete. Keep the slice on incoming rows.
  def coversTarget(plan: ClockedCdf.Plan, spark: SparkSession, meta: MvMetadata, predicate: String): Boolean =
    plan.isInstanceOf[Partitioned] && StatementClockProjection.coversTarget(spark, meta, predicate)

  def plan(spark: SparkSession, query: LogicalPlan, sources: Seq[String], now: Instant): Option[ClockedCdf.Plan] = Try {
    val root = InlineCTE(alwaysInline = true)(query)
    require(root.exists(_.isInstanceOf[Union]) && !root.exists(_.expressions.exists(SubqueryExpression.hasSubquery)))
    val sourceOf = WindowRefreshSources.resolve(spark, sources).get
    def trace(node: LogicalPlan, key: Expression, timed: Boolean): Seq[Arm] = {
      require(key.references.subsetOf(node.outputSet))
      val tick = timed || node.expressions.exists(_.exists(_.isInstanceOf[CurrentTimestamp]))
      node match {
        case n if sourceOf(n).isDefined =>
          if (tick) require(key.foldable && !key.exists(_.isInstanceOf[CurrentTimestamp]))
          else require(key.isInstanceOf[Attribute] || key.foldable)
          Seq(Arm(sourceOf(n).get, key, tick))
        case a: SubqueryAlias => trace(a.child, key, tick)
        case f: Filter        => trace(f.child, key, tick)
        case p: Project =>
          val mapping = AttributeMap(p.output.zip(p.projectList.map {
            case a: Alias => a.child
            case other    => other
          }))
          trace(p.child, key.transformUp { case a: Attribute => mapping(a) }, tick)
        case u: Union if !tick && !u.byName && !u.allowMissingCol =>
          u.children.flatMap { child =>
            val mapping = AttributeMap(u.output.zip(child.output))
            trace(child, key.transformUp { case a: Attribute => mapping(a) }, timed = false)
          }
        case other => throw new IllegalArgumentException(other.nodeName)
      }
    }
    val (column, arms) = root.output.iterator
      .filter { a =>
        a.dataType == StringType && CdfNetChangeGrouping.lossless(a.dataType) &&
        root.output.count(_.name.equalsIgnoreCase(a.name)) == 1
      }
      .flatMap { a =>
        Try {
          val lineage = trace(root, a, timed = false)
          require(lineage.exists(_.timed) && lineage.exists(_.key.references.nonEmpty))
          require(lineage.map(_.source).toSet == sources.toSet)
          a.name -> lineage
        }.toOption
      }
      .next()
    val fixed  = Literal.create(java.sql.Timestamp.from(now), TimestampType)
    val frozen = root.transformAllExpressions { case _: CurrentTimestamp => fixed }
    val rows   = FixedDurationAdd(StreamingDatasetAccess.ofRows(spark, frozen))
    Partitioned(rows.queryExecution.analyzed, column, arms)
  }.toOption

  private final case class Partitioned(frozen: LogicalPlan, column: String, arms: Seq[Arm]) extends ClockedCdf.Plan {
    val reason          = "clocked_union_partition"
    val refreshType     = RefreshTypeCode.GroupRecompute
    val refreshTypeName = "GROUP_RECOMPUTE"

    def changes(input: ClockedCdf.Inputs): Option[ClockedCdf.Update] = {
      val feeds = input.batches.map(b => b.baseTable -> b).toMap
      val keys = arms.filter(a => a.timed || feeds.contains(a.source)).map { arm =>
        val (key, rows) = arm.key match {
          case a: Attribute =>
            val feed  = input.read(feeds(arm.source)).drop("_change_type").queryExecution.analyzed
            val field = feed.output.filter(f => f.name == a.name && f.dataType == a.dataType)
            require(field.size == 1)
            field.head -> feed
          case e => e -> OneRowRelation()
        }
        Project(Seq(Alias(key, column)()), rows)
      }
      // One tag can represent millions of changed rows. Group by tag
      // before applying the driver's limit on collected keys.
      val affected     = StreamingDatasetAccess.ofRows(input.spark, Union(keys)).dropDuplicates(Seq(column))
      lazy val current = StreamingDatasetAccess.ofRows(
        input.spark,
        input.pinned.bind(input.spark, frozen, (_, _) => (), pinSmallInputs = true)
      )
      Some(
        ClockedCdf.Update(
          reason,
          () => input.replaceKeys(affected, _ => current)(staged => UnionRepairKeys.restrict(current, staged))
        )
      )
    }
  }
}
