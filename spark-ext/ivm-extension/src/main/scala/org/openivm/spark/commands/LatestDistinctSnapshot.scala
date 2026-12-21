package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Attribute, EqualTo}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Max}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  Filter,
  Join,
  LogicalPlan,
  Project,
  SubqueryAlias
}
import org.apache.spark.sql.functions.{col, lit, max, min}
import org.apache.spark.sql.types.DecimalType
import org.openivm.spark.common.RefreshTypeCode

import java.time.Instant
import scala.util.Try

/** DISTINCT projection of all rows tied at the maximum sequence within the
  * maximum partition. Both maxima must be over the same unfiltered relation.
  */
private[commands] object LatestDistinctSnapshot {
  import ClockedCdf.{Inputs, Plan, Update}
  import DistinctPresence.{quote, SignColumn}

  @scala.annotation.tailrec
  private def base(plan: LogicalPlan): LogicalPlan = plan match {
    case a: SubqueryAlias => base(a.child)
    case p                => p
  }

  private def maximum(a: Aggregate): Option[Attribute] =
    a.aggregateExpressions.lastOption
      .collect {
        case Alias(agg: AggregateExpression, _) if agg.mode == Complete && !agg.isDistinct && agg.filter.isEmpty =>
          agg.aggregateFunction
      }
      .collect { case Max(key: Attribute) if CdfNetChangeGrouping.lossless(key.dataType) => key }

  def plan(spark: SparkSession, query: LogicalPlan, sources: Seq[String]): Option[Plan] = {
    if (sources.size != 1 || !query.exists(_.isInstanceOf[Distinct]) || !query.exists(_.isInstanceOf[Aggregate]))
      return None
    Try {
      val source   = sources.head
      val sourceOf = WindowRefreshSources.resolve(spark, sources).get
      val root     = InlineCTE(alwaysInline = true)(query)
      val (columns, predicate, outer) = root match {
        case Distinct(Project(fields, Filter(condition, join: Join))) => (fields, condition, join)
        case _ => throw new IllegalArgumentException("expected a DISTINCT snapshot projection")
      }
      val grouped = base(outer.right).asInstanceOf[Aggregate]
      val inner   = grouped.child.asInstanceOf[Join]
      val scalar  = base(inner.right).asInstanceOf[Aggregate]
      require(outer.joinType == Inner && inner.joinType == Inner)
      require(Seq(outer.left, inner.left, scalar.child).forall(node => sourceOf(node).contains(source)))
      require(scalar.groupingExpressions.isEmpty && scalar.output.size == 1)
      val major = maximum(scalar).get
      val minor = maximum(grouped).get
      require(grouped.groupingExpressions.size == 1 && grouped.output.size == 2)
      require(major.name != minor.name)
      val group = grouped.groupingExpressions.head.asInstanceOf[Attribute]
      require(group.name == major.name && group.semanticEquals(grouped.aggregateExpressions.head))
      require(inner.left.outputSet.contains(group) && inner.left.outputSet.contains(minor))
      require(inner.condition.exists(_.semanticEquals(EqualTo(group, scalar.output.head))))
      def left(k: Attribute): Attribute = outer.left.output.find(_.name == k.name).get
      val joinKeys = And(EqualTo(left(major), grouped.output.head), EqualTo(left(minor), grouped.output.last))
      require(outer.condition.exists(_.semanticEquals(joinKeys)))
      require(
        (columns :+ predicate).forall(e =>
          e.references.subsetOf(outer.left.outputSet) && AppendOnlyProjection.rowLocal(e)
        )
      )
      require(root.output.forall(a => CdfNetChangeGrouping.lossless(a.dataType)))
      val names = root.output.map(_.name.toLowerCase(java.util.Locale.ROOT))
      require(names.distinct == names && !names.exists(_.startsWith("openivm_")))
      Snapshot(root, source, Project(columns, Filter(predicate, outer.left)), outer.left, major.name, minor.name)
    }.toOption
  }

  private final case class Snapshot(
      frozen: LogicalPlan,
      source: String,
      projection: LogicalPlan,
      raw: LogicalPlan,
      partition: String,
      sequence: String
  ) extends Plan {
    val reason                                         = "latest_distinct_snapshot_cdf"
    val refreshType                                    = RefreshTypeCode.GroupRecompute
    val refreshTypeName                                = "GROUP_RECOMPUTE"
    override def unchanged(previous: Instant): Boolean = true
    override def beforeImagePlans: Seq[LogicalPlan]    = Seq(raw)

    def changes(input: Inputs): Option[Update] = {
      require(input.batches.size == 1)
      val feed    = input.read(input.batches.head)
      val current = input.pinned.initialRows(input.spark, raw)
      val part    = col(quote(partition))
      val seq     = col(quote(sequence))
      def winner(rows: DataFrame): Option[Row] =
        rows.where(part.isNotNull).select(part, seq).orderBy(part.desc, seq.desc).take(1).headOption
      def visible(rows: DataFrame, key: Option[Row]): DataFrame = {
        val atKey = key match {
          // The original equality join never matches NULL, even if MAX(sequence) was NULL.
          case Some(row) if !row.isNullAt(1) => rows.filter(part === lit(row(0)) && seq === lit(row(1)))
          case _                             => rows.limit(0)
        }
        AppendOnlyProjection.projectCdfAppends(input.spark, projection, source, atKey).get.distinct()
      }
      def applyDelta(old: DataFrame, next: DataFrame): Unit = {
        def signed(rows: DataFrame, sign: Int): DataFrame =
          rows.withColumn(SignColumn, lit(sign).cast(DecimalType(38, 0)))
        val changes = signed(old, -1).union(signed(next, 1))
        NetProjection.write(
          NetProjection.consolidated(changes),
          input.target,
          input.meta.location,
          input.meta.lastVersion
        )((_, _) => None)
      }
      Some(
        Update(
          "latest_distinct_snapshot",
          () => {
            val range = feed.agg(min(part), max(part)).head()
            // A partition above all CDF images cannot have changed. Otherwise bound
            // both probes at the oldest changed partition, including invalid rows.
            if (!range.isNullAt(0) && current.where(part > lit(range(1))).isEmpty) {
              val touched = part >= lit(range(0))
              val old     = winner(input.before.initialRows(input.spark, raw).where(touched))
              val next    = winner(current.where(touched))
              lazy val stored =
                input.spark.read.format("delta").option("versionAsOf", input.meta.lastVersion).load(input.meta.location)
              if (old != next) {
                // When the last winning row disappears, look up its predecessor.
                val now = next.orElse(winner(current.where(!touched)))
                applyDelta(stored, visible(current, now))
              } else if (old.nonEmpty) {
                val changed = visible(feed, next)
                // Both sides use the same SELECT. Give the change keys fresh expression IDs.
                val keys = changed.select(changed.columns.toSeq.map(name => col(quote(name)).as(name)): _*).persist()
                try {
                  if (!keys.isEmpty)
                    applyDelta(
                      UnionRepairKeys.restrict(stored, keys),
                      UnionRepairKeys.restrict(visible(current, next), keys)
                    )
                } finally keys.unpersist()
              }
            }
          }
        )
      )
    }
  }
}
