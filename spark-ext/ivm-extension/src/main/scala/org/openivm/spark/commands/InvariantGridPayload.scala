package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{AttributeSet, Attribute, SubqueryExpression}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.plans.{Cross, Inner, LeftOuter}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.delta.files.TahoeFileIndex
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.functions.{count, lit, min, max}
import org.apache.spark.sql.types.TimestampType
import org.openivm.spark.common.CdfChangePropagation
import scala.util.Try

// A cumulative grid repeats a fact's label across a whole sequence. If
// only an unmodified, now-uniform timestamp differs, the old grid is still
// exact. Prove this over the complete replacement including duplicates.
private[commands] object InvariantGridPayload {
  private def projected(root: LogicalPlan, fact: LogicalRelation, value: Attribute): Boolean = {
    def has(n: LogicalPlan) = n.output.exists(a => a.exprId == value.exprId && a.name == value.name)
    def safe(n: LogicalPlan): Boolean = has(n) && ((n eq fact) || (n match {
      case p: Project =>
        p.projectList.forall {
          case a: Attribute if a.exprId == value.exprId => true
          case other                                    => !other.references.contains(value)
        } && safe(p.child)
      case g: Generate                => !g.generator.references.contains(value) && safe(g.child)
      case r: RepartitionByExpression => safe(r.child)
      case f: Filter                  => !f.condition.references.contains(value) && safe(f.child)
      case j: Join if j.condition.forall(c => !c.references.contains(value)) =>
        j.joinType match {
          case Inner | Cross => safe(j.left) || safe(j.right)
          case LeftOuter     => safe(j.left)
          case _             => false
        }
      case _ => false
    }))
    safe(root)
  }
  def carry(
      current: DataFrame,
      fact: DataFrame,
      log: DeltaLog,
      cdf: => DataFrame,
      previous: => DataFrame
  ): Option[DataFrame] = Try {
    val plan = current.queryExecution.optimizedPlan
    require(plan.deterministic && !plan.exists(_.expressions.exists(SubqueryExpression.hasSubquery)))
    def direct(n: LogicalRelation) = n.relation match {
      case h: HadoopFsRelation =>
        h.location match {
          case d: TahoeFileIndex => d.deltaLog.dataPath == log.dataPath
          case _                 => false
        }
      case _ => false
    }
    val leaves = plan.collect { case leaf: LogicalRelation if direct(leaf) => leaf }
    require(
      leaves.size == 1 && plan.output.map(_.name.toLowerCase(java.util.Locale.ROOT)).distinct.size == plan.output.size
    )
    val leaf       = leaves.head
    val candidates = leaf.output.filter(a => a.dataType == TimestampType && projected(plan, leaf, a))
    require(candidates.nonEmpty)
    val read = AttributeSet(plan.output ++ plan.collect { case n if n.children.nonEmpty => n.references.toSeq }.flatten)
    val names = leaf.output.filter(read.contains).map(_.name).toSet
    // Never leave out a dependency of a predicate, grouping, aggregate or derived value.
    require(names.subsetOf(fact.columns.toSet) && !names.exists(_.equalsIgnoreCase(CdfChangePropagation.SignColumn)))
    def column(df: DataFrame, name: String) = df.col("`" + name.replace("`", "``") + "`")
    val stats = candidates.flatMap { a =>
      val c = column(fact, a.name); Seq(count(c), min(c), max(c))
    }
    val data = fact.agg(count(lit(1)), stats: _*).head()
    val literals = candidates.zipWithIndex.collect {
      case (a, i)
          if data.getLong(0) > 0 && data.getLong(0) == data.getLong(1 + 3 * i) && data
            .get(2 + 3 * i) == data.get(3 + 3 * i) =>
        a.name -> data.get(2 + 3 * i)
    }.toMap
    require(literals.nonEmpty)
    val signed = cdf.withColumn(CdfChangePropagation.SignColumn, NetProjection.changeWeight)
    require(CdfNetChangeGrouping.projectionUnchanged(signed, names -- literals.keySet))
    val old = previous
    require(old.columns.toSet == plan.output.map(_.name).toSet)
    val cols = old.columns.toSeq.map(name => literals.get(name).fold(column(old, name))(v => lit(v).as(name)))
    old.select(cols: _*)
  }.toOption
}
