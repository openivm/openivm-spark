package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{
  Attribute,
  EqualNullSafe,
  EqualTo,
  PredicateHelper,
  SubqueryExpression
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.delta.files.{TahoeBatchFileIndex, TahoeLogFileIndex}
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}

import scala.util.control.NonFatal

/** Keep small, shuffled MV writes from creating a file per reducer. Budget
  * the final writers using the cost Spark assigns to opening one file.
  * Leave the exchanges, state partitions and Delta partition columns alone.
  */
private[commands] object CompactCdfWrite extends PredicateHelper {
  def apply(rows: DataFrame)(observe: Int => Unit): DataFrame = try {
    val spark = rows.sparkSession
    val conf  = spark.sessionState.conf
    val cost  = conf.filesOpenCostInBytes
    val plan  = rows.queryExecution.analyzed
    if (
      !spark.sparkContext.isLocal || conf.numShufflePartitions <= 1 || cost <= 0 ||
      !plan.exists {
        case a: Aggregate => a.groupingExpressions.nonEmpty
        case w: Window    => w.partitionSpec.nonEmpty
        case _            => false
      }
    ) return rows
    val root = InlineCTE(alwaysInline = true)(plan)
    if (root.exists(n => !bounded(n))) return rows
    val bytes = root.collectLeaves().foldLeft(BigInt(0)) { (sum, leaf) =>
      sum + sourceBytes(leaf).filter(_ >= 0L).getOrElse(return rows)
    }
    val writers = ((bytes + cost - 1) / cost).max(1)
    if (writers >= conf.numShufflePartitions || bytes > conf.filesMaxPartitionBytes) rows
    else {
      observe(writers.toInt)
      rows.coalesce(writers.toInt)
    }
  } catch { case NonFatal(_) => rows }

  private def sourceBytes(leaf: LogicalPlan): Option[Long] = leaf match {
    case r: LogicalRelation if !r.isStreaming =>
      r.relation match {
        case fs: HadoopFsRelation =>
          fs.location match {
            case t: TahoeLogFileIndex   => t.getSnapshot.checksumOpt.map(_.tableSizeBytes)
            case t: TahoeBatchFileIndex => Some(t.sizeInBytes)
            case _                      => None
          }
        case _ => None
      }
    case _ => None
  }

  private def bounded(n: LogicalPlan): Boolean = n match {
    case _: Project | _: Filter | _: Window | _: Aggregate | _: SubqueryAlias | _: Union | _: LogicalRelation =>
      n.expressions.forall(e => e.deterministic && !SubqueryExpression.hasSubquery(e))
    // Only join two ranked sides on all of their partition keys. General
    // many-to-many joins can expand even when both inputs are tiny.
    case j: Join =>
      val pairs = j.condition.toSeq.flatMap(splitConjunctivePredicates).collect {
        case EqualTo(a: Attribute, b: Attribute)       => a -> b
        case EqualNullSafe(a: Attribute, b: Attribute) => a -> b
      }
      val keys = pairs.flatMap { case (a, b) =>
        if (
          (j.left.outputSet.contains(a) && j.right.outputSet.contains(b)) ||
          (j.left.outputSet.contains(b) && j.right.outputSet.contains(a))
        ) Seq(a, b)
        else Nil
      }
      keys.nonEmpty && WindowRankOne.uniqueOn(j.left, keys) && WindowRankOne.uniqueOn(j.right, keys)
    case _ => false
  }
}
