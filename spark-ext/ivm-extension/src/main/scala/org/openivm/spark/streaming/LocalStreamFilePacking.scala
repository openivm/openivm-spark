package org.openivm.spark.streaming

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{ExplodeBase, SubqueryExpression}
import org.apache.spark.sql.delta.files.TahoeBatchFileIndex
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Generate, LogicalPlan, Project, Repartition, Union}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, InMemoryFileIndex, LogicalRelation}
import org.apache.spark.sql.execution.datasources.text.TextFileFormat
import org.openivm.spark.common.FeatureGate

/** The text source charges one open cost per file, often scheduling one
  * writer for each small file in a local micro-batch. Pack stateless
  * projections by actual bytes before their output fans out to other streams.
  * UNION ALL also preserves at least one output partition per branch, even
  * when the entire local Delta input is cheaper than opening another file.
  */
private[spark] final class LocalStreamFilePacking(session: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    if (
      !plan.isStreaming || !session.sparkContext.isLocal || !FeatureGate.enabled(session) ||
      !StreamingTableRegistry.ownsCurrentBatch(session.sparkContext)
    ) return plan
    val conf = session.sessionState.conf
    val unit = math.min(conf.filesMaxPartitionBytes, conf.filesOpenCostInBytes)
    if (unit <= 0L) return plan
    val writers = plan match {
      case u: Union =>
        val inputs = u.children.flatMap(branchBytes)
        if (inputs.length == u.children.length && inputs.forall(_ > 0L) && inputs.map(BigInt(_)).sum <= unit) 1L else 0L
      case _ =>
        source(plan, allowGenerate = false) match {
          case Some(h) if h.fileFormat.isInstanceOf[TextFileFormat] =>
            h.location match {
              case files: InMemoryFileIndex
                  if files.sizeInBytes > 0 && files.rootPaths.forall(_.toUri.getScheme == "file") =>
                val count = 1L + (files.sizeInBytes - 1L) / unit
                if (count < files.rootPaths.size) count else 0L
              case _ => 0L
            }
          case _ => 0L
        }
    }
    if (writers > 0 && writers < session.sparkContext.defaultParallelism)
      Repartition(writers.toInt, shuffle = false, plan)
    else plan
  }

  private def branchBytes(plan: LogicalPlan): Option[Long] =
    source(plan, allowGenerate = true).flatMap { h =>
      h.location match {
        case t: TahoeBatchFileIndex if t.deltaLog.dataPath.toUri.getScheme == "file" => Some(t.sizeInBytes)
        case _                                                                       => None
      }
    }

  private def source(plan: LogicalPlan, allowGenerate: Boolean): Option[HadoopFsRelation] = plan match {
    case op @ (_: Project | _: Filter)
        if op.expressions.forall(e => e.deterministic && !SubqueryExpression.hasSubquery(e)) =>
      source(op.children.head, allowGenerate)
    case g: Generate
        if allowGenerate && g.generator.isInstanceOf[ExplodeBase] &&
          g.generator.deterministic && !SubqueryExpression.hasSubquery(g.generator) =>
      source(g.child, allowGenerate = false)
    case l: LogicalRelation if l.isStreaming =>
      l.relation match {
        case h: HadoopFsRelation => Some(h)
        case _                   => None
      }
    case _ => None
  }
}
