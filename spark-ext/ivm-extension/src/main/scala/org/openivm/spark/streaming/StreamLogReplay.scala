package org.openivm.spark.streaming

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{Attribute, Coalesce}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Repartition, RepartitionByExpression, Sort}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.delta.DeltaLogFileIndex
import org.apache.spark.sql.delta.util.FileNames
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.openivm.spark.common.FeatureGate

/** On a local streaming append, a few JSON commits can launch dozens of empty
  * replay tasks. Keep Delta's shuffle by file path and combine the buckets
  * before the version sort. All actions for a file still reach one reader in
  * version order. Delta still builds and verifies the entire snapshot.
  */
private[spark] object StreamLogReplay {
  private val activeLog = new ThreadLocal[Path]

  def duringAppend[A](target: Path)(body: => A): A = {
    val prior = activeLog.get()
    activeLog.set(new Path(target, "_delta_log"))
    try body
    finally if (prior == null) activeLog.remove() else activeLog.set(prior)
  }

  private def smallCommits(plan: LogicalPlan, log: Path, limit: Long): Boolean =
    plan.collectLeaves() match {
      case Seq(leaf: LogicalRelation) =>
        leaf.relation match {
          case h: HadoopFsRelation =>
            h.location match {
              case index: DeltaLogFileIndex =>
                index.sizeInBytes > 0L && index.sizeInBytes <= limit &&
                index.files.forall(f => f.getPath.getParent == log && FileNames.isDeltaFile(f.getPath))
              case _ => false
            }
          case _ => false
        }
      case _ => false
    }

  private def replay(sort: Sort, r: RepartitionByExpression): Boolean =
    (sort.order.map(_.child), r.partitionExpressions) match {
      case (Seq(version: Attribute), Seq(Coalesce(Seq(add: Attribute, remove: Attribute)))) =>
        !sort.global && r.numPartitions > 1 && version.name == "version" && add.name == "add_path_canonical" && remove.name == "remove_path_canonical"
      case _ => false
    }
}

private[spark] final class StreamLogReplay(spark: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan = {
    val log = StreamLogReplay.activeLog.get()
    if (log == null || !spark.sparkContext.isLocal || !FeatureGate.enabled(spark)) return plan
    val conf  = spark.sessionState.conf
    val limit = math.min(conf.filesOpenCostInBytes, conf.filesMaxPartitionBytes)
    plan.transformDown { case s: Sort =>
      s.child match {
        case r: RepartitionByExpression
            if StreamLogReplay.replay(s, r) && StreamLogReplay.smallCommits(r.child, log, limit) =>
          s.copy(child = Repartition(1, shuffle = false, r))
        case _ => s
      }
    }
  }
}
