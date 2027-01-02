package org.apache.spark.sql.execution.window

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.physical.{Distribution, Partitioning}
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}

/** Evaluate Spark's window frames over a replayable, bounded partition of sorted rows. During keyed repair the next
  * window (or the Delta write) can consume rows while this operator still has its entire owner open.
  */
case class RepairWindowExec(
    windowExpression: Seq[NamedExpression],
    partitionSpec: Seq[Expression],
    orderSpec: Seq[SortOrder],
    child: SparkPlan
)(override val requiredChildDistribution: Seq[Distribution])
    extends RepairWindowCompat {
  // Keep the native distribution on plan copies, but not in equality: Spark does not canonicalize
  // the expression IDs inside Distribution, and partitionSpec already identifies the keys.
  override protected def otherCopyArgs: Seq[AnyRef] = Seq(requiredChildDistribution)
  override def output: Seq[Attribute]               = child.output ++ windowExpression.map(_.toAttribute)
  override def outputOrdering: Seq[SortOrder]       = child.outputOrdering
  override def outputPartitioning: Partitioning     = child.outputPartitioning
  override def requiredChildOrdering: Seq[Seq[SortOrder]] =
    Seq(partitionSpec.map(SortOrder(_, Ascending)) ++ orderSpec)

  override lazy val metrics: Map[String, SQLMetric] = Map(
    "spillSize" -> SQLMetrics.createSizeMetric(sparkContext, "window bytes spilled")
  )
  override protected def withNewChildInternal(newChild: SparkPlan): RepairWindowExec =
    copy(child = newChild)(requiredChildDistribution)

  override protected def doExecute(): RDD[InternalRow] = {
    val pairs      = windowFrameExpressionFactoryPairs
    val exprs      = pairs.flatMap(_._1)
    val factories  = pairs.map(_._2)
    val attributes = child.output
    val same       = samePartition
    val rows       = conf.windowExecBufferInMemoryThreshold.min(conf.windowExecBufferSpillThreshold)
    val bytes      = maxBufferBytes
    val spill      = longMetric("spillSize")
    child.execute().mapPartitions { input =>
      val source = input.map(_.asInstanceOf[UnsafeRow]).buffered
      val store  = new RepairRowStore(attributes.size, rows, bytes, spill)
      val key    = UnsafeProjection.create(partitionSpec, attributes)
      val result = createResultProjection(exprs)
      val values = new SpecificInternalRow(exprs.map(_.dataType))
      val frames = factories.map(_(values)).toArray
      val joined = new JoinedRow
      new Iterator[InternalRow] {
        private var current = Iterator.empty: Iterator[UnsafeRow]
        private var pos     = 0
        override def hasNext: Boolean = {
          val available = current.hasNext || source.hasNext
          if (!available && !store.isEmpty) {
            current = Iterator.empty
            store.clear()
          }
          available
        }
        override def next(): InternalRow = {
          if (!current.hasNext) {
            store.clear()
            val owner = key(source.head).copy()
            do store.add(source.next()) while (source.hasNext && same(owner, key(source.head)))
            frames.foreach(_.prepare(store))
            current = store.generateIterator()
            pos = 0
          }
          val row = current.next()
          frames.foreach(_.write(pos, row))
          pos += 1
          result(joined(row, values))
        }
      }
    }
  }
}

private[window] object RepairWindowExec {
  val MaxBufferBytes: Long = 1024L * 1024L
}
