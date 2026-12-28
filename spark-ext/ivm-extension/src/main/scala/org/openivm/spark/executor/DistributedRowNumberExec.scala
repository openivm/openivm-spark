package org.openivm.spark.executor

import org.apache.spark.TaskContext
import org.apache.spark.openivm.OpenIvmTaskMemory
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  AttributeSeq,
  BindReferences,
  Expression,
  JoinedRow,
  NamedExpression,
  RowNumber,
  RowOrdering,
  SortOrder,
  SortPrefix,
  SpecificInternalRow,
  UnsafeProjection,
  UnsafeRow,
  WindowExpression
}
import org.apache.spark.sql.catalyst.plans.physical.{Distribution, OrderedDistribution, Partitioning}
import org.apache.spark.sql.execution.{
  ColumnarToRowTransition,
  SortPrefixUtils,
  SparkPlan,
  UnaryExecNode,
  UnsafeExternalRowSorter
}
import org.apache.spark.sql.execution.adaptive.{AQEShuffleReadExec, ShuffleQueryStageExec}
import org.apache.spark.sql.execution.exchange.{ReusedExchangeExec, ShuffleExchangeLike}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.types.{IntegerType, StructType}
import org.apache.spark.storage.StorageLevel

import java.util.concurrent.TimeUnit.NANOSECONDS

/** A ROW_NUMBER over no PARTITION BY, numbered in every partition of a range-partitioned sort instead of in one task.
  *
  * Spark's window operator moves every row of such a window to one partition and numbers them in one task. This
  * operator asks for its ORDER BY as its input's distribution instead, so the rows arrive range-partitioned by it: each
  * partition's rows sort no later than the rows of every partition after it, which a global ORDER BY relies on too. A
  * first pass counts the rows of each partition but the last, as `RDD.zipWithIndex` does. Each partition then sorts its
  * rows by the ORDER BY and numbers them on from the rows of the partitions before it, so the numbers are those of one
  * sort of all rows. Both passes read the same shuffle files, or the input kept from one read of it. A partition whose
  * rows changed between the passes fails rather than return wrong numbers.
  * [[org.openivm.spark.optimizer.DistributedRowNumber]] plans it only for an ORDER BY that ties only rows identical in
  * every column, where every such numbering returns the same rows.
  */
case class DistributedRowNumberExec(
    windowExpressions: Seq[NamedExpression],
    orderSpec: Seq[SortOrder],
    child: SparkPlan
) extends UnaryExecNode {

  override def nodeName: String = DistributedRowNumberExec.NodeName

  override def output: Seq[Attribute] = child.output ++ windowExpressions.map(_.toAttribute)

  override def requiredChildDistribution: Seq[Distribution] = OrderedDistribution(orderSpec) :: Nil

  override def outputPartitioning: Partitioning = child.outputPartitioning

  override def outputOrdering: Seq[SortOrder] = orderSpec

  override lazy val metrics: Map[String, SQLMetric] = Map(
    "numOutputRows" -> SQLMetrics.createMetric(sparkContext, "number of output rows"),
    "sortTime"      -> SQLMetrics.createTimingMetric(sparkContext, "sort time"),
    "peakMemory"    -> SQLMetrics.createSizeMetric(sparkContext, "peak memory"),
    "spillSize"     -> SQLMetrics.createSizeMetric(sparkContext, "spill size")
  )

  override protected def withNewChildInternal(newChild: SparkPlan): DistributedRowNumberExec = copy(child = newChild)

  @transient private var cached: Option[RDD[InternalRow]] = None

  override def cleanupResources(): Unit = {
    try {
      cached.foreach(_.unpersist(blocking = false))
      cached = None
    } finally super.cleanupResources()
  }

  override protected def doExecute(): RDD[InternalRow] = {
    val produced = child.execute()
    val last     = produced.getNumPartitions - 1
    // Both passes must read the same rows. The planner gives this operator its own shuffle, whose files hold them;
    // any other input is read once and kept.
    val input =
      if (last <= 0 || DistributedRowNumberExec.replayable(child)) produced
      else {
        val saved = produced.map(_.copy()).persist(StorageLevel.MEMORY_AND_DISK_SER)
        cached = Some(saved)
        saved
      }
    val counts =
      if (last <= 0) Array.empty[Long]
      else
        sparkContext.runJob(input, (rows: Iterator[InternalRow]) => DistributedRowNumberExec.count(rows), 0 until last)
    val starts = counts.scanLeft(0L)(_ + _)
    val numbering = DistributedRowNumberExec.Numbering(
      orderSpec,
      child.output,
      child.schema,
      output,
      DistributedRowNumberExec.steps(windowExpressions),
      conf.enableRadixSort,
      DistributedRowNumberExec.Metrics(
        longMetric("numOutputRows"),
        longMetric("sortTime"),
        longMetric("peakMemory"),
        longMetric("spillSize")
      )
    )
    input.mapPartitionsWithIndex(
      (index, rows) => numbering.number(index, rows, starts(index), if (index < counts.length) counts(index) else -1L),
      preservesPartitioning = true
    )
  }
}

object DistributedRowNumberExec {

  /** The operator's name in plans and in the Spark UI. */
  val NodeName = "DistributedRowNumber"

  /** Whether reading `plan` again returns each partition's rows again: it reads a shuffle's files. */
  private def replayable(plan: SparkPlan): Boolean = plan match {
    case _: ShuffleExchangeLike | _: ShuffleQueryStageExec | _: AQEShuffleReadExec => true
    case reused: ReusedExchangeExec                                                => replayable(reused.child)
    case transition: ColumnarToRowTransition                                       => replayable(transition.child)
    case _                                                                         => false
  }

  private def count(rows: Iterator[InternalRow]): Long = {
    var n = 0L
    while (rows.hasNext) {
      rows.next()
      n += 1L
    }
    n
  }

  /** Each ROW_NUMBER's own step to the next number, bound to the number before it. Each adds as the session that
    * analyzed it does, so past `Int.MaxValue` rows the numbers fail or wrap as Spark's window operator's do.
    */
  private def steps(windowExpressions: Seq[NamedExpression]): Seq[Expression] = windowExpressions.map {
    case Alias(WindowExpression(number: RowNumber, _), _) =>
      BindReferences.bindReference(number.updateExpressions.head, new AttributeSeq(number.aggBufferAttributes))
    case other => throw new IllegalArgumentException(s"Not a ROW_NUMBER: $other")
  }

  private final case class Metrics(rows: SQLMetric, sortTime: SQLMetric, peakMemory: SQLMetric, spillSize: SQLMetric)

  /** Sorts one partition as `SortExec` does and numbers its rows on from `start`, the rows of the partitions before it.
    * `expected` is the count the first pass took of the partition, or -1 for the last partition, which it doesn't
    * count. A partition whose rows changed between the passes fails its task rather than return wrong numbers.
    */
  private final case class Numbering(
      order: Seq[SortOrder],
      input: Seq[Attribute],
      schema: StructType,
      output: Seq[Attribute],
      steps: Seq[Expression],
      radixSort: Boolean,
      metrics: Metrics
  ) {

    def number(partitionIndex: Int, rows: Iterator[InternalRow], start: Long, expected: Long): Iterator[InternalRow] = {
      val sorter  = createSorter()
      val task    = TaskContext.get().taskMetrics()
      val spilled = task.memoryBytesSpilled
      val sorted  = sorter.sort(rows.asInstanceOf[Iterator[UnsafeRow]])
      metrics.sortTime += NANOSECONDS.toMillis(sorter.getSortTimeNanos)
      metrics.peakMemory += sorter.getPeakMemoryUsage
      metrics.spillSize += task.memoryBytesSpilled - spilled
      OpenIvmTaskMemory.recordPeak(sorter.getPeakMemoryUsage)

      val columns = steps.size
      val numbers = new SpecificInternalRow(Seq.fill(columns)(IntegerType))
      val joined  = new JoinedRow
      val project = UnsafeProjection.create(output, output)
      new Iterator[InternalRow] {
        private var numbered   = 0L
        private var overflowed = false

        override def hasNext: Boolean = sorted.hasNext || {
          if (expected >= 0L && numbered != expected)
            throw new IllegalStateException(
              s"Partition $partitionIndex of a distributed ROW_NUMBER held $numbered rows, but the pass that counted " +
                s"them saw $expected: its input changed between the two passes."
            )
          false
        }

        override def next(): InternalRow = {
          val row = sorted.next()
          numbered += 1L
          val number = start + numbered
          if (number > Int.MaxValue && !overflowed) {
            steps.foreach(_.eval(InternalRow(Int.MaxValue)))
            overflowed = true
          }
          var i = 0
          while (i < columns) {
            numbers.setInt(i, number.toInt)
            i += 1
          }
          metrics.rows += 1L
          project(joined(row, numbers))
        }
      }
    }

    private def createSorter(): UnsafeExternalRowSorter = {
      val ordering   = RowOrdering.create(order, input)
      val head       = BindReferences.bindReference(order.head, new AttributeSeq(input))
      val comparator = SortPrefixUtils.getPrefixComparator(head)
      val radix      = radixSort && order.length == 1 && SortPrefixUtils.canSortFullyWithPrefix(head)
      val prefix     = SortPrefix(head)
      val projection = UnsafeProjection.create(Seq(prefix))
      val computer = new UnsafeExternalRowSorter.PrefixComputer {
        private val result = new UnsafeExternalRowSorter.PrefixComputer.Prefix
        override def computePrefix(row: InternalRow): UnsafeExternalRowSorter.PrefixComputer.Prefix = {
          val value = projection.apply(row)
          result.isNull = value.isNullAt(0)
          result.value = if (result.isNull) prefix.nullValue else value.getLong(0)
          result
        }
      }
      UnsafeExternalRowSorter.create(schema, ordering, comparator, computer, OpenIvmTaskMemory.pageSizeBytes, radix)
    }
  }
}
