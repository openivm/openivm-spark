package org.openivm.spark.optimizer

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  CreateNamedStruct,
  ExprId,
  Expression,
  ExpressionSet,
  RowNumber,
  WindowExpression
}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Filter,
  GlobalLimit,
  LogicalPlan,
  Project,
  Tail,
  Window,
  WindowGroupLimit
}
import org.apache.spark.sql.catalyst.plans.physical.RangePartitioning
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.adaptive.LogicalQueryStage
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.types._
import org.openivm.spark.analyzer.{SparkStrategyCompat, WindowHintCompat}
import org.openivm.spark.common.FeatureGate
import org.openivm.spark.executor.DistributedRowNumberExec

import scala.collection.mutable

/** Plans a ROW_NUMBER over no PARTITION BY as [[DistributedRowNumberExec]] instead of Spark's window operator, which
  * sorts and numbers every row of such a window in one task (#556).
  *
  * It covers every query the session plans, so CREATE, each recompute and each repair that numbers all rows of a view
  * this way gets it. It applies only where rows that tie on the ORDER BY are identical in every column of the window's
  * input, such as under the `ROW_NUMBER() OVER (ORDER BY ..., STRUCT(*))` a STRICT surrogate key carries: any two
  * numberings of such rows then differ only in which of two identical rows gets which number, so both return the same
  * rows.
  */
final class DistributedRowNumber(session: SparkSession) extends SparkStrategyCompat {

  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case window: Window if enabled && DistributedRowNumber.applies(window) =>
      // Its own range shuffle runs the input once, so the counting and the numbering pass read the same rows.
      val partitioning = RangePartitioning(window.orderSpec, session.sessionState.conf.numShufflePartitions)
      val input        = ShuffleExchangeExec(partitioning, planLater(window.child))
      DistributedRowNumberExec(window.windowExpressions, window.orderSpec, input) :: Nil
    case _ => Nil
  }

  private def enabled: Boolean = FeatureGate.enabled(session) && FeatureGate.distributedRowNumberEnabled(session)
}

private[spark] object DistributedRowNumber {

  /** Whether `window` only numbers rows over no PARTITION BY, by an ORDER BY that ties only identical rows. */
  def applies(window: Window): Boolean =
    window.partitionSpec.isEmpty && window.orderSpec.nonEmpty && window.windowExpressions.nonEmpty &&
      window.windowExpressions.forall {
        case Alias(WindowExpression(_: RowNumber, spec), _) => spec.partitionSpec.isEmpty
        case _                                              => false
      } && !WindowHintCompat.hinted(window) && !window.isStreaming && window.orderSpec.forall(_.deterministic) && {
        // Adaptive execution replans a window over the stages its input already ran, which keep the plans they ran.
        val input = window.child.transformDown { case stage: LogicalQueryStage => ran(stage) }
        !bounded(input) && input.deterministic && total(window, input)
      }

  private def ran(plan: LogicalPlan): LogicalPlan = plan match {
    case stage: LogicalQueryStage => ran(stage.logicalPlan)
    case other                    => other
  }

  /** An input Spark already reduces to one partition of a bounded number of rows, which one task numbers best. */
  private def bounded(plan: LogicalPlan): Boolean = plan match {
    case project: Project         => bounded(project.child)
    case filter: Filter           => bounded(filter.child)
    case _: GlobalLimit | _: Tail => true
    case limit: WindowGroupLimit  => limit.partitionSpec.isEmpty
    case aggregate: Aggregate     => aggregate.groupingExpressions.isEmpty
    case other                    => other.maxRows.exists(_ <= 1L)
  }

  /** Whether rows of `input` that tie on the window's ORDER BY are identical in every column.
    *
    * A sort key pins its value in tied rows: a struct key each of its fields, and a key the input computes what computes
    * it, such as the fields of an extracted `STRUCT(*)`. Spark ties values it compares as equal, which are identical
    * only for types such as integers, decimals, dates and binary-collated strings: a tie can pair `0.0` with `-0.0`. A
    * column is identical in tied rows when it is pinned and of such a type, or computed deterministically from identical
    * columns. Rows also never tie when they tie on a unique key Spark proves for the input.
    */
  private def total(window: Window, input: LogicalPlan): Boolean = {
    val defined = definitions(input)
    val pinned  = mutable.HashSet.empty[ExprId]
    val values  = mutable.ArrayBuffer.empty[Expression]
    def pin(e: Expression): Unit = e match {
      case a: Attribute              => if (pinned.add(a.exprId)) defined.get(a.exprId).foreach(pin)
      case struct: CreateNamedStruct => struct.valExprs.foreach(pin)
      case other                     => values += other
    }
    window.orderSpec.foreach(order => pin(order.child))
    val computed = ExpressionSet(values.toSeq)
    val memo     = mutable.HashMap.empty[ExprId, Boolean]
    def identical(a: Attribute): Boolean =
      pinned.contains(a.exprId) && exact(a.dataType) || memo.getOrElse(
        a.exprId, {
          val same = defined.get(a.exprId).exists(derived)
          memo(a.exprId) = same
          same
        }
      )
    def derived(e: Expression): Boolean =
      computed.contains(e) && exact(e.dataType) || e.deterministic && e.references.forall(identical)
    // A unique key only needs tied rows to compare equal on it, as Spark groups them.
    def equal(e: Expression): Boolean = e match {
      case a: Attribute => pinned.contains(a.exprId) || identical(a)
      case other        => computed.contains(other) || derived(other)
    }
    input.output.forall(identical) || input.distinctKeys.exists(_.forall(equal))
  }

  /** Types whose values Spark compares as equal only when they are identical. */
  private def exact(dataType: DataType): Boolean = dataType match {
    case BooleanType | ByteType | ShortType | IntegerType | LongType | DateType | TimestampType => true
    case TimestampNTZType | BinaryType | NullType                                               => true
    case _: DecimalType | _: DayTimeIntervalType | _: YearMonthIntervalType                     => true
    case array: ArrayType   => exact(array.elementType)
    case struct: StructType => struct.fields.forall(field => exact(field.dataType))
    case other              => other == StringType
  }

  /** The columns that the projections between the window and the operator below compute, by ID. */
  private def definitions(plan: LogicalPlan): Map[ExprId, Expression] = plan match {
    case project: Project =>
      definitions(project.child) ++ project.projectList.collect { case a: Alias => a.exprId -> a.child }
    case filter: Filter => definitions(filter.child)
    case _              => Map.empty
  }
}
