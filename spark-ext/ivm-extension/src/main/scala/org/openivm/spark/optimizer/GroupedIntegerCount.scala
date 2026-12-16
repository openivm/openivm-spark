package org.openivm.spark.optimizer

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{
  AggregateExpression,
  BitOrAgg,
  Complete,
  Count,
  CountIf,
  Sum
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  GlobalLimit,
  LocalLimit,
  LogicalPlan,
  Project,
  Sample,
  SubqueryAlias,
  Window
}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{IntegerType, LongType}
import org.openivm.spark.commands.CdfNetChangeGrouping

import scala.util.Try

/** A grouped count followed by a coarser rollup only needs to know
  * how many different integers occurred per remaining key. A word of
  * presence bits replaces up to 64 separate hash entries and shuffle rows.
  */
private[spark] object GroupedIntegerCount {
  def apply(frame: DataFrame): DataFrame = {
    val plan = frame.queryExecution.analyzed
    if (
      !plan.exists {
        case a: Aggregate =>
          a.groupingExpressions.exists(_.dataType == IntegerType) && a.aggregateExpressions.exists(countAll)
        case _ => false
      }
    ) return frame
    Try {
      val inlined = InlineCTE()(plan)
      if (!safeConsumers(inlined)) frame
      else {
        val updated = inlined.transformUp { case a: Aggregate => rewrite(a).getOrElse(a) }
        if (updated eq inlined) frame
        else {
          val result = StreamingDatasetAccess.ofRows(frame.sparkSession, updated)
          if (result.schema == frame.schema) result else frame
        }
      }
    }.getOrElse(frame)
  }

  private def safeConsumers(plan: LogicalPlan): Boolean = !plan.exists {
    case _: Window | _: GlobalLimit | _: LocalLimit | _: Sample => true
    case node =>
      node.subqueries.nonEmpty || node.expressions.exists(expr =>
        !expr.deterministic || expr.exists {
          case a: AggregateExpression =>
            a.aggregateFunction match {
              case _: Count | _: CountIf => false
              case _: Sum                => a.dataType != LongType
              case _                     => true
            }
          case _ => false
        }
      )
  }

  private def strip(e: Expression): Expression = e match { case a: Alias => a.child; case _ => e }
  private def countAll(e: Expression): Boolean = strip(e) match {
    case AggregateExpression(Count(Seq(l: Literal)), Complete, false, None, _) => l.value != null
    case _                                                                     => false
  }
  private def sum(e: Expression): Option[Expression] = strip(e) match {
    case AggregateExpression(s: Sum, Complete, false, None, _) if s.dataType == LongType => Some(s.child)
    case _                                                                               => None
  }
  private def binary(e: Expression): Boolean = e match {
    case Literal(v: Int, IntegerType) => v == 0 || v == 1
    case Literal(v: Long, LongType)   => v == 0L || v == 1L
    case _                            => false
  }
  private def additive(e: Expression): Boolean = countAll(e) || sum(e).exists {
    case CaseWhen(Seq((_, yes)), Some(no)) => binary(yes) && binary(no)
    case _                                 => false
  }
  private def unwrap(p: LogicalPlan): LogicalPlan = p match {
    case s: SubqueryAlias => unwrap(s.child)
    // Spark assigns fresh expression IDs when it inlines a CTE. Follow only
    // an exact, ordered projection of the inner aggregate's output.
    case Project(fields, child) =>
      unwrap(child) match {
        case a: Aggregate
            if fields.size == a.output.size &&
              fields.zip(a.output).forall { case (f, source) => strip(f).semanticEquals(source) } =>
          a.copy(aggregateExpressions = a.aggregateExpressions.zip(fields).map { case (e, f) =>
            Alias(strip(e), f.name)(exprId = f.exprId, qualifier = f.qualifier, explicitMetadata = Some(f.metadata))
          })
        case _ => p
      }
    case _ => p
  }

  private def rewrite(outer: Aggregate): Option[Aggregate] = {
    val inner = unwrap(outer.child) match {
      case a: Aggregate => a
      case _            => return None
    }
    val keys = inner.groupingExpressions.collect { case a: Attribute if CdfNetChangeGrouping.lossless(a.dataType) => a }
    if (keys.size != inner.groupingExpressions.size || keys.isEmpty || outer.groupingExpressions.isEmpty) return None
    val fields    = inner.aggregateExpressions.zip(inner.output)
    val forwarded = fields.collect { case (e, a) if keys.exists(_.semanticEquals(strip(e))) => strip(e) -> a }
    val totals    = fields.collect { case (e, a) if additive(e) => a }
    if (
      forwarded.size + totals.size != fields.size || totals.isEmpty ||
      !outer.groupingExpressions.forall(k => forwarded.exists(_._2.semanticEquals(k)))
    ) return None
    val eligible = keys.filter(k =>
      k.dataType == IntegerType && !forwarded.exists { case (source, out) =>
        source.semanticEquals(k) && outer.groupingExpressions.exists(_.semanticEquals(out))
      }
    )
    if (eligible.size != 1 || !outer.aggregateExpressions.exists(countAll)) return None
    val key     = eligible.head
    val hidden  = forwarded.collect { case (source, out) if source.semanticEquals(key) => out }
    val grouped = AttributeSet(forwarded.map(_._2))
    def nullTest(e: Expression): Boolean = e match {
      case IsNull(a: Attribute) => grouped.contains(a)
      case Or(l, r)             => nullTest(l) && nullTest(r)
      case _                    => false
    }
    // A SUM rolls up exact non-negative counts. Null tests are constant
    // inside a bucket, including the separate bucket for NULL itself.
    def valid(e: NamedExpression): Boolean =
      outer.groupingExpressions.exists(_.semanticEquals(strip(e))) || countAll(e) || sum(e).exists {
        case CaseWhen(Seq((condition, yes)), Some(otherwise)) =>
          nullTest(condition) && totals.exists(_.semanticEquals(yes)) && otherwise.foldable &&
          otherwise.dataType == LongType && otherwise.eval() == 0L
        case value => totals.exists(_.semanticEquals(value))
      }
    if (!outer.aggregateExpressions.forall(valid)) return None

    val bucket = Alias(ShiftRight(key, Literal(6)), "__ivm_bucket")()
    val bit    = ShiftLeft(Literal(1L), Coalesce(Seq(BitwiseAnd(key, Literal(63)), Literal(0))))
    val mask   = Alias(BitOrAgg(bit).toAggregateExpression(), "__ivm_presence")()
    val reduced = inner.copy(
      groupingExpressions = inner.groupingExpressions.map(k => if (k.semanticEquals(key)) bucket.child else k),
      aggregateExpressions =
        inner.aggregateExpressions.filterNot(n => hidden.exists(_.exprId == n.exprId)) ++ Seq(bucket, mask)
    )
    val updated = outer.aggregateExpressions.map { expr =>
      if (countAll(expr)) {
        val population = Sum(Cast(BitwiseCount(mask.toAttribute), LongType)).toAggregateExpression()
        Alias(Coalesce(Seq(population, Literal(0L))), expr.name)(
          exprId = expr.exprId,
          qualifier = expr.qualifier,
          explicitMetadata = Some(expr.metadata)
        )
      } else
        expr
          .transformDown {
            case a: Attribute if hidden.exists(_.semanticEquals(a)) => bucket.toAttribute
          }
          .asInstanceOf[NamedExpression]
    }
    Some(outer.copy(child = reduced, aggregateExpressions = updated))
  }
}
