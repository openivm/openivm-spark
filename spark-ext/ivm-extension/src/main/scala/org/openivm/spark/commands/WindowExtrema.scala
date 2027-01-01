package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{
  AggregateExpression,
  AggregateFunction,
  Average,
  Complete,
  Count,
  Max,
  Min,
  Sum
}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.openivm.StreamingDatasetAccess

/** Global totals (MIN, MAX, COUNT, SUM or DECIMAL AVG) carried alongside partitioned rankings. They must be
  * output labels only. Re-evaluate the scalars over the pinned input, rank just
  * the affected partitions and patch the retained rows if a label changed.
  */
private[commands] final case class WindowExtrema(plan: LogicalPlan, labels: Map[Int, Literal]) {
  def retained(stored: DataFrame, keys: DataFrame): DataFrame = {
    val target = stored.queryExecution.analyzed
    val changed =
      labels.iterator.map { case (i, v) => Not(EqualNullSafe(target.output(i), v)): Expression }.reduce(Or(_, _))
    val stale = StreamingDatasetAccess.ofRows(stored.sparkSession, Filter(changed, target))
    val kept  = UnionRepairKeys.restrict(stale, keys, exclude = true).queryExecution.analyzed
    val columns = kept.output.zipWithIndex.map { case (a, i) =>
      labels.get(i).fold[NamedExpression](a)(v => Alias(v, a.name)())
    }
    StreamingDatasetAccess.ofRows(stored.sparkSession, Project(columns, kept))
  }
}

private[commands] object WindowExtrema {
  private final case class Shape(global: Window, calls: Seq[Alias], names: Map[ExprId, Int])

  /** The window over all rows that `lift` folds into labels, without evaluating it. */
  def lifts(root: LogicalPlan, input: LogicalPlan => Boolean): Option[Window] = shape(root, input).map(_.global)

  /** The window over all rows folded into labels of its values over `root`'s pinned input. With `evaluate` off, as in a
    * dry run that reads no rows, each label is a default value of its type instead.
    */
  def lift(
      spark: SparkSession,
      root: LogicalPlan,
      input: LogicalPlan => Boolean,
      evaluate: Boolean = true
  ): Option[WindowExtrema] =
    shape(root, input).map { case Shape(global, calls, names) =>
      val values =
        if (!evaluate) calls.map(a => Literal.default(a.dataType))
        else {
          val scalar = StreamingDatasetAccess.ofRows(spark, Aggregate(Nil, calls, global.child))
          val row = org.apache.spark.sql.openivm.SparkSessionAccess
            .withSessionSettings(spark)(scalar.queryExecution.toRdd.map(_.copy()).first())
          calls.zipWithIndex.map { case (a, i) => Literal(row.get(i, a.dataType), a.dataType) }
        }
      val projected = global.windowExpressions.zip(values).map { case (a, v) =>
        Alias(v, a.name)(exprId = a.exprId, qualifier = a.qualifier)
      }
      val scoped =
        root.transformDown { case n if n eq global => Project(global.child.output ++ projected, global.child) }
      val fields = root.output.zipWithIndex.flatMap { case (a, i) => names.get(a.exprId).map(k => i -> values(k)) }
      WindowExtrema(scoped, fields.toMap)
    }

  // A lossless result of these over the pinned input doesn't depend on how Spark orders or splits the rows.
  private def exact(function: AggregateFunction): Boolean = function match {
    case _: Min | _: Max | _: Sum | _: Average => function.children.forall(_.isInstanceOf[Attribute])
    case count: Count                          => count.children.forall(c => c.isInstanceOf[Attribute] || c.foldable)
    case _                                     => false
  }

  private def shape(root: LogicalPlan, input: LogicalPlan => Boolean): Option[Shape] = {
    val global = root.collect { case w: Window => w } match {
      case Seq(local, w)
          if local.partitionSpec.nonEmpty && w.partitionSpec.isEmpty &&
            w.orderSpec.isEmpty && input(w.child) =>
        w
      case _ => return None
    }
    val calls = global.windowExpressions.collect {
      case a @ Alias(
            WindowExpression(
              agg @ AggregateExpression(function, Complete, false, None, _),
              WindowSpecDefinition(Nil, Nil, SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing))
            ),
            _
          ) if CdfNetChangeGrouping.lossless(a.dataType) && exact(function) =>
        Alias(agg, a.name)()
    }
    if (calls.isEmpty || calls.size != global.windowExpressions.size) return None

    // A computed use could change other columns, filter membership, or the winning row.
    type Labels = Map[ExprId, Int]
    def exposed(n: LogicalPlan): Option[Labels] = {
      if (n eq global) return Some(global.windowExpressions.map(_.exprId).zipWithIndex.toMap)
      if (n.children.size != 1) return None
      exposed(n.children.head).flatMap { labels =>
        def reads(e: Expression) = e.references.exists(a => labels.contains(a.exprId))
        n match {
          case p: Project =>
            val direct = p.projectList.collect {
              case a: Attribute               => a.exprId -> a.exprId
              case a @ Alias(b: Attribute, _) => a.exprId -> b.exprId
            }.toMap
            if (p.projectList.exists(e => reads(e) && !direct.contains(e.exprId))) None
            else Some(direct.flatMap { case (out, in) => labels.get(in).map(out -> _) })
          case _: Filter | _: Sort | _: SubqueryAlias | _: Window if !n.expressions.exists(reads) => Some(labels)
          case _                                                                                  => None
        }
      }
    }
    exposed(root).filter(_.nonEmpty).map(Shape(global, calls, _))
  }
}
