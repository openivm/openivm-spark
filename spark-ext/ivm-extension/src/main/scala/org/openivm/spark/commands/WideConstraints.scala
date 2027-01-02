package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, Expression, NamedExpression, PredicateHelper}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  CTERelationDef,
  CTERelationRef,
  Filter,
  LogicalPlan,
  Project
}

/** Plans a frame without constraint propagation where that could take exponential time.
  *
  * Spark derives a constraint from every named expression and every filter, and copies it for each subset of its columns
  * that a projection above renames: 2^n copies for an expression over n renamed columns. A view that orders its rows by
  * `STRUCT(*)` names such an expression, and comparing it with its stored rows renames every column. Constraints only
  * let Spark derive further filters, so a plan without them returns the same rows.
  */
private[commands] object WideConstraints extends PredicateHelper {
  // 2^12 copies take about a second to derive.
  private val MaxColumns = 12

  /** Whether `plan` holds an expression over many columns, and renames many. */
  def explode(plan: LogicalPlan): Boolean = {
    val nodes = plan.collectWithSubqueries { case node => node }
    val lists: Seq[Seq[NamedExpression]] = nodes.collect {
      case p: Project   => p.projectList
      case a: Aggregate => a.aggregateExpressions
    }
    def many(expression: Expression) = expression.references.size > MaxColumns
    def wide = lists.exists(_.exists {
      case Alias(child, _) => !child.isInstanceOf[Attribute] && many(child)
      case _               => false
    }) || nodes.exists {
      case f: Filter => splitConjunctivePredicates(f.condition).exists(many)
      case _         => false
    }
    lazy val defined = nodes.collect { case d: CTERelationDef => d.id -> d.child.outputSet }.toMap
    def renames = lists.exists(_.count {
      case Alias(_: Attribute, _) => true
      case _                      => false
    } > MaxColumns) || nodes.exists {
      // Inlining the definition renames the columns of a reference that does not return its attributes.
      case r: CTERelationRef => r.output.size > MaxColumns && !defined.get(r.cteId).contains(r.outputSet)
      case _                 => false
    }
    wide && renames
  }

  /** `body`, which plans `rows`. The setting is restored after it: a view can record the settings of its session. */
  def planning[A](rows: DataFrame)(body: => A): A =
    if (explode(rows.queryExecution.analyzed)) MvCommandHelper.withBoundedWritePlanning(rows.sparkSession)(body)
    else body
}
