package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Max, Min}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.types.TimestampType
import scala.util.Try

/** A MIN, MAX, greatest or least timestamp is one of its non-null inputs.
  * For a clock comparison to flip, at least one such source value must
  * cross the boundary. Include the owners of those rows as well as CDF keys. */
private[commands] object ClockComparison {
  final case class Crossing(source: String, columns: Seq[Attribute], condition: Expression)
  final case class Proof(keys: Set[String], crossings: Seq[Crossing], micros: Long)

  def plan(root: LogicalPlan, label: Project, sourceOf: LogicalPlan => Option[String], micros: Long): Option[Proof] =
    Try {
      def timed(e: Expression): Boolean = e.exists(_.isInstanceOf[CurrentTimestamp])
      // Restrict the boundary to a final row-local expression, never a
      // filter, group key, rank or join which could move a row across groups.
      def above(node: LogicalPlan): Unit = if (node ne label) node match {
        case a: SubqueryAlias                           => above(a.child)
        case p: Project if !p.expressions.exists(timed) => above(p.child)
        case _                                          => throw new IllegalArgumentException("non-project above clock")
      }
      above(root)
      require(!label.child.exists(_.expressions.exists(timed)))
      def stable(p: LogicalPlan, k: Attribute): Boolean = p match {
        case a: SubqueryAlias => stable(a.child, k)
        case pr: Project =>
          pr.projectList.find(_.exprId == k.exprId).exists {
            case a: Attribute           => (pr eq label) || stable(pr.child, a)
            case Alias(a: Attribute, _) => (pr eq label) || stable(pr.child, a)
            case _                      => false
          }
        case _ => false
      }
      val keys = root.output.filter(stable(root, _)).map(_.name).toSet
      require(keys.nonEmpty && label.child.exists(_.isInstanceOf[Aggregate]))

      def candidates(node: LogicalPlan, value: Expression, test: Expression => Expression): Seq[Crossing] =
        value match {
          case a: Alias                                => candidates(node, a.child, test)
          case g: Greatest                             => g.children.flatMap(candidates(node, _, test))
          case g: Least                                => g.children.flatMap(candidates(node, _, test))
          case AggregateExpression(Max(e), _, _, _, _) => candidates(node, e, test)
          case AggregateExpression(Min(e), _, _, _, _) => candidates(node, e, test)
          case a: Attribute if node.outputSet.contains(a) =>
            sourceOf(node)
              .map(source => Seq(Crossing(source, node.output, test(a))))
              .getOrElse(node match {
                case p: Project   => candidates(p.child, p.projectList.find(_.exprId == a.exprId).get, test)
                case g: Aggregate => candidates(g.child, g.aggregateExpressions.find(_.exprId == a.exprId).get, test)
                case s: SubqueryAlias => candidates(s.child, a, test)
                case f: Filter        => candidates(f.child, a, test)
                case j: Join =>
                  val matches = j.children.filter(_.outputSet.contains(a))
                  require(matches.size == 1)
                  candidates(matches.head, a, test)
                case u: Union if !u.byName && !u.allowMissingCol =>
                  val index = u.output.indexWhere(_.exprId == a.exprId)
                  u.children.flatMap(n => candidates(n, n.output(index), test))
                case _ => throw new IllegalArgumentException("unproven time input")
              })
          case _ => throw new IllegalArgumentException("unproven time extremum")
        }

      def derive(expr: Expression): Seq[Crossing] = expr match {
        case e if !timed(e) => Nil
        // Spark 4 wraps BETWEEN in a common-expression binding. Spark 3
        // already exposes the two comparisons.
        case b: RuntimeReplaceable with InheritAnalysisRules if b.prettyName == "between" && b.parameters.length == 3 =>
          val original = b.parameters.head
          val lower    = b.parameters(1)
          val upper    = b.parameters(2)
          require(
            b.parameters.forall(_.dataType == TimestampType) && lower.references.isEmpty && upper.references.isEmpty
          )
          // CTE inlining rebinds the attributes in the executable
          // replacement. Its parameter list may retain old expression IDs.
          val inputs = b.replacement.collect { case g: Greatest => g; case l: Least => l }.distinct
          val value = original match {
            case _: Attribute =>
              require(b.references.size == 1)
              b.references.head
            case _: Greatest | _: Least =>
              require(inputs.size == 1 && inputs.head.references == b.references)
              inputs.head
            case _ => throw new IllegalArgumentException("dynamic boundary")
          }
          derive(GreaterThanOrEqual(value, lower)) ++ derive(LessThanOrEqual(value, upper))
        case b: BinaryComparison if timed(b.right) && b.right.references.isEmpty && !timed(b.left) =>
          require(b.left.dataType == TimestampType && b.right.dataType == TimestampType)
          candidates(label.child, b.left, a => b.withNewChildren(Seq(a, b.right)))
        case _: CurrentTimestamp => throw new IllegalArgumentException("unbounded clock")
        case other               => other.children.flatMap(derive)
      }
      val parts = label.expressions.flatMap(derive)
      require(parts.nonEmpty)
      Proof(keys, parts, micros)
    }.toOption
}
