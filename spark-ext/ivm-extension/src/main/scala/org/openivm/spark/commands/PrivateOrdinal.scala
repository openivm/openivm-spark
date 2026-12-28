package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.{ExistenceJoin, Inner, LeftOuter}
import org.apache.spark.sql.catalyst.plans.logical._
import org.openivm.spark.compiler.RedundantSortKeys

/** A private ROW_NUMBER can identify the same distinct tuple on both sides
  * of a join. Restricting both copies to the same owners then changes only
  * the numbers, never which tuples match. Reject any other use of the number
  * except partitioning a local window by that same ID.
  */
private[commands] object PrivateOrdinal extends PredicateHelper {
  final case class Scope(output: Attribute, inputs: Map[String, String], numbered: LogicalPlan)
  private final case class Trace(
      inputs: Map[String, String],
      keys: Set[ExprId],
      ids: Set[ExprId] = Set.empty,
      joined: Boolean = false
  ) {
    def readsId(e: Expression): Boolean = e.references.exists(a => ids(a.exprId))

    def project(p: Project): Option[Trace] = {
      val direct = p.projectList.collect {
        case a: Attribute               => a.exprId -> a.exprId
        case a @ Alias(b: Attribute, _) => a.exprId -> b.exprId
      }
      def select(names: Set[ExprId]) = direct.collect { case (out, in) if names(in) => out }.toSet
      val numbered                   = select(ids)
      if (p.projectList.exists(e => readsId(e) && !numbered(e.exprId))) None
      else Some(copy(keys = select(keys), ids = numbered))
    }
  }

  private def distinctOrder(w: Window): Boolean = {
    // A struct sort key after a unique prefix, such as an appended struct(*), never changes the order.
    val redundant = RedundantSortKeys.positions(w)
    val order     = w.orderSpec.zipWithIndex.collect { case (s, i) if !redundant(i) => s }
    def unique(n: LogicalPlan): Boolean = n match {
      case d: Distinct      => d.outputSet.subsetOf(AttributeSet(order.map(_.child)))
      case a: SubqueryAlias => unique(a.child)
      case p: Project if p.projectList.forall(_.isInstanceOf[Attribute]) => unique(p.child)
      case _                                                             => false
    }
    order.nonEmpty && order.forall(s =>
      s.child.isInstanceOf[Attribute] &&
        CdfNetChangeGrouping.lossless(s.child.dataType)
    ) && unique(sortInput(w)._1)
  }

  // Spark computes a sort key that isn't a column, such as struct(*), in a projection below the window. The window's
  // input without those keys, and each key's expression.
  private def sortInput(w: Window): (LogicalPlan, Map[ExprId, Expression]) = w.child match {
    case p: Project =>
      val keys = w.orderSpec.collect { case SortOrder(a: Attribute, _, _, _) => a.exprId }.toSet
      // A window expression references its own ORDER BY, so only its function's arguments count as other uses.
      val functions = w.windowExpressions.flatMap(_.collect { case e: WindowExpression => e.windowFunction })
      def reads(e: Expression, id: ExprId): Boolean = e.references.exists(_.exprId == id)
      val sortOnly = p.projectList.collect {
        case a: Alias
            if keys(a.exprId) && !functions.exists(reads(_, a.exprId)) && !w.partitionSpec.exists(reads(_, a.exprId)) =>
          a
      }
      if (sortOnly.isEmpty) w.child                                     -> Map.empty
      else Project(p.projectList.filterNot(sortOnly.contains), p.child) -> sortOnly.map(a => a.exprId -> a.child).toMap
    case other => other -> Map.empty
  }

  private def connect(j: Join, left: Trace, right: Trace): Option[Trace] = {
    val common = left.inputs.keySet.intersect(right.inputs.keySet)
    if (left.joined || right.joined || common.exists(k => left.inputs(k) != right.inputs(k))) return None
    val pairs = UnionRepairKeys.equalities(j, j.right).collect { case (a: Attribute, b: Attribute, _) =>
      a.exprId -> b.exprId
    }
    val privateJoin = pairs.exists { case (a, b) => left.ids(a) && right.ids(b) }
    val linked      = pairs.exists { case (a, b) => left.keys(a) && right.keys(b) }
    val uses = j.condition.toSeq.flatMap(splitConjunctivePredicates).filter(e => left.readsId(e) || right.readsId(e))
    def matches(a: Attribute, b: Attribute) = left.ids(a.exprId) && right.ids(b.exprId)
    val safe = j.joinType match {
      case LeftOuter =>
        privateJoin && uses.forall {
          case EqualTo(a: Attribute, b: Attribute) => matches(a, b) || matches(b, a)
          case _                                   => false
        }
      case Inner | _: ExistenceJoin => linked && uses.isEmpty
      case _                        => false
    }
    if (!safe) None
    else {
      val keys = if (j.joinType == Inner) left.keys ++ right.keys else left.keys
      Some(Trace(left.inputs ++ right.inputs, keys, left.ids ++ right.ids, privateJoin))
    }
  }

  def analyze(
      root: LogicalPlan,
      source: LogicalPlan => Option[String],
      stable: LogicalPlan => Boolean
  ): Option[Scope] = {
    val globals = root.collect { case w: Window if w.partitionSpec.isEmpty => w }
    def input(n: LogicalPlan): Option[LogicalPlan] = n match {
      case leaf if source(leaf).isDefined                          => Some(leaf)
      case _: Project | _: Filter | _: Distinct | _: SubqueryAlias => input(n.children.head)
      case _                                                       => None
    }
    val numbered = globals match {
      case Seq(l, r) if distinctOrder(l) && distinctOrder(r) && l.sameResult(r) =>
        (input(l.child), input(r.child)) match {
          case (Some(a), Some(b)) if source(a) == source(b) => a
          case _                                            => return None
        }
      case _ => return None
    }
    def visit(n: LogicalPlan): Seq[Trace] = source(n) match {
      case Some(name) =>
        n.output.collect {
          case a if CdfNetChangeGrouping.lossless(a.dataType) => Trace(Map(name -> a.name), Set(a.exprId))
        }
      case None if !stable(n) => Nil
      case None =>
        n match {
          case p: Project       => visit(p.child).flatMap(_.project(p))
          case a: SubqueryAlias => visit(a.child)
          case f: Filter        => visit(f.child).filterNot(_.readsId(f.condition))
          case d: Distinct      => visit(d.child).filter(t => t.ids.isEmpty && !t.joined)
          case j: Join =>
            val right = visit(j.right)
            for (l <- visit(j.left); r <- right; merged <- connect(j, l, r)) yield merged
          case w: Window =>
            w.windowExpressions match {
              case Seq(Alias(WindowExpression(_: RowNumber, _), _)) =>
                def direct(e: Expression, fields: Set[ExprId]) = e match {
                  case a: Attribute => fields(a.exprId)
                  case _            => false
                }
                val (input, computed) = sortInput(w)
                def sortRefs(o: SortOrder): AttributeSet = o.child match {
                  case a: Attribute if computed.contains(a.exprId) => computed(a.exprId).references
                  case other                                       => other.references
                }
                visit(input).filterNot(_.joined).flatMap { t =>
                  // An ID the window is partitioned by is constant in each partition, so sorting by it, say inside
                  // struct(*), never changes a number.
                  val constant = w.partitionSpec.collect { case a: Attribute if t.ids(a.exprId) => a.exprId }.toSet
                  if (w.partitionSpec.isEmpty) {
                    if (direct(w.orderSpec.head.child, t.keys)) Some(t.copy(ids = Set(w.windowExpressions.head.exprId)))
                    else None
                  } else if (
                    w.partitionSpec.exists(direct(_, t.keys ++ t.ids)) &&
                    w.partitionSpec.forall(e => !t.readsId(e) || direct(e, t.ids)) &&
                    !w.orderSpec.exists(o => sortRefs(o).exists(r => t.ids(r.exprId) && !constant(r.exprId)))
                  ) Some(t)
                  else None
                }
              case _ => Nil
            }
          case _ => Nil
        }
    }
    visit(root).collectFirst {
      case t if t.joined && t.ids.isEmpty && root.output.exists(a => t.keys(a.exprId)) =>
        Scope(root.output.find(a => t.keys(a.exprId)).get, t.inputs, numbered)
    }
  }
}
