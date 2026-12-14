package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{CollectList, First}
import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.catalyst.optimizer.{CollapseProject, CombineUnions, InlineCTE, PushProjectionThroughUnion}
import org.apache.spark.sql.catalyst.plans.LeftOuter
import org.apache.spark.sql.catalyst.plans.logical._
import scala.util.control.NonFatal

/** A DISTINCT union of keys joined back to each of its inputs.
  * Each input contributes a bag of matches. One grouping and successive
  * outer explodes produce their Cartesian product, including missing arms.
  * Ordinary equality never matches a key containing NULL, so such a key
  * contributes exactly one row with no payload from any input.
  */
private[commands] object UnionKeyLookups extends PredicateHelper {
  private final case class Lookup(input: LogicalPlan, keys: AttributeMap[Expression], payload: Seq[Attribute])

  private def strip(e: Expression): Expression = e match {
    case a: Alias => a.child
    case x        => x
  }

  private def arms(plan: LogicalPlan): Seq[Project] = plan match {
    case d: Distinct                                 => arms(d.child)
    case u: Union if !u.byName && !u.allowMissingCol => u.children.flatMap(arms)
    case p: Project                                  => Seq(p)
    case _                                           => throw new IllegalArgumentException("Expected a key projection")
  }

  private def restore(attr: Attribute, value: Expression): NamedExpression =
    Alias(value, attr.name)(exprId = attr.exprId, qualifier = attr.qualifier, explicitMetadata = Some(attr.metadata))

  /** If the ON condition can match just one UNION ALL arm, only that arm
    * needs a left join. The others keep every row, with a null lookup.
    * Keep exactly one reader of the lookup, including for duplicate keys.
    */
  def singleArm(root: LogicalPlan): Option[LogicalPlan] = try {
    def distribute(j: Join, condition: Expression): Option[LogicalPlan] = {
      val tests = splitConjunctivePredicates(condition).collect {
        case e: EqualTo if e.references.nonEmpty && e.references.subsetOf(j.left.outputSet) => e
      }
      if (tests.isEmpty || !j.deterministic || SubqueryExpression.hasSubquery(condition)) return None
      val inputs = CombineUnions(CollapseProject(EliminateSubqueryAliases(j.left)))
      val union = CollapseProject(PushProjectionThroughUnion(inputs)) match {
        case u: Union if !u.byName && !u.allowMissingCol => u
        case _                                           => return None
      }
      def constant(e: Expression): Boolean = e match {
        case _: Literal => true
        case c: Cast    => constant(c.child)
        case _          => false
      }
      def excluded(arm: LogicalPlan): Boolean = arm match {
        case Project(columns, _) =>
          val binding = AttributeMap(j.left.output.zip(columns.map(strip)))
          tests.exists { test =>
            val l = test.left.transform { case a: Attribute => binding(a) }
            val r = test.right.transform { case a: Attribute => binding(a) }
            constant(l) && constant(r) && EqualTo(l, r).eval() != true
          }
        case _ => false
      }
      val arms = union.children.map(arm => arm -> excluded(arm))
      if (arms.size < 2 || arms.count(!_._2) != 1) return None
      val result = Union(arms.map {
        case (arm, true) =>
          val padding = j.right.output.map(a => Alias(Literal.create(null, a.dataType), a.name)())
          Project(arm.output ++ padding, arm)
        case (arm, false) =>
          val binding = AttributeMap(j.left.output.zip(arm.output))
          val on      = condition.transform { case a: Attribute if binding.contains(a) => binding(a) }
          j.copy(left = arm, condition = Some(on))
      })
      Some(Project(j.output.zip(result.output).map { case (a, b) => restore(a, b) }, result))
    }
    val plan = root.transformUp { case j @ Join(_, _, LeftOuter, Some(condition), JoinHint.NONE) =>
      distribute(j, condition).getOrElse(j)
    }
    Option(plan).filter(p => (p ne root) && p.resolved && p.output == root.output && p.schema == root.schema)
  } catch { case NonFatal(_) => None }

  private def group(d: Distinct, lookups: Seq[Lookup], source: LogicalPlan => Option[String]): LogicalPlan = {
    val branches = arms(d)
    require(branches.length == lookups.length && branches.length > 1)
    val keys = d.output
    require(keys.nonEmpty && keys.forall(k => CdfNetChangeGrouping.lossless(k.dataType)))
    val bySource = branches.map(p => source(p.child).get -> p).toMap
    require(bySource.size == branches.size && lookups.map(l => source(l.input).get).toSet == bySource.keySet)
    lookups.foreach { lookup =>
      val branch = bySource(source(lookup.input).get)
      require(lookup.keys.size == keys.size && branch.child.sameResult(lookup.input))
      val binding = AttributeMap(branch.child.output.zip(lookup.input.output))
      keys.zip(branch.projectList).foreach { case (k, e) =>
        val value    = lookup.keys(k)
        val expected = strip(e).transform { case a: Attribute => binding(a) }
        require(value.dataType == k.dataType && value.semanticEquals(expected))
      }
    }
    combine(keys, lookups, unique = false)
  }

  private def combine(keys: Seq[Attribute], lookups: Seq[Lookup], unique: Boolean): LogicalPlan = {
    val structs = lookups.map { lookup =>
      val fields = lookup.payload.zipWithIndex.flatMap { case (a, i) => Seq(Literal(s"v$i"), a) }
      CreateNamedStruct(if (fields.isEmpty) Seq(Literal("present"), Literal(true)) else fields)
    }
    val input = Union(lookups.zipWithIndex.map { case (lookup, i) =>
      val actual  = keys.map(k => Alias(lookup.keys(k), k.name)())
      val matched = actual.map(a => IsNotNull(a.child): Expression).reduce(And(_, _))
      val payload = structs.zipWithIndex.map { case (struct, j) =>
        val value = if (i == j) CaseWhen(Seq(matched -> struct)) else Literal.create(null, struct.dataType)
        Alias(value, s"_match$j")()
      }
      Project(actual ++ payload, lookup.input)
    })
    val by      = input.output.take(keys.size)
    val payload = input.output.drop(keys.size)
    val (expanded, elements) = if (unique) {
      // Each source contributes at most one row per key. A struct keeps NULL fields
      // together, and a missing source contributes a null struct.
      val values = payload.map(c => Alias(First(c, ignoreNulls = true).toAggregateExpression(), c.name)())
      Aggregate(by, by ++ values, input) -> values.map(_.toAttribute)
    } else {
      val bags    = payload.map(c => Alias(CollectList(c).toAggregateExpression(), c.name)())
      val grouped = Aggregate(by, by ++ bags, input)
      val rows    = structs.zipWithIndex.map { case (s, i) => AttributeReference(s"_row$i", s.dataType, true)() }
      val plan = bags.zip(rows).foldLeft[LogicalPlan](grouped) { case (child, (bag, element)) =>
        Generate(Explode(bag.toAttribute), Nil, true, None, Seq(element), child)
      }
      plan -> rows
    }
    val values = lookups.zip(elements).flatMap { case (l, elem) =>
      l.payload.zipWithIndex.map { case (a, i) => restore(a, GetStructField(elem, i)) }
    }
    Project(keys.zip(by).map { case (a, b) => restore(a, b) } ++ values, expanded)
  }

  private def fuse(
      plan: LogicalPlan,
      needed: AttributeSet,
      pending: Seq[Lookup],
      source: Option[LogicalPlan => Option[String]]
  ): LogicalPlan = plan match {
    case alias: SubqueryAlias => fuse(alias.child, needed, pending, source)
    case j: Join if j.joinType == LeftOuter && source.forall(_(j.right).nonEmpty) && j.hint == JoinHint.NONE =>
      def pair(left: Expression, right: Expression): Option[(Attribute, Expression)] = left match {
        case a: Attribute if j.left.outputSet.contains(a) =>
          right match {
            case b: Attribute if j.right.outputSet.contains(b) => Some(a -> b)
            case b: Literal                                    => Some(a -> b)
            case _                                             => None
          }
        case _ => None
      }
      val terms    = splitConjunctivePredicates(j.condition.get)
      val bindings = terms.collect { case EqualTo(a, b) => pair(a, b).orElse(pair(b, a)).get }
      val keys     = AttributeMap(bindings)
      require(keys.size == terms.size)
      val lookup = Lookup(j.right, keys, j.right.output.filter(needed.contains))
      fuse(j.left, needed, lookup +: pending, source)
    case p: Project if p.projectList.forall(AppendOnlyProjection.rowLocal) =>
      val aliases = AttributeMap(p.output.zip(p.projectList.map(strip)))
      val rebound = pending.map(l =>
        l.copy(keys = AttributeMap(l.keys.toSeq.map { case (a, e) => aliases(a).asInstanceOf[Attribute] -> e }))
      )
      val child = fuse(p.child, p.references, rebound, source)
      Project(p.projectList ++ pending.flatMap(_.payload.map(_.withNullability(true))), child)
    case d: Distinct if source.isDefined => group(d, pending, source.get)
    case a: Aggregate if source.isEmpty  => rankGroup(a, pending)
    case _                               => throw new IllegalArgumentException("Expected a left join over a union")
  }

  // A grouped UNION of rank-one keys followed by lookups of those same ranks.
  // Match by logical input and attribute position, never by column spelling.
  private def rankGroup(grouped: Aggregate, lookups: Seq[Lookup]): LogicalPlan = {
    def sameColumns(xs: Seq[Expression], ys: Seq[Attribute]): Boolean =
      xs.size == ys.size && xs.zip(ys).forall { case (x, y) => strip(x).semanticEquals(y) }

    val keys = grouped.output
    require(keys.nonEmpty && keys.forall(k => CdfNetChangeGrouping.lossless(k.dataType)))
    val branches = grouped.child match {
      case Project(projections, union: Union) if sameColumns(projections, union.output) => arms(union)
      case union: Union                                                                 => arms(union)
      case _ => throw new IllegalArgumentException("Expected a grouped key union")
    }
    require(sameColumns(grouped.groupingExpressions, grouped.child.output))
    require(sameColumns(grouped.aggregateExpressions, grouped.child.output))
    require(branches.size == lookups.size && branches.size > 1)
    branches.zip(lookups).foreach { case (branch, lookup) =>
      require(sameRankKeys(keys, branch, lookup))
    }
    combine(keys, lookups, unique = true)
  }

  private def sameRankKeys(keys: Seq[Attribute], branch: Project, lookup: Lookup): Boolean = lookup.input match {
    case right @ Project(columns, picked @ Filter(condition, Project(fields, w: Window)))
        if columns.forall(AppendOnlyProjection.rowLocal) && branch.child.sameResult(picked) =>
      val before = AttributeMap(picked.output.zip(fields.map(strip)))
      val isWinner = w.windowExpressions match {
        case Seq(a @ Alias(WindowExpression(_: RowNumber, _), _)) =>
          WindowRankOne.oneRankAttribute(condition).exists(rn => before(rn).semanticEquals(a.toAttribute))
        case _ => false
      }
      val binding = AttributeMap(branch.child.output.zip(picked.output))
      val attrs   = AttributeMap(right.output.zip(columns.map(strip)))
      // One candidate per full partition, even if the order contains ties. The
      // UNION consumes only partition keys, so it cannot observe who won a tie.
      isWinner && lookup.keys.size == keys.size && branch.projectList.size == keys.size &&
      w.partitionSpec.size == keys.size && {
        val ranked = keys.zip(branch.projectList).map { case (key, expr) =>
          (lookup.keys(key), strip(expr)) match {
            case (matched: Attribute, input: Attribute) =>
              val attr = binding(input)
              require(key.dataType == attr.dataType && attrs(matched).semanticEquals(attr))
              before(attr)
            case _ => throw new IllegalArgumentException("Expected a direct rank partition key")
          }
        }
        w.partitionSpec.forall(k => ranked.exists(_.semanticEquals(k))) &&
        ranked.forall(k => w.partitionSpec.exists(_.semanticEquals(k)))
      }
    case _ => false
  }

  def ranked(root: LogicalPlan): Option[LogicalPlan] = try {
    if (!root.exists(_.isInstanceOf[Union]) || !root.exists(_.isInstanceOf[Aggregate])) return None
    val plan  = CollapseProject(EliminateSubqueryAliases(InlineCTE(alwaysInline = true)(root)))
    var fused = false
    val result = plan.transformDown {
      case j: Join if j.joinType == LeftOuter =>
        try {
          val next = fuse(j, j.outputSet, Nil, None)
          require(next.resolved && next.output == j.output)
          fused = true
          next
        } catch { case NonFatal(_) => j }
    }
    Option(result).filter(p => fused && p.resolved && p.schema == root.schema)
  } catch { case NonFatal(_) => None }

  def rewrite(root: LogicalPlan, source: LogicalPlan => Option[String]): Option[LogicalPlan] = {
    def walk(plan: LogicalPlan, needed: AttributeSet): Option[LogicalPlan] = plan match {
      case p: Project           => walk(p.child, p.references).map(child => p.copy(child = child))
      case alias: SubqueryAlias => walk(alias.child, needed)
      case j: Join if j.joinType == LeftOuter =>
        try Some(fuse(j, needed, Nil, Some(source)))
        catch { case NonFatal(_) => walk(j.left, needed ++ j.references).map(child => j.copy(left = child)) }
      case _ => None
    }
    walk(root, root.outputSet).filter(p => p.resolved && p.output == root.output)
  }
}
