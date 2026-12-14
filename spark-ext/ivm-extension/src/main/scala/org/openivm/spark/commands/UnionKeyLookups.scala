package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.CollectList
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

  private def group(d: Distinct, lookups: Seq[Lookup], source: LogicalPlan => Option[String]): LogicalPlan = {
    val branches = arms(d)
    require(branches.length == lookups.length && branches.length > 1)
    val keys = d.output
    require(keys.nonEmpty && keys.forall(k => CdfNetChangeGrouping.lossless(k.dataType)))
    val bySource = branches.map(p => source(p.child).get -> p).toMap
    require(bySource.size == branches.size && lookups.map(l => source(l.input).get).toSet == bySource.keySet)
    val structs = lookups.map { lookup =>
      val fields = lookup.payload.zipWithIndex.flatMap { case (a, i) => Seq(Literal(s"v$i"), a) }
      CreateNamedStruct(if (fields.isEmpty) Seq(Literal("present"), Literal(true)) else fields)
    }
    val input = Union(lookups.zipWithIndex.map { case (lookup, i) =>
      val branch = bySource(source(lookup.input).get)
      require(lookup.keys.size == keys.size && branch.child.sameResult(lookup.input))
      val binding = AttributeMap(branch.child.output.zip(lookup.input.output))
      val actual = keys.zip(branch.projectList).map { case (k, e) =>
        val value    = lookup.keys(k)
        val expected = strip(e).transform { case a: Attribute => binding(a) }
        require(value.dataType == k.dataType && value.semanticEquals(expected))
        Alias(value, k.name)()
      }
      val matched = actual.map(a => IsNotNull(a.child): Expression).reduce(And(_, _))
      val payload = structs.zipWithIndex.map { case (struct, j) =>
        val value = if (i == j) CaseWhen(Seq(matched -> struct)) else Literal.create(null, struct.dataType)
        Alias(value, s"_match$j")()
      }
      Project(actual ++ payload, lookup.input)
    })
    val by       = input.output.take(keys.size)
    val bags     = input.output.drop(keys.size).map(c => Alias(CollectList(c).toAggregateExpression(), c.name)())
    val grouped  = Aggregate(by, by ++ bags, input)
    val elements = structs.zipWithIndex.map { case (s, i) => AttributeReference(s"_row$i", s.dataType, true)() }
    val expanded = bags.zip(elements).foldLeft[LogicalPlan](grouped) { case (plan, (bag, element)) =>
      Generate(Explode(bag.toAttribute), Nil, true, None, Seq(element), plan)
    }
    def restore(attr: Attribute, value: Expression): NamedExpression =
      Alias(value, attr.name)(exprId = attr.exprId, qualifier = attr.qualifier, explicitMetadata = Some(attr.metadata))
    val values = lookups.zip(elements).flatMap { case (l, elem) =>
      l.payload.zipWithIndex.map { case (a, i) => restore(a, GetStructField(elem, i)) }
    }
    Project(keys.zip(by).map { case (a, b) => restore(a, b) } ++ values, expanded)
  }

  private def fuse(
      plan: LogicalPlan,
      needed: AttributeSet,
      pending: Seq[Lookup],
      source: LogicalPlan => Option[String]
  ): LogicalPlan = plan match {
    case alias: SubqueryAlias => fuse(alias.child, needed, pending, source)
    case j: Join if j.joinType == LeftOuter && source(j.right).nonEmpty && j.hint == JoinHint.NONE =>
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
    case d: Distinct => group(d, pending, source)
    case _           => throw new IllegalArgumentException("Expected a left join over a union")
  }

  def rewrite(root: LogicalPlan, source: LogicalPlan => Option[String]): Option[LogicalPlan] = {
    def walk(plan: LogicalPlan, needed: AttributeSet): Option[LogicalPlan] = plan match {
      case p: Project           => walk(p.child, p.references).map(child => p.copy(child = child))
      case alias: SubqueryAlias => walk(alias.child, needed)
      case j: Join if j.joinType == LeftOuter =>
        try Some(fuse(j, needed, Nil, source))
        catch { case NonFatal(_) => walk(j.left, needed ++ j.references).map(child => j.copy(left = child)) }
      case _ => None
    }
    walk(root, root.outputSet).filter(p => p.resolved && p.output == root.output)
  }
}
