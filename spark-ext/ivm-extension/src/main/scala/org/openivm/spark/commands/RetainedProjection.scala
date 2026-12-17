package org.openivm.spark.commands

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{Cross, Inner, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.StructType

/** A physical subscription retains the union of the rows its occurrences can use. Never
  * freeze a clock predicate, move a filter across a ranking, or infer one from a lookup.
  */
private[spark] final case class RetainedProjection(columns: Seq[String], predicate: Option[Expression]) {
  import DistinctPresence.quote

  def filterSql: Option[String]            = predicate.map(_.sql)
  def schema(full: StructType): StructType = StructType(columns.map(full(_)))

  def select(frame: DataFrame): DataFrame = {
    val filtered = predicate.fold(frame) { condition =>
      val plan = frame.queryExecution.analyzed
      val rebound = condition.transformUp { case a: Attribute =>
        val matches = plan.output.filter(x => x.name == a.name && x.dataType == a.dataType)
        require(matches.size == 1, s"Retained predicate column '${a.name}' changed")
        matches.head
      }
      StreamingDatasetAccess.ofRows(frame.sparkSession, Filter(rebound, plan))
    }
    filtered.select(columns.map(n => col(quote(n))): _*)
  }

  def restore(frame: DataFrame, full: StructType): DataFrame =
    frame.select(full.fields.toSeq.map { f =>
      if (columns.contains(f.name)) col(quote(f.name)) else lit(null).cast(f.dataType).as(f.name, f.metadata)
    }: _*)
}

private[spark] object RetainedProjection extends PredicateHelper {
  private def stable(term: Expression): Boolean =
    AppendOnlyProjection.rowLocal(term) && !term.exists(FullSourceSnapshot.changesWithoutCommit)

  // NULLIF renders its original parameters but Catalyst traverses only its replacement.
  // Bind both so the displayed, hashed predicate describes the executed leaf predicate.
  private def rewrite(e: Expression)(attribute: Attribute => Expression): Expression = e match {
    case a: Attribute if a.resolved => attribute(a)
    case n: NullIf                  =>
      // Inlining a reused CTE rekeys the analyzed replacement, not the hidden arguments.
      def parameter(a: Attribute): Expression = {
        val refs = n.replacement.references
        val resolved = refs.find(_.exprId == a.exprId).getOrElse {
          val matches = refs.filter(x => x.name == a.name && x.dataType == a.dataType)
          require(matches.size == 1, s"Cannot bind NULLIF parameter '${a.name}' to one physical input")
          matches.head
        }
        attribute(resolved)
      }
      n.copy(
        left = rewrite(n.left)(parameter),
        right = rewrite(n.right)(parameter),
        replacement = rewrite(n.replacement)(attribute)
      )
    case other => other.mapChildren(child => rewrite(child)(attribute))
  }

  def derive(query: LogicalPlan, identify: LogicalPlan => Option[String]): Map[String, RetainedProjection] = {
    val inputs = scala.collection.mutable.Map.empty[String, Vector[(Seq[String], Option[Expression])]]
    def ids(cols: Iterable[Attribute]): Set[ExprId]     = cols.iterator.map(_.exprId).toSet
    def uses(expressions: Seq[Expression]): Set[ExprId] = expressions.iterator.flatMap(e => ids(e.references)).toSet
    def visit(plan: LogicalPlan, required: Set[ExprId], predicates: Seq[Expression]): Unit = {
      val filters = predicates.filter(p => stable(p) && p.references.subsetOf(plan.outputSet))
      val needed  = required ++ uses(filters)
      def through(child: LogicalPlan, mapping: Seq[Expression]): Unit = {
        require(plan.output.size == mapping.size, "Unresolved source projection")
        val mapped   = AttributeMap(plan.output.zip(mapping))
        val selected = plan.output.filter(a => needed(a.exprId)).map(mapped(_))
        val rebound  = filters.map(e => rewrite(e)(a => mapped.getOrElse(a, a)))
        visit(child, uses(selected), rebound)
      }
      val subqueries = plan.expressions.flatMap(_.collect { case s: SubqueryExpression => s.plan })
      subqueries.foreach(sub => visit(sub, ids(sub.output), Nil))
      identify(plan) match {
        case Some(key) =>
          val names     = plan.output.filter(a => needed(a.exprId)).map(_.name)
          val condition = filters.reduceOption(And).map(e => rewrite(e)(a => a.withQualifier(Nil)))
          inputs.update(key, inputs.getOrElse(key, Vector.empty) :+ (names -> condition))
        case None if subqueries.nonEmpty =>
          plan.children.foreach(child => visit(child, ids(child.output), Nil))
        case None =>
          plan match {
            case p: Project =>
              through(p.child, p.projectList.map { case a: Alias => a.child; case other => other })
            case a: SubqueryAlias => through(a.child, a.child.output)
            case v: View          => through(v.child, v.child.output)
            case f: Filter =>
              visit(f.child, needed ++ ids(f.condition.references), splitConjunctivePredicates(f.condition) ++ filters)
            case u: Union if !u.byName && !u.allowMissingCol => u.children.foreach(c => through(c, c.output))
            case j: Join =>
              val both  = j.joinType == Inner || j.joinType == Cross
              val terms = j.condition.toSeq.flatMap(splitConjunctivePredicates)
              val left =
                if (both || j.joinType == LeftOuter || j.joinType == LeftSemi || j.joinType == LeftAnti) filters
                else Nil
              val right = if (both || j.joinType == RightOuter) filters else Nil
              val keys  = needed ++ uses(terms)
              visit(j.left, keys, left ++ (if (both || j.joinType == RightOuter) terms else Nil))
              visit(j.right, keys, right ++ (if (both || j.joinType == LeftOuter) terms else Nil))
            case a: Aggregate =>
              val values = a.aggregateExpressions.filter(e => needed(e.exprId))
              visit(a.child, uses(a.groupingExpressions ++ values), Nil)
            case w: Window   => visit(w.child, needed ++ uses(w.expressions), Nil)
            case s: Sort     => visit(s.child, needed ++ uses(s.expressions), filters)
            case g: Generate => visit(g.child, needed ++ uses(g.expressions), Nil)
            case other       => other.children.foreach(c => visit(c, ids(c.output), Nil))
          }
      }
    }
    val root = InlineCTE(alwaysInline = true)(query)
    visit(root, ids(root.output), Nil)
    inputs.iterator.map { case (name, uses) =>
      val columns = uses.flatMap(_._1).distinct
      val filter =
        if (uses.exists(_._2.isEmpty)) None
        else uses.flatMap(_._2).groupBy(_.sql).toSeq.sortBy(_._1).map(_._2.head).reduceOption(Or)
      name -> RetainedProjection(columns, filter)
    }.toMap
  }
}
