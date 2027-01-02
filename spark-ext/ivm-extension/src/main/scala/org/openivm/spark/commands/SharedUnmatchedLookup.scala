package org.openivm.spark.commands

import java.util.Locale
import scala.util.control.NonFatal

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.UnresolvedRelation
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  AttributeSet,
  Cast,
  EqualTo,
  Expression,
  Literal,
  PredicateHelper
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.LeftAnti
import org.apache.spark.sql.catalyst.plans.logical.{
  Distinct,
  Join,
  JoinHint,
  LogicalPlan,
  Project,
  SubqueryAlias,
  Union,
  UnresolvedWith
}
import org.openivm.spark.common.StatementSnapshots

private[commands] object SharedUnmatchedLookup extends PredicateHelper {
  val EnabledKey = "spark.openivm.refresh.sharedUnmatchedLookup.enabled"

  /** A lookup UNION ALL the unmatched edge rows can use one full join. Each
    * edge key must be unique so matching it never duplicates a lookup row.
    */
  def rewrite(spark: SparkSession, sql: String, analyzed: => LogicalPlan): Option[(String, LogicalPlan)] = {
    if (!spark.sparkContext.getConf.getBoolean(EnabledKey, false)) return None
    val upper = sql.toUpperCase(Locale.ROOT)
    if (!upper.contains("ANTI") || !upper.contains("UNION")) return None
    try {
      val original = analyzed
      replacement(spark, sql, original).flatMap { rewritten =>
        val plan = StatementSnapshots.analysis(spark, rewritten)
        if (plan.output.map(a => a.name -> a.dataType) == original.output.map(a => a.name -> a.dataType))
          Some(rewritten -> plan)
        else None
      }
    } catch { case NonFatal(_) => None }
  }

  private def replacement(spark: SparkSession, sql: String, analyzed: LogicalPlan): Option[String] = {
    val parsed = spark.sessionState.sqlParser.parsePlan(sql) match {
      case withCtes: UnresolvedWith => withCtes.child
      case other                    => other
    }
    val (leftRelation, edgeRelation, start) = parsed match {
      case u @ Union(Seq(Project(_, left), Project(_, Join(edge, _, LeftAnti, _, _))), false, false) =>
        (
          relationSql(left).getOrElse(return None),
          relationSql(edge).getOrElse(return None),
          u.origin.startIndex.getOrElse(return None)
        )
      case _ => return None
    }

    val inlined = InlineCTE(alwaysInline = true)(analyzed)
    val (left, output, edge, lookup, condition) = inlined match {
      case Union(Seq(l: Project, Project(r, Join(e, k, LeftAnti, Some(c), JoinHint.NONE))), false, false) =>
        (l, r, e, k, c)
      case _ => return None
    }
    if (
      !withoutForwardingProjects(left.child).sameResult(withoutForwardingProjects(lookup)) ||
      inlined.exists(p => p.expressions.exists(!_.deterministic)) ||
      !withoutAliases(edge).isInstanceOf[Distinct]
    ) return None

    val equalities = splitConjunctivePredicates(condition)
    val pairs = equalities.collect {
      case EqualTo(a: Attribute, b: Attribute) if edge.outputSet.contains(a) && lookup.outputSet.contains(b) =>
        a -> b
      case EqualTo(a: Attribute, b: Attribute) if edge.outputSet.contains(b) && lookup.outputSet.contains(a) =>
        b -> a
    }
    if (pairs.isEmpty || pairs.size != equalities.size || AttributeSet(pairs.map(_._1)) != edge.outputSet)
      return None

    val leftAttributes = left.projectList.collect { case attr: Attribute => attr }
    def uniqueNames(node: LogicalPlan): Boolean = {
      val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
      val names         = node.output.map(a => if (caseSensitive) a.name else a.name.toLowerCase(Locale.ROOT))
      names.distinct.size == names.size
    }
    if (leftAttributes.size != left.projectList.size || !uniqueNames(left.child) || !uniqueNames(edge)) return None
    val selected = leftAttributes.zip(output).map { case (l, r) =>
      val index = left.child.output.indexWhere(_.exprId == l.exprId)
      if (index < 0 || index >= lookup.output.size) return None
      val rightKey = lookup.output(index)
      val payload = r match {
        case a: Alias => a.child
        case other    => other
      }
      payload match {
        case e: Attribute if pairs.exists { case (edgeKey, key) =>
              edgeKey.exprId == e.exprId && key.exprId == rightKey.exprId && l.dataType == e.dataType
            } =>
          s"COALESCE(l.${quote(l.name)}, r.${quote(e.name)}) AS ${quote(l.name)}"
        case expression if isNullLiteral(expression) && !pairs.exists(_._2.exprId == rightKey.exprId) =>
          s"l.${quote(l.name)}"
        case _ => return None
      }
    }
    val join = pairs
      .map { case (e, k) =>
        val index = lookup.output.indexWhere(_.exprId == k.exprId)
        s"l.${quote(left.child.output(index).name)} = r.${quote(e.name)}"
      }
      .mkString(" AND ")
    Some(
      sql.substring(0, start) + s"SELECT ${selected.mkString(", ")} FROM $leftRelation l " +
        s"FULL OUTER JOIN $edgeRelation r ON $join"
    )
  }

  private def quote(name: String): String = "`" + name.replace("`", "``") + "`"

  private def withoutAliases(plan: LogicalPlan): LogicalPlan = plan match {
    case alias: SubqueryAlias => withoutAliases(alias.child)
    case other                => other
  }

  // Spark 3.5 can add a complete, positional alias projection when it inlines a second CTE use.
  private def withoutForwardingProjects(plan: LogicalPlan): LogicalPlan = withoutAliases(plan) match {
    case p: Project if p.projectList.size == p.child.output.size && p.projectList.zip(p.child.output).forall {
          case (alias: Alias, input) => alias.child.semanticEquals(input)
          case (column, input)       => column.semanticEquals(input)
        } =>
      withoutForwardingProjects(p.child)
    case other => other
  }

  private def relationSql(plan: LogicalPlan): Option[String] = withoutAliases(plan) match {
    case relation: UnresolvedRelation if relation.options.isEmpty =>
      Some(relation.multipartIdentifier.map(quote).mkString("."))
    case _ => None
  }

  private def isNullLiteral(expression: Expression): Boolean = expression match {
    case Literal(null, _)                  => true
    case cast: Cast if cast.child.nullable => isNullLiteral(cast.child)
    case _                                 => false
  }
}
