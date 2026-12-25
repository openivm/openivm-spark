package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  Cast,
  DenseRank,
  ExprId,
  Expression,
  NTile,
  Rank,
  RowNumber,
  WindowExpression
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.parser.ParserInterface
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  GlobalLimit,
  LocalLimit,
  LogicalPlan,
  Project,
  Sort,
  UnresolvedWith,
  WithWindowDefinition
}
import org.apache.spark.sql.types.{IntegerType, LongType, StructType}
import org.openivm.spark.common.SparkRefreshRewriter

import java.util.Locale
import scala.collection.mutable
import scala.util.Try

/** Spark types ROW_NUMBER, RANK, DENSE_RANK and NTILE as INT, so a definition that casts one to BIGINT, as
  * `CAST(ROW_NUMBER() OVER (ORDER BY ...) AS BIGINT)` does, outputs BIGINT. OpenIVM's compiler types those functions
  * BIGINT and drops the cast, so the load it compiles numbers the rows in Spark's INT. The Spark load casts each such
  * column again, and the view's table stores the definition's type.
  */
private[commands] object RankingCasts {

  /** Each output column of an analyzed definition that casts a ranking function to BIGINT, by lowercase name. */
  def definitionColumns(plan: LogicalPlan): Set[String] =
    Try {
      val inlined = InlineCTE(alwaysInline = true)(plan)
      val values  = mutable.HashMap.empty[ExprId, Expression]
      inlined.foreach(_.expressions.foreach(_.foreach {
        case alias: Alias => values.getOrElseUpdate(alias.exprId, alias.child)
        case _            =>
      }))
      def value(e: Expression, depth: Int): Option[Expression] = e match {
        case a: Attribute => if (depth > 64) None else values.get(a.exprId).flatMap(value(_, depth + 1))
        case other        => Some(other)
      }
      def ranks(e: Expression): Boolean = value(e, 0).exists {
        case WindowExpression(_: RowNumber | _: Rank | _: DenseRank | _: NTile, _) => true
        case _                                                                     => false
      }
      inlined.output
        .collect {
          case a if a.dataType == LongType && value(a, 0).exists {
                case c: Cast => c.dataType == LongType && c.child.dataType == IntegerType && ranks(c.child)
                case _       => false
              } =>
            a.name.toLowerCase(Locale.ROOT)
        }
        .toSet[String]
    }.getOrElse(Set.empty[String])

  /** The columns of `columns` that a view's table already stores as BIGINT. A table an earlier build created stores
    * them as INT, and its load keeps that type.
    */
  def storedAsBigint(columns: Set[String], stored: StructType): Set[String] = {
    val types = stored.fields.map(f => f.name.toLowerCase(Locale.ROOT) -> f.dataType).toMap
    columns.filter(types.get(_).contains(LongType))
  }

  @scala.annotation.tailrec
  private def outputs(plan: LogicalPlan): Option[Seq[Expression]] = plan match {
    case w: UnresolvedWith       => outputs(w.child)
    case w: WithWindowDefinition => outputs(w.child)
    case s: Sort                 => outputs(s.child)
    case l: GlobalLimit          => outputs(l.child)
    case l: LocalLimit           => outputs(l.child)
    case d: Distinct             => outputs(d.child)
    case p: Project              => Some(p.projectList)
    case a: Aggregate            => Some(a.aggregateExpressions)
    case _                       => None
  }

  /** `sql`, a view's load, with each of `columns` it outputs cast to BIGINT. A load that does not parse, or that
    * outputs none of them, is returned unchanged.
    */
  def rewriteInitialLoad(parser: ParserInterface, sql: String, columns: Set[String]): String =
    if (columns.isEmpty) sql
    else
      Try(parser.parsePlan(sql)).toOption.flatMap(outputs).fold(sql) { items =>
        def span(e: Expression): Option[(Int, Int, String)] =
          for {
            text  <- SparkRefreshRewriter.parsedText(sql, e, parser)
            start <- e.origin.startIndex
            begin = if (start > 0 && sql.charAt(start - 1) == '`') start - 1 else start
            if sql.startsWith(text, begin)
          } yield (begin, begin + text.length, text)
        val edits = items.flatMap {
          case Alias(child, name) if columns.contains(name.toLowerCase(Locale.ROOT)) =>
            span(child).map { case (start, end, text) => (start, end, s"CAST(($text) AS BIGINT)") }
          case a: UnresolvedAttribute if columns.contains(a.nameParts.last.toLowerCase(Locale.ROOT)) =>
            span(a).map { case (start, end, text) =>
              (start, end, s"CAST(($text) AS BIGINT) AS `${a.nameParts.last.replace("`", "``")}`")
            }
          case _ => None
        }
        edits.sortBy(-_._1).foldLeft(sql) { case (text, (start, end, replacement)) =>
          text.substring(0, start) + replacement + text.substring(end)
        }
      }
}
