package org.openivm.spark.commands

import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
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
import org.apache.spark.sql.types.{DataType, NumericType, StructType}
import org.openivm.spark.common.SparkRefreshRewriter

import java.util.Locale
import scala.collection.mutable
import scala.util.Try

/** Spark types ROW_NUMBER, RANK, DENSE_RANK and NTILE as INT, and a definition outputs each expression over them at the
  * type Spark gives it: `CAST(ROW_NUMBER() OVER (ORDER BY ...) AS BIGINT)` is BIGINT, and `seq - ROW_NUMBER() OVER
  * (...)` over an INT `seq` is INT. OpenIVM's compiler types those functions BIGINT, so the load it compiles drops such
  * a cast (#468) and computes such an expression in BIGINT (#480). The Spark load casts each numeric column a ranking
  * function feeds to the definition's type, and the view's table stores the definition's types.
  */
private[commands] object RankingCasts {

  private def ranking(e: Expression): Boolean = e match {
    case WindowExpression(_: RowNumber | _: Rank | _: DenseRank | _: NTile, _) => true
    case _                                                                     => false
  }

  /** Each numeric output column of an analyzed definition that a ranking function feeds, other than one that outputs
    * the function itself, by lowercase name, with the type the definition gives it.
    */
  def definitionColumns(plan: LogicalPlan): Map[String, DataType] =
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
      val fedBy = mutable.HashMap.empty[ExprId, Boolean]
      def fed(e: Expression, depth: Int): Boolean =
        depth <= 64 && e.exists {
          case a: Attribute => fedBy.getOrElseUpdate(a.exprId, values.get(a.exprId).exists(fed(_, depth + 1)))
          case other        => ranking(other)
        }
      inlined.output
        .collect {
          case a if a.dataType.isInstanceOf[NumericType] && !value(a, 0).exists(ranking) && fed(a, 0) =>
            a.name.toLowerCase(Locale.ROOT) -> a.dataType
        }
        .toMap[String, DataType]
    }.getOrElse(Map.empty[String, DataType])

  /** The columns of `columns` that a view's table already stores at the definition's type. A table an earlier build
    * created stores the type that build's load gave such a column, and its load keeps that type.
    */
  def storedAsDefined(columns: Map[String, DataType], stored: StructType): Map[String, DataType] = {
    val types = stored.fields.map(f => f.name.toLowerCase(Locale.ROOT) -> f.dataType).toMap
    columns.filter { case (name, dataType) => types.get(name).contains(dataType) }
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

  /** `sql`, a view's load, with each of `columns` it outputs cast to the type `columns` gives it. A load that does not
    * parse, or that outputs none of them, is returned unchanged.
    */
  def rewriteInitialLoad(parser: ParserInterface, sql: String, columns: Map[String, DataType]): String =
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
          case Alias(child, name) =>
            columns.get(name.toLowerCase(Locale.ROOT)).flatMap { dataType =>
              span(child).map { case (start, end, text) => (start, end, s"CAST(($text) AS ${dataType.sql})") }
            }
          case a: UnresolvedAttribute =>
            columns.get(a.nameParts.last.toLowerCase(Locale.ROOT)).flatMap { dataType =>
              span(a).map { case (start, end, text) =>
                (start, end, s"CAST(($text) AS ${dataType.sql}) AS `${a.nameParts.last.replace("`", "``")}`")
              }
            }
          case _ => None
        }
        edits.sortBy(-_._1).foldLeft(sql) { case (text, (start, end, replacement)) =>
          text.substring(0, start) + replacement + text.substring(end)
        }
      }
}
