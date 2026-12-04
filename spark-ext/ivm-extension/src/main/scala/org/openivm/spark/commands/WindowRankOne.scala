package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  EqualTo,
  Literal,
  RowNumber,
  SubqueryExpression,
  WindowExpression
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project, SubqueryAlias, Window}
import org.apache.spark.sql.types._

import scala.annotation.tailrec
import scala.util.control.NonFatal

private[commands] object WindowRankOne {
  final case class Shape(key: String, orderBy: Seq[String])

  def recognize(spark: SparkSession, query: String): Option[Shape] =
    try recognize(InlineCTE(alwaysInline = true)(spark.sql(query).queryExecution.analyzed))
    catch { case NonFatal(_) => None }

  private def recognize(plan: LogicalPlan): Option[Shape] = {
    val (prefix, window) = findWindow(plan, Nil).getOrElse(return None)
    if (window.child.exists(_.isInstanceOf[Window])) return None
    val rank = window.windowExpressions match {
      case Seq(alias @ Alias(WindowExpression(_: RowNumber, _), _)) => alias
      case _                                                        => return None
    }
    val key = window.partitionSpec match {
      case Seq(attribute: Attribute) => attribute
      case _                         => return None
    }
    prefix.zipWithIndex.collect { case (filter: Filter, index) => (filter, index) } match {
      case Seq((filter, index)) =>
        val rankRef = filter.condition match {
          case EqualTo(attr: Attribute, Literal(1, IntegerType)) => attr
          case EqualTo(Literal(1, IntegerType), attr: Attribute) => attr
          case _                                                 => return None
        }
        if (!atWindow(rankRef, prefix.drop(index + 1)).exists(_.exprId == rank.exprId)) return None
      case _ => return None
    }

    def exposed(attribute: Attribute): Option[String] = {
      val matches = plan.output.filter(output => atWindow(output, prefix).exists(_.exprId == attribute.exprId))
      if (matches.size == 1) Some(matches.head.name) else None
    }
    val outputKey = exposed(key).getOrElse(return None)
    val orders = window.orderSpec.flatMap { sort =>
      sort.child match {
        case attribute: Attribute =>
          exposed(attribute).map(column => s"${quote(column)} ${sort.direction.sql} ${sort.nullOrdering.sql}")
        case _ => None
      }
    }
    if (orders.isEmpty || orders.size != window.orderSpec.size) None
    else Some(Shape(outputKey, orders))
  }

  @tailrec
  private def findWindow(plan: LogicalPlan, path: List[LogicalPlan]): Option[(List[LogicalPlan], Window)] =
    plan match {
      case window: Window => Some(path.reverse -> window)
      case project: Project
          if project.projectList
            .forall(expr => expr.deterministic && !expr.exists(_.isInstanceOf[SubqueryExpression])) =>
        findWindow(project.child, project :: path)
      case filter: Filter       => findWindow(filter.child, filter :: path)
      case alias: SubqueryAlias => findWindow(alias.child, alias :: path)
      case _                    => None
    }

  private def atWindow(attribute: Attribute, path: List[LogicalPlan]): Option[Attribute] =
    path.foldLeft(Option(attribute)) {
      case (current, project: Project) =>
        current.flatMap { attr =>
          project.projectList.find(_.exprId == attr.exprId).flatMap {
            case ref: Attribute           => Some(ref)
            case Alias(ref: Attribute, _) => Some(ref)
            case _                        => None
          }
        }
      case (current, _) => current
    }

  def mergeSql(target: String, schema: StructType, shape: Shape, older: String, newer: String): Option[String] = {
    val present  = "__openivm_rank_one_present"
    val mergeKey = "__openivm_rank_one_key"
    if (
      schema.isEmpty || !schema.fieldNames.contains(shape.key) ||
      schema.fieldNames.exists(column => column.equalsIgnoreCase(present) || column.equalsIgnoreCase(mergeKey)) ||
      !schema.forall(field => exactEquality(field.dataType))
    ) return None
    val key          = quote(shape.key)
    val columns      = schema.fieldNames.toSeq.map(quote)
    val joinedValues = columns.map(column => s"n.$column")
    val same         = columns.map(column => s"n.$column <=> o.$column").mkString(" AND ")
    Some(s"""|MERGE INTO $target AS v
             |USING (
             |  SELECT ${joinedValues.mkString(", ")},
             |         n.$present IS NOT NULL AS $present, COALESCE(n.$key, o.$key) AS $mergeKey
             |  FROM (SELECT *, true AS $present FROM ${quote(newer)}) AS n
             |  FULL OUTER JOIN (SELECT *, true AS $present FROM ${quote(older)}) AS o
             |    ON n.$key <=> o.$key
             |  WHERE n.$present IS NULL OR o.$present IS NULL OR NOT ($same)
             |) AS d ON v.$key <=> d.$mergeKey
             |WHEN MATCHED AND NOT d.$present THEN DELETE
             |WHEN MATCHED THEN UPDATE SET ${columns.map(c => s"$c = d.$c").mkString(", ")}
             |WHEN NOT MATCHED AND d.$present THEN INSERT (${columns.mkString(", ")})
             |  VALUES (${columns.map(c => s"d.$c").mkString(", ")})""".stripMargin)
  }

  private def exactEquality(dataType: DataType): Boolean =
    dataType match {
      case BooleanType | ByteType | ShortType | IntegerType | LongType | DateType | TimestampType | TimestampNTZType |
          StringType =>
        true
      case _: DecimalType => true
      case _              => false
    }

  private def quote(name: String): String = "`" + name.replace("`", "``") + "`"
}
