package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.plans.logical.OverwriteByExpression
import org.apache.spark.sql.catalyst.trees.TreePattern
import org.apache.spark.sql.openivm.StreamingDatasetAccess

import scala.util.Try

/** A writer can run the query of an `INSERT ... REPLACE WHERE` once to check its predicate and again to write it, as
  * Fabric's does. This runs such a statement over its query's rows evaluated once, with each repeatedly read CTE of the
  * query evaluated once. `REPLACE WHERE true` checks no row, so its writer keeps reading the query. So does a statement
  * that reads the clock: evaluated apart from the writer, its rows could see another instant than the predicate.
  */
private[commands] object StagedReplaceWhere {
  private val ReplaceWhere = "(?i)\\bREPLACE\\s+WHERE\\b".r
  private val Clock =
    "(?i)\\b(current_timestamp|current_date|current_time|current_timezone|now|localtimestamp|curdate)\\b".r

  /** The statement's result, or None when `statement` is not a predicate-scoped `INSERT ... REPLACE WHERE`. */
  def run(spark: SparkSession, statement: String): Option[DataFrame] =
    if (ReplaceWhere.findFirstIn(statement).isEmpty || Clock.findFirstIn(statement).nonEmpty) None
    else
      Try(spark.sessionState.sqlParser.parsePlan(statement)).toOption match {
        case Some(o: OverwriteByExpression) if o.deleteExpr != Literal.TrueLiteral =>
          val query = StreamingDatasetAccess.ofRows(spark, o.query)
          val clocked = query.queryExecution.analyzed.collectWithSubqueries {
            case p if p.expressions.exists(_.containsPattern(TreePattern.CURRENT_LIKE)) => p
          }.nonEmpty
          if (clocked) None
          else {
            var result = Option.empty[DataFrame]
            SharedCtes.withShared(query) { shared =>
              WindowRankOne.withStagedChanges(shared) { rows =>
                result = Some(StreamingDatasetAccess.ofRows(spark, o.copy(query = rows.queryExecution.analyzed)))
              }
            }
            result
          }
        case _ => None
      }
}
