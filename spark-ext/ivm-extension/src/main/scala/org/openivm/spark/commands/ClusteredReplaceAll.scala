package org.openivm.spark.commands

import java.util.Locale

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.analysis.UnresolvedRelation
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, OverwriteByExpression}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.clustering.ClusteringMetadataDomain
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.DeltaPaths

/** Spark lowers `INSERT INTO delta.`path` REPLACE WHERE true` to a truncating overwrite, which Delta 4 commits
  * as a table replacement that resets the table's clustering columns. On a clustered table the same rows are
  * replaced instead by a predicate-scoped DataFrameWriter `replaceWhere` of `true`, which keeps them.
  */
private[commands] final class ClusteredReplaceAll private (location: String, query: LogicalPlan, statement: String) {

  def representation: String = MvCommandHelper.replaceWhereWriterLog(location, "loweredStatement", statement)

  def run(spark: SparkSession): DataFrame = {
    val rows = StreamingDatasetAccess.ofRows(spark, query)
    // INSERT INTO matches the target's columns by position; the writer matches them by name.
    val columns = DeltaPaths.reader(spark).load(location).columns
    DeltaPaths.writer(rows.toDF(columns.toSeq: _*)).mode("overwrite").option("replaceWhere", "true").save(location)
    spark.emptyDataFrame
  }
}

private[commands] object ClusteredReplaceAll {
  private val ReplaceWhereTrue = "(?i)\\bREPLACE\\s+WHERE\\s+true\\b".r

  def parse(spark: SparkSession, statement: String): Option[ClusteredReplaceAll] =
    if (ReplaceWhereTrue.findFirstIn(statement).isEmpty) None
    else
      spark.sessionState.sqlParser.parsePlan(statement) match {
        case o: OverwriteByExpression if o.deleteExpr == Literal.TrueLiteral =>
          o.table match {
            case r: UnresolvedRelation
                if r.multipartIdentifier.size == 2 &&
                  r.multipartIdentifier.head.toLowerCase(Locale.ROOT) == "delta" &&
                  clustered(spark, r.multipartIdentifier.last) =>
              Some(new ClusteredReplaceAll(r.multipartIdentifier.last, o.query, statement))
            case _ => None
          }
        case _ => None
      }

  private def clustered(spark: SparkSession, location: String): Boolean =
    ClusteringMetadataDomain
      .fromSnapshot(DeltaLog.forTable(spark, location).update())
      .exists(_.clusteringColumns.nonEmpty)
}
