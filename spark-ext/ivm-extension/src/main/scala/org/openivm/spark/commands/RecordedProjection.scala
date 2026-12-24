package org.openivm.spark.commands

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.delta.DeltaLog
import org.openivm.spark.common.{ExactDecimalAverage, MvMetadata, RefreshTypeCode}
import org.openivm.spark.compiler.SparkExpressionPrepass

import scala.util.Try

/** The CREATE projection a view records, as this build records it.
  *
  * A view's rows follow the projection its CREATE recorded, and every refresh maintains them with it. An earlier build
  * recorded some projections differently, such as a DECIMAL `AVG` derived in DOUBLE (#343): no refresh of such a view
  * can make it exact, and its proof against Spark's own result fails whenever a new session re-checks its rows
  * (#363). AUTO and INCREMENTAL rebuild such a view once with this build's projection, and a same-SQL CREATE OR
  * REPLACE rebuilds it. INCREMENTAL STRICT never recomputes a view, so it refuses.
  */
private[commands] object RecordedProjection {

  /** The decision reason of a refresh that rebuilds a view with this build's projection. */
  val Reason = "projection_changed"

  /** The error class of a refresh that refuses to keep a view it can only keep exact by recomputing it. */
  val ErrorClass = "MATERIALIZED_VIEW_REQUIRES_RECOMPUTE"

  private val DoubleWord = "(?i)\\bDOUBLE\\b".r

  /** The projection this build records for `meta`'s definition, when it differs from the one `meta` recorded. */
  def rederived(spark: SparkSession, meta: MvMetadata): Option[String] =
    if (meta.refreshType == RefreshTypeCode.FullRefresh || meta.refreshType == RefreshTypeCode.Static) None
    else
      meta.properties
        .get(SparkExpressionPrepass.RestoredInitialLoadProperty)
        .filter(DoubleWord.findFirstIn(_).nonEmpty)
        .flatMap { recorded =>
          Try {
            val plan = spark.sql(meta.querySql).queryExecution.analyzed
            ExactDecimalAverage.rewriteInitialLoad(
              CatalystSqlParser,
              recorded,
              ExactDecimalAverage.definitionColumns(plan)
            )
          }.toOption.filter(_ != recorded)
        }

  /** Whether a refresh can rewrite `meta`'s backing table with new column types: as a policy switch does, only a
    * backing table without partition columns, clustering, NOT NULL columns or CHECK constraints.
    */
  def rebuildsInPlace(spark: SparkSession, meta: MvMetadata): Boolean =
    meta.usesBackingDataTable && meta.clusterColumns.isEmpty && Try {
      val target = DeltaLog.forTable(spark, new Path(meta.location)).update().metadata
      target.partitionColumns.isEmpty && target.schema.fields.forall(_.nullable) &&
      !target.configuration.keys.exists(_.startsWith("delta.constraints."))
    }.getOrElse(false)

  /** The refusal of a refresh of `view` whose rows follow a projection this build no longer records. */
  def refusal(view: String, strict: Boolean, inPlace: Boolean): AnalysisException = {
    val why =
      if (strict) "INCREMENTAL STRICT never recomputes a view"
      else
        "a refresh cannot change the column types of its backing table, which keeps partition columns, " +
          "clustering or constraints"
    val remedy =
      if (inPlace)
        s"Rebuild it in place with ALTER MATERIALIZED VIEW $view SET REFRESH POLICY FULL, then ALTER MATERIALIZED " +
          s"VIEW $view SET REFRESH POLICY INCREMENTAL STRICT, or restate it with CREATE OR REPLACE MATERIALIZED VIEW"
      else s"Restate it with CREATE OR REPLACE MATERIALIZED VIEW, or DROP MATERIALIZED VIEW $view and CREATE it again"
    error(
      s"$view was created by an earlier build whose CREATE projection derives a DECIMAL AVG in DOUBLE, and its rows " +
        s"follow that projection, so no refresh can make them exact, and $why. $remedy. No source cursor or target " +
        "rows were advanced."
    )
  }

  def error(message: String): AnalysisException =
    new AnalysisException("_LEGACY_ERROR_TEMP_2273", Map("message" -> s"$ErrorClass: $message"))
}
