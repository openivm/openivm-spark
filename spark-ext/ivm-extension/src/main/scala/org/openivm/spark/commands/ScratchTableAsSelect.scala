package org.openivm.spark.commands

import java.util.Locale

import org.apache.spark.sql.{DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.analysis.UnresolvedIdentifier
import org.apache.spark.sql.catalyst.plans.logical.{
  CreateTableAsSelect,
  LogicalPlan,
  ReplaceTableAsSelect,
  TableSpecBase,
  UnresolvedTableSpec
}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.DeltaPaths

/** `CREATE [OR REPLACE] TABLE delta.`path` USING DELTA AS query` into a scratch path of one refresh, run as the
  * Delta write it ends in.
  *
  * Spark looks the provider up in every analyzer pass over such a statement, and appends the query's rows through a
  * second plan that it optimizes before Delta plans the rows once more. A refresh stages its rows with these
  * statements, over its largest queries. Its scratch paths are its own and new, so writing the rows there creates the
  * same table, with one plan of the query and no lookup.
  */
private[commands] final class ScratchTableAsSelect private (val location: String, query: LogicalPlan, mode: SaveMode) {

  def run(spark: SparkSession): DataFrame = {
    val rows = DeltaPaths.writer(StreamingDatasetAccess.ofRows(spark, query)).mode(mode)
    (if (mode == SaveMode.Overwrite) rows.option("overwriteSchema", "true") else rows).save(location)
    spark.emptyDataFrame
  }
}

private[commands] object ScratchTableAsSelect {
  // A statement may lead with a marker comment.
  private val Create = "(?is)^\\s*(?:/\\*.*?\\*/\\s*)*CREATE\\s+(?:OR\\s+REPLACE\\s+)?TABLE\\s+delta\\s*\\.".r

  /** `statement` as a write, when it creates a Delta table at a path `ownsScratchPath` with nothing but its rows. */
  def parse(spark: SparkSession, statement: String, ownsScratchPath: String => Boolean): Option[ScratchTableAsSelect] =
    if (Create.findPrefixOf(statement).isEmpty) None
    else
      spark.sessionState.sqlParser.parsePlan(statement) match {
        case c: CreateTableAsSelect if !c.ignoreIfExists && c.partitioning.isEmpty && c.writeOptions.isEmpty =>
          scratch(c.name, c.tableSpec, ownsScratchPath).map(
            new ScratchTableAsSelect(_, c.query, SaveMode.ErrorIfExists)
          )
        case r: ReplaceTableAsSelect if r.orCreate && r.partitioning.isEmpty && r.writeOptions.isEmpty =>
          scratch(r.name, r.tableSpec, ownsScratchPath).map(new ScratchTableAsSelect(_, r.query, SaveMode.Overwrite))
        case _ => None
      }

  private def scratch(name: LogicalPlan, spec: TableSpecBase, ownsScratchPath: String => Boolean): Option[String] =
    (name, spec) match {
      case (id: UnresolvedIdentifier, table: UnresolvedTableSpec)
          if id.nameParts.size == 2 && id.nameParts.head.toLowerCase(Locale.ROOT) == "delta" &&
            table.provider.exists(_.toLowerCase(Locale.ROOT) == "delta") && table.properties.isEmpty &&
            table.optionExpression.options.isEmpty && table.location.isEmpty && table.comment.isEmpty &&
            table.serde.isEmpty && !table.external =>
        Some(id.nameParts.last).filter(ownsScratchPath)
      case _ => None
    }
}
