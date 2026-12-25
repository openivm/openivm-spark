package org.openivm.spark.commands

import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference}
import org.apache.spark.sql.execution.command.LeafRunnableCommand
import org.apache.spark.sql.types._
import org.openivm.spark.common.{LakehouseRoots, RefreshProfileCatalog, RefreshProfileRow}

// The output is a constructor argument because TreeNode.makeCopy skips no-arg
// constructors: once the session caches any plan, CacheManager canonicalizes
// this command and a no-arg case class fails with "Couldn't find a valid constructor".
case class ShowRefreshProfileCommand(
    override val output: Seq[Attribute] = ShowRefreshProfileCommand.schema
) extends LeafRunnableCommand {

  override def run(spark: SparkSession): Seq[Row] = {
    LakehouseRoots.requireRestoredState(spark, "SHOW OPENIVM REFRESH PROFILE")
    RefreshProfileCatalog.scanAll(spark).map { row: RefreshProfileRow =>
      Row(
        row.refreshId,
        row.viewName,
        row.profileTimestamp,
        row.stepOrder,
        row.stepName,
        row.durationMs,
        Option(row.detail).getOrElse("")
      )
    }
  }
}

object ShowRefreshProfileCommand {
  def schema: Seq[Attribute] = Seq(
    AttributeReference("refresh_id", StringType, nullable = false)(),
    AttributeReference("view_name", StringType, nullable = false)(),
    AttributeReference("profile_timestamp", TimestampType, nullable = false)(),
    AttributeReference("step_order", IntegerType, nullable = false)(),
    AttributeReference("step_name", StringType, nullable = false)(),
    AttributeReference("duration_ms", LongType, nullable = false)(),
    AttributeReference("detail", StringType, nullable = false)()
  )
}
