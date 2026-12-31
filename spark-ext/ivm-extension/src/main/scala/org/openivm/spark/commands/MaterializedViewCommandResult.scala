package org.openivm.spark.commands

import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference}
import org.apache.spark.sql.types.StringType

private[spark] final case class MaterializedViewCommandResult(
    refreshId: Option[String],
    outcome: String,
    reason: Option[String]
) {
  def row: Row = Row(refreshId.orNull, outcome, reason.orNull)
}

private[spark] object MaterializedViewCommandResult {
  def output: Seq[Attribute] = Seq(
    AttributeReference("refresh_id", StringType, nullable = true)(),
    AttributeReference("outcome", StringType, nullable = false)(),
    AttributeReference("reason", StringType, nullable = true)()
  )
}
