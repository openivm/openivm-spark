package org.openivm.spark.common

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.execution.command.LeafRunnableCommand
import org.openivm.spark.commands.{ShowOpenIvmInsightsCommand, ShowStreamingTablesCommand}

import scala.jdk.CollectionConverters._

/** Driver-only Py4J reads. Run the SHOW implementations directly, without a Dataset or SQL execution. */
object FabricStatusBridge {
  def showOpenIvmInsights(
      spark: SparkSession,
      requestId: String,
      afterSequence: Long,
      maxEvents: Int
  ): FabricCommandBridge.Result =
    read(spark, ShowOpenIvmInsightsCommand(requestId, afterSequence, maxEvents))

  def showStreamingTables(spark: SparkSession, namespace: String, table: String): FabricCommandBridge.Result = {
    // Other LIKE patterns enumerate the catalog with SHOW TABLES, which itself runs SQL.
    require(table != null && table.matches("[A-Za-z0-9_]+"), "Expected a simple literal streaming table name")
    val parts = Option(namespace).map(spark.sessionState.sqlParser.parseMultipartIdentifier)
    read(spark, ShowStreamingTablesCommand(parts, Some(table)))
  }

  private def read(spark: SparkSession, command: LeafRunnableCommand): FabricCommandBridge.Result = {
    require(FeatureGate.enabled(spark), s"${FeatureGate.EnabledKey} must be enabled")
    new FabricCommandBridge.Result(command.schema.json, command.run(spark).asJava)
  }
}
