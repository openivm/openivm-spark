package org.openivm.spark.commands

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.plans.logical.{
  CTERelationRef,
  InsertIntoStatement,
  LeafNode,
  LogicalPlan,
  MergeIntoTable,
  OverwriteByExpression,
  WithCTE
}
import org.apache.spark.sql.delta.files.TahoeLogFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.openivm.StreamingDatasetAccess

import scala.util.Try

/** The shuffle partitions of a large statement: one per [[partitionBytes]] it reads, at most two per core the cluster
  * may grow to, never fewer than the session plans. Adaptive execution merges the small ones again, so a statement
  * whose input the session's partitions hold keeps its plan exactly.
  *
  * A refresh runs on its own clone of the session, so the setting reaches no other statement.
  */
private[commands] object ShuffleSizing {

  /** The bytes of input planned per shuffle partition, 128 MiB unless the session sets another. */
  val PartitionBytesKey = "spark.openivm.shuffle.partitionBytes"

  private val DefaultPartitionBytes = 128L * 1024 * 1024

  def partitionBytes(spark: SparkSession): Long =
    spark.conf
      .getOption(PartitionBytesKey)
      .flatMap(v => Try(v.trim.toLong).toOption)
      .filter(_ > 0L)
      .getOrElse(
        DefaultPartitionBytes
      )

  /** The settings that plan the shuffles of a statement reading `inputBytes`: none where the session's partitions hold
    * it, or where adaptive execution can't merge partitions, so a plan without them would keep too many.
    */
  def conf(spark: SparkSession, inputBytes: BigInt): Map[String, String] = {
    val sql = spark.sessionState.conf
    if (!sql.adaptiveExecutionEnabled || !sql.getConf(SQLConf.COALESCE_PARTITIONS_ENABLED)) Map.empty
    else {
      val per   = BigInt(partitionBytes(spark))
      val parts = ((inputBytes.max(BigInt(0)) + per - 1) / per).min(maxCores(spark) * 2).min(BigInt(Int.MaxValue))
      if (parts <= BigInt(sql.numShufflePartitions)) Map.empty
      else Map(SQLConf.COALESCE_PARTITIONS_INITIAL_PARTITION_NUM.key -> parts.toString)
    }
  }

  /** `body`, a statement reading `inputBytes`, with its shuffles planned by [[conf]]. */
  def withSized[A](spark: SparkSession, inputBytes: => BigInt)(body: => A): A = {
    val sizing = Try(conf(spark, inputBytes)).getOrElse(Map.empty[String, String])
    if (sizing.isEmpty) body else MvCommandHelper.withSessionConf(spark, sizing)(body)
  }

  /** The bytes `plan` reads by its leaves' statistics, each CTE once per reference and each subquery once. A leaf with
    * no statistics counts nothing, so an unknown input never adds partitions.
    */
  def inputBytes(plan: LogicalPlan): BigInt = {
    def read(node: LogicalPlan, ctes: Map[Long, BigInt]): BigInt = node match {
      case w: WithCTE =>
        read(w.plan, w.cteDefs.foldLeft(ctes)((known, d) => known.updated(d.id, read(d.child, known))))
      case ref: CTERelationRef => ctes.getOrElse(ref.cteId, BigInt(0))
      case leaf: LeafNode =>
        Try(tableBytes(leaf).getOrElse(leaf.stats.sizeInBytes)).toOption
          .filter(_ < leaf.conf.defaultSizeInBytes)
          .getOrElse(BigInt(0))
      case other => (other.children ++ other.subqueries).map(read(_, ctes)).sum
    }
    Try(read(plan, Map.empty)).getOrElse(BigInt(0))
  }

  /** The size a Delta table's statistics report, from the checksum of the snapshot they are taken from. */
  private def tableBytes(leaf: LeafNode): Option[BigInt] = leaf match {
    case table: LogicalRelation if !table.catalogTable.exists(_.stats.nonEmpty) =>
      table.relation match {
        case HadoopFsRelation(index: TahoeLogFileIndex, _, _, _, _, _) =>
          index.deltaLog.unsafeVolatileSnapshot.checksumOpt
            .map(c => BigInt((c.tableSizeBytes * leaf.conf.fileCompressionFactor).toLong))
        case _ => None
      }
    case _ => None
  }

  /** The bytes a SQL statement reads: a MERGE's source and target, an INSERT's query. Another statement reads none
    * here, so it keeps its plan.
    */
  def statementBytes(spark: SparkSession, statement: String): BigInt = {
    def read(plan: LogicalPlan) = inputBytes(StreamingDatasetAccess.ofRows(spark, plan).queryExecution.analyzed)
    Try(spark.sessionState.sqlParser.parsePlan(statement) match {
      case merge: MergeIntoTable          => read(merge.sourceTable) + read(merge.targetTable)
      case insert: InsertIntoStatement    => read(insert.query)
      case replace: OverwriteByExpression => read(replace.query)
      case _                              => BigInt(0)
    }).getOrElse(BigInt(0))
  }

  /** The cores the cluster may grow to: its most executors times their cores. Where it doesn't configure them, as on a
    * local master, the cores it has.
    */
  def maxCores(spark: SparkSession): BigInt = {
    val conf                  = spark.sparkContext.getConf
    def positive(key: String) = conf.getOption(key).flatMap(v => Try(v.trim.toLong).toOption).filter(_ > 0L)
    val executors =
      if (conf.getBoolean("spark.dynamicAllocation.enabled", defaultValue = false))
        positive("spark.dynamicAllocation.maxExecutors").filter(_ < Int.MaxValue)
      else positive("spark.executor.instances")
    (for { n <- executors; cores <- positive("spark.executor.cores") } yield BigInt(n) * cores)
      .getOrElse(BigInt(spark.sparkContext.defaultParallelism.max(1)))
  }
}
