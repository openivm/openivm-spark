package org.openivm.spark.analyzer

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.analysis.ResolvedTable
import org.apache.spark.sql.catalyst.expressions.Attribute
import org.apache.spark.sql.catalyst.plans.logical.{
  Command,
  DeltaDelete,
  DeltaMergeInto,
  DeltaUpdateTable,
  LogicalPlan,
  TruncateTable
}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.streaming.WriteToStream
import org.apache.spark.sql.delta.{DeltaOperations, DeltaTable, OptimisticTransaction}
import org.apache.spark.sql.delta.actions.{Action, AddFile, Metadata, RemoveFile}
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.delta.files.TahoeLogFileIndex
import org.apache.spark.sql.delta.sources.DeltaSink
import org.apache.spark.sql.execution.command.LeafRunnableCommand
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.execution.streaming.Sink
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}
import org.openivm.spark.common.{
  DeltaSourcePolicy,
  FeatureGate,
  MvCatalog,
  OpenIvmRetainedInputWriteException,
  RewriteLineage
}

import java.util.Locale
import scala.jdk.CollectionConverters._

/** The guard surrounds execution, not analysis: Delta exposes the actual proposed metadata and removals at commit. */
private[spark] class RetainedInputWriteGuard(session: SparkSession) extends Rule[LogicalPlan] {
  override def apply(plan: LogicalPlan): LogicalPlan =
    if (!RetainedInputWriteGuard.enabled(session) || RetainedInputWriteGuard.executing.get()) plan
    else
      plan match {
        case _: GuardedRetainedInputCommand => plan
        case stream: WriteToStream =>
          stream.sink match {
            case sink: DeltaSink => stream.copy(sink = new GuardedRetainedInputSink(sink))
            case _               => plan
          }
        case _: Command | _: DeltaDelete | _: DeltaUpdateTable | _: DeltaMergeInto if plan.resolved =>
          GuardedRetainedInputCommand(plan)
        case _ => plan
      }
}

private[spark] object RetainedInputWriteGuard {
  val EnabledSetting                  = "spark.openivm.deltaInputs.writeGuard.enabled"
  val ApprovalSetting                 = "spark.openivm.deltaInputs.writeGuard.approvedReset"
  val executing: ThreadLocal[Boolean] = ThreadLocal.withInitial(() => false)
  private val json                    = new ObjectMapper()

  def enabled(spark: SparkSession): Boolean =
    FeatureGate.enabled(spark) && spark.conf.get(EnabledSetting, "false").toBoolean

  def run[A](spark: SparkSession)(body: => A): A =
    if (!enabled(spark) || executing.get()) body
    else {
      executing.set(true)
      try RetainedInputWriteTransactions.guard(spark)(body)
      finally executing.set(false)
    }

  def beforePlanning(spark: SparkSession, command: LogicalPlan): Unit = command match {
    case truncate: TruncateTable =>
      val logs = truncate.table.collect {
        case DeltaTable(index: TahoeLogFileIndex) => index.deltaLog
        case relation: DataSourceV2Relation if relation.table.isInstanceOf[DeltaTableV2] =>
          relation.table.asInstanceOf[DeltaTableV2].deltaLog
        case relation: ResolvedTable if relation.table.isInstanceOf[DeltaTableV2] =>
          relation.table.asInstanceOf[DeltaTableV2].deltaLog
      }
      logs.distinct.foreach { log =>
        val txn   = log.startTransaction(None)
        val views = dependents(spark, txn)
        if (views.nonEmpty) check(spark, txn, views, Nil, DeltaOperations.Truncate())
      }
    case _ => ()
  }

  private def path(spark: SparkSession, value: String): String = {
    val input = new Path(value)
    input
      .getFileSystem(spark.sessionState.newHadoopConf())
      .makeQualified(input)
      .toUri
      .normalize()
      .toString
      .stripSuffix("/")
  }

  /** Read persisted subscriptions rather than the current session's skip-list defaults or a table's spelling. */
  def dependents(spark: SparkSession, txn: OptimisticTransaction): Seq[String] = {
    val target = path(spark, txn.deltaLog.dataPath.toString)
    MvCatalog
      .listReadOnly(spark)
      .filter { view =>
        view.properties.get(DeltaSourcePolicy.Property).exists { encoded =>
          val sources = json.readTree(encoded).get("sources")
          require(sources != null && sources.isArray, "Invalid retained Delta input subscription")
          sources.elements().asScala.exists { source =>
            require(source.path("skip_change_commits").isBoolean, "Invalid retained Delta input policy")
            source.get("skip_change_commits").asBoolean() && {
              require(source.path("path").isTextual, "Invalid retained Delta input path")
              path(spark, source.get("path").asText()) == target
            }
          }
        }
      }
      .map(_.name.unquotedString)
      .distinct
      .sorted
  }

  private def changedTypes(before: DataType, after: DataType, prefix: String): Seq[String] = (before, after) match {
    case (left: StructType, right: StructType) =>
      left.fields.toSeq.flatMap { field =>
        val name = if (prefix.isEmpty) field.name else s"$prefix.${field.name}"
        right.fields.find(_.name.equalsIgnoreCase(field.name)) match {
          case None        => Seq(s"dropped column $name")
          case Some(found) => changedTypes(field.dataType, found.dataType, name)
        }
      }
    case (ArrayType(left, _), ArrayType(right, _)) => changedTypes(left, right, s"$prefix[]")
    case (MapType(lk, lv, _), MapType(rk, rv, _)) =>
      changedTypes(lk, rk, s"$prefix.key") ++ changedTypes(lv, rv, s"$prefix.value")
    case (left, right) if left == right => Nil
    case (left, right)                  => Seq(s"changed type of $prefix from ${left.sql} to ${right.sql}")
  }

  private def definitionHash(txn: OptimisticTransaction, metadata: Metadata, op: DeltaOperations.Operation): String = {
    val definition = json.createObjectNode()
    definition.put("path", txn.deltaLog.dataPath.toUri.normalize().toString)
    definition.put("table_id", txn.snapshot.metadata.id)
    definition.put("version", txn.snapshot.version)
    definition.put("operation", op.name)
    val parameters = definition.putObject("parameters")
    op.jsonEncodedValues.toSeq.sortBy(_._1).foreach { case (key, value) => parameters.put(key, value) }
    definition.put("schema", metadata.schemaString)
    val partitions = definition.putArray("partitions")
    metadata.partitionColumns.foreach(partitions.add)
    val properties = definition.putObject("properties")
    metadata.configuration.toSeq.sortBy(_._1).foreach { case (key, value) => properties.put(key, value) }
    RewriteLineage.sha256Utf8(json.writeValueAsString(definition))
  }

  def check(
      spark: SparkSession,
      txn: OptimisticTransaction,
      views: Seq[String],
      actions: Seq[Action],
      op: DeltaOperations.Operation
  ): Boolean = {
    val metadata  = actions.collectFirst { case value: Metadata => value }.getOrElse(txn.metadata)
    val operation = op.name.toUpperCase(Locale.ROOT)
    val parameters = op.jsonEncodedValues.map { case (key, value) =>
      key.toLowerCase(Locale.ROOT) -> value.toLowerCase(Locale.ROOT).replace("\"", "")
    }
    val replacement = operation.replaceAll("[\\s_]", "").matches("(CREATEOR)?REPLACETABLE(ASSELECT)?")
    val overwrite = operation == "TRUNCATE" ||
      (operation == "WRITE" && parameters.get("mode").contains("overwrite")) ||
      (operation == "STREAMING UPDATE" && parameters.get("outputmode").contains("complete"))
    val schemaChanges = changedTypes(txn.snapshot.metadata.schema, metadata.schema, "")
    val emptyDelete = operation == "DELETE" && {
      val unconditional =
        parameters.get("predicate").forall(value => value == "[]" || value == "[true]" || value == "true")
      val removed = actions.collect { case value: RemoveFile if value.dataChange => value.path }.toSet
      // A DV update can keep an AddFile whose every physical row is deleted.
      val addsRows = actions.exists {
        case value: AddFile => value.dataChange && !value.numLogicalRecords.contains(0L)
        case _              => false
      }
      unconditional || (!addsRows && removed.nonEmpty &&
        txn.snapshot.allFiles
          .filter(file => !file.numLogicalRecords.contains(0L))
          .select("path")
          .collect()
          .forall(row => removed(row.getString(0))))
    }
    val destructive = replacement || overwrite || emptyDelete || schemaChanges.nonEmpty
    if (destructive) {
      val hash     = definitionHash(txn, metadata, op)
      val approval = s"${txn.snapshot.metadata.id}:$hash"
      // DELETE is not a reader-side reset. Use an approved empty overwrite instead, so #684 sees the reset.
      val approved = !emptyDelete && spark.conf.synchronized {
        if (spark.conf.getOption(ApprovalSetting).contains(approval)) {
          spark.conf.unset(ApprovalSetting)
          true
        } else false
      }
      if (!approved)
        throw new OpenIvmRetainedInputWriteException(
          txn.deltaLog.dataPath.toString,
          views,
          op.name,
          schemaChanges,
          hash,
          approval,
          emptyDelete
        )
    }
    // Disjoint partial deletes must not jointly empty the retained input.
    destructive || operation == "DELETE"
  }
}

private[spark] case class GuardedRetainedInputCommand(command: LogicalPlan) extends LeafRunnableCommand {
  override lazy val output: Seq[Attribute] = command.output
  override def run(spark: SparkSession): Seq[Row] =
    RetainedInputWriteGuard.run(spark) {
      RetainedInputWriteGuard.beforePlanning(spark, command)
      spark.sessionState.executePlan(command).executedPlan.executeCollectPublic().toSeq
    }
}

private[spark] class GuardedRetainedInputSink(sink: DeltaSink) extends Sink {
  override def addBatch(batchId: Long, data: DataFrame): Unit =
    RetainedInputWriteGuard.run(data.sparkSession)(sink.addBatch(batchId, data))
}
