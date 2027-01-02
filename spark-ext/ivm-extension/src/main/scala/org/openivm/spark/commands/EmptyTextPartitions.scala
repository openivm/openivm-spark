package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Distinct, LogicalPlan, Project}
import org.apache.spark.sql.delta.{DeltaColumnMapping, Snapshot}
import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.types.{StringType, StructField}
import org.openivm.spark.common._

import scala.util.Try

/** Delta stores an empty text partition key as NULL. A refresh that looks for the stored rows of an empty key then finds
  * none and leaves them beside the new ones (#819). Only the shapes [[repaired]] names replace such rows, so any other
  * view whose definition gives an empty key refuses the refresh. A table whose files hold no NULL key needs no check, and
  * neither does one whose NULL keys a refresh found to be the definition's own.
  */
private[commands] object EmptyTextPartitions {

  /** The version of the view's table, as `<table id>@<version>`, whose NULL text partition keys are all NULL in the
    * definition's rows too.
    */
  val Property = "_ivm_null_text_partitions_proven_v1"

  private val Proven = "(.+)@([0-9]+)".r

  def columns(target: Snapshot): Seq[StructField] =
    target.metadata.partitionSchema.fields.toSeq.filter(_.dataType.isInstanceOf[StringType])

  /** Whether a refresh of the view replaces the stored rows of an empty key and of NULL together, or refuses itself. */
  def repaired(meta: MvMetadata, query: LogicalPlan): Boolean = {
    def grouped(plan: LogicalPlan): Boolean = plan match {
      case Project(_, child)           => grouped(child)
      case _: Aggregate | _: Distinct => true
      case _                           => false
    }
    val plan       = EliminateSubqueryAliases(InlineCTE(alwaysInline = true)(query))
    val subscribed = meta.properties.contains(DeltaSourcePolicy.Property)
    val clocked    = meta.properties.contains(ClockedCdf.Property)
    !meta.queryHasJoin && plan.collectLeaves().size == 1 && (meta.refreshType match {
      case RefreshTypeCode.SimpleProjection                               => !clocked || subscribed
      case RefreshTypeCode.AggregateGroup | RefreshTypeCode.GroupRecompute => !clocked && grouped(plan)
      case _                                                              => false
    })
  }

  /** Whether a commit after `version` wrote rows with a NULL text partition key. A commit that can't be read may have. */
  def wroteNull(head: Snapshot, version: Long): Boolean = {
    val keys = columns(head).map(field => DeltaColumnMapping.getPhysicalName(field))
    head.version > version && Try(
      head.deltaLog
        .getChanges(version + 1L, failOnDataLoss = true)
        .takeWhile(_._1 <= head.version)
        .exists(_._2.exists {
          case add: AddFile => add.dataChange && keys.exists(key => add.partitionValues.get(key).forall(_ == null))
          case _            => false
        })
    ).getOrElse(true)
  }

  /** Whether `base` holds a NULL text partition key that no refresh has compared with the definition's. */
  def unproven(meta: MvMetadata, base: Snapshot): Boolean = {
    val proven = meta.properties.get(Property).exists {
      case Proven(id, version) =>
        id == base.metadata.id && version.toLong <= base.version && !wroteNull(base, version.toLong)
      case _ => false
    }
    !proven && {
      val keys = columns(base).map(field => col("partitionValues").getItem(DeltaColumnMapping.getPhysicalName(field)))
      !base.allFiles.where(keys.map(_.isNull).reduce(_ || _)).limit(1).isEmpty
    }
  }

  def record(head: Snapshot): (String, String) = Property -> s"${head.metadata.id}@${head.version}"

  /** The first text partition column in which the rows `query` gives at `versions` of its inputs hold an empty key. */
  def emptyColumn(
      spark: SparkSession,
      meta: MvMetadata,
      query: LogicalPlan,
      versions: Map[String, Long],
      clock: Option[Long],
      target: Snapshot
  ): Option[String] = {
    val bound   = clock.fold(query)(micros => EvaluationClock.bind(spark, query, micros).getOrElse(query))
    val schemas = MvCommandHelper.collectSourceSchemas(query)._2
    val cut     = CdfCreateSnapshots.capture(spark, meta.sourceTables, schemas, Nil, bound).atVersions(versions)
    emptyColumn(cut.initialRows(spark, bound), meta, target)
  }

  def emptyColumn(rows: DataFrame, meta: MvMetadata, target: Snapshot): Option[String] = {
    val names = PublicOutputNames.of(meta.properties)
    columns(target).map(field => names.publicName(field.name)).find { name =>
      !rows.where(col(DistinctPresence.quote(name)) === lit("")).limit(1).isEmpty
    }
  }

  def refusal(view: String, column: String): AnalysisException =
    new AnalysisException(
      "_LEGACY_ERROR_TEMP_2273",
      Map(
        "message" -> (s"MATERIALIZED_VIEW_EMPTY_PARTITION_KEY: Materialized view $view is partitioned by `$column`, and " +
          s"its definition gives rows in which `$column` is an empty string. Delta stores an empty partition key as " +
          s"NULL, so this refresh could not tell those rows from the ones it must replace. It left the view's rows and " +
          s"its source cursors as they were. Give the column as NULLIF(`$column`, '') in the view's definition and " +
          s"create the view again, or remove the empty values from its inputs and then REFRESH it.")
      )
    )
}
