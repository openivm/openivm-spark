package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, Column, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, Distinct, LeafNode, LogicalPlan, Project}
import org.apache.spark.sql.delta.{DeltaColumnMapping, OptimisticTransaction}
import org.apache.spark.sql.delta.actions.{Action, AddCDCFile, AddFile, Metadata, RemoveFile}
import org.apache.spark.sql.functions.{col, lit, octet_length, raise_error, udf, when}
import org.apache.spark.sql.types.{StringType, StructField, StructType}
import org.apache.spark.util.LongAccumulator
import org.openivm.spark.common.{MvMetadata, RefreshTypeCode}

/** Delta stores an empty text partition key as NULL. A refresh that later looks for the stored rows of the empty key
  * finds none and leaves them beside the new ones (#819). Only the shapes [[repaired]] names replace such rows. A
  * refresh of any other view replaces them in its own commit (see [[Replacement]]). Where it can't, as in CREATE, the
  * write fails on the first row with an empty key, before it commits anything.
  */
private[commands] object EmptyTextPartitions {
  private val Code = "MATERIALIZED_VIEW_EMPTY_PARTITION_KEY"

  /** The table ID of a view that stored a row of an empty text partition key in its last refresh, or `none`. */
  val Property = "_ivm_empty_text_partitions_v1"

  /** Replaces the stored rows with a NULL text partition key by the ones `definition`, the view's rows at the end of a
    * refresh, gives: in the commit that writes the refresh's rows, so that no reader sees the two apart. It does so
    * once an empty key was stored or is written. NULL keys alone change nothing.
    */
  final class Replacement(held: Boolean, definition: => DataFrame) {
    private lazy val rows = definition
    private var replaces  = held
    private var committed = false
    private var seen      = Option.empty[LongAccumulator]

    /** Whether rows an earlier refresh left may still be stored, because this one committed nothing. */
    def pending: Boolean = held && !committed

    def record(table: String): Option[(String, String)] =
      if (replaces) Some(Property -> (if (empty) table else "none")) else None

    private var keys = Seq.empty[String]
    private lazy val empty =
      !rows.where(keys.map(key => col(DistinctPresence.quote(key)) === lit("")).reduce(_ || _)).limit(1).isEmpty

    /** `written`, whose evaluation notes an empty value in one of `columns`. Any other row costs a length check. */
    def noting(written: DataFrame, columns: Seq[String]): DataFrame =
      if (replaces) written
      else {
        val count = seen.getOrElse(written.sparkSession.sparkContext.longAccumulator)
        seen = Some(count)
        val note  = udf { (value: String) => count.add(1L); value }
        mapped(written, columns)((value, _) => when(octet_length(value) === 0, note(value)).otherwise(value))
      }

    def apply(txn: OptimisticTransaction, actions: Seq[Action]): Seq[Action] = {
      val target   = txn.snapshot
      val physical = partitionFields(target.metadata).map(field => DeltaColumnMapping.getPhysicalName(field))
      keys = partitionFields(target.metadata).map(_.name)
      def stored(values: Map[String, String]) = physical.exists(key => values.get(key).forall(_ == null))
      if (!replaces && seen.forall(_.isZero)) actions
      else {
        replaces = true
        committed = true
        val names  = target.schema.fieldNames.toSeq.map(name => col(DistinctPresence.quote(name)))
        val files  = target.allFiles.where(physical.map(key => col("partitionValues").getItem(key).isNull).reduce(_ || _))
        val old    = files.collect().toSeq
        val prior  = txn.deltaLog.createDataFrame(target, old, isStreaming = false).select(names: _*)
        val nulls  = keys.map(key => col(DistinctPresence.quote(key)))
        val region = rows.where(nulls.map(key => key.isNull || key === lit("")).reduce(_ || _))
        val current = NetProjection.storedPartitions(region, keys.toSet).select(names: _*)
        val removed = prior.exceptAll(current)
        val added   = current.exceptAll(prior)
        val paths   = old.map(_.path).toSet
        val kept = actions.filter {
          case add: AddFile       => !stored(add.partitionValues)
          case remove: RemoveFile => !paths(remove.path)
          case change: AddCDCFile => !stored(change.partitionValues)
          case _                  => true
        }
        if (removed.isEmpty && added.isEmpty) kept
        else {
          val now = System.currentTimeMillis()
          // Readers of a commit with change files read those alone, so they have to hold this change as well.
          val changes =
            if (!actions.exists(_.isInstanceOf[AddCDCFile])) Nil
            else
              txn.writeFiles(
                removed.withColumn("_change_type", lit("delete")).unionAll(added.withColumn("_change_type", lit("insert")))
              )
          kept ++ old.map(_.removeWithTimestamp(now)) ++ txn.writeFiles(current) ++ changes
        }
      }
    }
  }

  def held(properties: Map[String, String], table: String): Boolean = properties.get(Property).contains(table)

  /** The rows `query` gives at `versions` of the inputs and, for a view that reads the clock, at `clock`. */
  def rows(
      spark: SparkSession,
      meta: MvMetadata,
      query: LogicalPlan,
      versions: Map[String, Long],
      clock: Option[Long]
  ): DataFrame = {
    val bound   = clock.flatMap(EvaluationClock.bind(spark, query, _)).getOrElse(query)
    val schemas = MvCommandHelper.collectSourceSchemas(query)._2
    CdfCreateSnapshots
      .capture(spark, meta.sourceTables, schemas, Nil, bound)
      .atVersions(versions)
      .initialRows(spark, bound)
  }

  private def partitionFields(metadata: Metadata): Seq[StructField] =
    metadata.partitionSchema.fields.toSeq.filter(_.dataType.isInstanceOf[StringType])

  def columns(partitions: StructType): Seq[String] =
    partitions.fields.toSeq.filter(_.dataType.isInstanceOf[StringType]).map(_.name)

  /** Whether a refresh of the view `query` defines replaces the stored rows of an empty key and of NULL together, or
    * refuses itself.
    */
  def repaired(query: LogicalPlan, refreshType: Int, clocked: Boolean, subscribed: Boolean): Boolean = {
    def grouped(plan: LogicalPlan): Boolean = plan match {
      case Project(_, child)          => grouped(child)
      case _: Aggregate | _: Distinct => true
      case _                          => false
    }
    val plan        = EliminateSubqueryAliases(InlineCTE(alwaysInline = true)(query))
    def single      = plan.collectWithSubqueries { case leaf: LeafNode => leaf }.size == 1
    refreshType match {
      case RefreshTypeCode.FullRefresh | RefreshTypeCode.Static            => true
      case RefreshTypeCode.SimpleProjection                                => single && (!clocked || subscribed)
      case RefreshTypeCode.AggregateGroup | RefreshTypeCode.GroupRecompute => single && !clocked && grouped(plan)
      case _                                                               => false
    }
  }

  /** `rows`, whose evaluation fails on an empty value in one of `keys`. */
  def refusing(rows: DataFrame, keys: Seq[String], view: String): DataFrame =
    mapped(rows, keys) { (value, key) =>
      when(octet_length(value) === 0, raise_error(lit(message(view, key)))).otherwise(value)
    }

  private def mapped(rows: DataFrame, keys: Seq[String])(change: (Column, String) => Column): DataFrame = {
    val guarded = keys.map(_.toLowerCase(java.util.Locale.ROOT)).toSet
    rows.select(rows.schema.fields.toSeq.map { field =>
      val value = rows.col(DistinctPresence.quote(field.name))
      if (!guarded(field.name.toLowerCase(java.util.Locale.ROOT))) value
      else change(value, field.name).as(field.name, field.metadata)
    }: _*)
  }

  /** Runs `write`, whose refusal of an empty key it raises without the Spark job around it. */
  def explained[A](write: => A): A =
    try write
    catch {
      case error: Throwable =>
        val texts = Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null).take(32).map(_.getMessage)
        throw texts
          .collectFirst { case text if text != null && text.contains(Code) => text }
          .flatMap(text => s"$Code: [^\n]*?$End".r.findFirstIn(text))
          .fold[Throwable](error)(text => new AnalysisException("_LEGACY_ERROR_TEMP_2273", Map("message" -> text)))
    }

  private val End = "REFRESH it again\\."

  private def message(view: String, column: String): String =
    s"$Code: The definition of materialized view $view gives rows in which its partition column `$column` is an empty " +
      "string. Delta stores an empty partition key as NULL, so later refreshes couldn't tell these rows from others. " +
      s"Nothing was written. Create the view with NULLIF(..., '') around the value of `$column`, or remove the empty " +
      "values from its inputs and REFRESH it again."
}
