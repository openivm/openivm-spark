package org.openivm.spark.commands

import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  Cast,
  EqualTo,
  Expression,
  Literal,
  NamedExpression,
  RowNumber,
  SubqueryExpression,
  WindowExpression
}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Max, Min}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{Inner, LeftAnti, LeftOuter, LeftSemi, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  Filter,
  Join,
  LogicalPlan,
  Project,
  SubqueryAlias,
  Union,
  View,
  Window
}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.functions.{col, count, lit, udf, xxhash64}
import org.apache.spark.sql.types.StructType
import org.openivm.spark.common.MvProjectionSource
import org.openivm.spark.compiler.SparkTimeTravelSql

import scala.collection.mutable
import scala.util.control.NonFatal

/** Inserted rows that cannot change a view because they repeat rows its sources already hold.
  *
  * Projection, filtering, inner and outer joins, semi and anti joins and UNION ALL map
  * equal input row sets to equal output row sets: a repeated input row only repeats the
  * output rows the original already produced. A row set reaches the view result unchanged
  * through DISTINCT, a GROUP BY whose aggregates ignore duplicates (MIN, MAX, DISTINCT),
  * or `ROW_NUMBER() ... = 1`, which keeps one row of each partition's top-ranked set
  * (ties between distinct rows were already resolved arbitrarily by the stored result).
  *
  * When every occurrence of every changed source reaches such a dedupe through those
  * operators only, and each changed source received only insertions that repeat rows
  * it already held, on every column the query reads, the view result is unchanged.
  */
private[commands] object WindowDuplicateInserts {

  /** A changed source and the columns the query reads from it. */
  final case class Arm(source: String, columns: Seq[String])

  def plan(
      spark: SparkSession,
      querySql: String,
      sources: Seq[String],
      changedSources: Seq[String]
  ): Either[String, Seq[Arm]] =
    try analyze(spark, querySql, sources, changedSources)
    catch { case NonFatal(e) => Left(s"analysis_failed:${e.getClass.getSimpleName}") }

  private def analyze(
      spark: SparkSession,
      querySql: String,
      sources: Seq[String],
      changedSources: Seq[String]
  ): Either[String, Seq[Arm]] = {
    if (changedSources.isEmpty) return Left("no_changed_sources")
    if (SparkTimeTravelSql.hasSnapshotPin(querySql)) return Left("snapshot_pin")
    val resolver = spark.sessionState.conf.resolver
    val ids      = sources.map(source => source -> spark.sessionState.sqlParser.parseTableIdentifier(source))
    if (ids.map(_._2.table.toLowerCase(java.util.Locale.ROOT)).distinct.size != ids.size)
      return Left("ambiguous_source_names")

    def sourceFor(id: TableIdentifier): Option[String] =
      ids.collectFirst {
        case (source, candidate)
            if resolver(candidate.table, id.table) &&
              (candidate.database.isEmpty || id.database.isEmpty ||
                candidate.database.zip(id.database).forall { case (a, b) => resolver(a, b) }) =>
          source
      }

    def sourceOf(plan: LogicalPlan): Option[String] = plan match {
      case alias: SubqueryAlias                                => sourceOf(alias.child)
      case view: View if MvProjectionSource.isProjection(view) => sourceFor(view.desc.identifier)
      case relation: LogicalRelation => relation.catalogTable.flatMap(t => sourceFor(t.identifier))
      case relation: DataSourceV2Relation =>
        relation.identifier.flatMap { id =>
          val namespace = id.namespace()
          if (namespace.length > 1) None
          else sourceFor(TableIdentifier(id.name(), namespace.headOption))
        }
      case _ => None
    }

    val root = InlineCTE(alwaysInline = true)(spark.sql(querySql).queryExecution.analyzed)
    if (root.exists(_.expressions.exists(_.exists(_.isInstanceOf[SubqueryExpression]))))
      return Left("subquery_expression")

    // Every changed source occurrence with its ancestors, nearest first.
    val occurrences = mutable.ArrayBuffer.empty[(String, LogicalPlan, List[LogicalPlan])]
    def walk(node: LogicalPlan, ancestors: List[LogicalPlan]): Unit = sourceOf(node) match {
      case Some(source) =>
        if (changedSources.contains(source)) occurrences += ((source, node, ancestors))
      case None => node.children.foreach(walk(_, node :: ancestors))
    }
    walk(root, Nil)
    val reached = occurrences.map(_._1).toSet
    if (changedSources.exists(source => !reached.contains(source))) return Left("changed_source_not_referenced")

    occurrences.foreach { case (_, _, ancestors) =>
      reachesDedupe(ancestors) match {
        case Some(reason) => return Left(reason)
        case None         => ()
      }
    }

    // Columns the query reads from each changed source. Unread columns cannot affect it.
    val referenced = root.collect { case node => node.references.map(_.exprId) }.flatten.toSet
    Right(occurrences.groupBy(_._1).toSeq.map { case (source, found) =>
      val columns = found
        .flatMap(_._2.output)
        .filter(attribute => referenced.contains(attribute.exprId))
        .map(_.name)
        .distinct
      Arm(source, columns.toSeq)
    })
  }

  private def pure(node: LogicalPlan): Boolean = node.expressions.forall(_.deterministic)

  /** None when the occurrence reaches a duplicate-insensitive dedupe through set-preserving operators. */
  private def reachesDedupe(ancestors: List[LogicalPlan]): Option[String] = ancestors match {
    case Nil => Some("no_dedupe")
    case node :: rest =>
      node match {
        case _ if !pure(node)                                        => Some("nondeterministic")
        case _: Project | _: Filter | _: SubqueryAlias | _: View     => reachesDedupe(rest)
        case union: Union if !union.byName && !union.allowMissingCol => reachesDedupe(rest)
        case join: Join if Seq(Inner, LeftOuter, RightOuter, LeftSemi, LeftAnti).contains(join.joinType) =>
          reachesDedupe(rest)
        case _: Distinct                                             => None
        case aggregate: Aggregate if duplicateInsensitive(aggregate) => None
        case window: Window =>
          rankOne(window, rest) match {
            case true  => None
            case false => Some("window_not_rank_one")
          }
        case other => Some(s"operator:${other.nodeName}")
      }
  }

  private def duplicateInsensitive(aggregate: Aggregate): Boolean =
    aggregate.aggregateExpressions.forall { named =>
      named.collect { case agg: AggregateExpression => agg }.forall { agg =>
        agg.isDistinct || (agg.aggregateFunction match {
          case _: Max | _: Min => agg.filter.isEmpty
          case _               => false
        })
      }
    }

  /** A single ROW_NUMBER whose value is filtered to 1 before any other operator reads it. */
  private def rankOne(window: Window, above: List[LogicalPlan]): Boolean = {
    val rank = window.windowExpressions match {
      case Seq(alias @ Alias(WindowExpression(_: RowNumber, _), _)) => alias.toAttribute
      case _                                                        => return false
    }
    var current: Attribute = rank
    above.foreach {
      case project: Project =>
        // The rank may only pass through unchanged until the filter reads it.
        val input = current
        if (
          project.projectList.exists {
            case _: Attribute           => false
            case Alias(_: Attribute, _) => false
            case other: NamedExpression => other.references.exists(_.exprId == input.exprId)
          }
        ) return false
        project.projectList.collectFirst {
          case attribute: Attribute if attribute.exprId == input.exprId => attribute
          case alias @ Alias(attribute: Attribute, _) if attribute.exprId == input.exprId =>
            alias.toAttribute
        } match {
          case Some(next) => current = next
          case None       => return false
        }
      case _: SubqueryAlias | _: View => ()
      case filter: Filter             => return isRankOne(filter.condition, current)
      case _                          => return false
    }
    false
  }

  private def isRankOne(condition: Expression, rank: Attribute): Boolean = {
    def isRank(expression: Expression): Boolean = expression match {
      case attribute: Attribute => attribute.exprId == rank.exprId
      case cast: Cast           => isRank(cast.child)
      case _                    => false
    }
    def isOne(expression: Expression): Boolean = expression match {
      case Literal(value, _) => value != null && value.toString == "1"
      case cast: Cast        => isOne(cast.child)
      case _                 => false
    }
    condition match {
      case EqualTo(left, right) => (isRank(left) && isOne(right)) || (isOne(left) && isRank(right))
      case _                    => false
    }
  }

  /** Result of checking one source's inserted rows against the rows it already held. */
  final case class Check(proven: Boolean, insertedRows: Long, reason: String)

  /** Whether every inserted row of `deltaView` occurs more often in `current` (the source as of
    * the end of the refreshed batch) than among the insertions, on `columns`. The source scan keeps only rows whose hash a Bloom filter of
    * the inserted rows admits; the exact comparison runs on those candidates. Floating-point
    * values compare by their bits, so a signed zero or NaN payload is never treated as equal
    * to a different encoding.
    */
  def check(
      spark: SparkSession,
      current: DataFrame,
      deltaView: String,
      columns: Seq[String],
      signColumn: String
  ): Check = {
    val delta = spark.table(quote(deltaView))
    def fields(schema: StructType) =
      columns.map(name => schema.fields.find(_.name.equalsIgnoreCase(name)))
    val deltaFields   = fields(delta.schema)
    val currentFields = fields(current.schema)
    if (columns.isEmpty) return Check(proven = false, 0L, "no_columns")
    if (deltaFields.exists(_.isEmpty) || currentFields.exists(_.isEmpty))
      return Check(proven = false, 0L, "missing_columns")
    if (
      deltaFields.flatten.zip(currentFields.flatten).exists { case (d, c) =>
        d.dataType != c.dataType || !CdfNetChangeGrouping.supports(d.dataType)
      }
    ) return Check(proven = false, 0L, "column_types")

    val keyNames = columns.indices.map(i => s"openivm_dup_k$i")
    def keyed(frame: DataFrame, frameFields: Seq[Option[org.apache.spark.sql.types.StructField]]): DataFrame =
      frame.select(frameFields.flatten.zip(keyNames).map { case (field, key) =>
        CdfNetChangeGrouping.key(field).as(key)
      }: _*)
    val hash: Column = xxhash64(keyNames.map(k => col(k)): _*)

    val signed         = delta.schema.fields.exists(_.name.equalsIgnoreCase(signColumn))
    val inserted       = keyed(if (signed) delta.filter(col(quote(signColumn)) > 0) else delta, deltaFields)
    val insertedCounts = inserted.groupBy(keyNames.map(col): _*).agg(count(lit(1)).as("openivm_dup_inserted"))
    insertedCounts.persist()
    try {
      val insertedRows = insertedCounts.count()
      if (insertedRows == 0L) return Check(proven = true, 0L, "")
      val bloom = insertedCounts
        .select(hash.as("openivm_dup_hash"))
        .stat
        .bloomFilter("openivm_dup_hash", math.max(insertedRows, 1000L), 0.01)
      val admitted  = spark.sparkContext.broadcast(bloom)
      val mightHold = udf((value: Long) => admitted.value.mightContainLong(value))
      try {
        val candidates = keyed(current, currentFields).filter(mightHold(hash))
        val held       = candidates.groupBy(keyNames.map(col): _*).agg(count(lit(1)).as("openivm_dup_held"))
        val on         = keyNames.map(k => insertedCounts(k) <=> held(k)).reduce(_ && _)
        val unmatched = insertedCounts
          .join(held, on, "left_outer")
          .filter(held("openivm_dup_held").isNull || held("openivm_dup_held") <= insertedCounts("openivm_dup_inserted"))
          .limit(1)
          .count()
        Check(unmatched == 0L, insertedRows, if (unmatched == 0L) "" else "new_rows")
      } finally admitted.destroy()
    } finally insertedCounts.unpersist()
  }

  private def quote(name: String): String = "`" + name.replace("`", "``") + "`"
}
