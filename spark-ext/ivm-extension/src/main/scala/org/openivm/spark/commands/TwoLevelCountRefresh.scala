package org.openivm.spark.commands

import java.util.Base64

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Count, Sum}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Aggregate, LocalRelation, LogicalPlan, Project, SubqueryAlias}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.functions.{col, lit, sum}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types._
import org.openivm.spark.common.{
  DeltaTableVersion,
  FullRefreshInputWitness,
  MvCatalog,
  RewriteLineage,
  TwoLevelCountState
}

import scala.util.control.NonFatal

/** Maintains the narrow aggregate of grouped validation counts in a full query. The
  * rest of the query still runs against its usual pinned input snapshots.
  */
private[commands] object TwoLevelCountRefresh {
  private val RowCount   = 1
  private val GrainCount = 2
  private val FlagCount  = 3
  private val NullCount  = 4
  private val Weight     = ProjectedFullRefreshChanges.Weight
  private val BinaryFlag = "__ivm_two_level_flag"

  private final case class Shape(
      outer: Aggregate,
      inner: Aggregate,
      keys: Vector[Attribute],
      group: Int,
      indicator: Expression,
      nullKeys: Vector[Int],
      outputFields: Seq[Int]
  ) {
    def required: Seq[String] = (keys ++ indicator.references.toSeq).map(_.name).distinct
  }

  private def unalias(expr: Expression): Expression = expr match {
    case alias: Alias => alias.child
    case other        => other
  }

  private def unwrap(plan: LogicalPlan): LogicalPlan = plan match {
    case alias: SubqueryAlias => unwrap(alias.child)
    case other                => other
  }

  private def countStar(expr: Expression): Boolean = unalias(expr) match {
    case value: AggregateExpression if !value.isDistinct && value.filter.isEmpty =>
      value.aggregateFunction match {
        case Count(Seq(literal: Literal)) => literal.value != null
        case _                            => false
      }
    case _ => false
  }

  private def sumArgument(expr: Expression): Option[Expression] = unalias(expr) match {
    case value: AggregateExpression if !value.isDistinct && value.filter.isEmpty && value.dataType == LongType =>
      value.aggregateFunction match {
        case value: Sum => Some(value.child)
        case _          => None
      }
    case _ => None
  }

  private def literalLong(expr: Expression): Option[Long] = expr match {
    case literal: Literal => Option(literal.value).collect { case value: java.lang.Number => value.longValue() }
    case cast: Cast if cast.dataType == LongType && cast.child.dataType == IntegerType => literalLong(cast.child)
    case _                                                                             => None
  }

  private def binaryPredicate(expr: Expression): Boolean = expr.deterministic && !expr.exists {
    case _: Attribute | _: Literal | _: EqualTo | _: EqualNullSafe | _: And | _: Or | _: Not | _: IsNull |
        _: IsNotNull =>
      false
    case cast: Cast => !cast.foldable
    case _          => true
  }

  private def isIndicator(expr: Expression): Boolean = expr match {
    case CaseWhen(Seq((condition, yes)), Some(no)) =>
      (expr.dataType == IntegerType || expr.dataType == LongType) && binaryPredicate(condition) &&
      literalLong(yes).exists(n => n == 0L || n == 1L) && literalLong(no).exists(n => n == 0L || n == 1L)
    case _ => false
  }

  private def nullPositions(expr: Expression, fields: Seq[(Int, Attribute)]): Option[Vector[Int]] = expr match {
    case IsNull(attr: Attribute) =>
      fields.collectFirst { case (index, key) if key.exprId == attr.exprId => Vector(index) }
    case Or(left, right) => for (a <- nullPositions(left, fields); b <- nullPositions(right, fields)) yield a ++ b
    case _               => None
  }

  private def supportedKey(attr: Attribute): Boolean = attr.dataType match {
    case StringType | IntegerType | LongType | ShortType | ByteType | DateType | TimestampType | BooleanType => true
    case _                                                                                                   => false
  }

  private def matchShape(outer: Aggregate): Option[Shape] = {
    val inner = unwrap(outer.child) match {
      case value: Aggregate => value
      case _                => return None
    }
    if (
      inner.groupingExpressions.isEmpty || !inner.groupingExpressions.forall(_.isInstanceOf[Attribute]) ||
      outer.groupingExpressions.size != 1 || outer.aggregateExpressions.size != 5
    ) return None
    val keys = inner.groupingExpressions.map(_.asInstanceOf[Attribute]).toVector
    if (
      !keys.forall(supportedKey) || keys.map(_.exprId).distinct.size != keys.size ||
      inner.aggregateExpressions.size != keys.size + 2
    ) return None
    val forwarded = keys.zipWithIndex.map { case (input, index) =>
      inner.aggregateExpressions
        .zip(inner.output)
        .collectFirst {
          case (expr, output) if unalias(expr).semanticEquals(input) => index -> output
        }
        .getOrElse(return None)
    }
    val grouping = outer.groupingExpressions.head
    val group =
      forwarded.collectFirst { case (index, key) if key.semanticEquals(grouping) => index }.getOrElse(return None)
    val counts = inner.aggregateExpressions.zip(inner.output).filter { case (expr, _) => countStar(expr) }
    val flags = inner.aggregateExpressions.zip(inner.output).flatMap { case (expr, attr) =>
      sumArgument(expr).filter(isIndicator).map(_ -> attr)
    }
    if (counts.size != 1 || flags.size != 1) return None
    val distinctCount          = counts.head._2
    val (indicator, flagCount) = flags.head
    var nullKeys               = Vector.empty[Int]
    val fields = outer.aggregateExpressions.map { field =>
      if (unalias(field).semanticEquals(grouping)) 0
      else if (countStar(field)) GrainCount
      else
        sumArgument(field) match {
          case Some(expr) if expr.semanticEquals(distinctCount) => RowCount
          case Some(expr) if expr.semanticEquals(flagCount)     => FlagCount
          case Some(CaseWhen(Seq((condition, whenNull)), Some(otherwise)))
              if whenNull.semanticEquals(distinctCount) && literalLong(otherwise).contains(0L) =>
            nullKeys = nullPositions(condition, forwarded).getOrElse(return None)
            NullCount
          case _ => return None
        }
    }
    if (fields.toSet != Set(0, RowCount, GrainCount, FlagCount, NullCount)) None
    else Some(Shape(outer, inner, keys, group, indicator, nullKeys, fields))
  }

  /** A bound, pass-through Delta input. Do not elide a filter or a computed projection. */
  private def snapshotSource(
      plan: LogicalPlan,
      snapshots: CdfCreateSnapshots.Captured
  ): Option[CdfCreateSnapshots.Source] = {
    def scan(node: LogicalPlan): Option[LogicalRelation] = node match {
      case leaf: LogicalRelation                                                       => Some(leaf)
      case alias: SubqueryAlias                                                        => scan(alias.child)
      case p: Project if p.projectList.forall(e => unalias(e).isInstanceOf[Attribute]) => scan(p.child)
      case _                                                                           => None
    }
    for {
      leaf <- scan(plan)
      log  <- DeltaTableVersion.deltaLogFromPlan(leaf)
      matches = snapshots.sources.filter(s => s.tracked && new Path(s.dataPath) == log.dataPath)
      if matches.size == 1
    } yield matches.head
  }

  def supported(plan: LogicalPlan): Boolean = try {
    InlineCTE(alwaysInline = true)(plan).exists { case node: Aggregate => matchShape(node).isDefined; case _ => false }
  } catch { case NonFatal(_) => false }

  private def field(name: String): Column = col("`" + name.replace("`", "``") + "`")

  private def grouped(
      spark: SparkSession,
      shape: Shape,
      input: LogicalPlan,
      signed: Boolean
  ): DataFrame = {
    val resolver = spark.sessionState.conf.resolver
    def attribute(attr: Attribute): Attribute = {
      val exact   = input.output.filter(_.exprId == attr.exprId)
      val matches = if (exact.nonEmpty) exact else input.output.filter(a => resolver(a.name, attr.name))
      require(matches.size == 1 && matches.head.dataType == attr.dataType, "grouped source projection changed")
      matches.head
    }
    val names      = shape.keys.indices.map(i => s"k$i")
    val keys       = shape.keys.zip(names).map { case (key, name) => Alias(attribute(key), name)() }
    val flag       = shape.indicator.transform { case attr: Attribute => attribute(attr) }
    val projected  = keys :+ Alias(flag, BinaryFlag)()
    val fields     = if (signed) projected :+ input.output.find(_.name == Weight).get else projected
    val frame      = StreamingDatasetAccess.ofRows(spark, Project(fields, input))
    val weight     = if (signed) field(Weight) else lit(1L)
    val flagWeight = weight * field(BinaryFlag).cast(LongType)
    frame
      .groupBy(names.map(field): _*)
      .agg(sum(weight).as("n"), sum(flagWeight).as("f"))
      .where(field("n") =!= 0L || field("f") =!= 0L)
  }

  def rewrite(
      spark: SparkSession,
      rows: DataFrame,
      captured: CdfCreateSnapshots.Captured,
      view: String,
      query: String,
      mark: String => Unit
  ): Option[DataFrame] = try {
    val inlined = InlineCTE(alwaysInline = true)(rows.queryExecution.analyzed)
    val candidates = inlined.collect { case node: Aggregate => matchShape(node) }.flatten.flatMap { shape =>
      snapshotSource(shape.inner.child, captured).map(shape -> _)
    }
    if (candidates.size != 1) return None
    val (shape, source) = candidates.head
    val log             = DeltaTableVersion.deltaLogOption(spark, source.dataPath).getOrElse(return None)
    if (FullRefreshInputWitness.at(log, source.version).isEmpty) return None
    val producer =
      MvCatalog.lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(source.name)).getOrElse(return None)
    if (new Path(producer.location) != log.dataPath) return None
    val identity = RewriteLineage.sha256Utf8(
      query + "\n" + FullSourceSnapshot.settings(spark) +
        "\n" + source.name + "\n" + source.tableId + "\n" + source.dataPath
    )
    val state    = new TwoLevelCountState.Store(spark, view)
    val previous = state.cursor
    if (previous.exists(p => p.identity == identity && p.version > source.version)) return None
    val same = previous.exists(p => p.identity == identity && p.version == source.version)
    val changes = previous.filter(p => p.identity == identity && p.version < source.version).flatMap { p =>
      ProjectedFullRefreshChanges
        .read(spark, log, producer.querySql, producer.sourceTables, p.version, source.version, shape.required)
    }
    val bootstrap = !same && changes.isEmpty
    val aggregates = state.applyChanges(identity, source.version, previous, bootstrap) {
      val input           = changes.map(_.queryExecution.analyzed).getOrElse(shape.inner.child)
      val delta           = grouped(spark, shape, input, signed = !bootstrap)
      val keyTypes        = shape.keys.map(_.dataType)
      val keyProjection   = UnsafeProjection.create(keyTypes.toArray)
      val groupProjection = UnsafeProjection.create(Array(keyTypes(shape.group)))
      val encoder         = Base64.getEncoder
      val width           = shape.keys.size
      // A Spark task can reuse the same row buffer for an entire result partition.
      delta.queryExecution.toRdd.map(_.copy()).toLocalIterator.map { row =>
        val keys  = InternalRow.fromSeq(keyTypes.zipWithIndex.map { case (dataType, i) => row.get(i, dataType) })
        val group = groupProjection(InternalRow(keys.get(shape.group, keyTypes(shape.group))))
        TwoLevelCountState.Delta(
          keyProjection(keys).getBytes,
          encoder.encodeToString(group.getBytes),
          shape.nullKeys.exists(row.isNullAt),
          row.getLong(width),
          row.getLong(width + 1)
        )
      }
    }
    val decoder = Base64.getDecoder
    val results = aggregates.map { case (key, totals) =>
      val bytes = decoder.decode(key)
      val row   = new UnsafeRow(1)
      row.pointTo(bytes, bytes.length)
      val keyValue = row.get(0, shape.keys(shape.group).dataType)
      val fields   = Vector(keyValue, totals.rows, totals.groups, totals.flagged, totals.nullRows)
      InternalRow.fromSeq(shape.outputFields.map(fields))
    }
    val withSummary = inlined.transformDown {
      case node if node eq shape.outer => LocalRelation(shape.outer.output, results)
    }
    mark(if (same) "same_snapshot" else if (bootstrap) "bootstrap" else "signed_changes")
    Some(StreamingDatasetAccess.ofRows(spark, withSummary))
  } catch { case NonFatal(_) => None }
}
