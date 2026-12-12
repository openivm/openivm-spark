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
  MvProjectionSource,
  RewriteLineage,
  TwoLevelCountState
}

import scala.util.control.NonFatal

/** Maintains the narrow aggregate of grouped validation counts in a full query. The
  * rest of the query still runs against its usual pinned input snapshots.
  */
private[commands] object TwoLevelCountRefresh {
  private val RowCount          = 1
  private val GrainCount        = 2
  private val FlagCount         = 3
  private val NullCount         = 4
  private val Weight            = ProjectedFullRefreshChanges.Weight
  private val BinaryFlag        = "__ivm_two_level_flag"
  private val RebuildableReplay = Set("previous_witness", "cdf_unavailable", "cdf_exceeds_snapshot")

  def enabled(spark: SparkSession): Boolean = {
    val conf = spark.sparkContext.getConf
    conf.getBoolean(ClockedUnionInputs.EnabledKey, false) &&
    conf.getBoolean("spark.openivm.refresh.twoLevelCount.enabled", true)
  }

  private final case class Shape(
      outer: Aggregate,
      inner: Aggregate,
      keys: Vector[Attribute],
      group: Int,
      indicator: Expression,
      nullKeys: Vector[Int],
      outputFields: Seq[Int]
  ) {
    def required: Seq[Attribute] = {
      val ids = (keys ++ indicator.references.toSeq).map(_.exprId).toSet
      inner.child.output.filter(attr => ids(attr.exprId))
    }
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

  /** Follow each consumer attribute through the pinned projections to the exact Delta column. */
  private def snapshotSource(
      spark: SparkSession,
      shape: Shape,
      snapshots: CdfCreateSnapshots.Captured
  ): Option[(CdfCreateSnapshots.Source, Seq[(Attribute, String)])] = {
    def scan(node: LogicalPlan, columns: Seq[Attribute]): Option[(LogicalRelation, Seq[Attribute])] = node match {
      case leaf: LogicalRelation if columns.forall(a => leaf.output.exists(_.exprId == a.exprId)) =>
        Some(leaf -> columns)
      case alias: SubqueryAlias => scan(alias.child, columns)
      case p: Project =>
        val mapped = columns.map { attr =>
          p.projectList.find(_.exprId == attr.exprId).map(unalias) match {
            case Some(input: Attribute) => input
            case _                      => return None
          }
        }
        scan(p.child, mapped)
      case _ => None
    }
    val resolver = spark.sessionState.conf.resolver
    for {
      scanned <- scan(shape.inner.child, shape.required)
      (leaf, physical) = scanned
      log <- DeltaTableVersion.deltaLogFromPlan(leaf)
      matches = snapshots.sources.filter(s => s.tracked && new Path(s.dataPath) == log.dataPath)
      if matches.size == 1
    } yield {
      val source = matches.head
      val names  = MvProjectionSource.outputNames(spark, source.name)
      val columns = physical.zip(shape.required).map { case (stored, attr) =>
        val public = source.schema.fields.filter(f => resolver(names.physical(f.name), stored.name))
        if (public.length != 1 || public.head.dataType != attr.dataType) return None
        attr -> public.head.name
      }
      source -> columns
    }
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
    def attribute(attr: Attribute): Attribute = {
      val bound = input.output.find(_.exprId == attr.exprId).get
      require(bound.dataType == attr.dataType, "grouped source projection changed")
      bound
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
      mark: String => Unit,
      initialLoad: Boolean = false
  ): Option[DataFrame] = try {
    def reject(reason: String): Option[DataFrame] = {
      mark(s"rejected_$reason")
      None
    }
    val inlined = InlineCTE(alwaysInline = true)(rows.queryExecution.analyzed)
    val candidates = inlined.collect { case node: Aggregate => matchShape(node) }.flatten.flatMap { shape =>
      snapshotSource(spark, shape, captured).map(shape -> _)
    }
    if (candidates.size != 1) return reject("source_lineage")
    val (shape, (source, columns)) = candidates.head
    val log = DeltaTableVersion.deltaLogOption(spark, source.dataPath).getOrElse(return reject("producer_log"))
    val producer = MvCatalog
      .lookup(spark, spark.sessionState.sqlParser.parseTableIdentifier(source.name))
      .getOrElse(return reject("producer_catalog"))
    if (new Path(producer.location) != log.dataPath) return reject("producer_path")
    // The old implementation keyed the CDF by the consumer alias. Invalidate those cursors.
    val identity = RewriteLineage.sha256Utf8(
      "lineage-v2\n" + query + "\n" + FullSourceSnapshot.settings(spark) +
        "\n" + source.name + "\n" + source.tableId + "\n" + source.dataPath +
        "\n" + source.schema.json + "\n" + columns.map(_._2).mkString("\n")
    )
    val state      = new TwoLevelCountState.Store(spark, view)
    val previous   = state.cursor
    val compatible = previous.filter(_.identity == identity)
    if (compatible.exists(_.version > source.version)) return reject("older_snapshot")
    val same = compatible.exists(_.version == source.version)
    val replay = compatible.filter(_.version < source.version).map { p =>
      val bound = log.getSnapshotAt(source.version).sizeInBytes
      ProjectedFullRefreshChanges
        .read(
          spark,
          log,
          producer.querySql,
          producer.sourceTables,
          p.version,
          source.version,
          columns.map(_._2).distinct,
          maxScanBytes = math.max(bound, spark.sessionState.conf.filesMaxPartitionBytes)
        )
        .map { frame =>
          val plan = frame.queryExecution.analyzed
          val projected = columns.map { case (attr, name) =>
            val source = plan.output.find(_.name == name).get
            Alias(source, attr.name)(
              exprId = attr.exprId,
              qualifier = attr.qualifier,
              explicitMetadata = Some(attr.metadata)
            )
          }
          Project(projected :+ plan.output.find(_.name == Weight).get, plan)
        }
    }
    val replayFailure = replay.flatMap(_.left.toOption)
    replayFailure.filterNot(RebuildableReplay).foreach(reason => return reject(reason))
    val changes   = replay.flatMap(_.toOption)
    val bootstrap = !same && changes.isEmpty
    if (bootstrap) {
      if (!initialLoad && previous.nonEmpty && compatible.isEmpty) return reject("index_identity")
      if (!FullRefreshInputWitness.at(log, source.version).exists(_.sources.forall(_.schemaDigest.nonEmpty)))
        return reject("producer_witness")
      val producerPlan = spark.sql(producer.querySql).queryExecution.analyzed
      if (!ClockedUnionInputs.eligible(spark, producerPlan, producer.sourceTables)) return reject("producer_plan")
      // The full writer already needs the fine-grained aggregate from this exact snapshot.
      // Build it once and use the indexed result in that write, including recovery after an unusable range.
      if (!initialLoad) mark("rebootstrap_" + replayFailure.getOrElse("missing_index"))
    }
    mark(if (same) "attempt_same_snapshot" else if (bootstrap) "attempt_bootstrap" else "attempt_signed_changes")
    val aggregates = state.applyChanges(identity, source.version, previous, bootstrap) {
      val input    = changes.getOrElse(shape.inner.child)
      val delta    = grouped(spark, shape, input, signed = !bootstrap)
      val keys     = shape.keys.zipWithIndex.map { case (key, i) => BoundReference(i, key.dataType, nullable = true) }
      val group    = keys(shape.group)
      val nullKeys = shape.nullKeys
      val width    = keys.size
      delta.queryExecution.toRdd.mapPartitions { rows =>
        val keyProjection   = UnsafeProjection.create(keys)
        val groupProjection = UnsafeProjection.create(Seq(group))
        val encoder         = Base64.getEncoder
        rows.map { row =>
          // Both the input row and the projection use reusable task buffers.
          TwoLevelCountState.Delta(
            keyProjection(row).copy().getBytes,
            encoder.encodeToString(groupProjection(row).getBytes),
            nullKeys.exists(row.isNullAt),
            row.getLong(width),
            row.getLong(width + 1)
          )
        }
      }.toLocalIterator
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
  } catch {
    case NonFatal(error) =>
      mark(s"failed_${error.getClass.getSimpleName}")
      None
  }
}
