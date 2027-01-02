package org.openivm.spark.commands

import org.apache.spark.sql.{Column, DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Alias, And, Attribute, EqualTo, Expression, Literal, NamedExpression}
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Complete, Max}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.Inner
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  Filter,
  Join,
  LogicalPlan,
  Project,
  SubqueryAlias
}
import org.apache.spark.sql.functions.{col, lit, max, min, udf}
import org.apache.spark.sql.types.{BinaryType, DataType, DecimalType, StringType}
import org.openivm.spark.common.RefreshTypeCode

import java.nio.charset.StandardCharsets
import java.time.Instant
import java.util.Arrays
import scala.util.Try

/** Projection of all rows tied at the maximum sequence within the maximum partition: a bag, or a set under DISTINCT
  * or a GROUP BY of every column, filtered or not. Both maxima must be over the same unfiltered relation.
  */
private[commands] object LatestDistinctSnapshot {
  import ClockedCdf.{Inputs, Plan, Update}
  import DistinctPresence.{quote, SignColumn}

  @scala.annotation.tailrec
  private def base(plan: LogicalPlan): LogicalPlan = plan match {
    case a: SubqueryAlias => base(a.child)
    case p                => p
  }

  private def maximum(a: Aggregate): Option[Attribute] =
    a.aggregateExpressions.lastOption
      .collect {
        case Alias(agg: AggregateExpression, _) if agg.mode == Complete && !agg.isDistinct && agg.filter.isEmpty =>
          agg.aggregateFunction
      }
      .collect { case Max(key: Attribute) if CdfNetChangeGrouping.lossless(key.dataType) => key }

  // A GROUP BY of exactly the output columns, with no aggregate, is DISTINCT over them.
  private def groupsEveryColumn(groups: Seq[Expression], fields: Seq[NamedExpression]): Boolean = {
    val outputs = fields.map {
      case Alias(child, _) => child
      case other           => other
    }
    outputs.forall(e => !e.exists(_.isInstanceOf[AggregateExpression]) && groups.exists(_.semanticEquals(e))) &&
    groups.forall(g => outputs.exists(_.semanticEquals(g)))
  }

  def plan(spark: SparkSession, query: LogicalPlan, sources: Seq[String]): Option[Plan] = {
    if (sources.size != 1 || !query.exists(_.isInstanceOf[Aggregate])) return None
    Try {
      val source   = sources.head
      val sourceOf = WindowRefreshSources.resolve(spark, sources).get
      val root     = InlineCTE(alwaysInline = true)(query)
      val (fields, body, set) = root match {
        case Distinct(Project(fields, body)) => (fields, body, true)
        case a: Aggregate if groupsEveryColumn(a.groupingExpressions, a.aggregateExpressions) =>
          (a.aggregateExpressions, a.child, true)
        case Project(fields, body) => (fields, body, false)
        case _                     => throw new IllegalArgumentException("expected a latest-snapshot projection")
      }
      val (columns, predicate, outer) = body match {
        case Filter(condition, join: Join) => (fields, condition, join)
        case join: Join                    => (fields, Literal.TrueLiteral, join)
        case _                             => throw new IllegalArgumentException("expected a latest-snapshot join")
      }
      val grouped = base(outer.right).asInstanceOf[Aggregate]
      val inner   = grouped.child.asInstanceOf[Join]
      val scalar  = base(inner.right).asInstanceOf[Aggregate]
      require(outer.joinType == Inner && inner.joinType == Inner)
      require(Seq(outer.left, inner.left, scalar.child).forall(node => sourceOf(node).contains(source)))
      require(scalar.groupingExpressions.isEmpty && scalar.output.size == 1)
      val major = maximum(scalar).get
      val minor = maximum(grouped).get
      require(grouped.groupingExpressions.size == 1 && grouped.output.size == 2)
      require(major.name != minor.name)
      val group = grouped.groupingExpressions.head.asInstanceOf[Attribute]
      require(group.name == major.name && group.semanticEquals(grouped.aggregateExpressions.head))
      require(inner.left.outputSet.contains(group) && inner.left.outputSet.contains(minor))
      require(inner.condition.exists(_.semanticEquals(EqualTo(group, scalar.output.head))))
      def left(k: Attribute): Attribute = outer.left.output.find(_.name == k.name).get
      val joinKeys = And(EqualTo(left(major), grouped.output.head), EqualTo(left(minor), grouped.output.last))
      require(outer.condition.exists(_.semanticEquals(joinKeys)))
      require(
        (columns :+ predicate).forall(e =>
          e.references.subsetOf(outer.left.outputSet) && AppendOnlyProjection.rowLocal(e)
        )
      )
      require(root.output.forall(a => CdfNetChangeGrouping.lossless(a.dataType)))
      val names = root.output.map(_.name.toLowerCase(java.util.Locale.ROOT))
      require(names.distinct == names && !names.exists(_.startsWith("openivm_")))
      Snapshot(root, source, Project(columns, Filter(predicate, outer.left)), outer.left, major.name, minor.name, set)
    }.toOption
  }

  // A numeric maximum can still select a predicate or projected key such as hex(note).
  def textSource(plan: Plan): Option[String] = plan match {
    case s: Snapshot =>
      val used = s.projection.references ++ s.projection.child.references
      val text = s.raw.output.exists { a =>
        (a.name == s.partition || a.name == s.sequence || used.contains(a)) &&
        WindowPartitionKeys.containsText(a.dataType)
      }
      if (text) Some(s.source) else None
    case _ => None
  }

  // Consumers decode this view's change feed, whatever reader produced its rows.
  def textOutput(plan: Plan): Boolean = plan match {
    case s: Snapshot => s.frozen.output.exists(_.dataType == StringType)
    case _           => false
  }

  // Ordinary consumers receive DeltaCDFRelation text. Check both signs: a child created
  // after an invalid value was written may still need its exact bytes on DELETE.
  def requireReadableCascade(previous: DataFrame, next: DataFrame): Unit = {
    val roundTrips = udf((bytes: Array[Byte]) =>
      bytes == null || Arrays.equals(bytes, new String(bytes, StandardCharsets.UTF_8).getBytes(StandardCharsets.UTF_8))
    )
    val invalid = previous.schema.fields.iterator
      .collect {
        case f if f.dataType == StringType => !roundTrips(col(quote(f.name)).cast(BinaryType))
      }
      .reduce(_ || _)
    require(
      previous.unionByName(next).where(invalid).isEmpty,
      "An ordinary child cannot consume malformed latest-distinct CDF text"
    )
  }

  private final case class Snapshot(
      frozen: LogicalPlan,
      source: String,
      projection: Project,
      raw: LogicalPlan,
      partition: String,
      sequence: String,
      set: Boolean
  ) extends Plan {
    val reason                                         = "latest_distinct_snapshot_cdf"
    val refreshType                                    = RefreshTypeCode.GroupRecompute
    val refreshTypeName                                = "GROUP_RECOMPUTE"
    override def unchanged(previous: Instant): Boolean = true
    override def beforeImagePlans: Seq[LogicalPlan]    = Seq(raw)
    // DeltaCDFRelation decodes change rows through JVM strings, so every batch is read byte-exactly.
    override val byteExactOrder: Boolean = true

    def changes(input: Inputs): Option[Update] = {
      require(input.batches.size == 1)
      val feed    = input.read(input.batches.head)
      val current = input.pinned.initialRows(input.spark, raw)
      val part    = col(quote(partition))
      val seq     = col(quote(sequence))
      // A JVM String cannot hold invalid UTF-8, nor can a string filter pushed down to Parquet.
      // Strings cross the driver as bytes, and bind as strings only when they survive that round trip.
      def typeOf(name: String): DataType = raw.output.find(_.name == name).get.dataType
      val (partType, seqType)            = (typeOf(partition), typeOf(sequence))
      def exact(value: Column, dataType: DataType): Column =
        if (dataType == StringType) value.cast(BinaryType) else value
      def compare(column: Column, dataType: DataType, value: Any)(op: (Column, Column) => Column): Column =
        (dataType, value) match {
          case (StringType, bytes: Array[Byte]) =>
            val text = new String(bytes, StandardCharsets.UTF_8)
            if (Arrays.equals(text.getBytes(StandardCharsets.UTF_8), bytes)) op(column, lit(text))
            else op(column.cast(BinaryType), lit(bytes))
          case (StringType, _) =>
            throw new IllegalStateException(s"Latest-distinct key $column did not reach the driver as bytes")
          case (_, other) => op(column, lit(other))
        }
      def winner(rows: DataFrame, prior: Boolean = false): Option[Row] = {
        val selected = rows
          .where(part.isNotNull)
          .orderBy(part.desc, seq.desc)
          .select(exact(part, partType), exact(seq, seqType))
        if (prior && input.agedPrior.nonEmpty) input.priorRows(selected.limit(1)).collect().headOption
        else selected.take(1).headOption
      }
      def visible(rows: DataFrame, key: Option[Row]): DataFrame = {
        val atKey = key match {
          // The original equality join never matches NULL, even if MAX(sequence) was NULL.
          case Some(row) if !row.isNullAt(1) =>
            rows.filter(compare(part, partType, row(0))(_ === _) && compare(seq, seqType, row(1))(_ === _))
          case _ => rows.limit(0)
        }
        // A bag keeps every row of the winning pull; restricting both sides to the same rows keeps it exact.
        val projected = AppendOnlyProjection.projectCdfAppends(input.spark, projection, source, atKey).get
        if (set) projected.distinct() else projected
      }
      def applyDelta(old: DataFrame, next: DataFrame): Unit = {
        def signed(rows: DataFrame, sign: Int): DataFrame =
          rows.withColumn(SignColumn, lit(sign).cast(DecimalType(38, 0)))
        val changes = signed(old, -1).union(signed(next, 1))
        NetProjection.write(
          NetProjection.consolidated(changes),
          input.target,
          input.meta.location,
          input.meta.lastVersion
        )((_, _) => None)
      }
      // A partition above all CDF images cannot have changed. Otherwise bound both
      // probes at the oldest changed partition, including invalid rows. Only a moved
      // winner or a change at the current winner can publish rows.
      lazy val decision: Option[(Column, Option[Row], Option[Row])] = {
        val range = feed.agg(exact(min(part), partType), exact(max(part), partType)).head()
        if (range.isNullAt(0) || !current.where(compare(part, partType, range(1))(_ > _)).isEmpty) None
        else {
          val touched = compare(part, partType, range(0))(_ >= _)
          val old     = winner(input.before.initialRows(input.spark, raw).where(touched), prior = true)
          val next    = winner(current.where(touched))
          if (old == next && old.isEmpty) None else Some((touched, old, next))
        }
      }
      lazy val stored =
        input.spark.read.format("delta").option("versionAsOf", input.meta.lastVersion).load(input.meta.location)
      // Refuse before the caller guards or writes the target, whatever reader produced the rows.
      if (input.checkOutput && decision.nonEmpty) requireReadableCascade(stored, visible(current, winner(current)))
      Some(
        input.prepared(
          "latest_distinct_snapshot",
          () => {
            val selected = decision
            () =>
              selected.foreach { case (touched, old, next) =>
                if (old != next) {
                  // When the last winning row disappears, look up its predecessor.
                  val now = next.orElse(winner(current.where(!touched)))
                  applyDelta(stored, input.asStored(visible(current, now)))
                } else {
                  val changed = input.asStored(visible(feed, next))
                  // Both sides use the same SELECT. Give the change keys fresh expression IDs.
                  val keys = changed.select(changed.columns.toSeq.map(name => col(quote(name)).as(name)): _*).persist()
                  try {
                    if (!keys.isEmpty)
                      applyDelta(
                        UnionRepairKeys.restrict(stored, keys),
                        UnionRepairKeys.restrict(input.asStored(visible(current, next)), keys)
                      )
                  } finally keys.unpersist()
                }
              }
          }
        )
      )
    }
  }
}
