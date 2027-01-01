package org.openivm.spark.commands

import org.apache.spark.openivm.OpenIvmSchedulerCapacity
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.Max
import org.apache.spark.sql.catalyst.plans.{Cross, Inner, LeftOuter}
import org.apache.spark.sql.catalyst.plans.logical.{
  Filter,
  Generate,
  Join,
  JoinHint,
  LogicalPlan,
  OneRowRelation,
  Project,
  RepartitionByExpression,
  Window
}
import org.apache.spark.sql.catalyst.util.ArrayData
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{ArrayType, IntegerType, LongType}
import org.openivm.spark.common.FeatureGate

import scala.util.Try

/** Move integer expansion past a window snapshot's final equality join.
  * Both sides otherwise shuffle one row per point, including for keys
  * where the right side is entirely absent.
  */
private[commands] object IntervalGridJoin extends PredicateHelper {

  case class Plan(rows: DataFrame, writers: Int)

  /** After a single-partition join, the compact rows are cheap to redistribute
    * before generating the grid. Compressed file size misses this work for
    * sparse grids. Skip the extra exchange for statically small grids.
    */
  private[commands] def writers(
      spark: SparkSession,
      upperBytes: Option[BigInt],
      unpartitioned: => Boolean,
      cumulative: Boolean = false
  ): Int = {
    val sc   = spark.sparkContext
    val conf = spark.sessionState.conf
    // AQE sizes the join on compact spans. A single span can expand to an
    // entire cumulative curve even if the join collapsed to one task.
    val coalesced = cumulative && conf.adaptiveExecutionEnabled && conf.getConf(SQLConf.COALESCE_PARTITIONS_ENABLED)
    if (
      !sc.isLocal || (conf.numShufflePartitions != 1 && !coalesced) ||
      sc.getConf.getBoolean("spark.dynamicAllocation.enabled", false) ||
      upperBytes.exists(_ <= spark.sessionState.conf.filesOpenCostInBytes)
    ) return 1
    OpenIvmSchedulerCapacity
      .concurrentTasks(sc)
      .filter(n => n > 1 && Try(unpartitioned).getOrElse(false))
      .map(n => writerBudget(spark, n))
      .getOrElse(1)
  }

  /** Avoid expanding an unpartitioned grid into enough small files to
    * immediately trigger a second, serial write. Keep headroom for sibling
    * inputs when a downstream UNION ALL preserves the scan partitions.
    * The table's compaction policy and the session settings stay intact.
    */
  private[commands] def writerBudget(spark: SparkSession, slots: Int): Int = {
    val conf = spark.sessionState.conf
    val compact = conf
      .getConf(DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED)
      .fold(FeatureGate.autoCompactEnabled(spark))(!_.equalsIgnoreCase("false"))
    val trigger = conf.getConf(DeltaSQLConf.DELTA_AUTO_COMPACT_MIN_NUM_FILES)
    if (!compact || slots < trigger) slots
    else Integer.highestOneBit(math.max(1, trigger - 1))
  }

  def rewrite(rows: DataFrame, unpartitioned: => Boolean = false): Option[Plan] = {
    if (
      !rows.queryExecution.analyzed.exists {
        case g: Generate => g.generator.isInstanceOf[Explode]
        case _           => false
      }
    ) return None
    val candidate = for {
      project <- Some(rows.queryExecution.optimizedPlan).collect {
        case p: Project if p.projectList.forall(_.deterministic) => p
      }
      input <- Some(project.child).collect {
        case j: Join if j.joinType == LeftOuter && j.hint == JoinHint.NONE && j.deterministic => j
      }
      left <- Some(input.left).collect {
        case j: Join
            if (j.joinType == Inner || j.joinType == Cross) && j.condition.isEmpty && j.hint == JoinHint.NONE =>
          j
      }
      (grid, end)   <- domain(left.right)
      (fields, gen) <- columns(input.right)
      seq           <- gen.generator match { case Explode(s: Sequence) => Some(s); case _ => None }
      if seq.stepOpt.isEmpty && seq.start.dataType == IntegerType && seq.stop.dataType == IntegerType
      if seq.deterministic && gen.child.exists(_.isInstanceOf[Window])
      generated = gen.generatorOutput.head
      point     = fields.collect { case (out, in) if in.semanticEquals(generated) => out }
      if point.size == 1 && point.head.dataType == IntegerType
      predicates <- input.condition.map(splitConjunctivePredicates)
      keys = predicates.collect {
        case EqualTo(a: Attribute, b: Attribute) if left.outputSet.contains(a) && input.right.outputSet.contains(b) =>
          a -> b
        case EqualTo(a: Attribute, b: Attribute) if left.outputSet.contains(b) && input.right.outputSet.contains(a) =>
          b -> a
      }
      if keys.size == predicates.size
      (index, group) = keys.partition { case (a, b) => grid.semanticEquals(a) && point.head.semanticEquals(b) }
      if index.size == 1 && group.nonEmpty && group.forall { case (a, b) =>
        left.left.outputSet.contains(a) && !point.head.semanticEquals(b) &&
        a.dataType == b.dataType && CdfNetChangeGrouping.lossless(a.dataType)
      }
    } yield {
      // Fresh ids keep the original R attributes available for null extension
      // *after* the join, including the columns used by the join itself.
      val values    = fields.filterNot(_._2.semanticEquals(generated)).map { case (a, b) => a -> Alias(b, a.name)() }
      val renamed   = AttributeMap(values.map { case (a, b) => a -> b.toAttribute })
      val spans     = cover(gen.child, seq, values.map(_._2), group.map(k => renamed(k._2)), end)
      val condition = group.map { case (a, b) => EqualTo(a, renamed(b)): Expression }.reduceLeft(And)
      val joined    = Join(left.left, spans, LeftOuter, Some(condition), JoinHint.NONE)
      val pos       = joined.output(joined.output.size - 3)
      val lo        = joined.output(joined.output.size - 2)
      val hi        = joined.output.last
      val elem      = AttributeReference(grid.name, IntegerType, nullable = false)()
      val points    = Sequence(Coalesce(Seq(lo, Literal(0))), Coalesce(Seq(hi, Literal(end))), None)
      // Each point contributes either one unmatched row or at most one row per input span.
      val upperBytes = for {
        base      <- left.left.maxRows
        intervals <- gen.child.maxRows
      } yield BigInt(base) * (end + 1) * math.max(1L, intervals) * rows.schema.defaultSize
      val tasks    = writers(rows.sparkSession, upperBytes, unpartitioned)
      val compact  = if (tasks > 1) RepartitionByExpression(group.map(_._1) :+ lo, joined, Some(tasks)) else joined
      val expanded = Generate(Explode(points), Nil, false, None, Seq(elem), compact)
      val result = Project(
        input.output.map { a =>
          def as(e: Expression) =
            Alias(e, a.name)(exprId = a.exprId, qualifier = a.qualifier, explicitMetadata = Some(a.metadata))
          if (grid.semanticEquals(a)) as(elem)
          else if (input.right.outputSet.contains(a)) {
            val hit = if (a.semanticEquals(point.head)) elem else renamed(a).withNullability(true)
            as(If(EqualTo(pos, Literal(0)), hit, Literal.create(null, a.dataType)))
          } else a
        },
        expanded
      )
      project.copy(child = result) -> tasks
    }
    candidate.flatMap { case (plan, tasks) =>
      Try(StreamingDatasetAccess.ofRows(rows.sparkSession, plan)).toOption
        .filter(_.schema == rows.schema)
        .map(Plan(_, tasks))
    }
  }

  private def projection(p: LogicalPlan): Option[(Seq[NamedExpression], Generate)] = p match {
    case Project(ns, gen: Generate) if !gen.outer && gen.generatorOutput.size == 1 => Some(ns -> gen)
    case gen: Generate if !gen.outer && gen.generatorOutput.size == 1              => Some(gen.output -> gen)
    case _                                                                         => None
  }

  private def columns(p: LogicalPlan): Option[(Seq[(Attribute, Attribute)], Generate)] = projection(p).flatMap {
    case (names, g) =>
      val direct = names.collect {
        case a: Attribute               => a             -> a
        case a @ Alias(b: Attribute, _) => a.toAttribute -> b
      }
      if (direct.size == names.size) Some(direct -> g) else None
  }

  private[commands] def domain(grid: LogicalPlan): Option[(Attribute, Int)] = for {
    (names, g) <- projection(grid)
    if names.size == 1 && g.child.isInstanceOf[OneRowRelation]
    expr = names.head
    attr = g.generatorOutput.head
    if expr.dataType == IntegerType && (expr match {
      case Alias(c: Cast, _)      => c.child.semanticEquals(attr) && attr.dataType == LongType
      case Alias(a: Attribute, _) => a.semanticEquals(attr)
      case a: Attribute           => a.semanticEquals(attr)
      case _                      => false
    })
    values <- g.generator match {
      case Explode(Literal(a: ArrayData, ArrayType(dt, _))) if dt == IntegerType || dt == LongType => Some(a)
      case _                                                                                       => None
    }
    if values.numElements() > 1 && (0 until values.numElements()).forall(i =>
      !values.isNullAt(i) && (if (attr.dataType == IntegerType) values.getInt(i) == i
                              else values.getLong(i) == i.toLong)
    )
  } yield expr.toAttribute -> (values.numElements() - 1)

  /** For every input span emit one match, plus each gap in the union
    * exactly once. Sorting by (lo, hi) makes a tie immaterial to both of
    * the window calculations. Overlapping matches stay separate.
    */
  private def cover(
      input: LogicalPlan,
      seq: Sequence,
      values: Seq[Alias],
      keys: Seq[Attribute],
      end: Int
  ): LogicalPlan = {
    val first  = Literal(0)
    val last   = Literal(end)
    val one    = Literal(1)
    val bounds = Seq(seq.start, seq.stop)
    val lo     = Alias(Greatest(Seq(first, Least(bounds))), "lo")()
    val hi     = Alias(Least(Seq(last, Greatest(bounds))), "hi")()
    // Keep Spark's null and oversized-array behavior, including descending sequences.
    val nonNullKeys = values
      .filter(v => keys.exists(_.semanticEquals(v.toAttribute)))
      .map(v => IsNotNull(v.child): Expression)
      .reduceLeft(And)
    val valid = Filter(If(nonNullKeys, GreaterThan(Size(seq, legacySizeOfNull = false), first), Literal(false)), input)
    val clipped = Filter(LessThanOrEqual(lo.toAttribute, hi.toAttribute), Project(values ++ Seq(lo, hi), valid))
    val order   = Seq(lo, hi).map(x => SortOrder(x.toAttribute, Ascending))
    def over(e: Expression, start: Expression, finish: Expression) =
      WindowExpression(e, WindowSpecDefinition(keys, order, SpecifiedWindowFrame(RowFrame, start, finish)))
    val prev = Alias(over(Max(hi.toAttribute).toAggregateExpression(), UnboundedPreceding, Literal(-1)), "prev")()
    val next =
      Alias(over(Lead(lo.toAttribute, one, Literal.create(null, IntegerType), ignoreNulls = false), one, one), "next")()
    val steps    = Window(Seq(prev, next), keys, order, clipped)
    val pm       = Coalesce(Seq(prev.toAttribute, Literal(-1)))
    val top      = Greatest(Seq(pm, hi.toAttribute))
    val pos      = AttributeReference("piece", IntegerType, nullable = false)()
    val parts    = Generate(Explode(CreateArray(Seq(first, one, Literal(2)))), Nil, false, None, Seq(pos), steps)
    val matchRow = EqualTo(pos, first)
    val leading  = EqualTo(pos, one)
    val trailing = EqualTo(pos, Literal(2))
    val gap      = And(leading, LessThan(Add(pm, one), lo.toAttribute))
    val tail     = And(trailing, And(IsNull(next.toAttribute), LessThan(top, last)))
    val start    = If(matchRow, lo.toAttribute, If(leading, Add(pm, one), Add(top, one)))
    val stop     = If(matchRow, hi.toAttribute, If(leading, Subtract(lo.toAttribute, one), last))
    Project(
      values.map(_.toAttribute) ++ Seq(pos, Alias(start, "start")(), Alias(stop, "stop")()),
      Filter(Or(matchRow, Or(gap, tail)), parts)
    )
  }
}
