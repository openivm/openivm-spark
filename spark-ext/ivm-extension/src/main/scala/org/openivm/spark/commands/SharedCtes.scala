package org.openivm.spark.commands

import org.apache.spark.SparkThrowable
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Count, Max, Min, Sum}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  CTERelationDef,
  CTERelationRef,
  Deduplicate,
  Distinct,
  Filter,
  Generate,
  Join,
  LocalRelation,
  LogicalPlan,
  OneRowRelation,
  Project,
  Range,
  SetOperation,
  SubqueryAlias,
  Union,
  View,
  Window,
  WithCTE
}
import org.apache.spark.sql.catalyst.trees.TreePattern
import org.apache.spark.sql.delta.DeltaParquetFileFormat
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.execution.LogicalRDD
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types.{NumericType, StringType}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.storage.StorageLevel

import scala.collection.mutable
import scala.util.control.NonFatal

/** Spark inlines a deterministic CTE at each of its references, so a definition that reads one N times evaluates it N
  * times. This evaluates once each CTE read more than once that joins, groups, ranks or deduplicates, and every
  * reference reads those rows, duplicates included. Like Spark for a CTE it does not inline, it evaluates only the
  * rows some reference can use: the disjunction of the filters the optimizer pushes onto each reference, found with
  * the references replaced by opaque rows. A CTE read once, or one that only filters and projects, stays inlined.
  */
private[spark] object SharedCtes extends PredicateHelper with Logging {

  /** Runs `use` over `rows` with its repeatedly evaluated CTEs evaluated once, for as long as `use` runs. */
  def withShared[A](rows: DataFrame)(use: DataFrame => A): A = {
    val spark  = rows.sparkSession
    val staged = mutable.ArrayBuffer.empty[RDD[InternalRow]]
    try {
      val plan = rows.queryExecution.analyzed
      // One query reads the clock once. Its CTEs evaluated as separate queries could read different instants.
      val clocked = plan.collectWithSubqueries {
        case p if p.expressions.exists(_.containsPattern(TreePattern.CURRENT_LIKE)) => p
      }.nonEmpty
      val shared =
        if (clocked) plan
        else
          plan.transformDownWithSubqueries { case w: WithCTE =>
            share(spark, w, choose(w), staged, !spark.sessionState.conf.ansiEnabled && replayable(w, widening = false))
          }
      use(if (staged.isEmpty) rows else StreamingDatasetAccess.ofRows(spark, shared))
    } finally staged.foreach(_.unpersist(blocking = false))
  }

  private def refs(plan: LogicalPlan): Seq[Long] = plan.collectWithSubqueries { case r: CTERelationRef => r.cteId }

  private def costly(plan: LogicalPlan): Boolean = plan.exists {
    case _: Aggregate | _: Join | _: Window | _: Distinct | _: Deduplicate => true
    case _                                                                 => false
  }

  private def shareable(d: CTERelationDef): Boolean =
    d.child.deterministic && !refs(d.child).contains(d.id) && !d.child.exists { p =>
      p.nodeName.startsWith("UnionLoop") || p.expressions.exists(_.exists(_.isInstanceOf[OuterReference]))
    }

  // The definitions Spark would evaluate more than once that are worth evaluating once.
  private def choose(w: WithCTE): Set[Long] = {
    // InlineCTE's reference counts, which ignore the references of a definition nothing reads.
    val count = mutable.Map.empty[Long, Int].withDefaultValue(0)
    refs(w.plan).foreach(id => count(id) += 1)
    w.cteDefs.reverseIterator.filter(d => count(d.id) > 0).foreach(d => refs(d.child).foreach(id => count(id) += 1))
    // An inlined definition does its work again at every evaluation of the definition that reads it.
    val costs  = mutable.Set.empty[Long]
    val chosen = mutable.Set.empty[Long]
    w.cteDefs.foreach { d =>
      if (costly(d.child) || refs(d.child).exists(id => costs(id) && !chosen(id))) costs += d.id
      if (count(d.id) > 1 && costs(d.id) && shareable(d)) chosen += d.id
    }
    chosen.toSet
  }

  // Distinct readers may request different columns without forcing partial computations on each other's rows.
  // Track total values through CTE references by ordinal, not name: a reference has fresh attributes.
  private def unconditional(w: WithCTE): Map[Long, Set[Int]] = {
    val definitions = mutable.Map.empty[Long, Set[Int]]
    def safe(p: LogicalPlan): AttributeSet = {
      val inputs = AttributeSet(p.children.flatMap(child => safe(child).toSeq))
      def total(e: Expression): Boolean = e match {
        case a: Attribute => inputs.contains(a)
        case _: Literal   => true
        case c: Cast =>
          val from = c.child.dataType
          val to   = c.dataType
          c.evalMode != EvalMode.ANSI && (from == StringType || from.isInstanceOf[NumericType]) &&
          (to == StringType || to.isInstanceOf[NumericType]) && total(c.child)
        case s: Sum =>
          SparkCommandCompat.nullableSumOverflow(s) && s.child.dataType.isInstanceOf[NumericType] && total(s.child)
        case a: AggregateExpression =>
          !a.isDistinct && a.filter.forall(total) && total(a.aggregateFunction)
        case _: Alias | _: Count | _: Min | _: Max | _: CaseWhen | _: If | _: Coalesce | _: And | _: Or | _: Not |
            _: IsNull | _: IsNotNull | _: BinaryComparison | _: CreateNamedStruct | _: GetStructField =>
          e.children.forall(total)
        case _ => false
      }
      p match {
        case _: LogicalRelation | _: DataSourceV2Relation | _: LogicalRDD | _: LocalRelation | _: Range =>
          p.outputSet
        case r: CTERelationRef =>
          AttributeSet(r.output.zipWithIndex.collect {
            case (a, i) if definitions.get(r.cteId).exists(_(i)) => a
          })
        case a: Aggregate =>
          AttributeSet(a.aggregateExpressions.collect {
            case e if total(e) || a.groupingExpressions.exists(_.semanticEquals(e match {
                  case x: Alias => x.child
                  case x        => x
                })) =>
              e.toAttribute
          })
        case Project(list, _) => AttributeSet(list.filter(total).map(_.toAttribute))
        case _: SubqueryAlias | _: Filter | _: Join | _: Window | _: Distinct | _: Deduplicate =>
          inputs.intersect(p.outputSet)
        case _ => AttributeSet.empty
      }
    }
    w.cteDefs.foreach { d =>
      val values = safe(d.child)
      definitions(d.id) = d.output.indices.filter(i => values.contains(d.output(i))).toSet
    }
    definitions.toMap
  }

  // On legacy SQL, try the usual wide read for built-in, side-effect-free calculations. A row-domain error
  // means the wider projection was not proved: rerun demand discovery without that optimization, before use/write.
  // Do not attempt this around user code, arbitrary scans, explicit failures, dynamic formats or array lengths.
  private def replayable(w: LogicalPlan, widening: Boolean): Boolean = {
    val formats  = Set("yyyyMMdd", "yyyyMMddHH", "yyyyMM", "yyyy", "yyyy-MM-dd")
    val charsets = Set("UTF-8", "UTF-16", "UTF-16BE", "UTF-16LE", "US-ASCII", "ISO-8859-1")
    def fixedArgs(e: Expression, values: Set[String]): Boolean = e.children.drop(1).forall {
      case Literal(v, _) if v != null => values(v.toString)
      case _                          => false
    }
    def builtin(e: Expression): Boolean = e match {
      case c: Cast               => c.evalMode != EvalMode.ANSI
      case s: Sum                => SparkCommandCompat.nullableSumOverflow(s)
      case _: RLike if !widening => true
      case r: RLike =>
        r.right match {
          case Literal(v, _) if v != null => scala.util.Try(java.util.regex.Pattern.compile(v.toString)).isSuccess
          case _                          => false
        }
      case f @ (_: DateFormatClass | _: ParseToTimestamp | _: ParseToDate) => !widening || fixedArgs(f, formats)
      case f: Encode                                                       => !widening || fixedArgs(f, charsets)
      case _: Sequence                                                     => !widening
      case _: AttributeReference | _: Literal | _: Alias | _: Count | _: Min | _: Max | _: AggregateExpression |
          _: CaseWhen | _: If | _: Coalesce | _: And | _: Or | _: Not | _: IsNull | _: IsNotNull | _: BinaryComparison |
          _: In | _: CreateNamedStruct | _: GetStructField | _: Length | _: Greatest | _: Least | _: Add | _: Subtract |
          _: Multiply | _: UnaryMinus | _: DateDiff | _: AddMonths | _: DateSub | _: DateAdd | _: Md5 | _: XxHash64 |
          _: RowNumber | _: Rank | _: DenseRank | _: Lead | _: Lag | _: WindowExpression | _: WindowSpecDefinition |
          _: SpecifiedWindowFrame | CurrentRow | UnboundedPreceding | UnboundedFollowing | _: SortOrder |
          _: ArrayTransform | _: LambdaFunction | _: NamedLambdaVariable | _: Explode | _: Exists | _: OuterReference =>
        true
      case other => SparkCommandCompat.replayableBuiltin(other)
    }
    def known(p: LogicalPlan): Boolean = p match {
      case l: LogicalRelation =>
        l.relation match {
          case f: HadoopFsRelation => f.fileFormat.isInstanceOf[DeltaParquetFileFormat]
          case _                   => false
        }
      case r: DataSourceV2Relation => r.table.isInstanceOf[DeltaTableV2]
      case _: WithCTE | _: CTERelationDef | _: CTERelationRef | _: Aggregate | _: Join | _: Filter | _: Project |
          _: Window | _: Union | _: Distinct | _: Deduplicate | _: SubqueryAlias | _: View | _: LocalRelation |
          _: OneRowRelation | _: Range | _: Generate =>
        true
      case _ => false
    }
    w.collectWithSubqueries {
      case p if !known(p) || p.expressions.exists(_.exists(e => !builtin(e))) => p
    }.isEmpty
  }

  @scala.annotation.tailrec
  private def rowDomainError(e: Throwable): Boolean = e match {
    case s: SparkThrowable
        if SparkCommandCompat
          .errorCondition(s)
          .contains("INCONSISTENT_BEHAVIOR_CROSS_VERSION.PARSE_DATETIME_BY_NEW_PARSER") =>
      true
    case s: SparkThrowable if Option(s.getSqlState).exists(_.startsWith("22"))                            => true
    case _: ArithmeticException | _: java.time.DateTimeException | _: NumberFormatException               => true
    case _: java.io.IOException | _: InterruptedException | _: java.util.concurrent.CancellationException => false
    case _ if e.getCause != null && (e.getCause ne e) => rowDomainError(e.getCause)
    case _                                            => false
  }

  @scala.annotation.tailrec
  private def share(
      spark: SparkSession,
      w: WithCTE,
      chosen: Set[Long],
      staged: mutable.Buffer[RDD[InternalRow]],
      legacy: Boolean
  ): LogicalPlan = {
    if (chosen.isEmpty) return w
    val output = w.cteDefs.map(d => d.id -> d.output).toMap
    val total  = unconditional(w)
    // Per chosen definition, the filter at each of its references: None where a reference can use every row.
    val sites = mutable.Map.empty[Long, List[Option[Expression]]].withDefaultValue(Nil)
    // Per chosen definition, the positions of the columns some reference reads.
    val columns      = mutable.Map.empty[Long, Set[Int]].withDefaultValue(Set.empty)
    val incompatible = mutable.Set.empty[Long]
    def restrict(d: CTERelationDef): LogicalPlan =
      if (sites(d.id).exists(_.isEmpty)) d.child
      else sites(d.id).flatten.reduceOption(Or).fold(d.child)(Filter(_, d.child))
    def harvest(root: LogicalPlan): Unit = {
      val holders = mutable.Map.empty[Int, Long]
      def hide(plan: LogicalPlan): LogicalPlan = plan.transformDownWithSubqueries {
        case r: CTERelationRef if chosen(r.cteId) =>
          val read = StreamingDatasetAccess
            .fromInternalRows(spark, spark.sparkContext.emptyRDD[InternalRow], r.schema)
            .queryExecution
            .analyzed
          read.collectLeaves().foreach { case l: LogicalRDD => holders(l.rdd.id) = r.cteId; case _ => () }
          Project(read.output.zip(r.output).map { case (a, o) => Alias(a, o.name)(exprId = o.exprId) }, read)
      }
      val hidden = WithCTE(hide(root), w.cteDefs.filterNot(d => chosen(d.id)).map(d => d.copy(child = hide(d.child))))
      val optimized = StreamingDatasetAccess.ofRows(spark, hidden).queryExecution.optimizedPlan
      def holder(plan: LogicalPlan): Option[(Long, LogicalRDD)] = plan match {
        case l: LogicalRDD => holders.get(l.rdd.id).map(_ -> l)
        case _             => None
      }
      val nodes = optimized.collectWithSubqueries { case p => p }
      val roots = optimized +: nodes.flatMap(_.subqueries)
      // What a plan reads: references, its outputs, and whole inputs that set operations match by position.
      val read = AttributeSet(nodes.flatMap(_.references) ++ roots.flatMap(_.output) ++ nodes.flatMap {
        case s @ (_: Union | _: SetOperation) => s.children.flatMap(_.output)
        case _                                => Nil
      })
      def reads(id: Long, leaf: LogicalRDD): Unit = {
        val used = leaf.output.indices.filter(i => read.contains(leaf.output(i))).toSet
        if (columns.get(id).exists(prior => (prior -- total(id)) != (used -- total(id)))) incompatible += id
        columns(id) = columns(id) ++ used
      }
      roots.flatMap(holder).foreach { case (id, leaf) =>
        sites(id) ::= None
        reads(id, leaf)
      }
      nodes.foreach { parent =>
        parent.children.flatMap(holder).foreach { case (id, leaf) =>
          reads(id, leaf)
          sites(id) ::= (parent match {
            case Filter(condition, _) => usable(condition, leaf.output, output(id))
            case _                    => None
          })
        }
      }
    }
    try {
      harvest(w.plan)
      // References are in the plan and in later definitions, so each definition's rows and columns are complete here.
      // A definition is evaluated with those only, and one that nothing reads is not evaluated.
      w.cteDefs.reverseIterator.filter(d => chosen(d.id) && sites(d.id).nonEmpty).foreach { d =>
        harvest(Project(d.output.indices.filter(columns(d.id)).map(d.output), restrict(d)))
      }
    } catch {
      case NonFatal(_) => return w
    }
    // A column needed at one site can throw on rows selected only by another. Inline that definition and discover
    // its input demands again, rather than losing their filters or giving up sharing unrelated definitions.
    // A staged dependency is an opaque value here. A partial expression in a different definition must
    // not prevent sharing this one; removing a candidate requires harvesting the newly inlined demands again.
    val inlined = mutable.LinkedHashMap.empty[Long, CTERelationDef]
    w.cteDefs.filterNot(d => chosen(d.id)).foreach(d => inlined(d.id) = d)
    val excluded =
      if (!legacy) incompatible
      else
        w.cteDefs.collect {
          case d if incompatible(d.id) && !replayable(WithCTE(d.child, needed(d.child, inlined)), widening = true) =>
            d.id
        }.toSet
    if (excluded.nonEmpty) share(spark, w, chosen -- excluded, staged, legacy)
    else {
      val start   = staged.size
      val current = mutable.LinkedHashMap.empty[Long, CTERelationDef]
      val complete =
        try {
          w.cteDefs.foreach { d =>
            current(d.id) =
              if (chosen(d.id) && sites(d.id).nonEmpty)
                d.copy(child = stage(spark, restrict(d), d.output, columns(d.id), needed(d.child, current), staged))
              else d
          }
          true
        } catch {
          case NonFatal(e) if legacy && incompatible.nonEmpty && rowDomainError(e) =>
            logWarning(
              "A shared legacy SQL projection failed on its wider row set; retrying with the original reader demands."
            )
            while (staged.size > start) staged.remove(staged.size - 1).unpersist(blocking = false)
            false
        }
      if (complete) w.copy(cteDefs = current.values.toSeq)
      else share(spark, w, chosen -- incompatible, staged, legacy = false)
    }
  }

  // The conjuncts of a filter on opaque rows `read` that hold for the definition's own `output` columns.
  private def usable(condition: Expression, read: Seq[Attribute], output: Seq[Attribute]): Option[Expression] = {
    val columns = AttributeMap(read.zip(output))
    splitConjunctivePredicates(condition)
      .filter { c =>
        c.deterministic && !SubqueryExpression.hasSubquery(c) && c.references.subsetOf(AttributeSet(read)) &&
        !c.exists(_.isInstanceOf[OuterReference])
      }
      .map(_.transform { case a: Attribute => columns(a) })
      .reduceOption(And)
  }

  // The definitions `plan` reads, directly or through others, in their order.
  private def needed(plan: LogicalPlan, defs: mutable.LinkedHashMap[Long, CTERelationDef]): Seq[CTERelationDef] = {
    val found    = mutable.Set.empty[Long]
    var frontier = refs(plan).toSet
    while (frontier.nonEmpty) {
      found ++= frontier
      frontier = frontier.flatMap(id => defs.get(id).toSeq.flatMap(d => refs(d.child))) -- found
    }
    defs.values.filter(d => found(d.id)).toSeq
  }

  // Only the columns some reference reads are evaluated, as in Spark's plan; a literal stands in for each other one.
  // Rows small enough to broadcast become a local relation, which carries its size; others read the persisted rows.
  // Spark drops a read of a column that can't be NULL where only whether it is NULL matters, as COUNT(n) becomes
  // COUNT(1) and n IS NULL false. Such a column keeps a value that isn't NULL, or is evaluated where its type has none.
  private def standIn(column: Attribute): Option[Literal] =
    if (column.nullable) Some(Literal(null, column.dataType))
    else scala.util.Try(Literal.default(column.dataType)).toOption

  private def stage(
      spark: SparkSession,
      body: LogicalPlan,
      output: Seq[Attribute],
      read: Set[Int],
      defs: Seq[CTERelationDef],
      staged: mutable.Buffer[RDD[InternalRow]]
  ): LogicalPlan = {
    val fill  = output.indices.filterNot(read).flatMap(i => standIn(output(i)).map(i -> _)).toMap
    val kept  = output.indices.filterNot(fill.contains)
    val query = Project(kept.map(output), body)
    val frame = StreamingDatasetAccess.ofRows(spark, if (defs.isEmpty) query else WithCTE(query, defs))
    val rows  = frame.queryExecution.toRdd.map(_.copy()).persist(StorageLevel.MEMORY_AND_DISK)
    staged += rows
    val bytes = rows.map(WindowRankOne.rowBytes).fold(0L)(_ + _)
    val relation =
      if (bytes <= spark.sessionState.conf.autoBroadcastJoinThreshold)
        LocalRelation(kept.map(i => output(i).newInstance()), rows.collect().toSeq)
      else StreamingDatasetAccess.fromInternalRows(spark, rows, frame.schema).queryExecution.analyzed
    val columns = kept.zip(relation.output).toMap
    Project(
      output.indices.map { i =>
        val original = output(i)
        columns.get(i) match {
          case Some(column) => Alias(column, original.name)(exprId = original.exprId, qualifier = original.qualifier)
          case None         => Alias(fill(i), original.name)(exprId = original.exprId)
        }
      },
      relation
    )
  }
}
