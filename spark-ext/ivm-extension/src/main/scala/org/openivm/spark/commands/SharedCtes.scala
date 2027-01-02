package org.openivm.spark.commands

import org.apache.spark.{SparkException, SparkThrowable}
import org.apache.spark.internal.Logging
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  And,
  Attribute,
  AttributeMap,
  AttributeSet,
  Expression,
  Literal,
  Or,
  OuterReference,
  PredicateHelper,
  SubqueryExpression
}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  CTERelationDef,
  CTERelationRef,
  Deduplicate,
  Distinct,
  Filter,
  Join,
  LocalRelation,
  LogicalPlan,
  Project,
  SetOperation,
  Union,
  Window,
  WithCTE
}
import org.apache.spark.sql.catalyst.trees.TreePattern
import org.apache.spark.sql.execution.LogicalRDD
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.storage.StorageLevel
import org.openivm.spark.optimizer.BroadcastBoundedSides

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
        else plan.transformDownWithSubqueries { case w: WithCTE => share(spark, w, choose(w), staged) }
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

  private object CalculationFailure {
    private val conditions = Set("CAST_INVALID_INPUT", "ARITHMETIC_OVERFLOW", "DIVIDE_BY_ZERO", "USER_RAISED_EXCEPTION")

    @scala.annotation.tailrec
    def unapply(error: Throwable): Option[String] = error match {
      case typed: SparkThrowable =>
        SparkCommandCompat.errorCondition(typed) match {
          case None
              if error.getClass == classOf[SparkException] && error.getCause != null && (error.getCause ne error) =>
            unapply(error.getCause)
          case condition => condition.filter(conditions)
        }
      case _ => None
    }
  }

  @scala.annotation.tailrec
  private def share(
      spark: SparkSession,
      w: WithCTE,
      chosen: Set[Long],
      staged: mutable.Buffer[RDD[InternalRow]]
  ): LogicalPlan = {
    if (chosen.isEmpty) return w
    val output = w.cteDefs.map(d => d.id -> d.output).toMap
    // Per chosen definition, the filter at each of its references: None where a reference can use every row.
    val sites = mutable.Map.empty[Long, List[Option[Expression]]].withDefaultValue(Nil)
    // Per chosen definition, the positions of the columns some reference reads.
    val columns = mutable.Map.empty[Long, Set[Int]].withDefaultValue(Set.empty)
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
      def reads(id: Long, leaf: LogicalRDD): Unit =
        columns(id) = columns(id) ++ leaf.output.indices.filter(i => read.contains(leaf.output(i)))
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
    val start   = staged.size
    val current = mutable.LinkedHashMap.empty[Long, CTERelationDef]
    val defs    = w.cteDefs.iterator
    var failed  = Option.empty[Long]
    while (defs.hasNext && failed.isEmpty) {
      val d = defs.next()
      if (chosen(d.id) && sites(d.id).nonEmpty) {
        try {
          val rows = stage(spark, restrict(d), d.output, columns(d.id), needed(d.child, current), staged)
          current(d.id) = d.copy(child = rows)
        } catch {
          case CalculationFailure(condition) =>
            logWarning(s"[openivm] Inlining CTE ${d.id} after $condition in its shared projection")
            failed = Some(d.id)
        }
      } else current(d.id) = d
    }
    failed match {
      case Some(id) =>
        // Inlining changes the demands on earlier definitions. Don't reuse rows or stand-in columns from this attempt.
        staged.drop(start).foreach(_.unpersist(blocking = false))
        staged.remove(start, staged.size - start)
        share(spark, w, chosen - id, staged)
      case None => w.copy(cteDefs = current.values.toSeq)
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
  private[commands] def needed(
      plan: LogicalPlan,
      defs: mutable.LinkedHashMap[Long, CTERelationDef]
  ): Seq[CTERelationDef] = {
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
    val rows = DetachedRows.staged(
      frame.queryExecution.toRdd.map(_.copy()).persist(StorageLevel.MEMORY_AND_DISK),
      StableGrouping.varies(frame)
    )
    staged += rows
    val conf      = spark.sessionState.conf
    val automatic = conf.autoBroadcastJoinThreshold
    // Bounded refreshes retain their measured budget while plan-time broadcasts are disabled.
    val budget              = if (automatic > 0L) automatic else BroadcastBoundedSides.budget(conf)
    val (size, bytes, held) = WindowPartitionKeys.stagedKeys(rows, budget, keepKeys = true, localRoom = budget)
    val relation =
      if (bytes < budget && size == held.size)
        LocalRelation(kept.map(i => output(i).newInstance()), held)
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
