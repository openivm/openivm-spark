package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.{CollapseProject, InlineCTE}
import org.apache.spark.sql.catalyst.plans.{Cross, Inner, LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{DateType, StringType, TimestampType}
import org.openivm.spark.common.{DeltaTableVersion, RefreshTypeCode}

import java.time.Instant
import scala.util.Try

/** A time-filtered event stream, partition-local state and calendar/lookup joins.
  * Restrict only the driving window. Global bounds and lookup rankings must still
  * see every row at their respective source versions. A key outside the repair
  * set has identical input partitions. Above the window, a changed scalar
  * projection or changed right match would itself have added the key, so all
  * remaining rows, including their multiplicities, survive unchanged.
  */
private[commands] object InventorySnapshot extends PredicateHelper {
  private val RecentDays = 7

  private def strip(e: Expression): Expression = e match {
    case a: Alias => a.child
    case _        => e
  }

  private def substitute(e: Expression, attributes: Seq[Attribute], terms: Seq[Expression]): Expression = {
    val mapping = AttributeMap(attributes.zip(terms))
    e.transformDown { case a: Attribute if mapping.contains(a) => mapping(a) }
  }

  private def atTime(time: Instant): PartialFunction[Expression, Expression] = { case _: CurrentTimestamp =>
    Literal.create(java.sql.Timestamp.from(time), TimestampType)
  }

  // Follow an expression down the preserved side only. A generated date or
  // a nullable lookup payload cannot serve as the window replacement key.
  def lineage(path: Seq[LogicalPlan], e: Expression): Seq[Expression] = {
    val terms = path.scanLeft(e) {
      case (expr, p: Project) => substitute(expr, p.output, p.projectList.map(strip))
      case (expr, _)          => expr
    }
    require(path.zip(terms).forall { case (node, term) =>
      term.references.nonEmpty && term.references.subsetOf(node.outputSet)
    })
    terms.take(path.size)
  }

  private final case class Lookup(
      index: Int,
      owner: Int,
      left: Expression,
      right: Attribute,
      dependencies: Set[String],
      clock: Boolean
  )
  private final case class Scalar(index: Int, fields: Seq[Expression])

  def plan(
      spark: SparkSession,
      query: LogicalPlan,
      sources: Seq[String],
      now: Instant
  ): Option[ClockedCdf.Plan] = Try {
    val sourceOf = WindowRefreshSources.resolve(spark, sources).get
    val root     = CollapseProject(EliminateSubqueryAliases(InlineCTE(alwaysInline = true)(query)))
    def clock(node: LogicalPlan): Boolean = node.expressions.exists(_.exists(_.isInstanceOf[CurrentTimestamp]))
    require(root.exists(clock) && MvDeterminism.varyingExpressions(root).forall(_.isInstanceOf[CurrentTimestamp]))
    require(
      !root.exists(
        _.expressions.exists(e =>
          SubqueryExpression.hasSubquery(e) || e.exists(FullSourceSnapshot.changesWithoutCommit)
        )
      )
    )
    // Every right-hand input must have a known dependency vector. Opaque
    // scans, samples and arbitrary limits could change without a CDF commit.
    def dependencies(node: LogicalPlan): Set[String] = sourceOf(node) match {
      case Some(source) => Set(source)
      case None =>
        node match {
          case _: OneRowRelation => Set.empty
          case _: Project | _: Filter | _: Window | _: Aggregate | _: Join | _: Generate | _: ResolvedHint =>
            node.children.flatMap(dependencies).toSet
          case _ => throw new IllegalArgumentException(node.nodeName)
        }
    }
    val path   = Iterator.iterate(Option(root))(_.flatMap(_.children.headOption)).takeWhile(_.nonEmpty).flatten.toVector
    val source = sourceOf(path.last).get
    val windows = path.indices.filter(i => path(i).isInstanceOf[Window])
    require(windows.size == 1)
    val index  = windows.head
    val window = path(index).asInstanceOf[Window]
    require(window.partitionSpec.size == 1 && CdfNetChangeGrouping.lossless(window.partitionSpec.head.dataType))
    val partition = lineage(path.drop(index), window.partitionSpec.head).last
    val (name, keys) = root.output.iterator
      .filter(a => a.dataType == StringType && !a.nullable)
      .flatMap { out =>
        Try {
          val trace = lineage(path, out)
          val remaining = trace.last.transformDown {
            case e if e.semanticEquals(partition) => Literal.create(null, e.dataType)
          }
          // Every input in a partition maps to the same output key. Several
          // partitions can map to one key, in which case repair all of them.
          require(remaining.references.isEmpty)
          out.name -> trace
        }.toOption
      }
      .take(1)
      .toList
      .head
    val gate = path.size - 2
    require(gate > index + 2 && !path.exists(clock))
    val cross = path(gate).asInstanceOf[Join]
    require(cross.joinType == Cross && cross.condition.isEmpty)
    val cutoff = cross.right.asInstanceOf[Project]
    require(cutoff.child.isInstanceOf[OneRowRelation] && clock(cutoff))
    val guard = path(gate - 1).asInstanceOf[Filter]
    require(path(gate - 2).asInstanceOf[Project].references.subsetOf(cross.left.outputSet))
    val predicate = substitute(guard.condition, cutoff.output, cutoff.projectList.map(strip))
    require(predicate.references.subsetOf(cross.left.outputSet))
    require(path.slice(index + 1, gate - 1).forall(_.isInstanceOf[Project]))
    val joins = path.take(index).zipWithIndex.flatMap {
      case (j: Join, i)                                          => Some(j -> i)
      case (_: Project | _: Filter, _)                           => None
      case (g: Generate, _) if g.generator.isInstanceOf[Explode] => None
      case _ => throw new IllegalArgumentException("non-local operator above window")
    }
    val scalars = joins.collect {
      case (j, i) if j.joinType == Cross =>
        require(
          j.condition.isEmpty && j.right.isInstanceOf[Aggregate] &&
            j.right.asInstanceOf[Aggregate].groupingExpressions.isEmpty &&
            j.right.output.forall(a => CdfNetChangeGrouping.lossless(a.dataType))
        )
        dependencies(j.right)
        val parent = path(i - 1) match {
          case f: Filter if f.references.subsetOf(j.left.outputSet) => path(i - 2)
          case p                                                    => p
        }
        val fields =
          parent.asInstanceOf[Project].projectList.map(strip).filter(_.references.intersect(j.right.outputSet).nonEmpty)
        require(fields.nonEmpty && fields.forall(e => CdfNetChangeGrouping.lossless(e.dataType)))
        Scalar(i, fields)
    }
    val lookups = joins.collect {
      case (j, i) if j.joinType != Cross =>
        require(j.joinType == LeftOuter || j.joinType == Inner)
        val pairs = splitConjunctivePredicates(j.condition.get)
          .flatMap {
            case EqualTo(a, b)       => Seq(a -> b, b -> a)
            case EqualNullSafe(a, b) => Seq(a -> b, b -> a)
            case _                   => Nil
          }
          .collect {
            case (l, r: Attribute)
                if l.references.nonEmpty && l.references.subsetOf(j.left.outputSet) &&
                  j.right.outputSet.contains(r) && l.dataType == r.dataType =>
              l -> r
          }
        // Prefer a key available before the window, to avoid running it
        // merely to discover which partitions a changed lookup can reach.
        val direct = pairs.flatMap { case (l, r) =>
          Try(lineage(path.slice(i + 1, index + 2), l).last -> r).toOption
        }.headOption
        val (l, r) = direct.getOrElse(pairs.head)
        require(j.right.output.forall(a => CdfNetChangeGrouping.lossless(a.dataType)))
        require(j.right.output.map(_.name.toLowerCase(java.util.Locale.ROOT)).distinct.size == j.right.output.size)
        Lookup(i, if (direct.nonEmpty) index + 1 else i + 1, l, r, dependencies(j.right), j.right.exists(clock))
    }
    Snapshot(root, now, source, index, predicate, name, keys, scalars, lookups)
  }.toOption

  private final case class Snapshot(
      query: LogicalPlan,
      at: Instant,
      source: String,
      window: Int,
      predicate: Expression,
      name: String,
      keys: Seq[Expression],
      scalars: Seq[Scalar],
      lookups: Seq[Lookup]
  ) extends ClockedCdf.Plan {
    val frozen: LogicalPlan = query.transformAllExpressions(atTime(at))
    val reason              = "clocked_window_partition"
    val refreshType         = RefreshTypeCode.WindowPartition
    val refreshTypeName     = "WINDOW_PARTITION"

    override def byteExactOwnerProbes: Boolean = true
    override def drivingTable: Option[String]  = Some(source)

    override def beforeImagePlans: Seq[LogicalPlan] =
      Iterator.iterate(frozen)(_.children.head).take(window).collect { case j: Join => j.right }.toList

    def changes(input: ClockedCdf.Inputs): Option[ClockedCdf.Update] = {
      if (input.reconcileOwners) return Some(input.reconcile(this, Seq(name)))
      def local(sameDay: Boolean): Option[Snapshot] = for {
        scalar <- scalars.headOption if scalars.size == 1
        // A second time-dependent lookup can reuse these same bounds.
        // Keep the shared aggregate in that case.
        grid <- lookups.find(l => l.clock && l.index < scalar.index) if lookups.count(_.clock) == 1
        path = Iterator.iterate(query)(_.children.head).take(scalar.index + 1).toVector
        rewritten <- InventoryCalendar.local(
          query,
          path.last.asInstanceOf[Join],
          path(grid.index).asInstanceOf[Join],
          input.previous,
          at,
          sameDay
        )
        fast <- InventorySnapshot.plan(input.spark, rewritten, input.meta.sourceTables, at).collect {
          case s: Snapshot if s.scalars.isEmpty => s
        }
      } yield fast
      val conf = input.spark.sessionState.conf
      val byDay =
        // Days this does not rewrite keep their stored rows, and the others are compared with a second evaluation.
        if (
          !input.regional || input.originalTables.nonEmpty || input.agedPrior.nonEmpty ||
          !RepairLimit.repeatable(input.meta, query) || !RecomputeDiff.supports(query.schema) ||
          conf.parquetOutputTimestampType == SQLConf.ParquetOutputTimestampType.TIMESTAMP_MILLIS
        ) None
        else
          for {
            fast <- local(sameDay = false)
            path = Iterator.iterate(fast.query)(_.children.head).take(fast.keys.size).toVector
            days <- InventoryDays.prove(path, fast.window, conf.sessionLocalTimeZone)
          } yield input.prepared("clocked_window_days", () => fast.prepare(input, Some(days)))
      byDay
        .orElse(local(sameDay = true).map(s => input.prepared("clocked_window_local_calendar", () => s.prepare(input))))
        .orElse(Some(input.prepared(reason, () => prepare(input))))
    }

    private def prepare(input: ClockedCdf.Inputs, days: Option[InventoryDays.Proof] = None): () => Unit = {
      val spark                           = input.spark
      def rows(p: LogicalPlan): DataFrame = StreamingDatasetAccess.ofRows(spark, p)
      def path(p: LogicalPlan)            = Iterator.iterate(p)(_.children.head).take(keys.size).toVector
      // The scalar cross join, the calendar lookup and the final recompute
      // can all reference the same aggregate. Evaluate it once per pinned
      // snapshot. Never reuse a result across the two source versions.
      def resolved(snapshot: CdfCreateSnapshots.Captured, plan: LogicalPlan) = {
        val bound = snapshot.initialRows(spark, plan).queryExecution.analyzed
        val nodes = path(bound)
        val computed = scalars.map { scalar =>
          val agg    = nodes(scalar.index).asInstanceOf[Join].right
          val data   = rows(agg)
          val result = (if (snapshot eq input.before) input.priorRows(data) else data).collect()
          require(result.length == 1)
          val values = agg.output.zipWithIndex.map { case (a, k) => Literal.create(result.head.get(k), a.dataType) }
          agg -> values
        }
        val ready = bound.transformDown {
          case other: Aggregate if other.groupingExpressions.isEmpty =>
            computed.find { case (agg, _) => agg.sameResult(other) } match {
              case None => other
              case Some((_, values)) =>
                val aliases = other.output.zip(values).map { case (a, v) =>
                  Alias(v, a.name)(exprId = a.exprId, qualifier = a.qualifier, explicitMetadata = Some(a.metadata))
                }
                Project(aliases, OneRowRelation())
            }
        }
        path(ready)
      }
      val current       = resolved(input.pinned, frozen)
      lazy val previous = resolved(input.before, query.transformAllExpressions(atTime(input.previous)))
      def projected(plan: LogicalPlan, expr: Expression): DataFrame = rows(Project(Seq(Alias(expr, name)()), plan))
      def condition(time: Instant)                                  = predicate.transformDown(atTime(time))
      // A stable row moves into or out of the window only when it crosses
      // the live cutoff. Both CDF images cover all other membership changes.
      val moved = Not(EqualNullSafe(condition(at), condition(input.previous)))
      val direct = input.batches.filter(_.baseTable == source).map { batch =>
        val changes = input.read(batch).queryExecution.analyzed
        changes ->
          current.last.output.map(a => changes.output.find(b => b.name == a.name && b.dataType == a.dataType).get)
      }
      val events = (Filter(moved, current.last) -> current.last.output) +: direct
      // A scalar bound can change a retained interval, e.g. on day rollover.
      // Compare only the expressions that consume the bound for each left row.
      val bounds = scalars.map { scalar =>
        val i = scalar.index
        def values(node: LogicalPlan): Seq[Expression] = {
          val p = node.asInstanceOf[Join].right.asInstanceOf[Project]
          scalar.fields.map(substitute(_, p.output, p.projectList.map(strip)))
        }
        val test =
          values(current(i)).zip(values(previous(i))).map { case (a, b) => Not(EqualNullSafe(a, b)): Expression }
        projected(Filter(test.reduceLeft(Or), current(i + 1)), keys(i))
      }
      val changed = input.batches.map(_.baseTable).toSet
      val affectedLookups = lookups.filter(l => l.clock || l.dependencies.exists(changed)).flatMap { lookup =>
        val i      = lookup.index
        val before = input.priorRows(rows(previous(i).asInstanceOf[Join].right))
        val after  = rows(current(i).asInstanceOf[Join].right)
        // A date grid can be identical even when the timestamps differ.
        // Compare only plans reduced entirely to constants.
        def constant(frame: DataFrame) =
          frame.queryExecution.analyzed.collectLeaves().forall(_.isInstanceOf[OneRowRelation])
        val same = constant(after) && constant(before) && after.queryExecution.optimizedPlan
          .sameResult(before.queryExecution.optimizedPlan)
        lazy val delta = WindowActiveKeys.changedKeys(after, before, Seq(lookup.right.name))
        // An unchanged left row can only gain or lose matches for a changed
        // right equality key. Earlier changes already cover removed left rows.
        if (same || delta.isEmpty) None
        else {
          val changedKeys = delta.queryExecution.analyzed
          val condition   = EqualNullSafe(lookup.left, changedKeys.output.head)
          val matched     = Join(current(lookup.owner), changedKeys, LeftSemi, Some(condition), JoinHint.NONE)
          Some(projected(matched, keys(lookup.owner)))
        }
      }
      val w = current(window).asInstanceOf[Window]
      def owned(selection: LogicalPlan): LogicalPlan =
        Join(w.child, selection, LeftSemi, Some(EqualNullSafe(keys(window), selection.output.head)), JoinHint.NONE)
      for (proof <- days) return () => {
        // Older events than these are repaired by their partitions, so that one of them does not widen the days.
        val recent = proof.dayOf(Seq(at, input.previous).min) - InventorySnapshot.RecentDays
        def dayIn(columns: Seq[Attribute]) =
          Cast(substitute(proof.sourceTime, current.last.output, columns), DateType, Some(proof.zone.getId))
        val Row(first, older) = events
          .map { case (plan, columns) => rows(Project(Seq(Alias(dayIn(columns), "on_day")()), plan)) }
          .reduce(_ union _)
          .selectExpr("datediff(on_day, DATE '1970-01-01') AS day")
          .selectExpr(s"min(CASE WHEN day >= $recent THEN day END)", s"coalesce(max(day < $recent), false)")
          .head(): @unchecked
        val (from, to) = (Seq(at, input.previous).map(proof.dayOf).min, Seq(at, input.previous).map(proof.dayOf).max)
        // The calendar's end decides only the days after the earlier of the two ends.
        val floor = (Option(first).map(_.asInstanceOf[Int]).toSeq ++ (if (from < to) Seq(from + 1) else Nil))
          .reduceOption(_ min _)
        val late =
          if (!older.asInstanceOf[Boolean]) Nil
          else
            events.map { case (plan, columns) =>
              projected(
                Filter(LessThan(dayIn(columns), Literal(recent, DateType)), plan),
                substitute(keys.last, current.last.output, columns)
              )
            }
        val partitions = (late ++ affectedLookups).reduceOption(_ union _).map(_.distinct())
        val staged =
          partitions.map(p => StreamingDatasetAccess.fromInternalRows(spark, p.queryExecution.toRdd, p.schema).persist())
        try writeDays(input, proof, current.head, w, owned, floor, to, staged.filterNot(_.isEmpty))
        finally staged.foreach(_.unpersist())
      }
      val affected =
        (events.map { case (plan, columns) => projected(plan, substitute(keys.last, current.last.output, columns)) } ++
          bounds ++ affectedLookups).reduce(_ union _).distinct()
      def restricted(child: LogicalPlan): DataFrame =
        rows(current.head.transformDown { case n if n eq w => w.copy(child = child) })
      // Rebind the target predicate to the proven driving key below the
      // window. Both sides include the same hash collisions. Calendar bounds
      // and the independent lookup inputs retain their full pinned scope.
      () =>
        input.replaceKeys(
          affected,
          filter => {
            val probe = projected(w.child, keys(window)).where(filter).queryExecution.analyzed.asInstanceOf[Filter]
            restricted(Filter(substitute(probe.condition, probe.child.output, Seq(keys(window))), w.child))
          }
        ) { staged =>
          restricted(owned(staged.queryExecution.analyzed))
        }
    }

    /** Replaces the days from `floor` on, and the earlier days of the `staged` partitions, by the rows that differ. */
    private def writeDays(
        input: ClockedCdf.Inputs,
        proof: InventoryDays.Proof,
        root: LogicalPlan,
        w: Window,
        owned: LogicalPlan => LogicalPlan,
        floor: Option[Int],
        last: Int,
        staged: Option[DataFrame]
    ): Unit = {
      val spark = input.spark
      val head  = DeltaTableVersion.requireSnapshot(spark, input.meta.location)
      require(head.version == input.meta.lastVersion, "Inventory target changed before write")
      val prior = StatementClockProjection.previousRows(spark, input.meta)
      def computed(events: LogicalPlan, days: Option[Expression]): DataFrame =
        StreamingDatasetAccess.ofRows(
          spark,
          root.transformUp {
            case n if n eq w => w.copy(child = events)
            case g: Generate if days.nonEmpty && g.generatorOutput.exists(_.semanticEquals(proof.day)) =>
              Filter(days.get, g)
          }
        )
      def stored(first: Int, qualifier: String = "") =
        proof.stored(first, last, head.metadata.partitionColumns, qualifier)
      val byDay = floor.map { first =>
        val events =
          Filter(GreaterThanOrEqual(proof.time, Literal(proof.earliestEvent(first), TimestampType)), w.child)
        computed(events, Some(GreaterThanOrEqual(proof.day, Literal(first, DateType)))) -> prior.where(stored(first))
      }
      val byPartition = staged.map { keys =>
        val earlier = floor.fold(prior)(first => prior.where(s"NOT coalesce(${stored(first)}, false)"))
        computed(
          owned(keys.queryExecution.analyzed),
          floor.map(first => LessThan(proof.day, Literal(first, DateType)))
        ) -> earlier.join(keys, earlier(name).eqNullSafe(keys(name)), "left_semi")
      }
      input.profile.appendStep(
        "clocked_window_day_range",
        s"from=${floor.fold("none")(java.time.LocalDate.ofEpochDay(_).toString)};partitions=${staged.nonEmpty}",
        0L
      )
      for ((fresh, old) <- (byDay ++ byPartition).reduceOption((a, b) => (a._1.union(b._1), a._2.union(b._2))))
        WindowRankOne.withStagedChanges(RecomputeDiff.changes(input.asStored(fresh), old, prior.schema)) { changed =>
          RecomputeDiff.write(
            spark,
            input.meta.location,
            changed,
            prior.schema,
            targetScope = if (staged.isEmpty) floor.map(stored(_, "v.")) else None
          )
        }
    }
  }
}
