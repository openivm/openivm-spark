package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.{InlineCTE, PullupCorrelatedPredicates, RewritePredicateSubquery}
import org.apache.spark.sql.catalyst.plans.{Cross, ExistenceJoin, Inner, LeftOuter, LeftSemi, LeftAnti}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.functions.{col, sum}
import org.apache.spark.sql.types.{DateType, TimestampType}
import org.openivm.spark.common.RefreshTypeCode

import java.time.Instant
import scala.collection.mutable
import scala.util.Try

/** A time dimension supplies a reporting date. All other inputs must be
  * separable by entity. Prove each partition independently, including
  * windows and lookups shared by several consumers of a CTE.
  *
  * A changed entity invalidates its history. A calendar change invalidates
  * the changed dates for all entities. If a candidate list pools periods,
  * its changes can also invalidate earlier dates for just its members.
  */
private[commands] object CalendarHistory extends PredicateHelper {

  private def disjuncts(e: Expression): Seq[Expression] = e match {
    case Or(left, right) => disjuncts(left) ++ disjuncts(right)
    case other           => Seq(other)
  }

  /** `plan` with fresh CTE ids, so the arms of a union keep the definitions each restricts and stages apart. */
  private def renumbered(plan: LogicalPlan): LogicalPlan = {
    val ids =
      plan.collectWithSubqueries { case d: CTERelationDef => d.id }.distinct.map(_ -> CTERelationDef.newId).toMap
    plan.transformDownWithSubqueries {
      case d: CTERelationDef if ids.contains(d.id)    => d.copy(id = ids(d.id))
      case r: CTERelationRef if ids.contains(r.cteId) => r.copy(cteId = ids(r.cteId))
    }
  }
  private case class Axes(
      entity: Set[ExprId] = Set.empty,
      period: Set[ExprId] = Set.empty,
      date: Set[ExprId] = Set.empty,
      drivers: Set[String] = Set.empty
  ) {
    def dated: Boolean = period.nonEmpty || date.nonEmpty
    def select(from: Seq[Expression], dest: Seq[Attribute]): Axes = {
      def mapped(ids: Set[ExprId]): Set[ExprId] = from
        .zip(dest)
        .collect {
          case (a: Attribute, b) if ids(a.exprId)           => b.exprId
          case (Alias(a: Attribute, _), b) if ids(a.exprId) => b.exprId
        }
        .toSet
      val out = Axes(mapped(entity), mapped(period), mapped(date), drivers)
      require(out.entity.nonEmpty == entity.nonEmpty && out.dated == dated, "projection dropped a partition key")
      out
    }
    def requireKeys(list: Seq[Expression]): Unit = {
      def preserves(ids: Set[ExprId]): Boolean = ids.isEmpty || list.exists {
        case a: Attribute => ids(a.exprId)
        case _            => false
      }
      require(preserves(entity) && preserves(period) && (period.nonEmpty || preserves(date)), "incomplete partition")
    }
  }
  private case class Reverse(lookup: String, lookupKey: String, parent: String, foreignKey: String)
  private case class Slice(name: String, date: String, period: Attribute, dateOf: Expression)
  private case class Proof(
      shape: Map[Long, Axes],
      anchor: Long,
      collapsed: Set[Long],
      direct: Set[String],
      reverse: Set[Reverse],
      slice: Slice,
      output: Axes
  )
  private def refs(n: LogicalPlan): Set[Long] = n.collect { case r: CTERelationRef => r.cteId }.toSet
  private def closure(withs: WithCTE, ids: Set[Long]): Set[Long] =
    withs.cteDefs.reverse.foldLeft(ids) { case (needed, c) => if (needed(c.id)) needed ++ refs(c.child) else needed }

  private def prove(
      root: WithCTE,
      anchor: CTERelationDef,
      slice: Slice,
      sourceOf: LogicalPlan => Option[String]
  ): Proof = {
    val prefix    = closure(root, Set(anchor.id)) - anchor.id
    val known     = mutable.Map.empty[Long, (CTERelationDef, Axes)]
    val direct    = mutable.Set.empty[String]
    val reverse   = mutable.Set.empty[Reverse]
    val collapsed = mutable.Set.empty[Long]
    // Track foreign keys only through the input that supplies the entity.
    val origin = mutable.Map.empty[ExprId, (String, ExprId)]
    def named(n: LogicalPlan, name: String): Option[Attribute] =
      n.output.filter(_.name.equalsIgnoreCase(name)) match { case Seq(a) => Some(a); case _ => None }
    def equality(condition: Option[Expression]): Seq[(Attribute, Attribute)] = {
      val pairs = condition.toSeq.flatMap(splitConjunctivePredicates).collect {
        case EqualTo(a: Attribute, b: Attribute)       => (a, b)
        case EqualNullSafe(a: Attribute, b: Attribute) => (a, b)
      }
      pairs ++ pairs.map(_.swap)
    }
    def visit(n: LogicalPlan): Axes = sourceOf(n) match {
      case Some(src) =>
        val key = named(n, slice.name).get
        require(CdfNetChangeGrouping.lossless(key.dataType) && key.dataType == named(root, slice.name).get.dataType)
        n.output.foreach(a => origin.update(a.exprId, (src, key.exprId)))
        direct += src
        Axes(entity = Set(key.exprId), drivers = Set(src))
      case None =>
        n match {
          case r: CTERelationRef =>
            val (relation, keys) = known(r.cteId)
            keys.select(relation.output, r.output)
          case _: LocalRelation | _: OneRowRelation => Axes()
          case j: Join =>
            val left = visit(j.left)
            val eqs  = equality(j.condition)
            def shared(l: Set[ExprId], r: Set[ExprId]): Boolean = eqs.exists { case (a, b) =>
              l(a.exprId) && r(b.exprId)
            }
            val nullable = j.joinType match {
              case Inner | Cross                                      => false
              case LeftOuter | LeftSemi | LeftAnti | _: ExistenceJoin => true
              case _ => throw new IllegalArgumentException("unscoped join")
            }
            sourceOf(j.right) match {
              case Some(src) if !named(j.right, slice.name).exists(a => shared(left.entity, Set(a.exprId))) =>
                val lookup = eqs.collectFirst {
                  case (fk, pk)
                      if origin.get(fk.exprId).exists(t => left.entity(t._2)) &&
                        j.left.outputSet.contains(fk) && j.right.outputSet.contains(pk) &&
                        CdfNetChangeGrouping.lossless(pk.dataType) && pk.dataType == fk.dataType =>
                    Reverse(src, pk.name, origin(fk.exprId)._1, fk.name)
                }.get
                reverse += lookup
                left
              case _ =>
                val right = visit(j.right)
                def combine(l: Set[ExprId], r: Set[ExprId]): Set[ExprId] = {
                  if (r.nonEmpty && l.nonEmpty) require(shared(l, r), "join does not equate partitions")
                  if (nullable) { require(l.nonEmpty || r.isEmpty); l }
                  else l ++ r
                }
                val ids = combine(left.entity, right.entity)
                if (left.dated && right.dated)
                  require(shared(left.period, right.period), "join does not equate periods")
                if (nullable) { require(!right.dated || left.dated); left }
                else
                  Axes(
                    ids,
                    left.period ++ right.period,
                    left.date ++ right.date,
                    if (left.entity.nonEmpty) left.drivers else right.drivers
                  )
            }
          case p: Project => visit(p.child).select(p.projectList, p.output)
          case a: Aggregate =>
            val axes = visit(a.child)
            axes.requireKeys(a.groupingExpressions)
            axes.select(a.aggregateExpressions, a.output)
          case w: Window =>
            val axes = visit(w.child)
            axes.requireKeys(w.partitionSpec)
            axes
          case u: Union =>
            val branches = u.children.map { ch => visit(ch).select(ch.output, u.output) }
            require(
              branches.map(_.copy(drivers = Set.empty)).distinct.size == 1,
              "union does not preserve the same key"
            )
            branches.head.copy(drivers = branches.flatMap(_.drivers).toSet)
          case _: Distinct | _: Filter | _: SubqueryAlias | _: Generate =>
            val axes = visit(n.children.head)
            axes.select(n.output, n.output)
          case other => throw new IllegalArgumentException("unsupported history node " + other.nodeName)
        }
    }
    for (c <- root.cteDefs if !prefix(c.id)) {
      val keys =
        if (c.id == anchor.id) Axes(period = Set(slice.period.exprId), date = Set(named(c, slice.date).get.exprId))
        else {
          val inputs = refs(c.child)
          // A lookup can collapse the period dimension, but never the entity.
          // Mark its entire input so it is read across all periods.
          val lost = inputs.filter(i => known(i)._2.dated)
          if (
            lost.size == 1 && !c.output
              .exists(x => x.name == slice.period.name || x.name == slice.date) && inputs.size == 1
          ) {
            require(known(lost.head)._2.entity.nonEmpty && known(lost.head)._2.period.nonEmpty)
            val (rel, axes) = known(lost.head)
            collapsed += rel.id
            known.update(rel.id, (rel, axes.copy(period = Set.empty, date = Set.empty)))
            val current = visit(c.child)
            known.update(rel.id, (rel, axes))
            current
          } else visit(c.child)
        }
      known.update(c.id, c -> keys)
    }
    val output = visit(root.plan)
    require(output.entity(named(root, slice.name).get.exprId) && output.date(named(root, slice.date).get.exprId))
    require(direct.nonEmpty && output.drivers.nonEmpty)
    for (id <- collapsed) {
      val (cte, axes) = known(id)
      require(axes.entity(named(cte, slice.name).get.exprId))
      require(cte.output.forall(a => !axes.period(a.exprId) || named(cte, a.name).isDefined))
    }
    Proof(
      known.map { case (i, (_, keys)) => i -> keys }.toMap,
      anchor.id,
      collapsed.toSet,
      direct.toSet,
      reverse.toSet,
      slice,
      output
    )
  }

  private def clock(n: LogicalPlan): Boolean =
    n.exists(x => x.expressions.exists(_.exists(_.isInstanceOf[CurrentTimestamp])))
  private def hasGlobal(n: LogicalPlan): Boolean = n.exists {
    case w: Window => w.partitionSpec.isEmpty
    case _         => false
  }
  private def find(
      spark: SparkSession,
      p: LogicalPlan,
      sources: Seq[String]
  ): (WithCTE, Proof) = {
    val root = RewritePredicateSubquery(PullupCorrelatedPredicates(p)).asInstanceOf[WithCTE]
    require(
      !root.exists(n =>
        n.expressions.exists(e =>
          !e.deterministic || SubqueryExpression.hasSubquery(e) ||
            e.exists(_.isInstanceOf[CurrentDate])
        )
      )
    )
    val source  = WindowRefreshSources.resolve(spark, sources).get
    val anchors = root.cteDefs.filter(c => hasGlobal(c.child))
    require(anchors.size == 1)
    val anchor   = anchors.head
    val calendar = closure(root, Set(anchor.id))
    require(!clock(root.plan) && root.cteDefs.forall(c => calendar(c.id) || !clock(c.child)))
    require(anchor.output.forall(a => CdfNetChangeGrouping.lossless(a.dataType)))
    require(anchor.output.map(_.name.toLowerCase(java.util.Locale.ROOT)).distinct.size == anchor.output.size)
    val dates = root.output.filter(a => a.dataType == DateType).map(_.name)
    val partitions = root.collect {
      case w: Window if w.partitionSpec.nonEmpty => w.partitionSpec.collect { case a: Attribute => a.name }.toSet
    }
    val entities = partitions.reduce(_ intersect _).intersect(root.output.map(_.name).toSet)
    require(root.output.map(_.name.toLowerCase(java.util.Locale.ROOT)).distinct.size == root.output.size)
    val aliases = anchor.child.collect { case p: Project => p.projectList.collect { case a: Alias => a } }.flatten
    val candidates = for {
      date <- dates
      attr <- anchor.output if attr.name == date && attr.dataType == DateType
      expr <- aliases.filter(_.exprId == attr.exprId).map(_.child)
      if expr.references.size == 1 && !expr.exists(e => e.isInstanceOf[CurrentTimestamp] || e.isInstanceOf[CurrentDate])
      ref    = expr.references.head
      direct = aliases.filter(a => a.child.semanticEquals(ref)).map(_.exprId).toSet + ref.exprId
      key    <- anchor.output if direct(key.exprId)
      entity <- entities
    } yield Slice(entity, date, key, expr.transformUp { case a: Attribute if a.exprId == ref.exprId => key })
    root -> candidates.iterator.flatMap(s => Try(prove(root, anchor, s, source)).toOption).next()
  }

  private def freeze(root: WithCTE, at: Instant): WithCTE = {
    val clock = Literal.create(java.sql.Timestamp.from(at), TimestampType)
    root.transformAllExpressions { case _: CurrentTimestamp => clock }.asInstanceOf[WithCTE]
  }
  def plan(spark: SparkSession, query: LogicalPlan, sources: Seq[String], now: Instant): Option[ClockedCdf.Plan] =
    if (!query.isInstanceOf[WithCTE] || !hasGlobal(query) || !clock(query)) None
    else
      Try {
        val (root, proof) = find(spark, query, sources)
        Timeline(root, freeze(root, now), proof)
      }.toOption

  // A column copied through SELECT * is not necessarily observed. Follow
  // consumers back through the CTE graph, preserving ordinal remaps on
  // aliases and UNION ALL. Tests, ordering, and bag identity still count.
  private def required(
      root: WithCTE,
      sourceOf: LogicalPlan => Option[String]
  ): Map[String, Set[String]] = {
    val demanded = mutable.Map.empty[Long, Set[Int]]
    val widths   = root.cteDefs.map(c => c.id -> c.output.size).toMap
    val sources  = mutable.Map.empty[String, Set[String]]
    def visit(p: LogicalPlan, needed: AttributeSet): Unit = sourceOf(p) match {
      case Some(source) =>
        val selected = p.output.filter(needed.contains).map(_.name)
        sources.update(source, sources.getOrElse(source, Set.empty) ++ selected)
      case _ =>
        def ordinals = p.output.indices.filter(i => needed.contains(p.output(i))).toSet
        p match {
          case r: CTERelationRef =>
            require(widths(r.cteId) == r.output.size)
            demanded.update(r.cteId, demanded.getOrElse(r.cteId, Set.empty) ++ ordinals)
          case p: Project =>
            val fields = p.projectList.filter(e => needed.contains(e.toAttribute))
            visit(p.child, AttributeSet(fields.flatMap(_.references.toSeq)))
          case u: Union =>
            val keep = ordinals
            u.children.foreach(c => visit(c, AttributeSet(keep.toSeq.map(c.output))))
          case _: Join | _: Filter | _: SubqueryAlias | _: Generate | _: Aggregate | _: Window =>
            val used = needed ++ p.references
            p.children.foreach(c => visit(c, used.intersect(c.outputSet)))
          case _ => p.children.foreach(c => visit(c, c.outputSet))
        }
    }
    visit(root.plan, root.outputSet)
    root.cteDefs.reverse.foreach { c =>
      demanded.remove(c.id).foreach(ix => visit(c.child, AttributeSet(ix.toSeq.map(c.child.output))))
    }
    require(demanded.isEmpty)
    sources.toMap
  }

  // Each calendar reference would otherwise expand the same aggregate and
  // global window. The clock and table versions have already been frozen.
  // Never reuse a calendar across the two sides of the comparison.
  private[commands] def shareCalendar(
      spark: SparkSession,
      tree: WithCTE,
      id: Long
  )(calendar: => DataFrame): WithCTE = {
    import org.apache.spark.sql.catalyst.expressions.aggregate.{AggregateExpression, Max, Min}

    val anchor = tree.cteDefs.find(_.id == id).get
    if (!spark.sparkContext.isLocal || !anchor.output.forall(a => UnsafeRow.isFixedLength(a.dataType))) return tree
    val windows = anchor.child.collect { case w: Window => w }
    if (
      windows.isEmpty || !windows.forall(w =>
        w.partitionSpec.isEmpty && w.orderSpec.isEmpty && w.windowExpressions.forall {
          case Alias(WindowExpression(a: AggregateExpression, _), _) =>
            a.aggregateFunction.isInstanceOf[Max] || a.aggregateFunction.isInstanceOf[Min]
          case _ => false
        }
      )
    ) return tree

    val uses = tree.collect { case r: CTERelationRef if r.cteId == id => r }.size
    if (uses <= 1) return tree
    // Charge each direct consumer a copy, including the null bitmap.
    val width  = 8L * anchor.output.size + UnsafeRow.calculateBitSetWidthInBytes(anchor.output.size)
    val conf   = spark.sessionState.conf
    val budget = math.min(conf.filesOpenCostInBytes, conf.filesMaxPartitionBytes)
    val limit  = math.min(Int.MaxValue - 1L, budget / width / uses).toInt
    if (limit <= 0) return tree

    val rows = calendar.queryExecution.toRdd.map(_.copy()).take(limit + 1)
    if (rows.length > limit) tree
    else
      tree.copy(cteDefs = tree.cteDefs.map {
        case c if c.id == id => c.copy(child = LocalRelation(c.output, rows.toIndexedSeq))
        case c               => c
      })
  }

  private case class Timeline(root: WithCTE, frozen: WithCTE, proof: Proof) extends ClockedCdf.Plan {
    val refreshType     = RefreshTypeCode.GroupRecompute
    val refreshTypeName = "GROUP_RECOMPUTE"
    val reason          = "clocked_group_period"
    // UNION can combine independent entity sources. No single empty arm
    // proves that the result is empty in that case.
    override def drivingTable: Option[String] = proof.output.drivers.toSeq match {
      case Seq(one) => Some(one)
      case _        => None
    }
    override def changes(input: ClockedCdf.Inputs): Option[ClockedCdf.Update] = Some(
      if (input.reconcileOwners) input.reconcile(this, Seq(proof.slice.name, proof.slice.date))
      else input.prepared(reason, () => prepare(input))
    )
    private def used(n: LogicalPlan): AttributeSet = AttributeSet(n.output ++ n.collect {
      case _: CTERelationRef             => Seq.empty[Attribute]
      case op @ (_: Union | _: Distinct) => op.children.flatMap(_.output)
      case op                            => op.expressions.flatMap(_.references.toSeq)
    }.flatten)

    // Cancel changes on unused fields (for instance an upstream load
    // timestamp). Keep all images when a compared field cannot be grouped
    // exactly, or when the source has no used attributes.
    private def net(input: ClockedCdf.Inputs): Map[String, DataFrame] = {
      val sourceOf = WindowRefreshSources.resolve(input.spark, input.meta.sourceTables).get
      val needed   = required(frozen, sourceOf)
      input.batches.map { b =>
        val feed    = input.read(b)
        val columns = needed.getOrElse(b.baseTable, Set.empty[String])
        val keysUsed = (if (proof.direct(b.baseTable)) Set(proof.slice.name) else Set.empty[String]) ++
          proof.reverse.collect { case r if r.lookup == b.baseTable => r.lookupKey }
        val fields = feed.schema.fields.toSeq.filter(f => columns(f.name))
        val weight = "__openivm_period_weight"
        val keys =
          if (
            input.insertOnly || !keysUsed.subsetOf(columns) || fields.isEmpty || fields.size != columns.size ||
            !fields
              .forall(f => CdfNetChangeGrouping.lossless(f.dataType)) || fields.exists(_.name.equalsIgnoreCase(weight))
          ) feed
          else
            feed
              .groupBy(fields.map(CdfNetChangeGrouping.key): _*)
              .agg(sum(NetProjection.changeWeight).as(weight))
              .where(col(weight) =!= 0L)
        b.baseTable -> keys
      }.toMap
    }

    // Only calendar columns read below a cross-period lookup can invalidate
    // other periods. Use the original expression ids, including duplicate
    // references to the same calendar under different aliases.
    private def calendarColumns(id: Long): Seq[String] = {
      val calendar = frozen.cteDefs.find(_.id == proof.anchor).get
      val deps     = closure(frozen, Set(id)) - proof.anchor
      val fields = frozen.cteDefs.filter(c => deps(c.id)).flatMap { c =>
        val seen = used(c)
        c.child.collect {
          case r: CTERelationRef if r.cteId == proof.anchor =>
            r.output.zip(calendar.output).collect { case (a, b) if seen.contains(a) => b.name }
        }.flatten
      }
      (proof.slice.period.name +: fields).distinct
    }
    // The two pinned copies share CTE ids. Inline each side before
    // combining them, or one version can shadow the other.
    private def relationPlan(tree: WithCTE, id: Long): LogicalPlan = {
      val body    = tree.cteDefs.find(_.id == id).get.child
      val depends = closure(tree, refs(body))
      InlineCTE(alwaysInline = true)(tree.copy(plan = body, cteDefs = tree.cteDefs.filter(c => depends(c.id))))
    }

    override def beforeImagePlans: Seq[LogicalPlan] =
      (proof.collapsed + proof.anchor).toSeq.map(id => relationPlan(frozen, id))

    private def prepare(input: ClockedCdf.Inputs): () => Unit = {
      val spark                           = input.spark
      val spec                            = proof.slice
      def rows(p: LogicalPlan): DataFrame = StreamingDatasetAccess.ofRows(spark, p)
      class Snapshot(sources: CdfCreateSnapshots.Captured, plan: WithCTE) {
        val raw           = mutable.Map.empty[String, LogicalPlan]
        private val bound = sources.bind(spark, plan, (p, s) => raw.update(s.name, p)).asInstanceOf[WithCTE]
        private def read(p: LogicalPlan): DataFrame = if (sources eq input.before) input.priorRows(rows(p)) else rows(p)
        lazy val tree = shareCalendar(spark, bound, proof.anchor)(read(relationPlan(bound, proof.anchor)))
        def source(name: String): DataFrame = read(raw(name))
        def relation(id: Long): DataFrame   = read(relationPlan(tree, id))
        lazy val calendar: DataFrame        = relation(proof.anchor)
      }

      val old = new Snapshot(input.before, freeze(root, input.previous))

      val fresh                                   = new Snapshot(input.pinned, frozen)
      def combine(seq: Seq[DataFrame]): DataFrame = seq.reduce(_.unionByName(_)).distinct()
      def changed(previous: DataFrame, current: DataFrame): DataFrame =
        previous.exceptAll(current).unionByName(current.exceptAll(previous))
      val feeds   = if (input.batches.isEmpty) Map.empty[String, DataFrame] else net(input)
      val sources = proof.direct.toSeq.flatMap(n => feeds.get(n).map(_.select(spec.name)))
      val lookups = proof.reverse.toSeq.flatMap { r =>
        feeds.get(r.lookup).toSeq.flatMap { df =>
          val keys = df.select(r.lookupKey)
          Seq(old, fresh).map { s =>
            val source = s.source(r.parent)
            source.join(keys, source(r.foreignKey).eqNullSafe(keys(r.lookupKey)), "left_semi").select(spec.name)
          }
        }
      }

      val dates = changed(old.calendar, fresh.calendar).select(spec.date).distinct()
      val spill = proof.collapsed.toSeq.flatMap { id =>
        val period = proof.shape(id).period
        val fields = calendarColumns(id).map(org.apache.spark.sql.functions.col)

        val periods = changed(old.calendar.select(fields: _*), fresh.calendar.select(fields: _*))
        if (periods.isEmpty) Seq.empty
        else {
          // A candidate from this period can also affect earlier periods.
          // Compare both versions, including any removed candidates.
          val axis = periods.select(spec.period.name).distinct()
          def candidates(s: Snapshot): DataFrame = {
            val side = s.relation(id)
            val name = side.queryExecution.analyzed.output.find(a => period(a.exprId)).get.name
            side.join(axis, side(name).eqNullSafe(axis(spec.period.name)), "left_semi")
          }
          val a = candidates(old)
          val b = candidates(fresh)
          val affected =
            if (a.schema.forall(f => CdfNetChangeGrouping.lossless(f.dataType))) changed(a, b) else a.union(b)
          Seq(affected.select(spec.name))
        }
      }
      val entities = (sources ++ lookups ++ spill) match {
        case Nil     => None
        case changed => Some(combine(changed))
      }
      // Dated inputs are already proven separable by both axes. Prefer
      // (day in changes OR entity in changes) to enumerating the product.
      // Keep the exact key relation for unbounded change sets.
      lazy val affected = {
        val subjects  = combine(proof.output.drivers.toSeq.map(name => fresh.source(name).select(spec.name)))
        val clockKeys = subjects.crossJoin(dates)
        entities.fold(clockKeys) { changed =>
          val allDates = combine(Seq(old.calendar, fresh.calendar).map(_.select(spec.date)))
          clockKeys.unionByName(changed.crossJoin(allDates)).distinct()
        }
      }

      val exempt = closure(root, proof.collapsed)
      def selected(test: (Expression, Expression, LogicalPlan) => LogicalPlan): DataFrame = {
        val tree = fresh.tree
        def restrict(node: LogicalPlan, keys: Axes): LogicalPlan = {
          val k = node.output.find(a => keys.entity(a.exprId)).get
          val date = node.output.find(a => keys.date(a.exprId)).getOrElse {
            val period = node.output.find(a => keys.period(a.exprId)).get
            spec.dateOf.transformUp { case a: Attribute if a.exprId == spec.period.exprId => period }
          }
          test(k, date, node)
        }
        val scoped = tree.cteDefs.map { c =>
          proof.shape.get(c.id) match {
            case Some(a) if a.entity.nonEmpty && a.dated && !exempt(c.id) =>
              c.copy(child = restrict(c.child, a))
            case _ => c
          }
        }
        rows(tree.copy(plan = restrict(tree.plan, proof.output), cteDefs = scoped))
      }
      def literals(filter: String): DataFrame = {

        val base = rows(LocalRelation(root.output))
        val expr = base.filter(filter).queryExecution.analyzed.asInstanceOf[Filter].condition
        def scoped(test: Expression): DataFrame =
          selected((key, day, p) =>
            Filter(
              test.transformUp {
                case a: Attribute if a.name == spec.name => key
                case a: Attribute if a.name == spec.date => day
              },
              p
            )
          )
        // A test of changed dates OR changed entities stops above every join whose inputs each hold one axis, so the
        // history of every date and entity is computed. Disjoint arms, each testing one alternative and none before
        // it, select the same rows with the same multiplicity, and each arm's tests reach the inputs of its own axes
        // (#810).
        disjuncts(expr) match {
          case arms if arms.size > 1 =>
            val plans = arms.indices.map { i =>
              val arm  = (arms(i) +: arms.take(i).map(a => Not(Coalesce(Seq(a, Literal.FalseLiteral))))).reduce(And)
              val plan = scoped(arm).queryExecution.analyzed
              if (i == 0) plan else renumbered(plan)
            }
            rows(Union(plans))
          case _ => scoped(expr)
        }
      }
      () =>
        input.replaceKeys(affected, literals, keepDistinct = true, alternatives = dates +: entities.toSeq) { staged =>
          selected { (key, day, p) =>
            val rel    = staged.select(spec.name, spec.date).queryExecution.analyzed
            val fields = rel.output.map(a => Alias(a, a.name)())
            val cond   = And(EqualNullSafe(key, fields.head.toAttribute), EqualNullSafe(day, fields.last.toAttribute))
            Join(p, Project(fields, rel), LeftSemi, Some(cond), JoinHint.NONE)
          }
        }

    }
  }
}
