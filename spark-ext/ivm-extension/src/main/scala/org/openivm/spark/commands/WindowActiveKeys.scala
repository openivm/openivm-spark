package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  And,
  Attribute,
  AttributeMap,
  AttributeReference,
  AttributeSet,
  Cast,
  EqualNullSafe,
  EqualTo,
  Exists,
  ExprId,
  Expression,
  InSubquery,
  Literal,
  NamedExpression,
  Not,
  PredicateHelper,
  SubqueryExpression
}
import org.apache.spark.sql.catalyst.optimizer.{InlineCTE, PullupCorrelatedPredicates, RewritePredicateSubquery}
import org.apache.spark.sql.catalyst.plans.{Cross, Inner, LeftAnti, LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  Filter,
  Generate,
  Join,
  JoinHint,
  LocalRelation,
  LogicalPlan,
  OneRowRelation,
  Project,
  Sort,
  SubqueryAlias,
  Union,
  View,
  Window
}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.functions.{col, count, lit, max, min, sum}
import org.apache.spark.sql.types.{StructType, TimestampNTZType, TimestampType}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.{
  CdfChangePropagation,
  DeltaTableVersion,
  MvProjectionSource,
  StagingDeltaView,
  TempViewSql
}
import org.openivm.spark.compiler.SparkTimeTravelSql

import scala.collection.mutable
import scala.util.control.NonFatal

/** Affected window partitions derived from the sources that actually changed.
  *
  * The native compiler scopes a window refresh only when every source, changed or not,
  * carries the partition column. A view that joins unchanged dimensions above or below
  * its window therefore recomputes the whole target. This proves, on the analyzed MV
  * query, which output key columns each changed source can move:
  *
  *   - the query has one window whose PARTITION BY attributes reach the output unchanged;
  *   - every other operator is row-local (projection, filter, alias, sort, inner or left
  *     outer join, UNION ALL; a filter may use subqueries that read only unchanged
  *     sources), so a changed input row only affects output rows that share its
  *     partition key;
  *   - each occurrence of a changed source reaches a partition attribute through
  *     attribute pass-through, a top-level equality of an inner join or a UNION ALL
  *     column, or from the nullable side of a left outer join equality.
  *
  * A changed row with key value v can then only alter output rows whose key is v, so
  * recomputing and replacing those keys is exact. The key set is the coarsest subset
  * that every changed source occurrence determines.
  */
private[commands] object WindowActiveKeys extends PredicateHelper {

  /** One changed source occurrence: delta column -> output key column. */
  final case class Arm(source: String, columns: Seq[(String, String)])

  final case class Plan(keys: Seq[String], arms: Seq[Arm])

  def plan(
      spark: SparkSession,
      querySql: String,
      sources: Seq[String],
      changedSources: Seq[String]
  ): Either[String, Plan] =
    try analyze(spark, querySql, sources, changedSources)
    catch { case NonFatal(e) => Left(s"analysis_failed:${e.getClass.getSimpleName}") }

  def projectionGroup(
      spark: SparkSession,
      querySql: String,
      sources: Seq[String],
      changed: Set[String],
      unlocked: => Seq[BoundedLeftJoinFact],
      readChanges: String => DataFrame,
      onGroupedLookup: () => Unit,
      bind: LogicalPlan => LogicalPlan
  ): Either[String, (DataFrame, DataFrame)] = try {
    // Every occurrence of a changed input must determine the output key.
    // A fixed lookup can supply payload without coarsening that key.
    if (SparkTimeTravelSql.hasSnapshotPin(querySql)) return Left("snapshot_pin")
    val sourceOf = WindowRefreshSources.resolve(spark, sources).getOrElse(return Left("ambiguous_source_names"))
    val root     = InlineCTE(alwaysInline = true)(bind(spark.sql(querySql).queryExecution.analyzed))
    analyzePlan(root, sourceOf, changed.toSeq, projectionGroup = true).flatMap { plan =>
      if (plan.arms.map(_.source).toSet != changed) Left("ambiguous_source_key")
      else {
        if (
          root.exists(
            _.expressions
              .exists(e => SubqueryExpression.hasSubquery(e) || e.exists(FullSourceSnapshot.changesWithoutCommit))
          )
        ) return Left("session_or_subquery_expression")
        // Read both images of changes. Direct Delta inputs have no MV lock,
        // so bind the replacement and its change feed at the same end version.
        val direct  = unlocked
        val current = direct.foldLeft(root)((input, fact) => fact.bind(input, sourceOf))
        val unbound = direct.iterator.map(_.name).toSet
        if (unbound.nonEmpty && current.exists(node => sourceOf(node).exists(unbound))) return Left("unbound_source")
        val keys = plan.arms
          .map { arm =>
            val changes = direct.find(_.name == arm.source).flatMap(_.changes).getOrElse(readChanges(arm.source))
            changes.select(arm.columns.map { case (in, out) => col(quote(in)).as(out) }: _*)
          }
          .reduce(_ unionByName _)
          .distinct()
        val grouped =
          if (direct.isEmpty) UnionKeyLookups.rewrite(current, sourceOf)
          else None
        if (grouped.isDefined) onGroupedLookup()
        Right(keys -> StreamingDatasetAccess.ofRows(spark, grouped.getOrElse(current)))
      }
    }
  } catch { case NonFatal(e) => Left(s"analysis_failed:${e.getClass.getSimpleName}") }

  def decorrelateLookup(query: LogicalPlan): LogicalPlan = decorrelateLookup(query, membership = false)

  def decorrelateLookup(query: LogicalPlan, membership: Boolean): LogicalPlan = {
    // An IN subquery a filter reads is the equality semi join it rewrites to. NOT IN, or IN in a projection, rewrites to
    // a null-aware join, which a refresh that traces membership refuses.
    val hasLookup = query.exists {
      case n @ (_: Project | _: Filter) =>
        n.expressions.exists(_.exists {
          case Not(_: Exists) if n.isInstanceOf[Filter] => true
          case _: Exists if membership                  => true
          case _: InSubquery if membership              => true
          case _                                        => false
        })
      case _ => false
    }
    if (hasLookup) RewritePredicateSubquery(PullupCorrelatedPredicates(query)) else query
  }

  def antiJoinEquality(join: Join): Option[(Expression, Expression)] =
    join.condition.collect { case EqualTo(a, b) => a -> b }.flatMap { case (a, b) =>
      def leftRight(x: Expression, y: Expression): Boolean =
        x.references.nonEmpty && x.references.subsetOf(join.left.outputSet) &&
          y.references.nonEmpty && y.references.subsetOf(join.right.outputSet) && x.dataType == y.dataType
      if (leftRight(a, b)) Some(a -> b)
      else if (leftRight(b, a)) Some(b -> a)
      else None
    }

  /** Derive repair keys from signed inputs when each window partition determines the key.
    * The key can be a deterministic normalization of a partition. Equality on a preserved
    * join key also bounds changes from a lookup, including one with its own window.
    */
  def deriveFromStagedRows(
      spark: SparkSession,
      querySql: String,
      sources: Seq[String],
      keyName: String,
      compactCdfSource: Option[String] = None,
      bind: LogicalPlan => LogicalPlan = identity
  ): Option[DataFrame] = try {
    val query   = InlineCTE(alwaysInline = true)(bind(spark.sql(querySql).queryExecution.analyzed))
    val resolve = spark.sessionState.analyzer.resolver
    val keys    = query.output.filter(a => resolve(a.name, keyName))
    if (
      keys.size != 1 || !CdfNetChangeGrouping.lossless(keys.head.dataType) ||
      MvDeterminism.varyingExpressions(query).nonEmpty
    ) return None

    def rebind(expression: Expression, attributes: AttributeMap[Expression]): Expression =
      expression.transform { case attribute: Attribute => attributes.getOrElse(attribute, attribute) }

    def keyUnion(arms: Seq[LogicalPlan]): LogicalPlan = {
      if (compactCdfSource.isEmpty) return Union(arms)
      val inputs = arms.flatMap {
        case union: Union if !union.byName && !union.allowMissingCol => union.children
        case other                                                   => Seq(other)
      }
      val distinct = inputs.foldLeft(Vector.empty[LogicalPlan]) { (seen, plan) =>
        if (seen.exists(_.sameResult(plan))) seen else seen :+ plan
      }
      if (distinct.size == 1) distinct.head else Union(distinct)
    }

    val cdfSourceOf = compactCdfSource.flatMap(source => WindowRefreshSources.resolve(spark, Seq(source)))

    // A changed lookup value can affect several differently spelled keys on the left.
    // Map the signed lookup keys through current left rows. The separate left-delta arm
    // also covers partitions of deleted left rows that no longer appear in this join.
    def antiJoinKeys(join: Join, key: Expression): Option[LogicalPlan] = {
      val operands = antiJoinEquality(join)
      if (!key.references.subsetOf(join.left.outputSet)) return None
      operands.flatMap { case (leftKey, rightKey) =>
        for {
          changedLeft   <- projectKey(join.left, key)
          changedLookup <- projectKey(join.right, rightKey)
        } yield {
          val current = Project(Seq(Alias(key, keyName)(), Alias(leftKey, "openivm_lookup_key")()), join.left)
          val matches = Join(
            current,
            changedLookup,
            LeftSemi,
            Some(EqualTo(current.output.last, changedLookup.output.head)),
            JoinHint.NONE
          )
          Union(Seq(changedLeft, Project(Seq(current.output.head), matches)))
        }
      }
    }

    // An input built only from literal rows reads no source, so it holds the same rows before
    // and after the refresh and moves no partition.
    def constant(plan: LogicalPlan): Boolean = plan match {
      case _: OneRowRelation             => true
      case local: LocalRelation          => !local.isStreaming
      case _: View                       => false
      case leaf if leaf.children.isEmpty => false
      case node =>
        node.expressions.forall(e => e.deterministic && !SubqueryExpression.hasSubquery(e)) &&
        node.children.forall(constant)
    }

    def projectKey(plan: LogicalPlan, key: Expression): Option[LogicalPlan] = plan match {
      case fixed if constant(fixed) && key.deterministic && !SubqueryExpression.hasSubquery(key) =>
        Some(LocalRelation(AttributeReference(keyName, key.dataType)()))
      case project: Project =>
        val inputs = AttributeMap(project.projectList.zip(project.output).map {
          case (alias: Alias, output) => output -> alias.child
          case (input, output)        => output -> input
        })
        projectKey(project.child, rebind(key, inputs))
      case filter: Filter if !SubqueryExpression.hasSubquery(filter.condition) => projectKey(filter.child, key)
      case alias: SubqueryAlias                                                => projectKey(alias.child, key)
      case sort: Sort                                                          => projectKey(sort.child, key)
      case distinct: Distinct                                                  => projectKey(distinct.child, key)
      case aggregate: Aggregate =>
        val grouped = AttributeSet(aggregate.groupingExpressions.collect { case attr: Attribute => attr })
        val inputs = AttributeMap[Expression](aggregate.aggregateExpressions.collect {
          case attr: Attribute if grouped.contains(attr)                   => attr              -> attr
          case alias @ Alias(attr: Attribute, _) if grouped.contains(attr) => alias.toAttribute -> attr
        })
        if (key.references.forall(inputs.contains)) projectKey(aggregate.child, rebind(key, inputs)) else None
      case window: Window
          if window.partitionSpec.nonEmpty && key.references.subsetOf(
            AttributeSet(window.partitionSpec.collect { case attr: Attribute => attr })
          ) =>
        projectKey(window.child, key)
      case union: Union if !union.byName && !union.allowMissingCol =>
        val children = union.children.map { child =>
          projectKey(child, rebind(key, AttributeMap(union.output.zip(child.output))))
        }
        if (children.forall(_.isDefined)) Some(keyUnion(children.flatten)) else None
      case join: Join
          if (join.joinType == Inner || join.joinType == LeftOuter) && key.isInstanceOf[Attribute] &&
            join.left.outputSet.contains(key.asInstanceOf[Attribute]) =>
        val leftKey = key.asInstanceOf[Attribute]
        def matchingRight(a: Attribute, b: Attribute): Option[Attribute] =
          if (a.exprId == leftKey.exprId && join.right.outputSet.contains(b) && a.dataType == b.dataType) Some(b)
          else None
        val rightKey = join.condition
          .filterNot(SubqueryExpression.hasSubquery)
          .toSeq
          .flatMap(splitConjunctivePredicates)
          .iterator
          .flatMap {
            case EqualTo(a: Attribute, b: Attribute)       => matchingRight(a, b).orElse(matchingRight(b, a))
            case EqualNullSafe(a: Attribute, b: Attribute) => matchingRight(a, b).orElse(matchingRight(b, a))
            case _                                         => None
          }
          .take(1)
          .toSeq
          .headOption
        for {
          otherKey <- rightKey
          left     <- projectKey(join.left, leftKey)
          right    <- projectKey(join.right, otherKey)
        } yield keyUnion(Seq(left, right))
      case join: Join if join.joinType == LeftAnti => antiJoinKeys(join, key)
      case source
          if (source.isInstanceOf[View] || source.children.isEmpty) &&
            key.deterministic && !SubqueryExpression.hasSubquery(key) && key.references.subsetOf(source.outputSet) =>
        if (compactCdfSource.isEmpty)
          AppendOnlyProjection.stagedInput(
            spark,
            Project(Seq(Alias(key, keyName)()), source),
            sources,
            appendOnly = false
          )
        else
          for {
            name <- cdfSourceOf.flatMap(_(source))
            attr <- key match { case a: Attribute => Some(a); case _ => None }
          } yield keysFrame(
            spark,
            Plan(Seq(keyName), Seq(Arm(name, Seq(attr.name -> keyName)))),
            StagingDeltaView.deltaViewName,
            Set(name),
            CdfChangePropagation.SignColumn,
            CdfChangePropagation.TimestampColumn
          ).queryExecution.analyzed
      case _ => None
    }

    val decorrelated = decorrelateLookup(query)
    projectKey(decorrelated, keys.head).map(plan => StreamingDatasetAccess.ofRows(spark, plan).distinct())
  } catch { case NonFatal(_) => None }

  /** A grouped window over row-local inputs and one changed fact source.
    * Every changed output partition contains a group reached by one of that source's signed rows.
    */
  def keysFromChangedWindowInput(
      spark: SparkSession,
      querySql: String,
      sources: Seq[String],
      changedSources: Set[String],
      keys: Seq[String],
      lockedLookups: Set[String] = Set.empty,
      bind: LogicalPlan => LogicalPlan = identity
  ): Option[DataFrame] = try {
    val sourceOf = WindowRefreshSources.resolve(spark, sources).getOrElse(return None)
    val root     = InlineCTE(alwaysInline = true)(bind(spark.sql(querySql).queryExecution.analyzed))
    val resolver = spark.sessionState.conf.resolver
    if (
      keys.isEmpty || MvDeterminism.varyingExpressions(root).nonEmpty ||
      root.exists(_.expressions.exists(e => !AppendOnlyProjection.rowLocal(e)))
    ) return None

    def firstWindow(node: LogicalPlan): Option[Window] = node match {
      case w: Window        => Some(w)
      case p: Project       => firstWindow(p.child)
      case a: SubqueryAlias => firstWindow(a.child)
      case _                => None
    }
    val window    = firstWindow(root).getOrElse(return None)
    val partition = window.partitionSpec.collect { case attr: Attribute => attr }
    val inherited = keys.map { key =>
      val out = root.output.filter(a => resolver(a.name, key))
      if (out.size != 1) return None
      val id = toWindow(window, root, out.head.exprId).getOrElse(return None)
      partition.find(_.exprId == id).filter(a => CdfNetChangeGrouping.lossless(a.dataType)).getOrElse(return None)
    }
    def origin(columns: Seq[NamedExpression], attr: Attribute): Option[Attribute] =
      columns.find(_.exprId == attr.exprId).flatMap {
        case a: Attribute           => Some(a)
        case Alias(a: Attribute, _) => Some(a)
        case _                      => None
      }
    def beforeAggregate(node: LogicalPlan, attrs: Seq[Attribute]): Option[(LogicalPlan, Seq[Attribute])] = node match {
      case a: Aggregate =>
        val input = attrs.map(origin(a.aggregateExpressions, _)).flatten
        if (input.size == attrs.size && input.forall(k => a.groupingExpressions.exists(_.semanticEquals(k))))
          Some(a.child -> input)
        else None
      case p: Project =>
        val input = attrs.map(origin(p.projectList, _)).flatten
        if (input.size == attrs.size) beforeAggregate(p.child, input) else None
      case a: SubqueryAlias => beforeAggregate(a.child, attrs)
      case _                => None
    }

    def signed(node: LogicalPlan, changed: String): Option[(LogicalPlan, Boolean)] = sourceOf(node) match {
      case Some(source) if source == changed =>
        AppendOnlyProjection.stagedInput(spark, node, Seq(source), appendOnly = false).map(_ -> true)
      case Some(_) => Some(node -> false)
      case None =>
        node match {
          case p: Project => signed(p.child, changed).map { case (child, changed) => p.copy(child = child) -> changed }
          case f: Filter  => signed(f.child, changed).map { case (child, changed) => f.copy(child = child) -> changed }
          case a: SubqueryAlias =>
            signed(a.child, changed).map { case (child, changed) => a.copy(child = child) -> changed }
          case j: Join if j.joinType == Inner || j.joinType == LeftOuter =>
            for {
              left  <- signed(j.left, changed)
              right <- signed(j.right, changed)
              if !(left._2 && right._2) && !(right._2 && j.joinType == LeftOuter)
            } yield j.copy(left = left._1, right = right._1) -> (left._2 || right._2)
          case u: Union if !u.byName && !u.allowMissingCol =>
            val children = u.children.map(signed(_, changed))
            if (children.exists(_.isEmpty)) None
            else if (!children.flatten.exists(_._2)) Some(u -> false)
            else
              Some(u.copy(children = children.flatten.map {
                case (child, true)  => child
                case (child, false) => LocalRelation(child.output)
              }) -> true)
          case _ => None
        }
    }
    for {
      shape <- beforeAggregate(window.child, inherited)
      primary <- changedSources.iterator
        .flatMap(source => signed(shape._1, source).collect { case (staged, true) => source -> staged })
        .take(2)
        .toSeq match {
        case Seq(candidate) => Some(candidate)
        case _              => None
      }
      lookups = changedSources - primary._1
      if lookups.subsetOf(lockedLookups)
      if lookups.isEmpty || {
        val columns = CdfNetChangeGrouping.readColumns(shape._1, sourceOf, lookups)
        lookups.forall(source =>
          columns
            .get(source)
            .exists(names =>
              CdfNetChangeGrouping.projectionUnchanged(
                spark.table(quote(StagingDeltaView.deltaViewName(source))),
                names
              )
            )
        )
      }
    } yield {
      val cols = shape._2.zip(keys).map { case (input, name) => Alias(input, name)() }
      StreamingDatasetAccess.ofRows(spark, Distinct(Project(cols, primary._2)))
    }
  } catch { case NonFatal(_) => None }

  private def analyze(
      spark: SparkSession,
      querySql: String,
      sources: Seq[String],
      changedSources: Seq[String]
  ): Either[String, Plan] = {
    if (changedSources.isEmpty) return Left("no_changed_sources")
    if (SparkTimeTravelSql.hasSnapshotPin(querySql)) return Left("snapshot_pin")
    val sourceOf = WindowRefreshSources.resolve(spark, sources).getOrElse(return Left("ambiguous_source_names"))
    val root     = InlineCTE(alwaysInline = true)(spark.sql(querySql).queryExecution.analyzed)
    analyzePlan(root, sourceOf, changedSources, projectionGroup = false)
  }

  private def analyzePlan(
      root: LogicalPlan,
      sourceOf: LogicalPlan => Option[String],
      changedSources: Seq[String],
      projectionGroup: Boolean
  ): Either[String, Plan] = {
    // A UNION arm can establish equalities that are false in every other arm.
    // Record the enclosing UNION choices for each operator and source occurrence.
    val leaves    = mutable.ArrayBuffer.empty[(String, LogicalPlan, Map[Int, Int])]
    val operators = mutable.ArrayBuffer.empty[(LogicalPlan, Map[Int, Int])]
    def walk(node: LogicalPlan, branches: Map[Int, Int]): Unit = sourceOf(node) match {
      case Some(source) => leaves += ((source, node, branches))
      case None =>
        val index = operators.size
        operators += node -> branches
        node match {
          case u: Union =>
            u.children.zipWithIndex.foreach { case (child, arm) => walk(child, branches.updated(index, arm)) }
          case _ => node.children.foreach(walk(_, branches))
        }
    }
    walk(root, Map.empty)
    val internal = operators.map(_._1)

    def allowed(node: LogicalPlan): Boolean = node match {
      case _: Project | _: Filter | _: Sort | _: SubqueryAlias | _: Union => true
      case _: Window                                                      => !projectionGroup
      case _: Distinct                                                    => projectionGroup
      case join: Join => join.joinType == Inner || join.joinType == LeftOuter
      case _          => false
    }
    val unsupported = internal.find(node => !allowed(node)).map(_.nodeName)
    if (unsupported.isDefined) return Left(s"operator:${unsupported.get}")
    val changed = changedSources.map(_.toLowerCase(java.util.Locale.ROOT)).toSet
    // A subquery over unchanged sources is the same predicate before and after the refresh,
    // so a filter that uses it (e.g. NOT EXISTS against a lookup) is still row-local.
    def fixed(plan: LogicalPlan): Boolean = sourceOf(plan) match {
      case Some(source) => !changed.contains(source.toLowerCase(java.util.Locale.ROOT))
      case None =>
        (plan.children.nonEmpty || plan.isInstanceOf[OneRowRelation] || plan.isInstanceOf[LocalRelation]) &&
        plan.expressions.forall(e => e.deterministic && fixedSubqueries(e)) && plan.children.forall(fixed)
    }
    def fixedSubqueries(e: Expression): Boolean =
      e.collect { case s: SubqueryExpression => s }.forall(s => fixed(s.plan))
    if (
      internal.exists {
        case f: Filter => !fixedSubqueries(f.condition)
        case node      => node.expressions.exists(SubqueryExpression.hasSubquery)
      }
    )
      return Left("subquery_expression")
    if (internal.exists(_.expressions.exists(e => !e.deterministic))) return Left("nondeterministic")
    if (internal.exists { case u: Union => u.byName || u.allowMissingCol; case _ => false })
      return Left("union_by_name")

    // A partition attribute fed by the nullable side of an outer join is NULL for
    // unmatched rows, so a lookup change would move rows into the NULL partition.
    def originNullable(node: LogicalPlan, id: ExprId): Boolean = node match {
      case j: Join if j.joinType == LeftOuter && j.right.output.exists(_.exprId == id) => true
      case j: Join =>
        (j.left.output.exists(_.exprId == id) && originNullable(j.left, id)) ||
        (j.right.output.exists(_.exprId == id) && originNullable(j.right, id))
      case p: Project =>
        p.projectList.find(_.exprId == id).exists {
          case a: Attribute           => originNullable(p.child, a.exprId)
          case Alias(a: Attribute, _) => originNullable(p.child, a.exprId)
          case _                      => false
        }
      case u: Union =>
        val i = u.output.indexWhere(_.exprId == id)
        i >= 0 && u.children.exists(c => originNullable(c, c.output(i).exprId))
      case other if sourceOf(other).isDefined => false
      case other => other.children.exists(c => c.output.exists(_.exprId == id) && originNullable(c, id))
    }
    val (partitionAttrs, outputKeys) = if (projectionGroup) {
      if (
        !internal.exists(_.isInstanceOf[Distinct]) || !internal.exists(_.isInstanceOf[Union]) ||
        !internal.exists(_.isInstanceOf[Join]) || MvDeterminism.varyingExpressions(root).nonEmpty
      )
        return Left("not_distinct_union_join")
      val candidates =
        root.output.filter(a => CdfNetChangeGrouping.lossless(a.dataType) && !originNullable(root, a.exprId))
      candidates -> candidates.map(a => a.exprId -> a.name)
    } else {
      val windows = internal.collect { case w: Window => w }
      if (windows.size != 1) return Left(s"windows=${windows.size}")
      val window = windows.head
      val attrs = window.partitionSpec.map {
        case attr: Attribute => attr
        case _               => return Left("expression_partition_key")
      }
      if (attrs.isEmpty) return Left("global_window")

      // Pass-through keys cannot come from a nullable join side, which would invent NULL keys.
      val keys = attrs.map { attr =>
        root.output.find(out => toWindow(window, root, out.exprId).contains(attr.exprId)) match {
          case Some(out) => attr.exprId -> out.name
          case None      => return Left(s"partition_key_not_projected:${attr.name}")
        }
      }
      if (attrs.exists(a => originNullable(window.child, a.exprId))) return Left("nullable_partition_key")
      attrs -> keys
    }
    if (outputKeys.map(_._2.toLowerCase(java.util.Locale.ROOT)).distinct.size != outputKeys.size)
      return Left("duplicate_output_key")

    val changedLeaves = leaves.toSeq.filter { case (source, _, _) =>
      changed.contains(source.toLowerCase(java.util.Locale.ROOT))
    }
    val arms = changedLeaves.groupBy(_._3).toSeq.flatMap { case (branches, sourcesOnPath) =>
      // Equalities that hold on the path from these sources to the window or output.
      val parent = mutable.HashMap.empty[ExprId, ExprId]
      def find(id: ExprId): ExprId = {
        val p = parent.getOrElse(id, id)
        if (p == id) id
        else {
          val r = find(p)
          parent(id) = r
          r
        }
      }
      def union(a: ExprId, b: ExprId): Unit = {
        val (ra, rb) = (find(a), find(b))
        if (ra != rb) parent(ra) = rb
      }
      // nullable-side attribute -> preserved-side attribute of a left outer equality
      val lookupEdges = mutable.ArrayBuffer.empty[(ExprId, ExprId)]
      def equality(j: Join, a: Attribute, b: Attribute): Unit =
        if (a.dataType == b.dataType) {
          if (j.joinType == Inner) union(a.exprId, b.exprId)
          else {
            val leftHas = (x: Attribute) => j.left.output.exists(_.exprId == x.exprId)
            if (leftHas(a) && !leftHas(b)) lookupEdges += b.exprId -> a.exprId
            else if (leftHas(b) && !leftHas(a)) lookupEdges += a.exprId -> b.exprId
          }
        }
      val path = operators.iterator.zipWithIndex.collect {
        case ((node, enclosing), index) if enclosing.forall { case (id, arm) => branches.get(id).contains(arm) } =>
          node -> index
      }
      path.foreach {
        case (p: Project, _) =>
          p.projectList.foreach {
            case alias @ Alias(a: Attribute, _) => union(alias.exprId, a.exprId)
            case _                              => ()
          }
        case (u: Union, index) =>
          // Spark uses the first arm's expression IDs for UNION output. Only connect
          // that output to the chosen arm, and do not read other arms' equalities.
          branches.get(index).foreach { arm =>
            u.output.zip(u.children(arm).output).foreach { case (output, input) =>
              if (input.dataType == output.dataType) union(output.exprId, input.exprId)
            }
          }
        case (j: Join, _) =>
          j.condition.toSeq.flatMap(splitConjunctivePredicates).foreach {
            case EqualTo(a: Attribute, b: Attribute)       => equality(j, a, b)
            case EqualNullSafe(a: Attribute, b: Attribute) => equality(j, a, b)
            case _                                         => ()
          }
        case _ => ()
      }

      // Attribute classes that determine each partition key.
      val providers: Map[ExprId, Set[ExprId]] = partitionAttrs.map { attr =>
        val roots = mutable.LinkedHashSet(find(attr.exprId))
        var grown = true
        while (grown) {
          val extra = lookupEdges.collect {
            case (nullable, preserved) if roots.contains(find(preserved)) => find(nullable)
          }
          grown = extra.exists(r => !roots.contains(r))
          roots ++= extra
        }
        attr.exprId -> roots.toSet
      }.toMap

      sourcesOnPath.map { case (source, leaf, _) =>
        val columns = partitionAttrs.flatMap { attr =>
          leaf.output.find(out => providers(attr.exprId).contains(find(out.exprId))).map { out =>
            attr.exprId -> out.name
          }
        }
        if (columns.isEmpty) return Left(s"unkeyed_source:${source}")
        source -> columns
      }
    }
    if (arms.isEmpty) return Left("changed_source_not_referenced")
    val common = partitionAttrs.map(_.exprId).filter(id => arms.forall(_._2.exists(_._1 == id)))
    if (common.isEmpty) return Left("no_common_key")
    val keyName = outputKeys.toMap
    Right(
      Plan(
        keys = common.map(keyName),
        arms = arms.map { case (source, columns) =>
          Arm(source, common.map(id => columns.find(_._1 == id).get._2 -> keyName(id)))
        }.distinct
      )
    )
  }

  /** The window-input attribute an output attribute passes through unchanged, if any. */
  private[commands] def toWindow(window: Window, node: LogicalPlan, id: ExprId): Option[ExprId] =
    if (node eq window) Some(id).filter(i => window.child.output.exists(_.exprId == i)).map { i =>
      // `SELECT k AS k, ... OVER (PARTITION BY k)` aliases the key beside the partition column
      // in the projection under the window; both carry the same value on every row.
      window.child match {
        case p: Project =>
          p.projectList
            .collectFirst { case a @ Alias(c: Attribute, _) if a.exprId == i => c.exprId }
            .filter(c => p.projectList.exists(_.exprId == c))
            .getOrElse(i)
        case _ => i
      }
    }
    else
      node match {
        case p: Project =>
          p.projectList.find(_.exprId == id).flatMap {
            case a: Attribute           => toWindow(window, p.child, a.exprId)
            case Alias(a: Attribute, _) => toWindow(window, p.child, a.exprId)
            // A view re-applies its stored column types; a same-type cast is the identity.
            case Alias(c: Cast, _) if c.child.isInstanceOf[Attribute] && c.child.dataType == c.dataType =>
              toWindow(window, p.child, c.child.asInstanceOf[Attribute].exprId)
            case _ => None
          }
        case f: Filter        => toWindow(window, f.child, id)
        case s: Sort          => toWindow(window, s.child, id)
        case a: SubqueryAlias => toWindow(window, a.child, id)
        case v: View          => toWindow(window, v.child, id)
        case j: Join =>
          if (j.left.output.exists(_.exprId == id)) toWindow(window, j.left, id)
          else if (j.right.output.exists(_.exprId == id) && j.joinType == Inner) toWindow(window, j.right, id)
          else None
        case _ => None
      }

  /** The relation restricted to the keys, with the key semi join placed directly under its window.
    *
    * Spark pushes a LEFT SEMI join through projections, joins and the window itself, but not
    * through the `rn = 1` filter above a window, so a semi join on the output would still rank
    * every source row. Rows of other keys never meet a key's rows in a partition-local window or
    * the row-local operators above it, so filtering the window input is the same restriction.
    * None when the relation has no single window whose partition keys reach the output unchanged.
    */
  def scopedPlan(
      relation: LogicalPlan,
      keysPlan: LogicalPlan,
      keys: Seq[String]
  ): Option[LogicalPlan] = {
    val root = InlineCTE(alwaysInline = true)(relation)
    // Windows of the relation itself; public MV views below the root are input boundaries.
    def windows(node: LogicalPlan, top: Boolean): Seq[Window] = node match {
      case a: SubqueryAlias if top => windows(a.child, top)
      case v: View                 => if (top) windows(v.child, top = false) else Seq.empty
      case w: Window               => w +: w.children.flatMap(windows(_, top = false))
      case other                   => other.children.flatMap(windows(_, top = false))
    }
    val found = windows(root, top = true)
    if (found.size != 1) return None
    val window    = found.head
    val partition = window.partitionSpec.collect { case a: Attribute => a }
    if (partition.size != window.partitionSpec.size) return None
    val keyAttrs = keys.map { key =>
      val out = root.output.filter(_.name.equalsIgnoreCase(key))
      if (out.size != 1) return None
      val id = toWindow(window, root, out.head.exprId).getOrElse(return None)
      partition.find(_.exprId == id).getOrElse(return None)
    }
    val keyOutput = keys.map { key =>
      keysPlan.output.find(_.name.equalsIgnoreCase(key)).getOrElse(return None)
    }
    def semi(plan: LogicalPlan, pairs: Seq[(Attribute, Attribute)]): LogicalPlan = {
      val condition = pairs.map { case (l, r) => EqualNullSafe(l, r): Expression }.reduce(And(_, _))
      Join(plan, keysPlan, LeftSemi, Some(condition), JoinHint.NONE)
    }
    // Every row above the window carries one of the keys, so a LEFT ANTI or LEFT SEMI join that
    // equates a key with a right column can only match right rows holding one of the keys.
    val keyIds = keyAttrs.map(_.exprId).zip(keyOutput).toMap
    def prunedRight(j: Join): Option[LogicalPlan] =
      if (!j.left.exists(_ eq window)) None
      else {
        val pairs = j.condition.toSeq
          .flatMap(splitConjunctivePredicates)
          .flatMap {
            case EqualTo(a: Attribute, b: Attribute)       => Seq(a -> b, b -> a)
            case EqualNullSafe(a: Attribute, b: Attribute) => Seq(a -> b, b -> a)
            case _                                         => Seq.empty
          }
          .collect {
            case (l, r) if j.left.outputSet.contains(l) && j.right.outputSet.contains(r) && l.dataType == r.dataType =>
              toWindow(window, j.left, l.exprId).flatMap(keyIds.get).map(r -> _)
          }
          .flatten
        val byKey = pairs.groupBy(_._2.exprId).values.map(_.head).toSeq
        if (byKey.isEmpty) None else Some(semi(j.right, byKey))
      }
    // Top-down, so each join is still matched against the original window instance.
    Some(root.transformDown {
      case w: Window if w eq window => w.withNewChildren(Seq(semi(window.child, keyAttrs.zip(keyOutput))))
      case j @ Join(_, _, LeftAnti | LeftSemi, Some(_), _) => prunedRight(j).map(r => j.copy(right = r)).getOrElse(j)
    })
  }

  /** The relation restricted to the keys; true when the restriction sits under the window. */
  def scoped(
      spark: SparkSession,
      relation: String,
      keysView: String,
      keys: Seq[String],
      broadcast: Boolean
  ): (DataFrame, Boolean) = {
    val keysFrame = spark.table(quote(keysView))
    val keysPlan  = (if (broadcast) keysFrame.hint("broadcast") else keysFrame).queryExecution.analyzed
    scopedPlan(spark.table(relation).queryExecution.analyzed, keysPlan, keys) match {
      case Some(plan) => StreamingDatasetAccess.ofRows(spark, plan)                  -> true
      case None       => spark.sql(semiJoinSql(relation, keysView, keys, broadcast)) -> false
    }
  }

  private def quote(name: String): String = "`" + name.replace("`", "``") + "`"

  /** Distinct affected keys from each changed source's signed delta view.
    *
    * An upstream MV that rewrites whole partitions publishes every rewritten row, so for the
    * sources in `netSources` only rows whose signed multiplicity does not cancel contribute
    * keys. Rows are grouped by exact floating-point bits, so a change between signed zeros or
    * NaN payloads still counts. Views without the signed columns contribute every row.
    */
  def keysFrame(
      spark: SparkSession,
      plan: Plan,
      deltaView: String => String,
      netSources: Set[String],
      signColumn: String,
      timestampColumn: String
  ): DataFrame = {
    val arms = plan.arms.map { arm =>
      val signed  = spark.table(quote(deltaView(arm.source)))
      val fields  = signed.schema.fields.toSeq
      val hasSign = fields.exists(_.name.equalsIgnoreCase(signColumn))
      val rowFields =
        fields.filterNot(f => f.name.equalsIgnoreCase(signColumn) || f.name.equalsIgnoreCase(timestampColumn))
      val keyCols    = arm.columns.map { case (src, out) => col(quote(src)).as(out) }
      val keySources = arm.columns.map(_._1)
      if (
        netSources.contains(arm.source) && hasSign && rowFields.nonEmpty &&
        rowFields.forall(f => CdfNetChangeGrouping.supports(f.dataType)) &&
        rowFields
          .filter(f => keySources.exists(_.equalsIgnoreCase(f.name)))
          .forall(f => CdfNetChangeGrouping.lossless(f.dataType))
      ) {
        val net = "openivm_active_net"
        val grouping = rowFields.map { f =>
          if (keySources.exists(_.equalsIgnoreCase(f.name))) col(quote(f.name)) else CdfNetChangeGrouping.key(f)
        }
        signed
          .groupBy(grouping: _*)
          .agg(sum(col(quote(signColumn)).cast("long")).as(net))
          .filter(col(net) =!= lit(0L))
          .select(keyCols: _*)
      } else signed.select(keyCols: _*)
    }
    arms.reduce(_ unionByName _).distinct()
  }

  def semiJoinSql(relation: String, keysView: String, keys: Seq[String], broadcast: Boolean): String = {
    val hint = if (broadcast) "/*+ BROADCAST(openivm_k) */ " else ""
    val on   = keys.map(k => s"openivm_r.${quote(k)} <=> openivm_k.${quote(k)}").mkString(" AND ")
    s"SELECT ${hint}openivm_r.* FROM $relation openivm_r LEFT SEMI JOIN ${quote(keysView)} openivm_k ON $on"
  }

  /** Only the compiler's left-join owner can select a floating equality class. */
  def comparable(schema: StructType, keys: Seq[String]): Boolean = {
    val resolver = (a: String, b: String) => a.equalsIgnoreCase(b)
    schema.fields.forall(f => CdfNetChangeGrouping.supports(f.dataType)) &&
    keys.forall(k =>
      schema.fields.exists(f =>
        resolver(f.name, k) && (CdfNetChangeGrouping.lossless(f.dataType) ||
          (keys.size == 1 && LeftJoinAffectedKeys.floatingOwner(f.name, f.dataType)))
      )
    )
  }

  /** Keys whose recomputed rows differ, as a multiset with exact floating-point bits, from the stored rows. */
  def changedKeys(
      recomputed: DataFrame,
      stored: DataFrame,
      keys: Seq[String],
      compact: Boolean = false
  ): DataFrame = {
    val fields = recomputed.schema.fields.toSeq
    val sign   = "openivm_active_sign"
    val net    = "openivm_active_net"
    val cols   = fields.map(f => col(quote(f.name)))
    val signed =
      recomputed.select(cols :+ lit(1L).as(sign): _*).unionByName(stored.select(cols :+ lit(-1L).as(sign): _*))
    val keyCols = keys.map(k => col(quote(k)))
    // Keep the raw bits as well as the SQL key until equal row copies have cancelled.
    val valueCols = fields
      .filterNot(f => CdfNetChangeGrouping.lossless(f.dataType) && keys.exists(_.equalsIgnoreCase(f.name)))
      .map(CdfNetChangeGrouping.key)
    // A single partition for two already staged, small images avoids shuffling both the
    // signed rows and the surviving keys. Spark still compares the complete multiset.
    val input = if (compact) signed.coalesce(1) else StableGrouping.distributed(signed, fields.map(_.name))
    input
      .groupBy(keyCols ++ valueCols: _*)
      .agg(sum(col(sign)).as(net))
      .filter(col(net) =!= lit(0L))
      .select(keyCols: _*)
      .distinct()
  }

  /** One disjoint, non-null timestamp range proves that no old row can cancel a new row. */
  private def disjointTimestampRanges(current: DataFrame, stored: DataFrame, columns: Seq[String]): Boolean = {
    val times = columns.map(name => col(quote(name)))
    if (times.isEmpty) return false
    def bounds(rows: DataFrame, side: String): DataFrame = {
      val stats = times.zipWithIndex.flatMap { case (time, i) =>
        Seq(min(time).as(s"${side}_min_$i"), max(time).as(s"${side}_max_$i"), count(time).as(s"${side}_count_$i"))
      }
      rows.agg(count(lit(1)).as(s"${side}_rows"), stats.toSeq: _*)
    }
    val disjoint = times.indices
      .map { i =>
        (col(s"old_count_$i") === col("old_rows")) && (col(s"new_count_$i") === col("new_rows")) &&
        ((col(s"old_max_$i") < col(s"new_min_$i")) || (col(s"new_max_$i") < col(s"old_min_$i")))
      }
      .reduce(_ || _)
    bounds(stored, "old").crossJoin(bounds(current, "new")).filter(disjoint).take(1).nonEmpty
  }

  def changedSnapshotKeys(recomputed: DataFrame, stored: DataFrame, keys: Seq[String]): (DataFrame, Boolean) = {
    val times = recomputed.schema.fields.collect {
      case field if field.dataType == TimestampType || field.dataType == TimestampNTZType => field.name
    }.toSeq
    if (disjointTimestampRanges(recomputed, stored, times)) {
      val columns = keys.map(k => col(quote(k)))
      stored.select(columns: _*).unionByName(recomputed.select(columns: _*)).distinct() -> true
    } else changedKeys(recomputed, stored, keys) -> false
  }

  /** A timestamp copied from a locked upstream MV can be bounded before evaluating the window query.
    * Filters and joins may remove or repeat its values. Follow only inputs that cannot be null-extended.
    */
  def disjointUpstreamTimestamps(
      spark: SparkSession,
      current: LogicalPlan,
      stored: DataFrame,
      lockedPaths: Set[String]
  ): Boolean = {
    def lockedUpstream(plan: LogicalPlan): Boolean = plan match {
      case _: LogicalRelation | _: DataSourceV2Relation | _: View =>
        (plan match {
          case v: View => MvProjectionSource.isProjection(v)
          case _       => true
        }) && MvCommandHelper.readDeltaPaths(plan).exists { paths =>
          paths.size == 1 && paths.subsetOf(lockedPaths)
        }
      case _ => false
    }
    def origin(plan: LogicalPlan, output: Attribute): Option[(LogicalPlan, Attribute)] = {
      if (!plan.outputSet.contains(output)) return None
      if (lockedUpstream(plan)) return plan.output.find(_.exprId == output.exprId).map(plan -> _)
      plan match {
        case Project(columns, child) =>
          columns.find(_.exprId == output.exprId).flatMap {
            case attribute: Attribute   => origin(child, attribute)
            case Alias(a: Attribute, _) => origin(child, a)
            case Alias(cast: Cast, _) if cast.child.dataType == cast.dataType =>
              cast.child match {
                case a: Attribute => origin(child, a)
                case _            => None
              }
            case _ => None
          }
        case Join(left, right, Inner | Cross, _, _)               => origin(left, output).orElse(origin(right, output))
        case Join(left, _, LeftOuter | LeftSemi | LeftAnti, _, _) => origin(left, output)
        case alias: SubqueryAlias                                 => origin(alias.child, output)
        case filter: Filter                                       => origin(filter.child, output)
        case generate: Generate                                   => origin(generate.child, output)
        case _                                                    => None
      }
    }
    val inlined = InlineCTE(alwaysInline = true)(current)
    val candidates = inlined.output.flatMap { output =>
      if (output.dataType != TimestampType && output.dataType != TimestampNTZType) None
      else origin(inlined, output).map { case (source, input) => (source, input, output.name) }
    }
    // One source projection lets Spark read all candidate timestamp bounds in one scan.
    candidates.headOption.exists { case (source, _, _) =>
      val columns = candidates.collect { case (plan, input, name) if plan eq source => Alias(input, name)() }
      val input   = StreamingDatasetAccess.ofRows(spark, Project(columns, source))
      disjointTimestampRanges(input, stored, columns.map(_.name))
    }
  }

  /** `among` is a test of the target's columns, qualified by `v`, that every stored row of a key in `keys` passes. */
  def replaceKeys(
      target: String,
      keys: DataFrame,
      rows: DataFrame,
      clock: Option[(String, Long)] = None,
      among: Option[String] = None
  ): Unit = MvCommandHelper.withBoundedWritePlanning(rows.sparkSession) {
    val spark = rows.sparkSession
    val located =
      if (clock.nonEmpty) None
      else
        DeltaTableVersion
          .deltaLogFromPlan(spark.table(target).queryExecution.analyzed)
          .filter(log =>
            !MvCommandHelper.smallTarget(log.unsafeVolatileSnapshot) &&
              LocatedReplace.keyedTarget(spark, log.update(), keys.schema, rows.schema)
          )
    located match {
      case Some(log) =>
        WindowRankOne.withStagedChanges(rows) { fresh =>
          if (!LocatedReplace.keyed(log, keys, fresh, among)) mergeKeys(target, keys, fresh, clock, among)
        }
      case None => mergeKeys(target, keys, rows, clock, among)
    }
  }

  private def mergeKeys(
      target: String,
      keys: DataFrame,
      rows: DataFrame,
      clock: Option[(String, Long)],
      among: Option[String]
  ): Unit = {
    val spark    = rows.sparkSession
    val suffix   = java.util.UUID.randomUUID().toString.replace("-", "_")
    val affected = s"openivm_keys_$suffix"
    val current  = s"openivm_rows_$suffix"
    try {
      // A MERGE into a view small enough to broadcast writes its source's partitions; into a larger one it is sized
      // after its join (WriteSizing.mergeConf). A source without an estimate, such as a staged one, replaces part of
      // the view, so the view's size bounds it.
      val estimate = rows.queryExecution.optimizedPlan.stats.sizeInBytes
      val known    = estimate < BigInt(spark.sessionState.conf.defaultSizeInBytes)
      // Keys the caller cached keep every shuffle partition while AQE may not change a cached plan's partitioning,
      // and the MERGE reads them with its source.
      val (changed, keyBytes) = WriteSizing.cachedSized(keys)
      val sizing = WriteSizing.mergeConf(spark, spark.table(target), (if (known) estimate else BigInt(0)) + keyBytes)
      val source =
        if (sizing.contains(WriteSizing.OptimizedWrite) || !known) rows
        else WriteSizing.sized(rows, estimate, computed = false)
      changed.createOrReplaceTempView(affected)
      source.createOrReplaceTempView(current)
      val retained = clock.fold("") { case (column, micros) =>
        s"\nWHEN NOT MATCHED BY SOURCE THEN UPDATE SET ${quote(column)} = timestamp_micros($micros)"
      }
      val merge = keyedReplaceMerge(
        target,
        rows.schema,
        keys.schema,
        s"SELECT * FROM ${quote(current)}",
        affected,
        keys.columns.toSeq,
        among
      ) + retained
      // The MERGE computes its source and joins it to the view: plan its shuffles for what both read.
      val read = ShuffleSizing.inputBytes(rows.queryExecution.analyzed) +
        ShuffleSizing.inputBytes(spark.table(target).queryExecution.analyzed)
      ShuffleSizing.withSized(spark, read) {
        MvCommandHelper.withSessionConf(spark, sizing) {
          spark.sql(merge).collect()
        }
      }
    } finally {
      TempViewSql.dropPrivateView(spark, current)
      TempViewSql.dropPrivateView(spark, affected)
    }
  }

  /** One MERGE that deletes every stored row of the changed keys and inserts their recomputed rows.
    * The keys travel in separate, source-typed columns so the NULL-safe match is unchanged. A row to insert
    * carries its own key there, or NULL where it does not fit the key's type, though only a delete marker can match,
    * so the MERGE shuffles the inserts by key rather than sending every one to the task of a NULL key.
    * `targetFilter`, over the target's columns as `v`, holds for every row a marker matches and lets Delta skip files.
    * Only delete markers are distinct: repeated matches invoke Delta's CDF delete deduplication,
    * which can conflate retained and inserted rows. Replacement rows must preserve multiplicity.
    */
  def keyedReplaceMerge(
      targetRef: String,
      targetSchema: StructType,
      keySchema: StructType,
      replacementSql: String,
      changedView: String,
      keys: Seq[String],
      targetFilter: Option[String] = None
  ): String = {
    val names =
      targetSchema.fieldNames.toSeq ++ keys.indices.map(i => s"openivm_replace_key_$i") :+ "openivm_replace_delete"
    require(names.map(_.toLowerCase(java.util.Locale.ROOT)).distinct.size == names.size, "MERGE helper column clash")
    val columns   = targetSchema.fieldNames.toSeq.map(quote)
    val keyCols   = keys.indices.map(i => quote(s"openivm_replace_key_$i"))
    val keyTypes  = keys.map(k => keySchema(k).dataType.sql)
    val deleteCol = quote("openivm_replace_delete")
    val narrowed  = targetFilter.fold("")(f => s" AND ($f)")
    // Keep the owner equalities for pruning and shuffle distribution. A residual delete flag alone lets a
    // source-preserving sort-merge join probe the entire hot owner group for every insert. Add an ordinary
    // equality with NULL on the insert side: even inserts of a NULL owner then have no target candidates.
    // Only use equal types: a coercing owner comparison can turn a non-NULL value into NULL.
    val markerDomain = keys
      .zip(keyCols)
      .collectFirst {
        case (k, c) if targetSchema.fields.exists(f => f.name == k && f.dataType == keySchema(k).dataType) =>
          s" AND array(v.${quote(k)}) = IF(d.$deleteCol, array(d.$c), NULL)"
      }
      .getOrElse("")
    // An absent all-NULL marker would match Delta's NULL-padded row but not qualify for insertion.
    def allNull(alias: String) = keys.map(k => s"$alias.${quote(k)} IS NULL").mkString(" AND ")
    s"""|MERGE INTO $targetRef AS v
        |USING (
        |  SELECT ${columns.map(c => s"openivm_new.$c").mkString(", ")},
        |         ${keys
         .zip(keyTypes)
         .zip(keyCols)
         .map { case ((k, t), c) => s"TRY_CAST(openivm_new.${quote(k)} AS $t) AS $c" }
         .mkString(", ")},
        |         false AS $deleteCol
        |  FROM ($replacementSql) openivm_new
        |  UNION ALL
        |  SELECT ${targetSchema.fields
         .map(f => s"CAST(NULL AS ${f.dataType.sql}) AS ${quote(f.name)}")
         .mkString(", ")},
        |         ${keys.zip(keyCols).map { case (k, c) => s"${quote(k)} AS $c" }.mkString(", ")},
        |         true AS $deleteCol
        |  FROM (SELECT DISTINCT ${keys.map(quote).mkString(", ")} FROM ${quote(changedView)}) openivm_changed
        |  WHERE NOT (${allNull("openivm_changed")}) OR EXISTS (SELECT 1 FROM $targetRef AS v WHERE ${allNull(
         "v"
       )}$narrowed)
        |) AS d
        |ON d.$deleteCol AND ${keys
         .zip(keyCols)
         .map { case (k, c) => s"v.${quote(k)} <=> d.$c" }
         .mkString(" AND ")}$markerDomain$narrowed
        |WHEN MATCHED THEN DELETE
        |WHEN NOT MATCHED AND NOT d.$deleteCol THEN
        |  INSERT (${columns.mkString(", ")}) VALUES (${columns.map(c => s"d.$c").mkString(", ")})""".stripMargin
  }

  /** `(k1 = v1 AND k2 IS NULL) OR ...` over collected key rows, or None when too large. */
  def literalPredicate(
      keysDf: DataFrame,
      keys: Seq[String],
      maxRows: Int,
      maxBytes: Int,
      qualifier: String = ""
  ): Option[String] = {
    val rows = keysDf.limit(maxRows + 1).collect()
    if (rows.length > maxRows) return None
    val types = keys.map(k => keysDf.schema(k).dataType)
    // A text key collected through a Java string has lost any bytes that aren't valid UTF-8, and Delta's statistics
    // can misplace a non-ASCII one when the predicate picks files: such keys keep the caller's join (#562).
    val nonAscii = rows.exists { row =>
      keys.indices.exists { i =>
        types(i) == org.apache.spark.sql.types.StringType && !row.isNullAt(i) && row.getString(i).exists(_ >= 0x80)
      }
    }
    if (nonAscii) return None
    val terms = rows.toSeq
      .map { row =>
        keys.indices
          .map { i =>
            val key = qualifier + quote(keys(i))
            if (row.isNullAt(i)) s"$key IS NULL"
            else s"$key = ${Literal.create(row.get(i), types(i)).sql}"
          }
          .mkString("(", " AND ", ")")
      }
      .distinct
      .sorted
    val predicate = if (terms.isEmpty) "false" else terms.mkString(" OR ")
    Some(predicate).filter(_.length <= maxBytes)
  }
}
