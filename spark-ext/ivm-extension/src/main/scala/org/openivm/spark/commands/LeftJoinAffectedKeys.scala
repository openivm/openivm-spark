package org.openivm.spark.commands

import org.apache.spark.internal.Logging
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.{EliminateSubqueryAliases, UnresolvedAttribute}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{FullOuter, Inner, LeftOuter, RightOuter}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.types.{DataType, DoubleType, FloatType}
import org.openivm.spark.common.{MvProjectionSource, SparkRefreshRewriter, StagingDeltaView}

import scala.util.control.NonFatal

private[commands] object LeftJoinAffectedKeys extends PredicateHelper with Logging {
  val EnabledKey = "spark.openivm.refresh.leftJoinAffectedKeys.enabled"

  def floatingOwner(name: String, dataType: DataType): Boolean =
    name == "openivm_left_key" && (dataType == FloatType || dataType == DoubleType)

  /** A positive probe can omit the withdrawn NULL row. Resolve each optional input
    * and the fewest preserved equality terms among its roles: a single-key role
    * can affect all siblings, but a composite-only lookup must not be widened.
    */
  def nullableKeyWidths(spark: SparkSession, analyzed: LogicalPlan, sources: Seq[String]): Map[String, Int] = {
    val all      = sources.toSet
    val sourceOf = WindowRefreshSources.resolve(spark, sources)
    def inputs(node: LogicalPlan): Set[String] = sourceOf.flatMap(_(node)) match {
      case Some(source)                                                                             => Set(source)
      case None if node.children.isEmpty || node.expressions.exists(SubqueryExpression.hasSubquery) => all
      case None => node.children.iterator.flatMap(inputs).toSet
    }
    // Prove the entire lookup constant, not just a leaf beneath a varying expression.
    def fixed(plan: LogicalPlan): Boolean =
      !plan.isStreaming && FullSourceSnapshot.isConstant(plan) && !plan.exists {
        case _: CTERelationRef | _: Window => true
        case node                          => !node.expressions.forall(AppendOnlyProjection.rowLocal)
      }
    InlineCTE(alwaysInline = true)(analyzed)
      .collectWithSubqueries {
        case join @ Join(left, right, LeftOuter, _, _) if !fixed(right) =>
          val width = UnionRepairKeys.equalities(join, right).count { case (key, _, _) =>
            key.references.nonEmpty && key.references.subsetOf(left.outputSet)
          }
          inputs(right).map(_ -> width)
        case Join(_, _, RightOuter | FullOuter, _, _) => all.map(_ -> 0)
      }
      .flatten
      .groupBy(_._1)
      .map { case (source, uses) => source -> uses.map(_._2).min }
  }

  /** Whether every changed input reaches the output only through deterministic projections and filters,
    * EXPLODE, UNION ALL, inner joins and the preserved side of left outer joins. A changed row then changes only
    * the rows it produces, joined to lookups that did not change, so the compiled view delta is the view's whole
    * change (#549). An input this cannot resolve, or any other operator over a changed input, proves nothing.
    */
  def preservedChange(
      spark: SparkSession,
      analyzed: LogicalPlan,
      sources: Seq[String],
      changed: Set[String]
  ): Boolean = {
    val sourceOf = WindowRefreshSources.resolve(spark, sources).getOrElse(return false)
    def reads(node: LogicalPlan): Boolean = sourceOf(node) match {
      case Some(source) => changed(source)
      case None =>
        node.expressions.exists(SubqueryExpression.hasSubquery) || (node match {
          case _: LocalRelation | _: OneRowRelation => false
          case leaf if leaf.children.isEmpty        => true
          case _                                    => node.children.exists(reads)
        })
    }
    def linear(node: LogicalPlan): Boolean = sourceOf(node).isDefined || !reads(node) || (node match {
      case p: Project => p.projectList.forall(AppendOnlyProjection.rowLocal) && linear(p.child)
      case f: Filter  => AppendOnlyProjection.rowLocal(f.condition) && linear(f.child)
      case g: Generate =>
        g.generator.isInstanceOf[Explode] && AppendOnlyProjection.rowLocal(g.generator) && linear(g.child)
      case a: SubqueryAlias => linear(a.child)
      case v: View          => linear(v.child)
      case h: ResolvedHint  => linear(h.child)
      case u: Union         => !u.byName && !u.allowMissingCol && u.children.forall(linear)
      case j: Join if j.condition.forall(AppendOnlyProjection.rowLocal) =>
        j.joinType match {
          case Inner     => linear(j.left) && linear(j.right)
          case LeftOuter => !reads(j.right) && linear(j.left)
          case _         => false
        }
      case _ => false
    })
    changed.nonEmpty && linear(InlineCTE(alwaysInline = true)(analyzed))
  }

  def joinedLookup(analyzed: LogicalPlan): Boolean =
    InlineCTE(alwaysInline = true)(analyzed).exists {
      case Join(_, right, LeftOuter, _, _) => right.exists(_.isInstanceOf[Join])
      case Join(left, _, RightOuter, _, _) => left.exists(_.isInstanceOf[Join])
      case _                               => false
    }

  /** Whether a filter tests a deduplicated or grouped lookup that an outer join compares on more than one column, or
    * on one column whose value the lookup's rows don't keep unique. The compiled program applies that filter before it
    * finds the keys a change to the lookup affects, so it misses the rows the change moves (#392, #436).
    */
  def groupedLookupTest(analyzed: LogicalPlan): Boolean = groupedLookups(analyzed).nonEmpty

  /** An outer join whose grouped lookup a filter tests ([[groupedLookupTest]]): the keys of the preserved side the
    * lookup is compared with, whether the lookup is the left side of a RIGHT JOIN, and the join.
    */
  final case class GroupedLookup(keys: Seq[Expression], mirrored: Boolean, join: Join)

  def groupedLookups(analyzed: LogicalPlan): Seq[GroupedLookup] =
    InlineCTE(alwaysInline = true)(analyzed).collect { case Filter(condition, child) =>
      child.collect {
        case join @ Join(preserved, lookup, LeftOuter, _, _) =>
          grouped(join, preserved, lookup, condition).map(GroupedLookup(_, mirrored = false, join))
        case join @ Join(lookup, preserved, RightOuter, _, _) =>
          grouped(join, preserved, lookup, condition).map(GroupedLookup(_, mirrored = true, join))
      }.flatten
    }.flatten

  private def grouped(
      join: Join,
      preserved: LogicalPlan,
      lookup: LogicalPlan,
      test: Expression
  ): Option[Seq[Expression]] =
    if (
      !lookup.exists(node => node.isInstanceOf[Aggregate] || node.isInstanceOf[Distinct]) ||
      !test.references.exists(lookup.outputSet.contains)
    ) None
    else {
      val keys = UnionRepairKeys.equalities(join, lookup, _ => true).filter { case (key, _, _) =>
        key.references.nonEmpty && key.references.subsetOf(preserved.outputSet)
      }
      if (keys.size > 1 || (keys.size == 1 && !uniqueOn(lookup, keys.head._2))) Some(keys.map(_._1)) else None
    }

  // Whether the lookup keeps one row per value of the column the join compares, beside constants. Otherwise one of a
  // value's rows can go while another keeps the value, or a condition on another column chooses among them.
  private def uniqueOn(lookup: LogicalPlan, compared: Expression): Boolean = {
    val constants = AttributeSet(lookup.collect { case Project(list, _) =>
      list.collect { case a: Alias if a.child.foldable => a.toAttribute }
    }.flatten)
    scala.util
      .Try(EliminateSubqueryAliases(lookup).distinctKeys)
      .toOption
      .exists(_.exists { key =>
        key.exists(_.semanticEquals(compared)) && key.forall {
          case k if k.semanticEquals(compared) => true
          case a: Attribute                    => constants.contains(a)
          case _                               => false
        }
      })
  }

  final case class Repair(keys: String, targetKey: String, current: String)

  /** A left-deep chain of lookups independent of one another can change only
    * when the preserved row changes or a signed lookup row joins it.
    */
  def query(
      spark: SparkSession,
      analyzed: => LogicalPlan,
      sources: Seq[String],
      active: Set[String],
      compiled: SparkRefreshRewriter.LeftJoinRepairSource,
      snapshotViewNames: Map[String, Set[String]] = Map.empty
  ): Option[Repair] = try {
    val parser   = spark.sessionState.sqlParser
    val resolver = spark.sessionState.conf.resolver
    val ids      = sources.map(source => source -> parser.parseTableIdentifier(source))
    if (ids.map(_._2.table.toLowerCase(java.util.Locale.ROOT)).distinct.size != ids.size) return None

    def known(id: TableIdentifier): Option[String] =
      ids.collectFirst {
        case (source, candidate) if resolver(candidate.table, id.table) && candidate.database == id.database => source
      }
    def sourceOf(node: LogicalPlan): Option[String] = node match {
      case view: View if MvProjectionSource.isProjection(view) => known(view.desc.identifier)
      case relation: LogicalRelation => WindowRefreshSources.identifier(relation).flatMap(known)
      case _                         => None
    }
    def safe(node: LogicalPlan): Boolean = node.expressions.forall { expression =>
      expression.deterministic && !SubqueryExpression.hasSubquery(expression) &&
      !expression.exists(e => Set("current_date", "current_timestamp", "localtimestamp", "now").contains(e.prettyName))
    }
    final case class Input(source: String, columns: AttributeMap[Attribute])
    def projected(columns: Seq[NamedExpression], in: Input): Input =
      in.copy(columns = AttributeMap(columns.flatMap {
        case a: Attribute               => in.columns.get(a).map(a -> _)
        case a @ Alias(b: Attribute, _) => in.columns.get(b).map(a.toAttribute -> _)
        case _                          => None
      }))
    def input(node: LogicalPlan): Option[Input] = sourceOf(node)
      .map { source =>
        Input(source, AttributeMap(node.output.map(a => a -> a)))
      }
      .orElse {
        if (!safe(node)) None
        else
          node match {
            case Project(columns, child) => input(child).map(projected(columns, _))
            case Filter(_, child)        => input(child)
            case Distinct(child)         => input(child)
            case alias: SubqueryAlias    => input(alias.child)
            case _                       => None
          }
      }

    def root(node: LogicalPlan): LogicalPlan = node match {
      case Project(_, child) if safe(node) => root(child)
      case Filter(_, child) if safe(node)  => root(child)
      case alias: SubqueryAlias            => root(alias.child)
      case _                               => node
    }
    def joins(node: LogicalPlan): (LogicalPlan, Seq[Join]) = node match {
      case join: Join =>
        val (left, chain) = joins(join.left)
        (left, chain :+ join)
      case other => (other, Seq.empty)
    }

    val (left, lookups) = joins(root(analyzed))
    if (lookups.isEmpty) return None
    val base       = input(left).getOrElse(return None)
    val baseId     = ids.find(_._1 == base.source).get._2
    val lineage    = compiled.lineage.getOrElse(return None)
    val compiledId = parser.parseTableIdentifier(lineage.relation)
    val sameBase   = resolver(compiledId.table, baseId.table) && compiledId.database == baseId.database
    val pinnedBase = compiledId.database.isEmpty && snapshotViewNames
      .get(base.source)
      .exists(_.exists(alias => resolver(compiledId.table, alias)))
    if (!sameBase && !pinnedBase) return None
    final case class Key(left: Attribute, right: Attribute, nullSafe: Boolean)
    val right = lookups.map { join =>
      if (join.joinType != LeftOuter || join.hint != JoinHint.NONE || !safe(join)) return None
      val lookup = input(join.right).getOrElse(return None)
      def qualify(a: Attribute, b: Attribute, nullSafe: Boolean): Option[Key] =
        for {
          leftColumn  <- base.columns.get(a)
          rightColumn <- lookup.columns.get(b)
        } yield Key(leftColumn, rightColumn, nullSafe)

      val terms = splitConjunctivePredicates(join.condition.getOrElse(return None)).map {
        case EqualTo(a: Attribute, b: Attribute) =>
          qualify(a, b, nullSafe = false).orElse(qualify(b, a, nullSafe = false)).getOrElse(return None)
        case EqualNullSafe(a: Attribute, b: Attribute) =>
          qualify(a, b, nullSafe = true).orElse(qualify(b, a, nullSafe = true)).getOrElse(return None)
        case _ => return None
      }
      lookup.source -> terms.sortBy(term => (term.left.name, term.nullSafe))
    }
    val observed = base.source +: right.map(_._1)
    if (observed.distinct.size != observed.size || observed.toSet != sources.toSet) return None

    def quote(s: String): String      = "`" + s.replace("`", "``") + "`"
    def delta(source: String): String = quote(StagingDeltaView.deltaViewName(source))
    val (key, targetKey, current) = lineage.column match {
      case Some(column) =>
        val key = parser.parseExpression(column) match {
          case a: UnresolvedAttribute if a.nameParts.size == 1 => a.nameParts.head
          case _                                               => return None
        }
        if (!base.columns.values.exists(a => resolver(a.name, key))) return None
        (key, "openivm_left_key", compiled.body)
      case None =>
        // Keep the stored identity intact. Group both signs and the complete
        // replacement by the same, directly exposed fact column instead.
        val keys = right.flatMap(_._2.map(_.left.exprId)).toSet
        val out = analyzed.output
          .find { a =>
            base.columns.get(a).exists(b => keys(b.exprId) && CdfNetChangeGrouping.lossless(b.dataType)) &&
            analyzed.output.count(o => resolver(o.name, a.name)) == 1
          }
          .getOrElse(return None)
        val key = base.columns(out).name
        (key, out.name, compiled.scopedBy(quote(key), quote(out.name)).getOrElse(return None))
    }
    val direct =
      if (active(base.source))
        Seq(s"SELECT ${quote(key)} AS openivm_left_key FROM ${delta(base.source)}")
      else Seq.empty
    val activeLookups = right.filter(lookup => active(lookup._1))
    // A lookup can supply the preserved key directly. The remaining lookup
    // predicates still run when rebuilding that key's complete row bag.
    val directLookups = activeLookups.flatMap { case (source, terms) =>
      terms
        .find(term =>
          resolver(term.left.name, key) && term.left.dataType == term.right.dataType &&
            CdfNetChangeGrouping.lossless(term.left.dataType)
        )
        .map { term =>
          val column = quote(term.right.name)
          val filter = if (term.nullSafe) "" else s" WHERE $column IS NOT NULL"
          source -> s"SELECT $column AS openivm_left_key FROM ${delta(source)}$filter"
        }
    }.toMap
    // Lookups with the same preserved key tuple share one scan of the preserved source.
    val byKey = activeLookups.filterNot(lookup => directLookups.contains(lookup._1)).groupBy { case (_, terms) =>
      terms.map(term => (term.left.name, term.right.dataType, term.nullSafe))
    }
    val dependent = byKey.values.toSeq.sortBy(_.head._1).map { matching =>
      val terms = matching.head._2
      val deltaKeys = matching
        .map { case (source, branch) =>
          val projected = branch.zipWithIndex
            .map { case (term, i) => s"${quote(term.right.name)} AS openivm_join_key_$i" }
            .mkString(", ")
          s"SELECT $projected FROM ${delta(source)}"
        }
        .mkString("\nUNION ALL\n")
      val predicate = terms.zipWithIndex
        .map { case (term, i) =>
          val operator = if (term.nullSafe) "<=>" else "="
          s"openivm_key_base.${quote(term.left.name)} $operator openivm_key_delta.openivm_join_key_$i"
        }
        .mkString(" AND ")
      s"""SELECT openivm_key_base.${quote(key)} AS openivm_left_key
         |FROM ${lineage.relation} AS openivm_key_base
         |LEFT SEMI JOIN ($deltaKeys) AS openivm_key_delta ON $predicate""".stripMargin
    }
    val arms = direct ++ activeLookups.flatMap(lookup => directLookups.get(lookup._1)) ++ dependent
    if (arms.isEmpty) None
    else {
      val keys = s"SELECT DISTINCT openivm_left_key FROM (${arms.mkString("\nUNION ALL\n")}) openivm_affected_rows"
      Some(Repair(keys, targetKey, current))
    }
  } catch {
    case NonFatal(error) =>
      logDebug("Retaining native delta calculation for an unsupported outer join", error)
      None
  }
}
