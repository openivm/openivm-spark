package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.LeftSemi
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.StringType
import org.openivm.spark.common.RefreshTypeCode

import java.time.Instant
import java.util.IdentityHashMap
import scala.collection.mutable
import scala.util.Try

/** A ranked lookup, a NOT IN fallback and a constant row guarded by NOT EXISTS
  * can share a partition key. The only cross-partition dependency is a NULL in
  * the lookup, which suppresses even unrelated non-null NOT IN candidates.
  */
private[commands] object KeyedMembership {
  import ClockedCdf.{Inputs, Plan, Update}
  import DistinctPresence.quote

  private final case class Key(column: String, keyOnly: Option[Project])

  private def local(e: Expression): Boolean =
    AppendOnlyProjection.rowLocal(e) && !e.exists(FullSourceSnapshot.changesWithoutCommit)

  private def defaultInput(node: LogicalPlan, value: Literal): Option[(LogicalPlan, Attribute)] = node match {
    case Filter(Not(e: Exists), _: OneRowRelation) if e.children.isEmpty =>
      e.plan match {
        case Project(items, Filter(EqualTo(id: Attribute, literal: Literal), child))
            if items.forall(local) && value.semanticEquals(literal) =>
          Some(child -> id)
        case _ => None
      }
    case _ => None
  }

  // NOT IN can also be expressed as a correlated anti lookup plus a
  // separate NULL blocker. Trace both occurrences: either one can be
  // affected by a change, and the blocker must see even out-of-scope NULLs.
  private def exclusions(test: Expression, key: Attribute): Seq[(LogicalPlan, Attribute)] = test match {
    case And(IsNotNull(id: Attribute), Not(InSubquery(Seq(a: Attribute), sub)))
        if id.semanticEquals(key) && a.semanticEquals(key) && sub.children.isEmpty && sub.plan.output.size == 1 =>
      Seq(sub.plan -> sub.plan.output.head)
    case And(And(IsNotNull(id: Attribute), Not(hit: Exists)), Not(block: Exists))
        if id.semanticEquals(key) && hit.joinCond.isEmpty && block.children.isEmpty =>
      (hit.plan, block.plan) match {
        case (
              Project(left, Filter(EqualTo(a: Attribute, OuterReference(outer)), matches)),
              Project(right, Filter(IsNull(b: Attribute), blockers))
            ) if outer.semanticEquals(key) && left.forall(local) && right.forall(local) =>
          Seq(matches -> a, blockers -> b)
        case _ => Nil
      }
    case _ => Nil
  }

  def plan(spark: SparkSession, query: LogicalPlan, sources: Seq[String]): Option[Plan] = {
    if (sources.size != 2 || !query.exists(_.isInstanceOf[Window]) || !query.exists(_.isInstanceOf[Distinct]))
      return None
    Try {
      val sourceOf = WindowRefreshSources.resolve(spark, sources).get
      val root     = InlineCTE(alwaysInline = true)(query)
      val out      = root.output.head
      require(out.dataType == StringType && root.output.forall(a => CdfNetChangeGrouping.lossless(a.dataType)))
      val names = root.output.map(_.name.toLowerCase(java.util.Locale.ROOT))
      require(names.distinct == names && !names.exists(_.startsWith("openivm_")))
      val inputs     = mutable.Map.empty[String, Key]
      val fallback   = mutable.Set.empty[String]
      val lookup     = mutable.Set.empty[String]
      var hasDefault = false
      var ranked     = false
      def trace(node: LogicalPlan, key: Attribute, onlyKey: Boolean = false): Set[String] = {
        val index = node.output.indexWhere(_.exprId == key.exprId)
        require(index >= 0 && key.dataType == out.dataType)
        node match {
          case a: SubqueryAlias                              => trace(a.child, key, onlyKey)
          case s: Sort if !s.global && s.order.forall(local) => trace(s.child, key)
          case d: Distinct                                   => trace(d.child, key)
          case u: Union if !u.byName && !u.allowMissingCol =>
            u.children.flatMap(child => trace(child, child.output(index))).toSet
          case p: Project if p.projectList.forall(local) =>
            def through(id: Attribute): Set[String] =
              trace(p.child, id, p.projectList.forall(_.references.forall(_.semanticEquals(id))))
            p.projectList(index) match {
              case a: Attribute           => through(a)
              case Alias(a: Attribute, _) => through(a)
              case Alias(value: Literal, _) if value.value != null =>
                val (child, id) = defaultInput(p.child, value).get
                hasDefault = true
                trace(child, id)
              case _ => throw new IllegalArgumentException("transformed membership key")
            }
          case f: Filter if local(f.condition) =>
            trace(f.child, key, onlyKey && f.references.forall(_.semanticEquals(key)))
          case Filter(condition, child) =>
            // A NULL blocker can affect every fallback candidate. Require all
            // such keys to be present in the fallback source itself.
            require(sourceOf(child).isDefined)
            val subqueries = exclusions(condition, key)
            require(subqueries.nonEmpty)
            val left  = trace(child, key, onlyKey)
            val right = subqueries.flatMap { case (plan, id) => trace(plan, id) }.toSet
            fallback ++= left
            lookup ++= right
            left ++ right
          case w: Window if w.partitionSpec.size == 1 && key.semanticEquals(w.partitionSpec.head) =>
            require(w.windowExpressions match {
              case Seq(Alias(WindowExpression(_: RowNumber, _), _)) => true
              case _                                                => false
            })
            // Equal ordering tuples must give equal payloads even when row_number breaks a tie.
            val order = w.partitionSpec ++ w.orderSpec.map(_.child)
            require(
              order.forall(_.isInstanceOf[Attribute]) && w.child.output.forall(a =>
                CdfNetChangeGrouping.lossless(a.dataType) && order.exists(_.semanticEquals(a))
              )
            )
            ranked = true
            trace(w.child, key)
          case leaf =>
            val name     = sourceOf(leaf).get
            val field    = leaf.output(index).name
            val previous = inputs.get(name)
            require(previous.forall(_.column == field))
            val projection =
              if (onlyKey && previous.forall(_.keyOnly.nonEmpty))
                Some(Project(Seq(Alias(leaf.output(index), out.name)()), leaf))
              else None
            inputs.update(name, Key(field, projection))
            Set(name)
        }
      }
      require(trace(root, out) == sources.toSet && hasDefault && ranked)
      require(lookup.size == 1 && fallback.size == 1 && lookup.head != fallback.head)
      Membership(root, out.name, inputs.toMap, lookup.head, fallback.head)
    }.toOption
  }

  private final case class Membership(
      frozen: LogicalPlan,
      key: String,
      inputs: Map[String, Key],
      lookup: String,
      fallback: String
  ) extends Plan {
    val reason                                         = "keyed_membership_cdf"
    val refreshType                                    = RefreshTypeCode.WindowPartition
    val refreshTypeName                                = "WINDOW_PARTITION"
    override def unchanged(previous: Instant): Boolean = true

    def changes(input: Inputs): Option[Update] = {
      val scans   = new IdentityHashMap[LogicalPlan, String]()
      val current = mutable.Map.empty[String, LogicalPlan]
      val bound = input.pinned.bind(
        input.spark,
        frozen,
        (node, s) => {
          scans.put(node, s.name)
          current.update(s.name, node)
        }
      )
      def projected(rows: DataFrame, name: String): DataFrame = rows.select(col(quote(inputs(name).column)).as(key))
      val feeds = input.batches.map { batch =>
        val name = batch.baseTable
        val rows = input.read(batch)
        // Net counts are sufficient only if every use of this relation reads
        // the key alone. Updates to a ranked payload keep both CDF images.
        val keys = inputs(name).keyOnly.filterNot(_ => input.insertOnly) match {
          case Some(plan) =>
            val signed = NetProjection.signed(input.spark, plan, Seq(name), _ => rows).get
            NetProjection.consolidated(signed).drop(DistinctPresence.SignColumn)
          case None => projected(rows, name)
        }
        name -> keys
      }.toMap
      val changed = feeds.values.reduce(_ union _)
      val affected =
        if (feeds.get(lookup).exists(_.where(col(quote(key)).isNull).take(1).nonEmpty))
          changed.union(projected(StreamingDatasetAccess.ofRows(input.spark, current(fallback)), fallback)).distinct()
        else changed.distinct()

      def scoped(select: (LogicalPlan, Attribute, Boolean) => LogicalPlan): DataFrame = {
        var restricted = 0
        def restrict(node: LogicalPlan): LogicalPlan = Option(scans.get(node)) match {
          case Some(source) =>
            restricted += 1
            val id = node.output.find(_.name == inputs(source).column).get
            select(node, id, source == lookup)
          case None =>
            node.mapChildren(restrict).transformExpressionsDown { case sub: SubqueryExpression =>
              sub.withNewPlan(restrict(sub.plan))
            }
        }
        val rows = StreamingDatasetAccess.ofRows(input.spark, restrict(bound))
        require(restricted == scans.size())
        rows
      }

      // Reuse the replacement predicate at each scan instead of joining the key set
      // into every copy of the ranked lookup. Even a NULL outside the slice can
      // block all fallback rows. The final output filter drops such extra keys.
      def selected(filter: String): DataFrame = affected.where(filter).queryExecution.analyzed match {
        case Filter(predicate, keys) if predicate.references.subsetOf(keys.outputSet) =>
          scoped { (node, id, isLookup) =>
            val matches = predicate.transform { case _: Attribute => id }
            Filter(if (isLookup) Or(IsNull(id), matches) else matches, node)
          }
        case _ => throw new IllegalStateException("Expected a single membership key predicate")
      }

      def joined(keys: DataFrame): DataFrame = {
        val withNull = keys.union(input.spark.range(1).select(lit(null).cast(StringType).as(key)))
        val rows = scoped { (node, id, isLookup) =>
          val named = (if (isLookup) withNull else keys).queryExecution.analyzed
          val right = Project(Seq(Alias(named.output.head, key)()), named)
          Join(node, right, LeftSemi, Some(EqualNullSafe(id, right.output.head)), JoinHint.NONE)
        }
        UnionRepairKeys.restrict(rows, keys)
      }
      Some(Update("keyed_membership_partitions", () => input.replaceKeys(affected, selected)(joined)))
    }
  }
}
