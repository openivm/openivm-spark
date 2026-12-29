package org.openivm.spark.commands

import java.time.Instant
import scala.util.Try

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.TimestampType
import org.openivm.spark.common.RefreshTypeCode

/** Windows on the preserved input of a lookup chain need a common partition
  * column only on that input. For a changed lookup, find each partition that
  * could have gained or lost a match on the lookup's equality key. */
private[commands] object ClockedLookupWindows extends PredicateHelper {
  import ClockedCdf.{Plan, Inputs, Update}
  import DistinctPresence.{quote, SignColumn}

  private final case class Side(
      depth: Int,
      key: Attribute,
      outer: Attribute,
      inner: Attribute,
      sources: Set[String],
      direct: Option[String]
  ) {
    def at(root: LogicalPlan): Join = (0 until depth).foldLeft(root)((p, _) => p.children.head).asInstanceOf[Join]
  }
  private final case class Trace(source: String, field: String, refs: Set[String], sides: List[Side])

  def plan(spark: SparkSession, query: LogicalPlan, sources: Seq[String], now: Instant): Option[Plan] = Try {
    require(sources.size > 1 && query.exists(_.isInstanceOf[Window]))
    val inlined = InlineCTE(alwaysInline = true)(query)
    val clock   = StatementClockProjection.clock(inlined).get
    require(inlined.collect { case n =>
      n.expressions.flatMap(_.collect { case c: CurrentTimestamp => c }).size
    }.sum == 1)
    val micros = DateTimeUtils.instantToMicros(now)
    val frozen = inlined.transformAllExpressions { case _: CurrentTimestamp => Literal(micros, TimestampType) }
    require(frozen.output.map(_.name.toLowerCase(java.util.Locale.ROOT)).distinct.size == frozen.output.size)
    require(!frozen.exists(n => !n.expressions.forall(AppendOnlyProjection.rowLocal)))
    val sourceOf = WindowRefreshSources.resolve(spark, sources).get
    def dependencies(node: LogicalPlan): Set[String] = sourceOf(node) match {
      case Some(source) => Set(source)
      case None =>
        node match {
          case _: SubqueryAlias | _: Project | _: Filter | _: Join | _: Window | _: Aggregate | _: Distinct |
              _: Union =>
            node.children.iterator.flatMap(dependencies).toSet
          case _ => throw new IllegalArgumentException("untracked or unstable lookup input")
        }
    }
    def trace(
        n: LogicalPlan,
        k: Attribute,
        depth: Int = 0,
        below: Option[Window] = None,
        joins: List[Side] = Nil
    ): Trace = {
      def step(child: LogicalPlan, key: Attribute = k) = trace(child, key, depth + 1, below, joins)
      sourceOf(n)
        .map { source =>
          require(joins.nonEmpty && n.outputSet.contains(k))
          val used = CdfNetChangeGrouping.readColumns(below.get.child, sourceOf, Set(source))(source)
          require(n.output.count(a => used(a.name)) == used.size)
          require(used.contains(k.name) && !used.exists(_.equalsIgnoreCase(SignColumn)))
          require(n.output.filter(a => used(a.name)).forall(a => CdfNetChangeGrouping.supports(a.dataType)))
          Trace(source, k.name, used, joins)
        }
        .getOrElse(n match {
          case a: SubqueryAlias => step(a.child)
          case f: Filter        => step(f.child)
          case p: Project =>
            step(
              p.child,
              p.projectList.find(_.exprId == k.exprId).get match {
                case a: Attribute           => a
                case Alias(a: Attribute, _) => a
                case _                      => throw new IllegalArgumentException("transformed partition key")
              }
            )
          case w: Window if w.partitionSpec.exists(_.semanticEquals(k)) =>
            trace(w.child, k, depth + 1, Some(w), joins)
          case j @ Join(l, r, LeftOuter, Some(test), _) if below.isEmpty && l.outputSet.contains(k) =>
            val (outer, inner) = splitConjunctivePredicates(test).collectFirst {
              case EqualTo(a: Attribute, b: Attribute) if l.outputSet.contains(a) && r.outputSet.contains(b) => a -> b
              case EqualTo(a: Attribute, b: Attribute) if l.outputSet.contains(b) && r.outputSet.contains(a) => b -> a
            }.get
            val deps = dependencies(r)
            require(deps.nonEmpty && r.output.forall(a => CdfNetChangeGrouping.supports(a.dataType)))
            require(
              !inner.name.startsWith("_change_") && inner.name != "_commit_version" && inner.name != "_commit_timestamp"
            )
            trace(l, k, depth + 1, None, Side(depth, k, outer, inner, deps, sourceOf(r)) :: joins)
          case _ => throw new IllegalArgumentException("unsupported lookup chain")
        })
    }
    // Only the preserved side must expose a common window partition.
    // Lookup inputs may have their own unrelated partitioning.
    val (key, path) = frozen.output.iterator
      .filter(k => CdfNetChangeGrouping.lossless(k.dataType))
      .flatMap(a => Try(a -> trace(frozen, a)).toOption)
      .next()
    require((path.sides.flatMap(_.sources).toSet + path.source) == sources.toSet)
    Lookup(frozen, clock.name -> micros, key.name, path)
  }.toOption

  private final case class Lookup(frozen: LogicalPlan, clock: (String, Long), key: String, path: Trace) extends Plan {
    val reason                                 = "clocked_lookup_windows"
    val refreshType                            = RefreshTypeCode.WindowPartition
    val refreshTypeName                        = "WINDOW_PARTITION"
    override def byteExactOwnerProbes: Boolean = true
    override def beforeImagePlans: Seq[LogicalPlan] =
      path.sides.collect { case side if side.direct.isEmpty => side.at(frozen).right }

    def changes(input: Inputs): Option[Update] =
      Some(if (input.reconcileOwners) input.reconcile(this, Seq(key), Some(clock)) else fromImages(input))

    private def fromImages(input: Inputs): Update =
      input.prepared(
        reason,
        () => {
          val spark                           = input.spark
          def data(p: LogicalPlan): DataFrame = StreamingDatasetAccess.ofRows(spark, p)
          val current                         = input.pinned.bind(spark, frozen, (_, _) => ())
          lazy val prior                      = input.before.bind(spark, frozen, (_, _) => ())
          val batches                         = input.batches.map(b => b.baseTable -> b).toMap
          val primary = batches.get(path.source).map { b =>
            val fields = path.refs.toList.map(n => col(quote(n)))
            val rows   = input.read(b).select(fields :+ NetProjection.changeWeight.as(SignColumn): _*)
            NetProjection.consolidated(rows).select(col(quote(path.field)).as(key))
          }
          val secondary = path.sides.filter(_.sources.exists(batches.contains)).map { side =>
            // Lower-level changes already cover any left row which disappeared.
            // For all others the current left input identifies affected domains.
            val join = side.at(current)
            val affected = side.direct match {
              case Some(source) =>
                // Both before and after images matter when a row changes its join key.
                input.read(batches(source)).select(col(quote(side.inner.name)))
              case None =>
                // A derived lookup (itself possibly ranked) need not expose its
                // source keys. Diff just that side at the two locked boundaries.
                val names = join.right.output.indices.map(i => "v" + i)
                def signed(rows: LogicalPlan, weight: Int) =
                  data(rows).toDF(names: _*).withColumn(SignColumn, lit(weight))
                val previous = input.priorRows(signed(side.at(prior).right, -1))
                val changes  = NetProjection.consolidated(signed(join.right, 1).union(previous))
                val name     = names(join.right.output.indexWhere(_.exprId == side.inner.exprId))
                changes.select(col(name))
            }
            val changed = affected.distinct().queryExecution.analyzed
            val cond    = EqualTo(side.outer, changed.output.head)
            val related = Join(join.left, changed, LeftSemi, Some(cond), JoinHint.NONE)
            data(Project(Seq(Alias(side.key, key)()), related))
          }
          val rows = data(current)
          val keys =
            (primary.toList ++ secondary).reduceOption(_.union(_)).getOrElse(rows.select(col(quote(key))).limit(0))
          () => input.replaceKeys(keys, _ => rows, Some(clock))(staged => UnionRepairKeys.restrict(rows, staged))
        }
      )
  }
}
