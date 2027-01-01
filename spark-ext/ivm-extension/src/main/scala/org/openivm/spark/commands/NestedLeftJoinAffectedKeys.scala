package org.openivm.spark.commands

import org.apache.spark.internal.Logging
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.{ColumnPruning, InlineCTE}
import org.apache.spark.sql.catalyst.plans.{ExistenceJoin, Inner, LeftAnti, LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.functions.{col, first, lit, struct, sum}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{BinaryType, BooleanType, DateType, StringType, TimestampType}
import org.openivm.spark.common.{
  CdfChangePropagation,
  MvCatalog,
  MvMetadata,
  MvProjectionSource,
  RefreshTypeCode,
  SparkRefreshRewriter,
  StagingDeltaView
}

import scala.util.control.NonFatal

private[commands] object NestedLeftJoinAffectedKeys extends PredicateHelper with Logging {
  val PhysicalKeysEnabled      = "spark.openivm.refresh.leftJoinPhysicalKeys.enabled"
  val BoundedLookupKeysEnabled = "spark.openivm.refresh.leftJoinBoundedLookupKeys.enabled"

  final case class Repair(
      baseKey: String,
      targetKey: String,
      keys: DataFrame,
      compactedLookups: Boolean,
      probeStep: Option[String],
      appendedFacts: Boolean,
      scopedRows: Option[DataFrame],
      membershipJoins: Int,
      snapshot: Option[(DataFrame, DataFrame)],
      nativeIdentity: Boolean = false
  )

  /** A LEFT JOIN against a single DISTINCT equality key returns exactly one
    * row per left row. Recover the nullable key from the matched left value
    * only when equality preserves its identity (including string collation).
    */
  private[commands] def membershipJoin(join: Join): Option[LogicalPlan] = {
    def ungroup(plan: LogicalPlan): Option[LogicalPlan] = plan match {
      // Compiler stages can rename the sole key above DISTINCT. Keep these
      // projections intact so the join condition still binds to their output.
      case p @ Project(Seq(column), child) if child.output.size == 1 =>
        val key = child.output.head
        val preservesKey = column match {
          case a: Attribute           => a.exprId == key.exprId
          case Alias(a: Attribute, _) => a.exprId == key.exprId
          case _                      => false
        }
        if (preservesKey) ungroup(child).map(c => p.copy(child = c)) else None
      case Distinct(input) if input.output.size == 1 => Some(input)
      case a: SubqueryAlias                          => ungroup(a.child).map(child => a.copy(child = child))
      case _                                         => None
    }
    join match {
      case Join(left, right, LeftOuter, Some(eq @ EqualTo(a: Attribute, b: Attribute)), JoinHint.NONE)
          if a.dataType == b.dataType && CdfNetChangeGrouping.lossless(a.dataType) && right.deterministic =>
        val (fact, key) = if (left.outputSet.contains(a)) (a, b) else (b, a)
        ungroup(right).filter(r => left.outputSet.contains(fact) && r.output.head.exprId == key.exprId).map { rows =>
          val matched = AttributeReference("openivm_matched", BooleanType, nullable = false)()
          val exists  = Join(left, rows, ExistenceJoin(matched), Some(eq), JoinHint.NONE)
          val out     = right.output.head
          val value = Alias(If(matched, fact, Literal.create(null, fact.dataType)), out.name)(
            exprId = out.exprId,
            qualifier = out.qualifier,
            explicitMetadata = Some(out.metadata)
          )
          Project(left.output :+ value, exists)
        }
      case _ => None
    }
  }

  private final case class LookupProbe(
      index: Int,
      key: Attribute,
      factKey: Attribute,
      left: LogicalPlan,
      right: LogicalPlan,
      factValue: Attribute,
      lookupValue: Attribute
  )

  // Bound driver results and the generated predicate, independent of source scale.
  private val LookupKeyByteBudget = 1024 * 1024
  private val MaxStringKeyBytes   = 256

  private def combineLookupProbes(
      spark: SparkSession,
      arms: Seq[LogicalPlan],
      isBase: LogicalPlan => Boolean
  ): Option[(Seq[LogicalPlan], String)] = {
    // The emitted SQL can put a different projection over the same fact scan
    // under each lookup. Resolve pass-through aliases before grouping probes.
    def preservedInput(
        node: LogicalPlan,
        attrs: Seq[Attribute]
    ): Option[(LogicalPlan, Seq[Attribute])] =
      if (!attrs.forall(node.outputSet.contains)) None
      else if (isBase(node)) Some(node -> attrs)
      else
        node match {
          case Project(columns, child) =>
            val origins = attrs.flatMap { attr =>
              columns.find(_.exprId == attr.exprId).flatMap {
                case a: Attribute           => Some(a)
                case Alias(a: Attribute, _) => Some(a)
                case _                      => None
              }
            }
            if (origins.size == attrs.size) preservedInput(child, origins) else None
          case alias: SubqueryAlias => preservedInput(alias.child, attrs)
          case f: Filter if AppendOnlyProjection.rowLocal(f.condition) =>
            val refs = f.condition.references.toSeq
            preservedInput(f.child, attrs ++ refs).map { case (base, fields) =>
              val mapped    = AttributeMap(refs.zip(fields.drop(attrs.size)))
              val condition = f.condition.transform { case a: Attribute => mapped.getOrElse(a, a) }
              Filter(condition, base) -> fields.take(attrs.size)
            }
          case _ => None
        }

    val direct = arms.zipWithIndex.flatMap {
      case (Project(Seq(key: Attribute), Join(left, right, LeftSemi, Some(EqualTo(a, b)), JoinHint.NONE)), index) =>
        def bind(fact: Expression, lookup: Expression): Option[LookupProbe] = (fact, lookup) match {
          case (factAttr: Attribute, lookupAttr: Attribute)
              if left.outputSet.contains(factAttr) && right.outputSet.contains(lookupAttr) &&
                factAttr.dataType == lookupAttr.dataType && CdfNetChangeGrouping.lossless(lookupAttr.dataType) &&
                lookupAttr.dataType != BinaryType =>
            preservedInput(left, Seq(key, factAttr)).map { case (base, fields) =>
              LookupProbe(index, key, fields.head, base, right, fields(1), lookupAttr)
            }
          case _ => None
        }
        bind(a, b).orElse(bind(b, a))
      case _ => None
    }
    val shared = direct
      .groupBy(p => p.left -> p.factKey.exprId)
      .values
      .toSeq
      .filter(_.size > 1)
      .sortBy(group => (-group.size, group.head.index))
      .headOption
      .getOrElse(return None)
    val byKey = shared.groupBy(_.factValue.exprId)
    def projectKey(base: LookupProbe, input: LogicalPlan): LogicalPlan = {
      val output = Alias(base.factKey, base.key.name)(
        exprId = base.key.exprId,
        qualifier = base.key.qualifier,
        explicitMetadata = Some(base.key.metadata)
      )
      Project(Seq(output), input)
    }
    def replace(groups: Seq[Seq[LookupProbe]], fused: Seq[LookupProbe] => LogicalPlan): Seq[LogicalPlan] = {
      val starts   = groups.map(group => group.head.index -> group).toMap
      val replaced = groups.flatten.map(_.index).toSet
      arms.zipWithIndex.flatMap { case (arm, index) =>
        if (replaced(index)) starts.get(index).map(fused) else Some(arm)
      }
    }

    // Only membership matters before the final DISTINCT. If multiple lookup
    // deltas test the same fact column, union their keys and probe that column
    // once. This works without collecting any keys or estimating their size.
    def sharedSemiJoin: Option[(Seq[LogicalPlan], String)] = {
      val repeated = byKey.valuesIterator.filter(_.size > 1).toSeq
      if (repeated.isEmpty) return None
      val merged = replace(
        repeated,
        group => {
          val base      = group.head
          val keys      = Union(group.map(p => Project(Seq(Alias(p.lookupValue, "changed_key")()), p.right)))
          val condition = EqualTo(base.factValue, keys.output.head)
          projectKey(base, Join(base.left, keys, LeftSemi, Some(condition), JoinHint.NONE))
        }
      )
      Some(merged -> "left_join_shared_semijoin")
    }
    if (byKey.size == 1) return sharedSemiJoin
    val factBytes   = shared.head.left.stats.sizeInBytes
    val lookupBytes = shared.map(_.right.stats.sizeInBytes).sum
    if (lookupBytes > LookupKeyByteBudget || lookupBytes >= factBytes) return sharedSemiJoin

    val types = shared.map(_.lookupValue.dataType).distinct
    // External Row conversion and file-filter pushdown can rebase historical dates.
    if (types.contains(DateType) || types.contains(TimestampType)) return sharedSemiJoin
    // Each row has one populated key slot. Charge its maximum width before collecting.
    val rowBytes = 32 + 8 * types.size + types.map(t => if (t == StringType) MaxStringKeyBytes else t.defaultSize).max
    val maxRows  = LookupKeyByteBudget / rowBytes
    val sources = shared.zipWithIndex.map { case (probe, role) =>
      val value = probe.lookupValue
      val tooWide =
        if (value.dataType == StringType)
          GreaterThan(OctetLength(value), Literal(MaxStringKeyBytes))
        else Literal(false)
      val values = types.zipWithIndex.map { case (dataType, slot) =>
        val empty = Literal.create(null, dataType)
        val field = if (dataType == value.dataType) If(tooWide, empty, value) else empty
        Alias(field, s"key_$slot")()
      }
      Distinct(
        Project(
          Seq(Alias(Literal(role), "role")(), Alias(tooWide, "too_wide")()) ++ values,
          Filter(IsNotNull(value), probe.right)
        )
      )
    }
    val rows = StreamingDatasetAccess.ofRows(spark, Union(sources)).take(maxRows + 1)
    if (rows.length > maxRows || rows.exists(_.getBoolean(1))) return sharedSemiJoin
    val byRole = rows.groupBy(_.getInt(0))
    val tests = shared.zipWithIndex.flatMap { case (probe, role) =>
      val dataType = probe.lookupValue.dataType
      val column   = types.indexOf(dataType) + 2
      byRole.get(role).map { values =>
        // Delta CDF can decode malformed UTF-8 to a replacement character
        // before collection. Match the same JVM representation on the fact
        // side for key discovery only. Collisions just repair extra groups.
        val fact =
          if (dataType == StringType && values.exists(_.getString(column).contains("\uFFFD")))
            ScalaUDF((s: String) => s, StringType, Seq(probe.factValue))
          else probe.factValue
        InSet(fact, values.iterator.map(r => Literal.create(r.get(column), dataType).value).toSet)
      }
    }
    val predicate = tests.reduceOption[Expression](Or(_, _)).getOrElse(Literal(false))
    val fused     = projectKey(shared.head, Filter(predicate, shared.head.left))
    Some(replace(Seq(shared), _ => fused) -> "left_join_bounded_lookup_keys")
  }

  /** Whether an intercept refresh's [[derive]] traces a staged change to any input of `analyzed` to the preserved rows
    * it moves. Only the plan decides it, so CREATE can check it before any change is staged.
    */
  def traces(spark: SparkSession, analyzed: LogicalPlan): Boolean = {
    val plan = scala.util.Try(InlineCTE(alwaysInline = true)(analyzed)).getOrElse(analyzed)
    def inputs(node: LogicalPlan): Seq[Option[String]] = WindowRefreshSources.identifier(node) match {
      case Some(id)                      => Seq(Some(id.copy(catalog = None).quotedString))
      case None if node.children.isEmpty => Seq(None)
      case None                          => node.children.flatMap(inputs)
    }
    val read = inputs(plan)
    read.nonEmpty && read.forall(_.isDefined) &&
    derive(spark, plan, read.flatten.distinct, read.flatten.toSet, None, isCdf = false, traceOnly = true).nonEmpty
  }

  def derive(
      spark: SparkSession,
      analyzed: => LogicalPlan,
      sources: Seq[String],
      active: Set[String],
      lineage: Option[SparkRefreshRewriter.LeftJoinLineage],
      isCdf: Boolean,
      lookupRetractions: Set[String] = Set.empty,
      physicalProjection: Boolean = false,
      typedReplacement: Boolean = false,
      prepareChangeViews: () => Unit = () => (),
      appendOnlySources: Set[String] = Set.empty,
      directFact: Option[BoundedLeftJoinFact] = None,
      lookupCut: Option[CdfCreateSnapshots.Captured] = None,
      traceOnly: Boolean = false,
      lockedView: String => Option[MvMetadata] = _ => None,
      imagesNetted: String => Boolean = _ => false,
      snapshotViewNames: Map[String, Set[String]] = Map.empty
  ): Option[Repair] = try {
    val parser   = spark.sessionState.sqlParser
    val resolver = spark.sessionState.conf.resolver
    val ids      = sources.map(source => source -> parser.parseTableIdentifier(source))

    val pinned = new java.util.IdentityHashMap[LogicalPlan, String]()
    def sourceOf(node: LogicalPlan): Option[String] = Option(pinned.get(node)).orElse {
      val id = node match {
        case v: View if MvProjectionSource.isProjection(v) => Some(v.desc.identifier)
        case r: LogicalRelation                            => WindowRefreshSources.identifier(r)
        case _                                             => None
      }
      id.flatMap(i =>
        ids.collectFirst {
          case (source, candidate) if resolver(candidate.table, i.table) && candidate.database == i.database => source
        }
      )
    }

    def rowLocal(node: LogicalPlan): Boolean = node.expressions.forall(AppendOnlyProjection.rowLocal)

    def unary(node: LogicalPlan): Boolean = rowLocal(node) && (node match {
      case _: Project | _: Filter | _: SubqueryAlias | _: Distinct => true
      case _                                                       => false
    })
    def lookup(node: LogicalPlan): Option[String] =
      sourceOf(node).orElse(if (unary(node)) lookup(node.children.head) else None)

    def equiJoin(join: Join): Boolean = join.hint == JoinHint.NONE &&
      rowLocal(join) && join.condition.exists { e =>
        splitConjunctivePredicates(e).forall {
          case _: EqualTo | _: EqualNullSafe => true
          case _                             => false
        }
      }
    def leftJoin(join: Join): Boolean = join.joinType == LeftOuter && equiJoin(join)
    // The preserved input can be the fact INNER JOINed with a single lookup.
    // Each output row still comes from one row of each side, so a typed
    // replacement can key its groups by a column of either one.
    def innerBase(join: Join): Boolean = typedReplacement && isCdf && directFact.isEmpty &&
      join.joinType == Inner && equiJoin(join) && lookup(join.left).isDefined

    def inputs(node: LogicalPlan): Option[Seq[String]] = sourceOf(node).map(Seq(_)).orElse {
      node match {
        case join: Join if leftJoin(join) || innerBase(join) =>
          for {
            left  <- inputs(join.left)
            right <- lookup(join.right)
          } yield left :+ right
        case other if unary(other) => inputs(other.children.head)
        case _                     => None
      }
    }

    // When the public projection exposes no fact key, the restored load can
    // still carry the compiler's hash from the fact scan to openivm_left_key.
    val identityColumns =
      if (physicalProjection && !typedReplacement)
        lineage.toSeq
          .flatMap(_.hashInputs)
          .map(name =>
            parser.parseExpression(name) match {
              case a: UnresolvedAttribute if a.nameParts.size == 1 => a.nameParts.head
              case _                                               => return None
            }
          )
      else Seq.empty
    val rowIdentity = identityColumns.nonEmpty
    def matchesIdentity(hash: Murmur3Hash, child: LogicalPlan): Boolean = {
      def scan(p: LogicalPlan): Boolean = p match {
        case a: SubqueryAlias => scan(a.child)
        case _                => sourceOf(p).isDefined
      }
      rowIdentity && scan(child) && hash.children.size == identityColumns.size &&
      hash.children.zip(identityColumns).forall {
        case (a: Attribute, name) => resolver(a.name, name)
        case _                    => false
      }
    }
    def baseAttribute(node: LogicalPlan, key: Attribute): Option[Attribute] =
      if (sourceOf(node).isDefined) node.output.find(a => !rowIdentity && a.exprId == key.exprId)
      else
        node match {
          case Project(columns, child) =>
            columns.find(_.exprId == key.exprId).flatMap {
              case Alias(a: Attribute, _)                                      => baseAttribute(child, a)
              case Alias(hash: Murmur3Hash, _) if matchesIdentity(hash, child) => Some(key)
              case a: Attribute                                                => baseAttribute(child, a)
              case _                                                           => None
            }
          case join: Join if join.left.outputSet.contains(key) => baseAttribute(join.left, key)
          case join: Join if innerBase(join) && join.right.outputSet.contains(key) =>
            baseAttribute(join.right, key)
          case other if unary(other) => baseAttribute(other.children.head, key)
          case _                     => None
        }

    def selectsGroupingKeys(a: Aggregate): Boolean = {
      val keys = a.groupingExpressions.collect { case k: Attribute => k.exprId }
      val outputs = a.aggregateExpressions.collect {
        case k: Attribute           => k.exprId
        case Alias(k: Attribute, _) => k.exprId
      }
      keys.nonEmpty && keys.size == a.groupingExpressions.size && outputs.size == a.aggregateExpressions.size &&
      keys.toSet == outputs.toSet
    }
    val plan =
      if (typedReplacement) ColumnPruning(analyzed).transformUp {
        // After unused bookkeeping counts have been pruned, the grouped
        // lookup is DISTINCT only if all grouping columns are still present.
        case a: Aggregate if selectsGroupingKeys(a) => Distinct(Project(a.aggregateExpressions, a.child))
      }
      else lookupCut.fold(analyzed)(_.bind(spark, analyzed, (leaf, s) => pinned.put(leaf, s.name)))
    val observed = inputs(plan).getOrElse(return None)
    if (observed.tail.contains(observed.head) || observed.toSet != sources.toSet || !active.subsetOf(observed.toSet))
      return None
    if (
      directFact.exists(f =>
        !typedReplacement || f.name != observed.head || f.changes.isDefined != active(f.name) ||
          plan.collect { case r: LogicalRelation if sourceOf(r).contains(f.name) => r }.size != 1
      )
    ) return None
    def atFactVersion(p: LogicalPlan): LogicalPlan = directFact.fold(p)(_.bind(p, sourceOf))
    val base                                       = parser.parseTableIdentifier(observed.head)
    if (
      !lineage.forall { key =>
        val compiledBase = parser.parseTableIdentifier(key.relation)
        val pinnedSnapshot =
          snapshotViewNames.get(observed.head).exists(_.exists(alias => resolver(compiledBase.table, alias)))
        (resolver(base.table, compiledBase.table) && base.database == compiledBase.database) ||
        ((isCdf || lookupCut.nonEmpty) && compiledBase.database.isEmpty && pinnedSnapshot)
      }
    ) return None

    // A native-bounded scan can keep its lookup grain. For an unbounded scan
    // after a full replacement, use the leading preserved output as the repair
    // key after cancelling identical before/after rows. A lookup's key can
    // have few values and make a sparse change rewrite unrelated base rows.
    val compactBase = !typedReplacement && lineage.isEmpty && isCdf &&
      MvCatalog.lookupRelation(spark, base).exists(_.refreshType == RefreshTypeCode.FullRefresh)
    def lookupChain(node: LogicalPlan, rest: List[Join]): List[Join] = node match {
      case join: Join            => lookupChain(join.left, join :: rest)
      case other if unary(other) => lookupChain(other.children.head, rest)
      case _                     => rest
    }
    val joins     = lookupChain(plan, Nil)
    val firstJoin = joins.headOption.getOrElse(return None)
    // A computed equality need not expose the comparison value. Discover
    // keys with the original predicate, then replace *all* rows with the raw
    // fact value. Different raw values can normalize to the same lookup key.
    val hidden    = plan.output.filter(a => resolver(a.name, "openivm_left_key"))
    val projected = typedReplacement && hidden.isEmpty
    if (projected && (directFact.isEmpty || !isCdf || !observed.tail.exists(active))) return None
    val joinKeys = firstJoin.condition.toSeq
      .flatMap(splitConjunctivePredicates)
      .flatMap {
        case EqualTo(a, b) if projected =>
          Seq(a -> b, b -> a).flatMap {
            case (e, lookup: Attribute)
                if !e.isInstanceOf[Attribute] && firstJoin.right.outputSet.contains(lookup) &&
                  e.references.size == 1 && e.references.subsetOf(firstJoin.left.outputSet) =>
              e.references.toSeq
            case _ => Seq.empty
          }
        case _ if projected                            => Seq.empty
        case EqualTo(a: Attribute, b: Attribute)       => Seq(a, b)
        case EqualNullSafe(a: Attribute, b: Attribute) => Seq(a, b)
        case _                                         => Seq.empty
      }
      .flatMap(baseAttribute(firstJoin.left, _))
      .map(_.exprId)
      .toSet
    // The restored physical projection can expose the native repair key even
    // when the public query projects only a hash or a cast of the key.
    val physicalKey =
      if (physicalProjection)
        lineage.flatMap(_.column).flatMap { column =>
          parser.parseExpression(column) match {
            case attr: UnresolvedAttribute if attr.nameParts.size == 1 => attr.nameParts.headOption
            case _                                                     => None
          }
        }
      else None
    val boundedLookups = isCdf && spark.conf.getOption(BoundedLookupKeysEnabled).contains("true")
    val hasHiddenKey   = typedReplacement && hidden.nonEmpty
    // Prefer the physical key. For a computed hash use a fact equality
    // column, or another lossless fact column when the probe is bounded
    // or the first join only tests DISTINCT membership.
    lazy val projectedGroup = boundedLookups || membershipJoin(firstJoin).nonEmpty
    // A computed physical identity can hide the key we used before. For an INNER
    // base, either input owns each joined row. The existing right-side probes
    // cover the complete group even when several facts share its projected key.
    lazy val innerKeys =
      if (innerBase(firstJoin)) firstJoin.right.output.flatMap(baseAttribute(firstJoin.right, _)).map(_.exprId).toSet
      else Set.empty[ExprId]
    // A later equality may still expose a fact key (id after a DISTINCT part lookup).
    // Probe the original predicate, including casts on a lookup column.
    lazy val laterKeys = joins.tail.iterator.flatMap { join =>
      join.condition.iterator.flatMap(_.references.iterator).flatMap(baseAttribute(join.left, _)).map(_.exprId)
    }.toSet
    val outputKeys =
      if (!hasHiddenKey) plan.output
      // A pinned fact still exposes its equality key even when the native
      // scope is a row hash. Fact-only changes retain the signed bag path.
      else if (isCdf && observed.tail.exists(active)) hidden ++ plan.output
      else hidden
    val (targetKey, baseKey) = outputKeys.iterator
      .flatMap { output =>
        baseAttribute(plan, output)
          .filter { a =>
            val group = hasHiddenKey && (hidden.contains(output) ||
              (directFact.isEmpty && (projectedGroup || innerKeys(a.exprId) || laterKeys(a.exprId))))
            val isKey =
              if (rowIdentity) hidden.contains(output)
              else group || compactBase || joinKeys(a.exprId) || physicalKey.exists(resolver(_, a.name))
            isKey && CdfNetChangeGrouping.lossless(a.dataType)
          }
          .map(output -> _)
      }
      .take(1)
      .toList
      .headOption
      .getOrElse(return None)
    // With an INNER JOIN base the native key can be a column of its lookup.
    val keySource =
      if (rowIdentity) observed.head
      else
        plan
          .collectFirst {
            case node if sourceOf(node).isDefined && node.outputSet.contains(baseKey) => sourceOf(node).get
          }
          .getOrElse(return None)
    val lookupKey = keySource != observed.head
    // The plan alone decides whether a change can be traced to the rows it moves.
    if (traceOnly)
      return Some(Repair(baseKey.name, targetKey.name, spark.emptyDataFrame, false, None, false, None, 0, None))

    def deltaRows(source: String): DataFrame =
      directFact
        .filter(_.name == source)
        .flatMap(_.changes)
        .getOrElse(spark.table(s"`${StagingDeltaView.deltaViewName(source).replace("`", "``")}`"))

    def distributesOverFactAppends(node: LogicalPlan): Boolean =
      if (sourceOf(node).contains(observed.head)) true
      else
        node match {
          case join: Join            => distributesOverFactAppends(join.left)
          case _: Distinct           => false
          case other if unary(other) => distributesOverFactAppends(other.children.head)
          case _                     => false
        }
    // Appended facts skip the group replacement only when the fact owns the key.
    val appendFact = typedReplacement && !lookupKey && active.size > 1 && active(observed.head) &&
      appendOnlySources(observed.head) && distributesOverFactAppends(plan)

    prepareChangeViews()

    // Rewritten lookups can publish before/after images for columns the
    // query never reads. Cancel those images before probing the preserved rows.
    // The typed path may have already netted the registered images. Its
    // semi joins only test membership, so duplicate keys need no second
    // aggregation. Check after prepareChangeViews has bound the feeds.
    val lookupsToCompact =
      if (isCdf)
        observed.tail
          .groupBy(identity)
          .collect {
            case (source, uses)
                if active(source) && lookupRetractions(source) && !(boundedLookups && imagesNetted(source)) &&
                  (uses.size > 1 || MvCatalog
                    .lookup(spark, parser.parseTableIdentifier(source))
                    .orElse(lockedView(source))
                    .exists(_.refreshType == RefreshTypeCode.FullRefresh)) =>
              source
          }
          .toSet
      else Set.empty[String]

    val compactedLookups =
      if (lookupsToCompact.isEmpty) Map.empty[String, DataFrame]
      else {
        CdfNetChangeGrouping.readColumns(plan, sourceOf, lookupsToCompact).flatMap { case (source, names) =>
          val signed     = deltaRows(source)
          val fields     = signed.schema.fields.toSeq
          val projection = fields.filter(f => names.exists(name => resolver(f.name, name)))
          if (projection.isEmpty || !projection.forall(f => CdfNetChangeGrouping.supports(f.dataType))) None
          else {
            def available(candidate: String): Boolean = !fields.exists(f => resolver(f.name, candidate))
            val aliases = Iterator.from(0).map(i => s"openivm_lookup_$i").filter(available)
            val net     = aliases.next()
            val row     = aliases.next()
            val sourceColumns = fields
              .filterNot(f =>
                resolver(f.name, CdfChangePropagation.SignColumn) || resolver(
                  f.name,
                  CdfChangePropagation.TimestampColumn
                )
              )
              .map(f => signed.col("`" + f.name.replace("`", "``") + "`"))
            val compacted = signed
              .groupBy(projection.map(CdfNetChangeGrouping.key): _*)
              .agg(
                sum(col(CdfChangePropagation.SignColumn).cast("long")).as(net),
                first(struct(sourceColumns: _*)).as(row)
              )
              .filter(col(net) =!= lit(0L))
              .select(s"$row.*")
            Some(source -> compacted)
          }
        }
      }

    def replaceLookup(node: LogicalPlan, source: String): LogicalPlan = {
      if (sourceOf(node).contains(source)) {
        val delta = compactedLookups.getOrElse(source, deltaRows(source)).queryExecution.analyzed
        Project(
          node.output.map { a =>
            val candidate = delta.output.find(c => resolver(c.name, a.name) && c.dataType == a.dataType).get
            Alias(candidate, a.name)(exprId = a.exprId, qualifier = a.qualifier, explicitMetadata = Some(a.metadata))
          },
          delta
        )
      } else node.withNewChildren(Seq(replaceLookup(node.children.head, source)))
    }

    // Only keep joins needed to evaluate a later lookup's key. Dropping an
    // unrelated LEFT JOIN can change multiplicity, but cannot remove a key.
    def prune(node: LogicalPlan, needed: AttributeSet): LogicalPlan = node match {
      case join: Join if needed.subsetOf(join.left.outputSet) => prune(join.left, needed)
      case join: Join =>
        val refs = needed ++ join.condition.get.references
        join.copy(left = prune(join.left, refs.intersect(join.left.outputSet)))
      case project @ Project(columns, child) =>
        val retained = columns.filter(c => needed.contains(c.toAttribute))
        project.copy(projectList = retained, child = prune(child, AttributeSet(retained.flatMap(_.references))))
      case alias: SubqueryAlias => alias.copy(child = prune(alias.child, needed))
      case filter: Filter       => filter.copy(child = prune(filter.child, needed ++ filter.condition.references))
      case other                => other
    }

    def baseProbe(node: LogicalPlan, key: Attribute, source: String): LogicalPlan = {
      if (!compactBase) return Project(Seq(key), replaceLookup(node, source))
      val signed = deltaRows(source)
      val fields = signed.schema.fields.toSeq.filterNot(f =>
        resolver(f.name, CdfChangePropagation.SignColumn) || resolver(f.name, CdfChangePropagation.TimestampColumn)
      )
      if (
        fields.nonEmpty && fields.forall(f => CdfNetChangeGrouping.supports(f.dataType)) &&
        signed.schema.fields.exists(f => resolver(f.name, CdfChangePropagation.SignColumn))
      ) {
        val net =
          Iterator.from(0).map(i => s"openivm_left_net_$i").find(n => !fields.exists(f => resolver(f.name, n))).get
        signed
          .groupBy(fields.map(CdfNetChangeGrouping.key): _*)
          .agg(sum(col(CdfChangePropagation.SignColumn).cast("long")).as(net))
          .filter(col(net) =!= lit(0L))
          .select(col(s"`${key.name.replace("`", "``")}`"))
          .queryExecution
          .analyzed
      } else Project(Seq(key), replaceLookup(node, source))
    }

    // An equality to the preserved repair key provides that key directly on
    // both images of a changed lookup. Further conjuncts can only rule out
    // matches, and the repair replaces the whole key group in either case.
    var directLookup   = false
    var indirectLookup = false
    def lookupProbe(join: Join, leftKey: Attribute, source: String): LogicalPlan = {
      val right     = replaceLookup(join.right, source)
      val predicate = join.condition.get
      def direct(a: Expression, b: Attribute): Boolean =
        a.semanticEquals(leftKey) && right.outputSet.contains(b) && b.dataType == leftKey.dataType
      val key =
        if (!typedReplacement || !isCdf) None
        else
          splitConjunctivePredicates(predicate).collectFirst {
            case EqualTo(a, b: Attribute) if direct(a, b) => b
            case EqualTo(b: Attribute, a) if direct(a, b) => b
          }
      key match {
        case Some(value) =>
          directLookup = true
          Project(Seq(Alias(value, leftKey.name)()), Filter(IsNotNull(value), right))
        case None =>
          indirectLookup = true
          val left = prune(join.left, (predicate.references + leftKey).intersect(join.left.outputSet))
          Project(Seq(leftKey), join.copy(left = left, right = right, joinType = LeftSemi))
      }
    }

    // If an earlier source changed a key, its own probe already covers that key.
    // For every other key, the current preserved input equals the previous one.
    // Matching either signed image against the current prefix therefore covers
    // both new matches and matches that disappear after a lookup update.
    def probes(node: LogicalPlan, key: Attribute): Seq[LogicalPlan] = sourceOf(node) match {
      case Some(source) if active(source) && !appendFact => Seq(baseProbe(node, key, source))
      case Some(_)                                       => Seq.empty
      case None =>
        node match {
          case join: Join =>
            val source = lookup(join.right).get
            join.left.output.find(_.exprId == key.exprId) match {
              case Some(leftKey) =>
                val current = if (active(source)) Seq(lookupProbe(join, leftKey, source)) else Seq.empty
                probes(join.left, leftKey) ++ current
              case None =>
                // The key belongs to the lookup of the INNER JOIN base. Both
                // images of its changed rows carry the key. A changed fact
                // reaches its key through the current lookup: if that lookup
                // row also changed, its own images already cover the key.
                val rightKey = join.right.output.find(_.exprId == key.exprId).get
                val fact     = lookup(join.left).get
                val lookupKeys =
                  if (active(source)) Seq(Project(Seq(rightKey), replaceLookup(join.right, source))) else Seq.empty
                val factKeys =
                  if (active(fact)) Seq(Project(Seq(rightKey), join.copy(left = replaceLookup(join.left, fact))))
                  else Seq.empty
                lookupKeys ++ factKeys
            }
          case project: Project if rowIdentity && key.exprId == baseKey.exprId =>
            // Evaluate the original hash over both signed images. Equal hashes
            // always cause replacement of the entire group, including collisions.
            if (active(observed.head)) Seq(baseProbe(project, key, observed.head)) else Seq.empty
          case Project(columns, child) =>
            val origin = columns.find(_.exprId == key.exprId).get match {
              case Alias(a: Attribute, _) => a
              case a: Attribute           => a
              case _                      => throw new IllegalStateException("Expected a projected base key")
            }
            probes(child, origin)
          case other => probes(other.children.head, key)
        }
    }
    val arms = probes(plan, targetKey)
    if (arms.isEmpty) None
    else {
      val combined =
        if (boundedLookups)
          try combineLookupProbes(spark, arms, node => sourceOf(node).contains(observed.head))
          catch {
            case NonFatal(error) =>
              logDebug("Retaining independent left-join probes after bounded key collection failed", error)
              None
          }
        else None
      val selected = combined.map(_._1).getOrElse(arms)
      val rows     = if (selected.size == 1) selected.head else Union(selected)
      val keys     = Project(Seq(Alias(rows.output.head, "openivm_left_key")()), Distinct(atFactVersion(rows)))
      // The key groups include all old matches, newly matched rows and siblings
      // sharing the preserved key. Scope the leaf, not the join result.
      var membershipJoins = 0
      def scoped(node: LogicalPlan): LogicalPlan = {
        if (sourceOf(node).contains(keySource)) {
          val key      = node.output.find(_.exprId == baseKey.exprId).get
          val matches  = Some(EqualNullSafe(key, keys.output.head))
          val repaired = Join(atFactVersion(node), keys, LeftSemi, matches, JoinHint.NONE)
          if (appendFact) {
            // Replace the whole bag on lookup-affected keys. Elsewhere only
            // the new fact rows need to traverse the current join chain.
            val appended = replaceLookup(node, observed.head)
            Union(Seq(repaired, Join(appended, keys, LeftAnti, matches, JoinHint.NONE)))
          } else repaired
        } else
          node match {
            // Restricting the key's lookup restricts the INNER JOIN base to the same groups.
            case j: Join if lookupKey && innerBase(j) => j.copy(right = scoped(j.right))
            case j: Join =>
              val repaired = j.copy(left = scoped(j.left))
              membershipJoin(repaired) match {
                case Some(reduced) =>
                  membershipJoins += 1
                  reduced
                case None => repaired
              }
            case other => other.withNewChildren(Seq(scoped(other.children.head)))
          }
      }
      val scopedRows = if (typedReplacement) Some(StreamingDatasetAccess.ofRows(spark, scoped(plan))) else None
      // A replacement must also cover appended facts. An inserted row can
      // share its key with any number of preexisting facts, so recompute
      // the entire current group even if none of its lookups changed.
      // Keep indirect lookups distributed unless their semi joins and all
      // changed inputs fit in Spark's budget for one small scan.
      val directAppend = appendFact && directLookup && !indirectLookup
      val snapshot =
        if (
          hasHiddenKey && directFact.isEmpty && membershipJoins == 0 && compactedLookups.isEmpty &&
          (directAppend || (boundedLookups && observed.tail.exists(active)))
        ) {
          val probed = StreamingDatasetAccess.ofRows(spark, rows)
          val all = (if (appendFact) {
                       val added = deltaRows(observed.head).select(col(s"`${baseKey.name.replace("`", "``")}`"))
                       probed.union(added)
                     } else probed).toDF(targetKey.name)
          val compact = if (directAppend) Some(all) else CompactCdfWrite.forLookupKeys(all)
          compact.map(_ -> StreamingDatasetAccess.ofRows(spark, plan))
        } else None
      Some(
        Repair(
          baseKey.name,
          targetKey.name,
          StreamingDatasetAccess.ofRows(spark, keys),
          compactedLookups.nonEmpty,
          combined.map(_._2).orElse(if (directLookup) Some("left_join_direct_lookup_keys") else None),
          appendFact,
          scopedRows,
          membershipJoins,
          snapshot,
          nativeIdentity = rowIdentity
        )
      )
    }
  } catch {
    case NonFatal(error) =>
      logDebug("Retaining the native refresh for an unproven nested left join", error)
      None
  }
}
