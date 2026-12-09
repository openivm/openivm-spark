package org.openivm.spark.commands

import org.apache.spark.internal.Logging
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{LeftOuter, LeftSemi}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.functions.{col, first, lit, struct, sum}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.{
  CdfChangePropagation,
  MvCatalog,
  MvProjectionSource,
  RefreshTypeCode,
  SparkRefreshRewriter,
  StagingDeltaView
}

import scala.util.control.NonFatal

private[commands] object NestedLeftJoinAffectedKeys extends PredicateHelper with Logging {
  final case class Repair(
      baseKey: String,
      targetKey: String,
      keys: DataFrame,
      compactedLookups: Boolean,
      sharedLookupProbe: Boolean
  )

  def derive(
      spark: SparkSession,
      query: String,
      sources: Seq[String],
      active: Set[String],
      compiled: SparkRefreshRewriter.LeftJoinRepairSource,
      isCdf: Boolean,
      lookupRetractions: Set[String] = Set.empty
  ): Option[Repair] = try {
    val parser   = spark.sessionState.sqlParser
    val resolver = spark.sessionState.conf.resolver
    val ids      = sources.map(source => source -> parser.parseTableIdentifier(source))

    def sourceOf(node: LogicalPlan): Option[String] = {
      val id = node match {
        case v: View if MvProjectionSource.isProjection(v) => Some(v.desc.identifier)
        case r: LogicalRelation                            => r.catalogTable.map(_.identifier)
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

    def leftJoin(join: Join): Boolean = join.joinType == LeftOuter && join.hint == JoinHint.NONE &&
      rowLocal(join) && join.condition.exists { e =>
        splitConjunctivePredicates(e).forall {
          case _: EqualTo | _: EqualNullSafe => true
          case _                             => false
        }
      }

    def inputs(node: LogicalPlan): Option[Seq[String]] = sourceOf(node).map(Seq(_)).orElse {
      node match {
        case join: Join if leftJoin(join) =>
          for {
            left  <- inputs(join.left)
            right <- lookup(join.right)
          } yield left :+ right
        case other if unary(other) => inputs(other.children.head)
        case _                     => None
      }
    }

    def baseAttribute(node: LogicalPlan, key: Attribute): Option[Attribute] =
      if (sourceOf(node).isDefined) node.output.find(_.exprId == key.exprId)
      else
        node match {
          case Project(columns, child) =>
            columns.find(_.exprId == key.exprId).flatMap {
              case Alias(a: Attribute, _) => baseAttribute(child, a)
              case a: Attribute           => baseAttribute(child, a)
              case _                      => None
            }
          case join: Join if join.left.outputSet.contains(key) => baseAttribute(join.left, key)
          case other if unary(other)                           => baseAttribute(other.children.head, key)
          case _                                               => None
        }

    val plan     = InlineCTE(alwaysInline = true)(spark.sql(query).queryExecution.analyzed)
    val observed = inputs(plan).getOrElse(return None)
    if (observed.tail.contains(observed.head) || observed.toSet != sources.toSet || !active.subsetOf(observed.toSet))
      return None
    val base = parser.parseTableIdentifier(observed.head)
    if (
      !compiled.lineage.forall { key =>
        val compiledBase = parser.parseTableIdentifier(key.relation)
        resolver(base.table, compiledBase.table) && base.database == compiledBase.database
      }
    ) return None

    // A native-bounded scan can keep its lookup grain. For an unbounded scan
    // after a full replacement, use the leading preserved output as the repair
    // key after cancelling identical before/after rows. A lookup's key can
    // have few values and make a sparse change rewrite unrelated base rows.
    val compactBase = compiled.lineage.isEmpty && isCdf &&
      MvCatalog.lookup(spark, base).exists(_.refreshType == RefreshTypeCode.FullRefresh)
    def firstLookup(node: LogicalPlan): Option[Join] = node match {
      case join: Join            => firstLookup(join.left).orElse(Some(join))
      case other if unary(other) => firstLookup(other.children.head)
      case _                     => None
    }
    val firstJoin = firstLookup(plan).getOrElse(return None)
    val joinKeys = firstJoin.condition.toSeq
      .flatMap(splitConjunctivePredicates)
      .flatMap {
        case EqualTo(a: Attribute, b: Attribute)       => Seq(a, b)
        case EqualNullSafe(a: Attribute, b: Attribute) => Seq(a, b)
        case _                                         => Seq.empty
      }
      .flatMap(baseAttribute(firstJoin.left, _))
      .map(_.exprId)
      .toSet
    val (targetKey, baseKey) = plan.output.iterator
      .flatMap { output =>
        baseAttribute(plan, output)
          .filter(a => (compactBase || joinKeys(a.exprId)) && CdfNetChangeGrouping.lossless(a.dataType))
          .map(output -> _)
      }
      .take(1)
      .toList
      .headOption
      .getOrElse(return None)

    def deltaRows(source: String): DataFrame =
      spark.table(s"`${StagingDeltaView.deltaViewName(source).replace("`", "``")}`")

    // Rewritten lookups can publish before/after images for columns the
    // query never reads. Cancel those images before probing the preserved rows.
    val lookupsToCompact =
      if (isCdf)
        observed.tail
          .groupBy(identity)
          .collect {
            case (source, uses)
                if active(source) && lookupRetractions(source) &&
                  (uses.size > 1 || MvCatalog
                    .lookup(spark, parser.parseTableIdentifier(source))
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

    // Consecutive aliases of one lookup can share a semi join. Additional left
    // joins in the run cannot change an earlier probe key or remove its row.
    def repeatedLookup(
        outer: Join,
        key: Attribute,
        source: String
    ): Option[(LogicalPlan, Attribute, LogicalPlan)] = {
      val run = Iterator
        .iterate(Option(outer))(
          _.flatMap(j =>
            j.left match {
              case child: Join if lookup(child.right).contains(source) => Some(child)
              case _                                                   => None
            }
          )
        )
        .takeWhile(_.isDefined)
        .flatten
        .toVector
      if (run.size < 2) return None
      val prefix    = run.last.left
      val prefixKey = prefix.output.find(_.exprId == key.exprId).getOrElse(return None)
      val right     = outer.right
      val pairs = run.map { join =>
        if (!right.sameResult(join.right)) return None
        val (leftExpr, rightAttr) = join.condition match {
          case Some(EqualTo(leftExpr, rightAttr: Attribute)) if join.right.outputSet.contains(rightAttr) =>
            leftExpr -> rightAttr
          case Some(EqualTo(rightAttr: Attribute, leftExpr)) if join.right.outputSet.contains(rightAttr) =>
            leftExpr -> rightAttr
          case _ => return None
        }
        if (!leftExpr.references.subsetOf(prefix.outputSet) || leftExpr.dataType != rightAttr.dataType)
          return None
        leftExpr -> join.right.output.indexWhere(_.exprId == rightAttr.exprId)
      }
      val rightIndex = pairs.head._2
      if (rightIndex < 0 || !pairs.forall(_._2 == rightIndex)) return None
      val left      = prune(prefix, AttributeSet(pairs.flatMap(_._1.references) :+ prefixKey))
      val lookupKey = right.output(rightIndex)
      val roleKey   = AttributeReference("openivm_lookup_role_key", lookupKey.dataType)()
      val expanded  = Generate(Explode(CreateArray(pairs.map(_._1))), Nil, false, None, Seq(roleKey), left)
      val affected = Join(
        expanded,
        replaceLookup(right, source),
        LeftSemi,
        Some(EqualTo(roleKey, lookupKey)),
        JoinHint.NONE
      )
      Some((prefix, prefixKey, Project(Seq(prefixKey), affected)))
    }

    // If an earlier source changed a key, its own probe already covers that key.
    // For every other key, the current preserved input equals the previous one.
    // Matching either signed image against the current prefix therefore covers
    // both new matches and matches that disappear after a lookup update.
    var sharedLookupProbe = false
    def probes(node: LogicalPlan, key: Attribute): Seq[LogicalPlan] = sourceOf(node) match {
      case Some(source) if active(source) => Seq(baseProbe(node, key, source))
      case Some(_)                        => Seq.empty
      case None =>
        node match {
          case join: Join =>
            val source  = lookup(join.right).get
            val leftKey = join.left.output.find(_.exprId == key.exprId).get
            if (isCdf && active(source)) {
              repeatedLookup(join, key, source) match {
                case Some((prefix, prefixKey, probe)) =>
                  sharedLookupProbe = true
                  return probes(prefix, prefixKey) :+ probe
                case None =>
              }
            }
            val current = if (active(source)) {
              val left = prune(join.left, (join.condition.get.references + leftKey).intersect(join.left.outputSet))
              Seq(
                Project(
                  Seq(leftKey),
                  join.copy(left = left, right = replaceLookup(join.right, source), joinType = LeftSemi)
                )
              )
            } else Seq.empty
            probes(join.left, leftKey) ++ current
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
      val rows = if (arms.size == 1) arms.head else Union(arms)
      val keys = Project(Seq(Alias(rows.output.head, "openivm_left_key")()), Distinct(rows))
      Some(
        Repair(
          baseKey.name,
          targetKey.name,
          StreamingDatasetAccess.ofRows(spark, keys),
          compactedLookups.nonEmpty,
          sharedLookupProbe
        )
      )
    }
  } catch {
    case NonFatal(error) =>
      logDebug("Retaining the native refresh for an unproven nested left join", error)
      None
  }
}
