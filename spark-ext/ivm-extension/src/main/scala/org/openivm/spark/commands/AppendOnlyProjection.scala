package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.AliasIdentifier
import org.apache.spark.sql.catalyst.analysis.UnresolvedRelation
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  Attribute,
  AttributeMap,
  CurrentDate,
  Exists,
  Expression,
  Explode,
  Generator,
  Literal,
  NamedExpression,
  SubqueryExpression
}
import org.apache.spark.sql.catalyst.expressions.aggregate.AggregateExpression
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  Filter,
  Generate,
  Join,
  LocalRelation,
  LogicalPlan,
  Project,
  SubqueryAlias,
  Union,
  UnresolvedWith
}
import org.apache.spark.sql.functions.{col, count, lit, sum}
import org.apache.spark.sql.types.DecimalType
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.openivm.spark.common.{
  ChangeBatch,
  MvProjectionSource,
  StagingChangeBatch,
  StagingDelta,
  StagingDeltaView,
  StatementRelations,
  StatementSnapshots
}
import org.openivm.spark.compiler.SparkTimeTravelSql
import org.openivm.spark.parser.SparkParserCompat

import java.time.{LocalDate, ZoneId}
import org.apache.spark.sql.types.DateType
import org.apache.spark.sql.types.StringType

import scala.util.Try
import scala.util.control.NonFatal

private[commands] object AppendOnlyProjection {
  val EnabledKey         = "spark.openivm.refresh.appendOnlyProjection.enabled"
  val CdfUnionEnabledKey = "spark.openivm.refresh.appendOnlyUnionProjection.enabled"
  private val UnionAll   = """(?is)\bUNION\s+ALL\b""".r

  def hasUnionAll(sql: String): Boolean = UnionAll.findFirstIn(sql).isDefined

  val DistinctUnionEnabledKey = "spark.openivm.refresh.appendDistinctUnion.enabled"
  val UnionNetZeroEnabledKey  = "spark.openivm.refresh.unionProjectedNetZero.enabled"
  val SignedUnionEnabledKey   = "spark.openivm.refresh.appendSignedDistinctUnion.enabled"

  private val ContextExpressions = Set(
    "current_date",
    "current_timestamp",
    "localtimestamp",
    "now",
    "current_user",
    "session_user",
    "current_database",
    "current_catalog",
    "current_schema",
    "current_timezone"
  )

  private[commands] def rowLocal(expression: Expression): Boolean =
    expression.deterministic && !SubqueryExpression.hasSubquery(expression) &&
      !expression.exists(e => ContextExpressions.contains(e.prettyName))

  private def quoteIdent(name: String): String = s"`${name.replace("`", "``")}`"

  /** Reuse the resolved SELECT over the registered append rows. A chain of projections
    * and filters preserves bag multiplicity, including duplicate outputs and NULLs.
    */
  def project(spark: SparkSession, query: String, source: String): Option[DataFrame] =
    rebindQuery(spark, query, source, distinct = false, replacementRows = changeRows(spark, source))

  def distinctDelta(spark: SparkSession, query: String, source: String): Option[DataFrame] =
    rebindQuery(spark, query, source, distinct = true, replacementRows = changeRows(spark, source)).map(_.distinct())

  def distinctAt(spark: SparkSession, query: String, source: String, version: Long): Option[DataFrame] =
    rebindQuery(
      spark,
      query,
      source,
      distinct = true,
      replacementRows = MvProjectionSource.read(spark, source, Map("versionAsOf" -> version.toString))
    ).map(_.distinct())

  def supportsDistinct(spark: SparkSession, analyzed: LogicalPlan, source: String): Boolean =
    InlineCTE(alwaysInline = true)(analyzed) match {
      case Distinct(child) => replaceSource(spark, child, source)(Some(_)).isDefined
      case _               => false
    }

  /** Rebind the input of an exposed DISTINCT to signed rows. A single final
    * aggregation can count the projected tuples across all UNION ALL arms.
    * `cut` binds the input to the snapshots `countedSnapshot` reads, so a refresh
    * that reads its inputs at its collected cut compares the same scans.
    */
  def signedDistinctProjection(
      spark: SparkSession,
      query: String,
      sources: Seq[String],
      countedSnapshot: Option[String],
      cut: LogicalPlan => LogicalPlan = identity
  ): Option[DataFrame] = try {
    val input = InlineCTE(alwaysInline = true)(StatementSnapshots.frame(spark, query).queryExecution.analyzed) match {
      case Distinct(child) => child
      case _               => return None
    }
    if (
      countedSnapshot.exists { sql =>
        // A recompute program can instead maintain counts when its physical snapshot
        // counts the same projected input bag. Do not infer this from column names.
        val keys = input.output.map(a => col(quoteIdent(a.name)))
        val counted = StreamingDatasetAccess
          .ofRows(spark, cut(input))
          .groupBy(keys: _*)
          .agg(count(lit(1)).as(DistinctPresence.CountColumn))
        def stripAliases(plan: LogicalPlan): LogicalPlan = {
          def attributes(expressions: Seq[NamedExpression]): Seq[NamedExpression] = expressions.map {
            case Alias(attribute: Attribute, _) => attribute
            case other                          => other
          }
          plan.transformUpWithNewOutput {
            case p: Project =>
              val projected = p.copy(projectList = attributes(p.projectList))
              projected -> p.output.zip(projected.output)
            case a: Aggregate =>
              val grouped = a.copy(aggregateExpressions = attributes(a.aggregateExpressions))
              grouped -> a.output.zip(grouped.output)
          }
        }
        !stripAliases(counted.queryExecution.optimizedPlan)
          .sameResult(stripAliases(spark.sql(sql).queryExecution.optimizedPlan))
      }
    ) return None
    signedProjection(spark, input, sources, requireLosslessInput = false)
  } catch { case NonFatal(_) => None }

  /** Keep the sign alongside each projected input row, before any bag consolidation. */
  def signedProjection(
      spark: SparkSession,
      input: LogicalPlan,
      sources: Seq[String],
      requireLosslessInput: Boolean,
      feeds: Option[String => DataFrame] = None
  ): Option[DataFrame] = try {
    val resolver = spark.sessionState.conf.resolver
    val parser   = spark.sessionState.sqlParser
    val refs     = sources.map(source => parser.parseTableIdentifier(source) -> source)
    val weight   = "openivm_multiplicity"
    if (requireLosslessInput && input.output.exists(a => resolver(a.name, weight))) return None
    rewriteInputs(input, allowUnion = true, allowExplode = true) { leaf =>
      if (requireLosslessInput && leaf.output.exists(a => !CdfNetChangeGrouping.lossless(a.dataType))) None
      else
        WindowRefreshSources
          .identifier(leaf)
          .flatMap { id =>
            refs.collectFirst {
              case (ref, source) if ref.database == id.database && resolver(ref.table, id.table) => source
            }
          }
          .flatMap { source =>
            val delta = feeds.fold(changeRows(spark, source))(_(source))
            val columns = leaf.output.map(a => delta.col(quoteIdent(a.name))) :+
              delta.col(quoteIdent(weight)).cast(DecimalType(38, 0)).as(weight)
            val plan = delta.select(columns: _*).queryExecution.analyzed
            if (plan.output.dropRight(1).map(_.dataType) == leaf.output.map(_.dataType)) Some(plan) else None
          }
    }.map(StreamingDatasetAccess.ofRows(spark, _))
  } catch { case NonFatal(_) => None }

  def signedUnionInputs(batches: Seq[ChangeBatch]): Seq[String] = {
    import StagingDelta.OpTypes.{Insert, MvViewDelta}

    val staged = batches.collect { case batch: StagingChangeBatch => batch }
    if (
      staged.size == batches.size && staged.forall(_.deltas.forall(d => d.opType == Insert || d.opType == MvViewDelta))
    )
      staged.collect { case batch if batch.deltas.exists(_.opType == MvViewDelta) => batch.baseTable }
    else Seq.empty
  }

  /** A durable signed stage is additive only when every registered weight is positive. */
  def signedUnionIsAppendOnly(spark: SparkSession, sources: Seq[String]): Boolean = try {
    val checks = sources.map { source =>
      val delta = quoteIdent(StagingDeltaView.deltaViewName(source))
      s"SELECT 1 FROM $delta WHERE openivm_multiplicity IS NULL OR openivm_multiplicity <= 0"
    }
    checks.nonEmpty && spark.sql(checks.mkString(" UNION ALL ")).take(1).isEmpty
  } catch {
    case NonFatal(_) => false
  }

  def distinctInput(analyzed: LogicalPlan): Option[LogicalPlan] = {
    def forwardsColumns(project: Project): Boolean =
      project.projectList.size == project.child.output.size &&
        project.projectList.zip(project.child.output).forall {
          case (alias: Alias, column) => alias.name == column.name && alias.child == column
          case (expression, column)   => expression == column
        }

    @scala.annotation.tailrec
    def unwrap(node: LogicalPlan): LogicalPlan = node match {
      case p: Project if forwardsColumns(p) => unwrap(p.child)
      case alias: SubqueryAlias             => unwrap(alias.child)
      case _                                => node
    }

    unwrap(analyzed) match {
      case Distinct(child) => Some(child)
      case _               => None
    }
  }

  private def rowLocalUnion(node: LogicalPlan): Boolean = node match {
    case p: Project if p.projectList.forall(rowLocal) => rowLocalUnion(p.child)
    case f: Filter if rowLocal(f.condition)           => rowLocalUnion(f.child)
    case alias: SubqueryAlias                         => rowLocalUnion(alias.child)
    case union: Union                                 => union.children.forall(rowLocalUnion)
    case leaf                                         => WindowRefreshSources.identifier(leaf).isDefined
  }

  def distinctUnionInput(plan: LogicalPlan): Option[LogicalPlan] =
    distinctInput(plan).filter(child => child.exists(_.isInstanceOf[Union]) && rowLocalUnion(child))

  /** `plan` with every GROUP BY that computes no aggregate written as the DISTINCT of its keys that it is. */
  def groupsAsDistinct(plan: LogicalPlan): LogicalPlan = plan.transformUp {
    case a: Aggregate
        if a.groupingExpressions.nonEmpty && a.groupingExpressions.forall(_.isInstanceOf[Attribute]) &&
          !a.aggregateExpressions.exists(_.exists(_.isInstanceOf[AggregateExpression])) =>
      val keys = a.groupingExpressions.map(_.asInstanceOf[Attribute]).distinct
      Project(a.aggregateExpressions, Distinct(Project(keys, a.child)))
  }

  /** `rows`, the input of a DISTINCT, without the DISTINCTs in it that this one makes redundant: a UNION of three inputs
    * is one over another.
    */
  def belowDistinct(rows: LogicalPlan): LogicalPlan = rows.transformUp { case Distinct(inner) => inner }

  /** `plan`, row-local projections and filters of a DISTINCT UNION, without its DISTINCT: what they show of every input
    * row, duplicates included.
    */
  def distinctUnionRows(plan: LogicalPlan): Option[LogicalPlan] = plan match {
    case p: Project if p.projectList.forall(rowLocal) => distinctUnionRows(p.child).map(c => p.copy(child = c))
    case f: Filter if rowLocal(f.condition)           => distinctUnionRows(f.child).map(c => f.copy(child = c))
    case a: SubqueryAlias                             => distinctUnionRows(a.child).map(c => a.copy(child = c))
    case Distinct(child) =>
      Some(belowDistinct(child)).filter(rows => rows.exists(_.isInstanceOf[Union]) && rowLocalUnion(rows))
    case _ => None
  }

  def appendAggregate(query: LogicalPlan): Boolean =
    InlineCTE(alwaysInline = true)(query) match {
      case group: Aggregate if group.groupingExpressions.nonEmpty =>
        group.child.exists(_.isInstanceOf[Union]) && rowLocalUnion(group.child)
      case _ => false
    }

  /** DISTINCT over row-local UNION ALL can read only append rows. Reuse the
    * compiler's physical projection so the hidden group keys stay consistent.
    * `aliases` names the collected snapshot that the projection reads a source through.
    */
  def distinctUnion(
      spark: SparkSession,
      query: String,
      physicalQuery: String,
      sources: Seq[String],
      target: DataFrame,
      aliases: Map[String, String] = Map.empty
  ): Option[DataFrame] = try {
    val parser   = spark.sessionState.sqlParser
    val analyzed = InlineCTE(alwaysInline = true)(StatementSnapshots.frame(spark, query).queryExecution.analyzed)
    val visible  = analyzed.output.map(_.name)
    val fields   = target.schema.fields.toSeq
    val appends = sources.flatMap { source =>
      (source +: aliases.get(source).toSeq).map(parser.parseMultipartIdentifier(_) -> source)
    }.toMap

    val supported = distinctUnionInput(analyzed).isDefined
    val reserved  = Set("openivm_multiplicity", "openivm_timestamp")
    if (
      !supported || visible.isEmpty || visible.distinct != visible ||
      visible.exists(name => reserved.contains(name.toLowerCase(java.util.Locale.ROOT))) ||
      fields.exists(f => !CdfNetChangeGrouping.lossless(f.dataType)) ||
      fields.exists(f => !visible.contains(f.name) && !f.name.matches("openivm_group_key_[0-9]+"))
    ) return None

    val reboundSources = scala.collection.mutable.Set.empty[String]
    def rebindTables(plan: LogicalPlan, scope: Set[String]): LogicalPlan = plan match {
      case withCtes: UnresolvedWith =>
        var ctes = scope
        val rebound = SparkParserCompat.rebindCtes(
          withCtes,
          {
            case alias: SubqueryAlias =>
              val definition = rebindTables(alias, ctes)
              ctes += alias.identifier.name
              definition
            case _ => throw new IllegalArgumentException("Expected a named GROUP BY CTE")
          }
        )
        rebound.copy(child = rebindTables(withCtes.child, ctes))
      case relation: UnresolvedRelation if appends.contains(relation.multipartIdentifier) =>
        val identifier = relation.multipartIdentifier
        reboundSources += appends(identifier)
        SubqueryAlias(
          AliasIdentifier(identifier.last, identifier.dropRight(1)),
          relation.copy(multipartIdentifier = Seq(StagingDeltaView.deltaViewName(appends(identifier))))
        )
      case relation: UnresolvedRelation =>
        require(
          relation.multipartIdentifier.size == 1 && scope.contains(relation.multipartIdentifier.head),
          "Unexpected source in the DISTINCT UNION projection"
        )
        relation
      case node =>
        require(!node.expressions.exists(SubqueryExpression.hasSubquery), "Unexpected subquery in DISTINCT UNION")
        node.mapChildren(child => rebindTables(child, scope))
    }

    val bound = rebindTables(parser.parsePlan(physicalQuery), Set.empty)
    if (reboundSources.toSet != sources.toSet) return None
    val rows = StreamingDatasetAccess.ofRows(spark, bound)
    if (rows.schema.fields.map(f => f.name -> f.dataType).toSeq != fields.map(f => f.name -> f.dataType)) return None
    val matches = visible
      .map { key =>
        col(s"openivm_new.${quoteIdent(key)}").eqNullSafe(col(s"openivm_existing.${quoteIdent(key)}"))
      }
      .reduce(_ && _)
    Some(rows.alias("openivm_new").join(target.alias("openivm_existing"), matches, "left_anti"))
  } catch {
    case NonFatal(_) => None
  }

  /** A zero signed bag below DISTINCT leaves its result and deterministic wrappers unchanged. */
  def projectedUnionIsUnchanged(spark: SparkSession, query: String, sources: Seq[String]): Option[Boolean] = {
    val signed =
      try {
        val analyzed = InlineCTE(alwaysInline = true)(StatementSnapshots.frame(spark, query).queryExecution.analyzed)
        @scala.annotation.tailrec
        def stripWrapper(plan: LogicalPlan): LogicalPlan = plan match {
          case p: Project if p.projectList.forall(rowLocal) => stripWrapper(p.child)
          case f: Filter if rowLocal(f.condition)           => stripWrapper(f.child)
          case alias: SubqueryAlias                         => stripWrapper(alias.child)
          case other                                        => other
        }
        val union = stripWrapper(analyzed) match {
          case Distinct(union: Union) if !union.byName => union
          case _                                       => return None
        }
        val weightName = "openivm_multiplicity"
        val keys       = union.output.map(_.name)
        val resolve    = spark.sessionState.conf.resolver
        if (
          keys.isEmpty || keys.exists(n => keys.count(resolve(n, _)) != 1) ||
          keys.exists(resolve(_, weightName)) || union.output.exists(a => !CdfNetChangeGrouping.lossless(a.dataType))
        )
          return None
        val branches = union.children.map { branch =>
          sources.iterator
            .map { source =>
              replaceSource(spark, branch, source) { leaf =>
                // Focus the extra probe on projections where changes to unused columns can cancel.
                if (leaf.output.size <= branch.output.size) None
                else {
                  val delta = changeRows(spark, source)
                  val selected = leaf.output.map(a => delta.col(quoteIdent(a.name))) :+
                    delta.col(quoteIdent(weightName)).cast(DecimalType(38, 0)).as(weightName)
                  val plan = delta.select(selected: _*).queryExecution.analyzed
                  if (plan.output.dropRight(1).map(_.dataType) == leaf.output.map(_.dataType)) Some(plan) else None
                }
              }
            }
            .collectFirst { case Some(plan) => plan }
        }
        if (branches.exists(_.isEmpty)) return None
        val rows   = StreamingDatasetAccess.ofRows(spark, union.copy(children = branches.flatten))
        val weight = col(weightName)
        val grouped = rows
          .groupBy(keys.map(key => col(quoteIdent(key))): _*)
          .agg(
            sum(weight).as("openivm_net_weight"),
            count(weight).as("openivm_weight_count"),
            count(lit(1)).as("openivm_row_count")
          )
        // Reject missing weights or a weight sum that cannot be represented exactly.
        grouped.filter(
          col("openivm_net_weight").isNull || col("openivm_net_weight") =!= 0 ||
            col("openivm_weight_count") =!= col("openivm_row_count")
        )
      } catch { case NonFatal(_) => return None }
    Some(signed.head(1).isEmpty)
  }

  private def changeRows(spark: SparkSession, source: String): DataFrame =
    spark.table(quoteIdent(StagingDeltaView.deltaViewName(source)))

  /** Substitute every leaf of a row-local input with its registered signed rows. */
  def stagedInput(
      spark: SparkSession,
      input: LogicalPlan,
      sources: Seq[String],
      appendOnly: Boolean
  ): Option[LogicalPlan] = {
    val resolve = spark.sessionState.conf.resolver
    val refs    = sources.map(source => spark.sessionState.sqlParser.parseTableIdentifier(source) -> source)
    if (refs.indices.exists(i => refs.take(i).exists(ref => resolve(ref._1.table, refs(i)._1.table)))) return None
    rewriteInputs(input, allowUnion = true) { leaf =>
      WindowRefreshSources.identifier(leaf).flatMap { id =>
        refs
          .collectFirst {
            case (ref, source) if ref.database == id.database && resolve(ref.table, id.table) => source
          }
          .flatMap { source =>
            val signed = changeRows(spark, source)
            val delta  = if (appendOnly) signed.filter(col("openivm_multiplicity") > 0) else signed
            val plan   = delta.select(leaf.output.map(a => delta.col(quoteIdent(a.name))): _*).queryExecution.analyzed
            if (plan.output.map(_.dataType) == leaf.output.map(_.dataType)) Some(plan) else None
          }
      }
    }.map { replacement =>
      Project(
        input.output.zip(replacement.output).map { case (original, delta) =>
          Alias(delta, original.name)(exprId = original.exprId, qualifier = original.qualifier)
        },
        replacement
      )
    }
  }

  private def rebindQuery(
      spark: SparkSession,
      query: String,
      source: String,
      distinct: Boolean,
      replacementRows: => DataFrame
  ): Option[DataFrame] = try {
    val delta    = replacementRows
    val analyzed = InlineCTE(alwaysInline = true)(StatementSnapshots.frame(spark, query).queryExecution.analyzed)
    val body = analyzed match {
      case Distinct(child) if distinct => child
      case _ if distinct               => return None
      case _                           => analyzed
    }
    replaceSource(spark, body, source) { leaf =>
      val input       = delta.select(leaf.output.map(a => delta.col(quoteIdent(a.name))): _*)
      val replacement = input.queryExecution.analyzed
      if (replacement.output.map(_.dataType) == leaf.output.map(_.dataType)) Some(replacement) else None
    }.map(StreamingDatasetAccess.ofRows(spark, _))
  } catch {
    case NonFatal(_) => None
  }

  /** `settings` is the settings digest a refresh records. `earlier` holds the digests another refresh may have
    * recorded for the same settings (see [[FullSourceSnapshot.settingsCandidates]]).
    */
  final case class DateSnapshot(day: Int, zone: String, settings: String, earlier: Seq[String] = Nil) {
    def atVersion(version: Long, sourceVersion: Long, sourceId: String): String =
      s"$version:$sourceVersion:$sourceId:$day:$settings"

    /** Every way a refresh may have recorded [[atVersion]], the current one first. */
    def recordedAt(version: Long, sourceVersion: Long, sourceId: String): Seq[String] =
      (settings +: earlier).distinct.map(digest => copy(settings = digest).atVersion(version, sourceVersion, sourceId))
    def stillToday: Boolean = LocalDate.now(ZoneId.of(zone, ZoneId.SHORT_IDS)).toEpochDay == day
  }

  val DateSnapshotKey = "_ivm_calendar_append_snapshot"

  def dateSnapshot(spark: SparkSession, query: LogicalPlan): DateSnapshot = {
    val zone = spark.sessionState.conf.sessionLocalTimeZone
    val settings = FullSourceSnapshot.settingsCandidates(
      spark,
      ignoreBinaryOutputStyle = !FullSourceSnapshot.usesBinary(query),
      plans = Seq(query)
    )
    DateSnapshot(
      LocalDate.now(ZoneId.of(zone, ZoneId.SHORT_IDS)).toEpochDay.toInt,
      zone,
      settings.head,
      settings.tail
    )
  }

  /** Allow CURRENT_DATE only in a row-local predicate whose day can be replayed. */
  def dateFilteredPlan(
      spark: SparkSession,
      query: LogicalPlan,
      source: String,
      date: DateSnapshot
  ): Option[LogicalPlan] =
    freezeDateFilters(query, date).flatMap(fixed => replaceSource(spark, fixed, source)(Some(_)))

  def freezeDateFilters(query: LogicalPlan, date: DateSnapshot): Option[LogicalPlan] = {
    var found = false
    val fixed = query.transformDown { case filter: Filter =>
      filter.copy(condition = filter.condition.transform {
        case current: CurrentDate if current.timeZoneId.forall(_ == date.zone) =>
          found = true
          Literal(date.day, DateType)
      })
    }
    if (
      found && MvDeterminism.varyingExpressions(fixed).isEmpty &&
      !fixed.exists(_.expressions.exists(_.exists(FullSourceSnapshot.changesWithoutCommit)))
    ) Some(fixed)
    else None
  }

  def projectCdfAppends(
      spark: SparkSession,
      query: LogicalPlan,
      source: String,
      rows: DataFrame,
      lockedLookups: Seq[String] = Seq.empty
  ): Option[DataFrame] = {
    val lookup = fixedLookup(spark, lockedLookups).getOrElse(return None)
    replaceSource(spark, InlineCTE(alwaysInline = true)(query), source, lookup) { leaf =>
      val replacement = rows.select(leaf.output.map(a => rows.col(quoteIdent(a.name))): _*).queryExecution.analyzed
      if (replacement.output.map(_.dataType) == leaf.output.map(_.dataType)) Some(replacement) else None
    }.map(StreamingDatasetAccess.ofRows(spark, _))
  }

  /** Only generated current-snapshot SQL may bind single-part aliases. In that
    * case every input must be a CTE or a collected relation from this refresh.
    */
  def analyzeWithResolvedSources(
      spark: SparkSession,
      sql: String,
      sources: Map[String, DataFrame],
      snapshotAliases: Map[String, String] = Map.empty
  ): Option[LogicalPlan] = try {
    val parser    = spark.sessionState.sqlParser
    val collected = snapshotAliases.nonEmpty
    val inputs =
      if (collected) snapshotAliases.iterator.map { case (source, alias) => alias -> sources(source) }
      else sources.iterator
    val plans = inputs.map { case (name, relation) =>
      parser.parseMultipartIdentifier(name) -> relation.queryExecution.analyzed
    }.toMap
    val rebound = scala.collection.mutable.Set.empty[Seq[String]]
    def bind(plan: LogicalPlan, scope: Set[String]): LogicalPlan = plan match {
      case withCtes: UnresolvedWith =>
        var ctes = scope
        val definitions = SparkParserCompat.rebindCtes(
          withCtes,
          {
            case alias: SubqueryAlias =>
              val body = bind(alias, ctes)
              ctes += alias.identifier.name
              body
            case _ => throw new IllegalArgumentException("Expected a named CTE")
          }
        )
        definitions.copy(child = bind(withCtes.child, ctes))
      case relation: UnresolvedRelation if relation.options.isEmpty && !relation.isStreaming =>
        val name = relation.multipartIdentifier
        if (name.size == 1 && (!collected || scope.exists(spark.sessionState.conf.resolver(_, name.head)))) relation
        else
          plans.get(name) match {
            case Some(source) =>
              rebound += name
              SubqueryAlias(AliasIdentifier(name.last, name.dropRight(1)), source)
            case None =>
              require(!collected, "Uncollected window input")
              relation
          }
      case other =>
        require(
          !collected || (!other.isInstanceOf[UnresolvedRelation] &&
            !other.expressions.exists(SubqueryExpression.hasSubquery)),
          "Unsupported collected window input"
        )
        other.mapChildren(bind(_, scope))
    }
    // mapChildren does not enter a projected EXISTS. Bind its lookup to the same locked input as the
    // outer query. Leave self-correlations to Spark so inner and outer attributes have distinct IDs.
    val plan = bind(parser.parsePlan(sql), Set.empty) match {
      case p: Project if !collected && rebound.nonEmpty =>
        p.transformExpressionsDown { case e: Exists =>
          e.plan.collect { case r: UnresolvedRelation => r.multipartIdentifier } match {
            case Seq(name) if plans.contains(name) && !rebound.contains(name) =>
              e.withNewPlan(bind(e.plan, Set.empty))
            case _ => e
          }
        }
      case other => other
    }
    if (rebound.isEmpty || (collected && rebound.size != snapshotAliases.size)) None
    else Some(StreamingDatasetAccess.ofRows(spark, plan).queryExecution.analyzed)
  } catch {
    case NonFatal(_) => None
  }

  /** `sql` as Spark analyzes it now, reading those of `sources` it names from the relations this statement already
    * analyzed where they are still current (see [[StatementRelations]]). For a look at the definition only: two plans
    * this returns share the attributes of the relations they read.
    */
  def analyzeByName(spark: SparkSession, sql: String, sources: Seq[String]): LogicalPlan = {
    val known =
      if (SparkTimeTravelSql.hasSnapshotPin(sql)) None
      else
        Try {
          val read = StatementRelations.tables(spark, sources, live = false)
          sources.distinct.map(source => source -> read(source)).toMap
        }.toOption
    known.flatMap(analyzeWithResolvedSources(spark, sql, _)).getOrElse(spark.sql(sql).queryExecution.analyzed)
  }

  /** UNION ALL, projections, filters and joins to unchanged right-hand lookups
    * preserve the multiplicity of each append. Unchanged driving arms contribute
    * an empty input rather than reading their stored rows.
    */
  def projectCdfUnionAppends(
      spark: SparkSession,
      query: LogicalPlan,
      sources: Seq[String],
      rowsBySource: Map[String, DataFrame],
      lockedLookups: Seq[String],
      preserveDistinct: Boolean = false
  ): Option[DataFrame] = {
    val plan = InlineCTE(alwaysInline = true)(query)
    if (!plan.exists(_.isInstanceOf[Union])) return None
    val sourceOf = WindowRefreshSources.resolve(spark, sources).getOrElse(return None)
    val lookup   = fixedLookup(spark, lockedLookups).getOrElse(return None)
    val rebound  = scala.collection.mutable.Set.empty[String]
    rewriteInputs(plan, allowUnion = true, fixedLookup = lookup, preserveDistinct = preserveDistinct) { leaf =>
      sourceOf(leaf).flatMap { source =>
        rowsBySource.get(source) match {
          case Some(rows) =>
            val columns     = leaf.output.map(a => rows.col(quoteIdent(a.name)).as(a.name))
            val replacement = rows.select(columns: _*).queryExecution.analyzed
            if (replacement.output.map(_.dataType) != leaf.output.map(_.dataType)) None
            else {
              rebound += source
              Some(replacement)
            }
          case None => Some(LocalRelation(leaf.output))
        }
      }
    }.filter(_ => rebound.toSet == rowsBySource.keySet).map(StreamingDatasetAccess.ofRows(spark, _))
  }

  private def fixedLookup(
      spark: SparkSession,
      lockedLookups: Seq[String]
  ): Option[LogicalPlan => Boolean] =
    WindowRefreshSources.resolve(spark, lockedLookups).map { lookupOf =>
      def fixed(plan: LogicalPlan): Boolean = lookupOf(plan).isDefined || (plan match {
        case p: Project       => p.projectList.forall(rowLocal) && fixed(p.child)
        case f: Filter        => rowLocal(f.condition) && fixed(f.child)
        case a: SubqueryAlias => fixed(a.child)
        case _                => false
      })
      fixed
    }

  private def replaceSource(
      spark: SparkSession,
      plan: LogicalPlan,
      source: String,
      fixedLookup: LogicalPlan => Boolean = _ => false
  )(replacement: LogicalPlan => Option[LogicalPlan]): Option[LogicalPlan] = {
    val sourceId = spark.sessionState.sqlParser.parseTableIdentifier(source)
    val resolve  = spark.sessionState.conf.resolver
    rewriteInputs(plan, allowUnion = false, fixedLookup = fixedLookup) { leaf =>
      WindowRefreshSources
        .identifier(leaf)
        .filter(id => id.database == sourceId.database && resolve(id.table, sourceId.table))
        .flatMap(_ => replacement(leaf))
    }
  }

  private[commands] def rewriteInputs(
      plan: LogicalPlan,
      allowUnion: Boolean,
      allowExplode: Boolean = false,
      fixedLookup: LogicalPlan => Boolean = _ => false,
      preserveDistinct: Boolean = false
  )(replacement: LogicalPlan => Option[LogicalPlan]): Option[LogicalPlan] = {
    def replace(node: LogicalPlan): Option[LogicalPlan] = node match {
      case p: Project if p.projectList.forall(rowLocal) =>
        replace(p.child).map { child =>
          val bindings = AttributeMap(p.child.output.zip(child.output))
          val project  = p.projectList.map(expression => rebind(expression, bindings).asInstanceOf[NamedExpression])
          // A rebound signed input carries its weight after the original columns.
          Project(project ++ child.output.drop(p.child.output.size), child)
        }
      case f: Filter if rowLocal(f.condition) =>
        replace(f.child).map { child =>
          Filter(rebind(f.condition, AttributeMap(f.child.output.zip(child.output))), child)
        }
      case g: Generate if allowExplode && g.generator.isInstanceOf[Explode] && rowLocal(g.generator) =>
        replace(g.child).map { child =>
          val bindings  = AttributeMap(g.child.output.zip(child.output))
          val generator = rebind(g.generator, bindings).asInstanceOf[Generator]
          val generated = g.copy(generator = generator, child = child)
          // EXPLODE preserves the weight of each input row on every generated row.
          val visible = generated.requiredChildOutput.take(g.requiredChildOutput.size) ++
            generated.output.takeRight(g.generatorOutput.size)
          Project(visible ++ child.output.drop(g.child.output.size), generated)
        }
      case j: Join
          if (j.joinType == LeftOuter || j.joinType == Inner) &&
            fixedLookup(j.right) && j.condition.forall(rowLocal) =>
        replace(j.left).map { left =>
          val bindings  = AttributeMap(j.left.output.zip(left.output))
          val condition = j.condition.map(_.transform { case a: Attribute => bindings.getOrElse(a, a) })
          j.copy(left = left, condition = condition)
        }
      case alias: SubqueryAlias => replace(alias.child).map(child => alias.copy(child = child))
      case Distinct(child) if preserveDistinct && child.output.forall(_.dataType == StringType) =>
        replace(child).map(Distinct(_))
      case union: Union if allowUnion && !union.byName && !union.allowMissingCol =>
        val children = union.children.map(replace)
        if (children.forall(_.isDefined)) Some(union.copy(children = children.flatten)) else None
      case leaf => replacement(leaf)
    }
    replace(plan)
  }

  private def rebind(expression: Expression, bindings: AttributeMap[Attribute]): Expression =
    expression.transform { case attribute: Attribute => bindings(attribute) }
}
