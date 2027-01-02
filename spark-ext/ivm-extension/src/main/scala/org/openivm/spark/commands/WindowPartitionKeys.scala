package org.openivm.spark.commands

import org.openivm.spark.common.SparkRelease

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{Column, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate.{
  AggregateExpression,
  AnyValue,
  Average,
  Complete,
  Count,
  First,
  Last,
  Max,
  MaxBy,
  MaxMinBy,
  Min,
  MinBy,
  Sum
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{
  Cross,
  ExistenceJoin,
  FullOuter,
  Inner,
  LeftAnti,
  LeftOuter,
  LeftSemi,
  RightOuter
}
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.trees.TreeNodeTag
import org.apache.spark.sql.delta.Snapshot
import org.apache.spark.sql.delta.commands.DeletionVectorUtils
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.execution.{LogicalRDD, SQLExecution}
import org.apache.spark.sql.execution.window.WindowRepairPlanning
import org.apache.spark.sql.functions.{max, min}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{
  ArrayType,
  BinaryType,
  BooleanType,
  DataType,
  DoubleType,
  FloatType,
  IntegerType,
  LongType,
  MapType,
  NullType,
  NumericType,
  StringType,
  StructType,
  TimestampType,
  UserDefinedType
}
import org.apache.spark.storage.StorageLevel
import org.openivm.spark.common._
import org.openivm.spark.compiler.SparkTimeTravelSql
import org.openivm.spark.optimizer.{BroadcastBoundedSides, PrefixRangeMin}

import java.time.Instant
import scala.collection.mutable
import scala.util.control.NonFatal

/** Trace signed changes up to a stored key, then push that domain back down the defining query.
  * A lookup can use a different key from its owner. In that case first find the matching
  * partitions, then read *all* their peers before applying the original window and filters.
  */
private[commands] object WindowPartitionKeys extends PredicateHelper {
  import UnionRepairKeys.{functionOf, partitionLocal, through}

  val Step        = "window_partition_keys"
  val SettingsKey = "_ivm_window_sql_settings"

  // Older window writers could retain the CREATE digest across incompatible AUTO or INCREMENTAL
  // writes. Only windows need a new proof; joined groups and outer projections still use SettingsKey.
  val WindowSettingsKey      = "_ivm_window_sql_settings_v2"
  val IncrementalSettingsKey = "_ivm_incremental_sql_settings"
  val SettingsKeys           = Seq(SettingsKey, IncrementalSettingsKey, WindowSettingsKey)

  private val Zone = "spark.sql.session.timeZone"
  private val Columns =
    Set("parser.escapedStringLiterals", "datetime.java8API.enabled", "legacy.sizeOfNull").map("spark.sql." + _) + Zone
  private val Physical = Set(FeatureGate.ProjectionCandidateLimitSparkKey, "spark.sql.files.maxRecordsPerFile")
  private val StrictReads =
    Map("spark.sql.files.ignoreCorruptFiles" -> "false", "spark.sql.files.ignoreMissingFiles" -> "false")

  // Most specific proof first. Do not infer an exclusion from an unset optional setting.
  private val scopes = for {
    (name, keys) <- Seq("columns" -> Columns, "zoneless" -> Set(Zone), "all" -> Set.empty[String])
    style        <- Seq("raw", "style")
  } yield Scope(s"effective:$name:$style", keys, style == "raw")

  private val WithExactSettings = "(.+:[0-9a-f]{64}):[0-9a-f]{64}".r
  private case class Scope(tag: String, excluded: Set[String], raw: Boolean) {
    def permits(plan: LogicalPlan): Boolean =
      (excluded.isEmpty || (if (excluded == Columns) directColumns(plan) else !readsSessionZone(plan))) &&
        (!raw || !formatsBinary(plan))

    def digest(spark: SparkSession, input: Map[String, String], exact: Boolean, semantic: Boolean = true): String = {
      val prefix = if (semantic) s"${SparkRelease(spark.version)}:semantic:$tag" else s"${spark.version}:$tag"
      val scoped = FullSourceSnapshot.settingsDigest(prefix, input -- excluded, raw, ignorePartitionSizing = true)
      // An upstream policy switch can add a filter. If the exclusion no longer holds, check every value.
      if (exact && (excluded.nonEmpty || raw)) FullSourceSnapshot.settingsDigest(scoped, input, false, true)
      else scoped
    }

    def matches(spark: SparkSession, input: Map[String, String], baseline: String, plan: LogicalPlan): Boolean =
      baseline match {
        case WithExactSettings(scoped) if permits(plan) =>
          scoped == digest(spark, input, exact = false, semantic = baseline.contains(":semantic:"))
        case _ => baseline == digest(spark, input, exact = true, semantic = baseline.contains(":semantic:"))
      }
  }

  private def recorded(spark: SparkSession, baseline: String) =
    scopes.find(scope =>
      baseline.startsWith(s"${SparkRelease(spark.version)}:semantic:${scope.tag}:") ||
        baseline.startsWith(s"${spark.version}:${scope.tag}:")
    )

  private def effectiveInputs(
      spark: SparkSession,
      ignored: Set[String],
      semantic: Boolean,
      plan: LogicalPlan
  ): List[Map[String, String]] =
    if (semantic)
      List(
        SqlSettingsDigestInput.semantic(spark, ignored ++ Physical) ++
          SqlSettingsDigestInput.readVersion(spark, Seq(plan))
      )
    else SqlSettingsDigestInput.registrations(spark, SqlSettingsDigestInput.effective(spark, ignored ++ Physical))

  // Spark reads spark.sql.binaryOutputStyle where it renders bytes as text (casts, pretty
  // strings, CSV/XML generators) or parses text into bytes (CSV/XML readers). Writes store raw
  // bytes. A plan is style-free only if every binary value comes from a verified producer and
  // reaches only hashes, codecs, lengths, comparisons, ordering or pass-through.
  private def binaryIn(t: DataType): Boolean = t match {
    case BinaryType            => true
    case ArrayType(e, _)       => binaryIn(e)
    case MapType(k, v, _)      => binaryIn(k) || binaryIn(v)
    case s: StructType         => s.fields.exists(f => binaryIn(f.dataType))
    case u: UserDefinedType[_] => binaryIn(u.sqlType)
    case _                     => false
  }

  // Window specifications and frames are untyped.
  private def binaryValue(e: Expression): Boolean =
    e.resolved && scala.util.Try(e.dataType).toOption.exists(binaryIn)

  private def passesBytes(e: Expression): Boolean = e match {
    case _: Alias | _: Coalesce | _: If | _: CaseWhen | _: Concat | _: Substring | _: Greatest | _: Least |
        _: AggregateExpression | _: Max | _: Min | _: First | _: Last | _: WindowExpression | _: Lead | _: Lag =>
      true
    case _ => false
  }

  // A sort key orders by its child's bytes without materializing them. The child is still checked.
  private def producesBytes(e: Expression): Boolean = e match {
    case _: Attribute | _: Literal | _: Encode | _: Unhex => true
    case _: SortOrder                                     => true
    case c: Cast =>
      c.dataType == BinaryType && (c.child.dataType.isInstanceOf[StringType] || c.child.dataType == BinaryType)
    case _ => passesBytes(e)
  }

  private def readsBytes(e: Expression): Boolean = e match {
    case _: Md5 | _: Sha1 | _: Sha2 | _: Crc32 | _: HashExpression[_] | _: Base64 | _: Hex | _: Length |
        _: OctetLength | _: BitLength | _: BinaryComparison | _: In | _: InSet | _: IsNull | _: IsNotNull |
        _: SortOrder | _: WindowSpecDefinition | _: RankLike | _: Count =>
      true
    // A top-level cast of bytes to text decodes them as UTF-8 under every output style. Only a constant
    // (the compiled spelling of a struct field name) is exempt; a column payload stays conservative.
    case c: Cast
        if c.child.isInstanceOf[Literal] && c.child.dataType == BinaryType && c.dataType.isInstanceOf[StringType] =>
      true
    case c: Cast => c.child.dataType == BinaryType && c.dataType == BinaryType
    case _       => passesBytes(e) && binaryValue(e)
  }

  def formatsBinary(plan: LogicalPlan): Boolean =
    plan.collectWithSubqueries {
      case n
          if n.expressions.exists(
            _.exists(x => (binaryValue(x) && !producesBytes(x)) || (x.children.exists(binaryValue) && !readsBytes(x)))
          ) =>
        n
    }.nonEmpty

  def matchesSettings(spark: SparkSession, baseline: String, plan: LogicalPlan, idleCdf: Boolean = false): Boolean = {
    val ignored = SqlSettingsDigestInput.unusedCatalogOptions(spark, Seq(plan))
    val scope   = recorded(spark, baseline)
    // Old cuts hashed display strings, including the zone and lazily registered defaults.
    val inputs =
      if (scope.isDefined) effectiveInputs(spark, ignored, baseline.contains(":semantic:"), plan)
      else SqlSettingsDigestInput.registrations(spark, SqlSettingsDigestInput(spark, ignored))
    def accepts(input: Map[String, String]) = scope match {
      case Some(proof) => proof.matches(spark, input, baseline, plan)
      case None =>
        def digest(raw: Boolean) = FullSourceSnapshot.settingsDigest(spark.version, input, raw, true)
        baseline == digest(false) || (baseline == digest(true) && !formatsBinary(plan))
    }
    inputs.exists(input => accepts(input) || (idleCdf && accepts(input ++ StrictReads)))
  }

  /** Recorded settings keys that this session does not reproduce. */
  def driftedSettings(spark: SparkSession, meta: MvMetadata, plan: => LogicalPlan, idleCdf: Boolean): Set[String] =
    SettingsKeys.filter(key => meta.properties.get(key).exists(s => !matchesSettings(spark, s, plan, idleCdf))).toSet

  def normalizedSettings(spark: SparkSession, meta: MvMetadata, plan: => LogicalPlan): Map[String, String] =
    SettingsKeys.flatMap { key =>
      meta.properties.get(key).filterNot(_.contains(":semantic:")).filter(matchesSettings(spark, _, plan)).map {
        saved =>
          // Preserve the original exclusions, never broaden them on the strength of a different repair plan.
          val scope =
            recorded(spark, saved).filter(_.permits(plan)).getOrElse(Scope("effective:all:style", Set.empty, false))
          val ignored = SqlSettingsDigestInput.unusedCatalogOptions(spark, Seq(plan))
          key -> scope.digest(spark, SqlSettingsDigestInput.semantic(spark, ignored ++ Physical), exact = true)
      }
    }.toMap

  // A bare column reads no string literal, size expression or external Java date.
  private def directColumns(plan: LogicalPlan): Boolean = plan match {
    case Project(columns, child) =>
      columns.forall {
        case _: Attribute | Alias(_: Attribute, _) => true
        case _                                     => false
      } && directColumns(child)
    case alias: SubqueryAlias                                          => directColumns(alias.child)
    case _: org.apache.spark.sql.execution.datasources.LogicalRelation => true
    case _                                                             => false
  }

  // A parsed TIMESTAMP literal already embeds the zone. Only exempt known independent expressions.
  def readsSessionZone(query: LogicalPlan): Boolean =
    query
      .collectWithSubqueries { case node =>
        node.isInstanceOf[LocalRelation] || node.expressions.exists(_.exists {
          case _: Attribute | _: Alias | _: AggregateExpression | _: Count | _: Sum | _: Average | _: Min | _: Max =>
            false
          case literal: Literal => literal.dataType == TimestampType
          case cast: Cast       => cast.needsTimeZone
          case _                => true
        })
      }
      .contains(true)

  def baselineSettings(
      spark: SparkSession,
      refreshType: Int,
      clocked: Boolean,
      query: => LogicalPlan,
      projectedUnion: => Boolean,
      repairQuery: => Option[LogicalPlan] = None
  ): Option[(String, String)] =
    if (clocked || refreshType == RefreshTypeCode.FullRefresh || refreshType == RefreshTypeCode.Static) None
    else {
      // The compiled initial load need not retain the public DISTINCT projection.
      val key = refreshType match {
        case RefreshTypeCode.WindowPartition                                        => WindowSettingsKey
        case RefreshTypeCode.GroupRecompute if projectedUnion || joinedGroup(query) => SettingsKey
        case RefreshTypeCode.SimpleProjection if outerJoin(query)                   => SettingsKey
        case _                                                                      => IncrementalSettingsKey
      }
      // A refresh judges the style on its own plan. Keep it whenever either plan
      // renders binary values as text, so the full digest still matches.
      val plans   = query +: repairQuery.toList
      val ignored = SqlSettingsDigestInput.unusedCatalogOptions(spark, plans)
      val input = SqlSettingsDigestInput.semantic(spark, ignored ++ Physical) ++
        SqlSettingsDigestInput.readVersion(spark, plans)
      scopes.find(scope => plans.forall(scope.permits)).map(scope => key -> scope.digest(spark, input, exact = true))
    }

  private def outerJoin(query: LogicalPlan): Boolean =
    query.exists {
      case Join(_, _, LeftOuter | RightOuter | FullOuter, _, _) => true
      case _                                                    => false
    }

  def kind(refreshType: Int): String = refreshType match {
    case RefreshTypeCode.GroupRecompute   => "group"
    case RefreshTypeCode.SimpleProjection => "left_join"
    case _                                => "window"
  }

  final class Unproven(val reason: String) extends IllegalArgumentException(s"INCREMENTAL STRICT: $reason")

  val UnverifiedInputReason = "unverified_input_history"

  /** A commit of `input` since the view's cursor can change how its rows are read, so its change rows cannot be
    * applied to rows read before it (#317). Thrown before anything is written.
    */
  final class UnverifiedInput(val input: String, history: CdfCreateSnapshots.UnverifiedHistory)
      extends IllegalStateException(s"$input: ${history.getMessage}", history)

  private def prove(condition: Boolean, reason: String): Unit =
    if (!condition) throw new Unproven(reason)

  // Filtering the outer partition alone can still rank an entire lookup. Trace the
  // changed winners through the join before ranking the surviving owners.
  def rankedLookup(query: LogicalPlan): Boolean =
    InlineCTE(alwaysInline = true)(query).exists {
      case w: Window
          if w.partitionSpec.nonEmpty && w.windowExpressions.size == 1 &&
            w.windowExpressions.head.exists(_.isInstanceOf[RowNumber]) =>
        w.child.exists {
          case Join(_, right, LeftOuter | LeftAnti, Some(on), _) if safeProbe(on) =>
            right.exists {
              case f: Filter => WindowRankOne.uniqueOn(f, f.output)
              case _         => false
            }
          case _ => false
        }
      case _ => false
    }

  def partitioned(query: LogicalPlan): Boolean =
    query.exists {
      case w: Window => w.partitionSpec.nonEmpty
      case _         => false
    }

  /** The unique prefix of a window's ordering as CREATE and EXPLAIN prove it from the catalog, or from the unique key
    * the view declares. REFRESH and ALTER read the columns CREATE recorded ([[OrdinalSuffix.UniquePrefixKey]]) instead:
    * a refresh binds each input to a pinned snapshot that no longer names an upstream view, and can run a program that
    * spells the ordering differently.
    */
  def provenPrefix(spark: SparkSession, memo: UniqueKeys.Memo): OrdinalSuffix.Prefix = {
    val keys = new UniqueKeys(spark, memo)
    OrdinalSuffix.Proven(
      (window, ordering) => OrdinalSuffix.uniquePrefix(keys.keysOf(window.child), ordering),
      memo.declared
    )
  }

  /** The definition a window refresh plans, and CREATE checks: CTEs inlined, lookups decorrelated, and each RIGHT
    * JOIN written as the LEFT JOIN that mirrors it, since owners are traced through LEFT JOINs (#431).
    */
  private def windowQuery(analyzed: LogicalPlan): LogicalPlan =
    WindowActiveKeys
      .decorrelateLookup(InlineCTE(alwaysInline = true)(analyzed), membership = true)
      .transformUp { case j @ Join(left, right, RightOuter, condition, hint) =>
        Project(j.output, Join(right, left, LeftOuter, condition, JoinHint(hint.rightHint, hint.leftHint)))
      }

  /** Whether the view `meta` defines as `plan` puts out the same rows, up to values that compare equal, whatever order
    * its operators read tied rows in and whichever of equal FLOAT or DOUBLE values they keep: STRICT CREATE's check of
    * ties finds nothing, judged with the unique key the view declares (#570). A view that can't be judged doesn't.
    */
  private def viewKeepsEqual(spark: SparkSession, meta: MvMetadata, plan: LogicalPlan): Boolean = {
    val output   = plan.output.map(a => a.name -> a.dataType)
    val names    = scala.util.Try(PublicOutputNames.of(meta.properties)).getOrElse(PublicOutputNames.Empty)
    val declared = scala.util.Try(MvColumnContract.uniqueKey(spark, meta.properties, output, names)).getOrElse(Nil)
    scala.util.Try(TieOrder.findings(spark, plan, new UniqueKeys.Memo(declared)).isEmpty).getOrElse(false)
  }

  def recordedPrefix(properties: Map[String, String]): OrdinalSuffix.Prefix =
    OrdinalSuffix.Recorded(
      properties.get(OrdinalSuffix.UniquePrefixKey).fold(Seq.empty[String])(OrdinalSuffix.decodePrefix)
    )

  /** The columns of the unique prefix CREATE records for the refresh's global ordinal, when the ordinal needs one. */
  def ordinalPrefix(spark: SparkSession, analyzed: LogicalPlan, memo: UniqueKeys.Memo): Option[Seq[String]] =
    recordedColumns(analyzed, provenPrefix(spark, memo))

  private def recordedColumns(analyzed: LogicalPlan, proven: OrdinalSuffix.Prefix): Option[Seq[String]] =
    scala.util
      .Try {
        val query = windowQuery(analyzed)
        OrdinalSuffix
          .analyze(query, composite = true, scopedInputs = true, prefix = Some(proven))
          .filter(_.uniquePrefix.isDefined)
          .map(_.order)
      }
      .toOption
      .flatten

  /** The sort keys of the global ROW_NUMBER's ordering, up to the prefix CREATE proves unique, that `analyzed` doesn't
    * output, when they alone keep the refresh from taking the ordinal out (#374).
    */
  def hiddenOrdinalKeys(analyzed: LogicalPlan, proven: OrdinalSuffix.Prefix): Seq[Attribute] =
    scala.util
      .Try {
        val query = windowQuery(analyzed)
        OrdinalSuffix.hiddenKeys(query, composite = true, scopedInputs = true, prefix = Some(proven))
      }
      .getOrElse(Nil)

  /** A window over all rows that the prefix CREATE and EXPLAIN prove takes out of `analyzed`, but that the columns
    * CREATE records for that prefix don't take out of `refreshed`, the plan REFRESH runs (by default the definition
    * itself). REFRESH doesn't prove the prefix again, so CREATE must refuse such a view, with the recorded columns.
    */
  def unrecordedWindow(
      analyzed: LogicalPlan,
      proven: OrdinalSuffix.Prefix,
      refreshed: Option[LogicalPlan] = None
  ): Option[(Window, Seq[String])] =
    proven match {
      case _: OrdinalSuffix.Proven =>
        val columns = recordedColumns(analyzed, proven).getOrElse(Nil)
        unscopedWindow(refreshed.getOrElse(analyzed), OrdinalSuffix.Recorded(columns)).map(_ -> columns)
      case _ => None
    }

  /** Whether the output column `name` holds a literal in every row, possibly a different one in each UNION branch,
    * such as a scope label. It can't split or move a window owner, so the refresh traces owners through the
    * ordinal's next key instead (#405). A join keeps a label from a side it doesn't NULL-extend.
    */
  private[commands] def labelColumn(plan: LogicalPlan, name: String): Boolean = {
    def literal(node: LogicalPlan, e: Expression): Boolean = e match {
      case _: Literal                  => true
      case a: Alias                    => literal(node, a.child)
      case c: Cast                     => literal(node, c.child)
      case _ if e.references.isEmpty   => e.foldable && e.deterministic && scala.util.Try(e.eval()).isSuccess
      case _ if e.references.size != 1 => false
      case _ if !e.references.subsetOf(node.outputSet) => false
      case _ =>
        node match {
          case p: Project => literal(p.child, through(e, p.output, p.projectList))
          case a: Aggregate =>
            val term = through(e, a.output, a.aggregateExpressions)
            (term.references.isEmpty || functionOf(term, a.groupingExpressions)) && literal(a.child, term)
          case u: Union  => u.children.forall(c => literal(c, through(e, u.output, c.output)))
          case w: Window => e.references.subsetOf(w.child.outputSet) && literal(w.child, e)
          case j: Join =>
            val kept = j.joinType match {
              case Inner | Cross => Seq(j.left, j.right)
              case RightOuter    => Seq(j.right)
              case FullOuter     => Nil
              case _             => Seq(j.left)
            }
            kept.exists(side => e.references.subsetOf(side.outputSet) && literal(side, e))
          case _: Filter | _: SubqueryAlias | _: Sort | _: Distinct => literal(node.children.head, e)
          case _                                                    => false
        }
    }
    plan.output.find(_.name == name).exists(literal(plan, _))
  }

  /** The column the refresh traces window owners through: the grouped owner, or else the first key of the global
    * ordinal's order that isn't a [[labelColumn]]. A dry run of the refresh must trace the same one.
    */
  private[commands] def leadingOwner(ordinal: Option[OrdinalSuffix], groupedOwner: Option[String]): Option[String] =
    groupedOwner.orElse(ordinal.map(o => o.order.find(c => !labelColumn(o.unnumbered, c)).getOrElse(o.order.head)))

  /** The window over all rows that the STRICT change-feed refresh of a WINDOW_PARTITION view can't scope. With a
    * partitioned window, that refresh repairs the changed window partitions. Before it does, it takes out a
    * ROW_NUMBER over all rows the view only outputs (OrdinalSuffix), an exact MIN, MAX, COUNT, SUM or DECIMAL AVG over
    * all rows beside one ranking (WindowExtrema) and a ROW_NUMBER that never leaves its owners (PrivateOrdinal), and
    * refuses any other one. A check that fails counts the window as unscoped.
    */
  def unscopedWindow(analyzed: LogicalPlan, prefix: OrdinalSuffix.Prefix): Option[Window] = {
    val whole = analyzed.exists {
      case w: Window => w.partitionSpec.isEmpty
      case _         => false
    }
    if (!whole || !partitioned(analyzed)) return None
    scala.util
      .Try {
        val query    = windowQuery(analyzed)
        val ordinal  = OrdinalSuffix.analyze(query, composite = true, scopedInputs = true, prefix = Some(prefix))
        val numbered = ordinal.fold(query)(_.unnumbered)
        def single(n: LogicalPlan): Boolean = leafSource(n).isDefined || (stableInput(n) && (n match {
          case _: Project | _: Filter | _: SubqueryAlias => single(n.children.head)
          case _                                         => false
        }))
        val root = WindowExtrema.lifts(numbered, single).fold(numbered) { global =>
          val labels = global.windowExpressions
            .map(a => Alias(Literal.create(null, a.dataType), a.name)(exprId = a.exprId, qualifier = a.qualifier))
          numbered.transformDown { case n if n eq global => Project(global.child.output ++ labels, global.child) }
        }
        if (ordinal.isEmpty && PrivateOrdinal.analyze(root, leafSource, stableInput).isDefined) None
        else
          root.collectFirst {
            case w: Window if w.partitionSpec.isEmpty => w
          }
      }
      // A check that fails can't show the refresh takes the window out, so the window counts as unscoped.
      .getOrElse(analyzed.collectFirst { case w: Window if w.partitionSpec.isEmpty => w })
  }

  // The source a leaf of an analyzed definition reads, as the refresh binds it: a table or a materialized view.
  private def leafSource(n: LogicalPlan): Option[String] = n match {
    case r: org.apache.spark.sql.execution.datasources.LogicalRelation =>
      Some(r.catalogTable.fold(r.relation.toString)(_.identifier.unquotedString))
    case r: org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation =>
      Some(r.identifier.fold(r.table.name())(_.toString))
    case r: org.apache.spark.sql.catalyst.catalog.HiveTableRelation => Some(r.tableMeta.identifier.unquotedString)
    case v: View if !v.isTempView                                   => Some(v.desc.identifier.unquotedString)
    case _                                                          => None
  }

  def joinedGroup(query: LogicalPlan): Boolean = {
    val plan = InlineCTE(alwaysInline = true)(query)
    // A subquery predicate is not row-local, so the scoped executor can't replay it.
    !plan.exists(n =>
      n.isInstanceOf[Window] || n.isInstanceOf[Union] || n.expressions.exists(SubqueryExpression.hasSubquery)
    ) && plan.exists {
      case a: Aggregate => a.groupingExpressions.nonEmpty && a.child.exists(_.isInstanceOf[Join])
      case _            => false
    }
  }

  def projectedDistinctUnion(query: LogicalPlan): Boolean =
    AppendOnlyProjection.distinctUnionInput(InlineCTE(alwaysInline = true)(query)).exists(_.isInstanceOf[Project])

  /** Whether `query` shows the rows of a UNION, as they are or through projections and filters, in columns that can key
    * them.
    */
  def shownDistinctUnion(query: LogicalPlan): Boolean = {
    val plan = AppendOnlyProjection.groupsAsDistinct(InlineCTE(alwaysInline = true)(query))
    AppendOnlyProjection.distinctUnionRows(plan).isDefined &&
    plan.output.forall(a => CdfNetChangeGrouping.supports(a.dataType)) &&
    plan.output.exists(a => CdfNetChangeGrouping.lossless(a.dataType))
  }

  /** Whether a whole-source overwrite of `source` is in this refresh's change range. A replacement is read for the
    * columns the view reads: one that retypes only other columns is still an overwrite (#477). A range that can't be
    * proven isn't one.
    */
  def overwritten(spark: SparkSession, meta: MvMetadata, batches: Seq[CdfChangeBatch], source: String): Boolean =
    batches.filter(_.baseTable == source) match {
      case Seq(batch) if batch.hasBaseline =>
        DeltaTableVersion.deltaLogOption(spark, source).exists { log =>
          val path      = log.dataPath.toString
          val id        = log.update().metadata.id
          val start     = batch.startVersionExclusive
          lazy val read = scala.util.Try(SourceReadColumns.ofView(spark, meta)).toOption.flatMap(_.get(source))
          CdfCreateSnapshots.trackedAtCreate(meta.properties, source, path, id, start) &&
          !DeltaSourcePolicy.isManaged(spark, path, id) &&
          scala.util
            .Try(
              DeltaSourceChanges
                .plan(
                  log,
                  id,
                  start,
                  batch.endVersionInclusive,
                  "cdf",
                  skip = false,
                  managed = false,
                  readColumns = read
                )
                .overwrites
                .nonEmpty
            )
            .getOrElse(false)
        }
      case _ => false
    }

  private type Terms = Seq[Expression]

  private def project(plan: LogicalPlan, terms: Terms): LogicalPlan = {
    prove(
      terms.exists(_.references.nonEmpty) && terms.forall(_.references.subsetOf(plan.outputSet)),
      "Missing window domain input"
    )
    Project(terms.zipWithIndex.map { case (e, i) => Alias(e, s"openivm_domain_$i")() }, plan)
  }

  /** Why `terms` can't key the rows of `keys`, if they can't: no term reads a column, a term's type differs from the
    * type of the key column it is compared with, or a type change rows can't compare exactly keys them.
    */
  private def unsafeKey(terms: Terms, keys: Seq[Attribute], supported: DataType => Boolean): Option[String] = {
    def term(e: Expression)  = scala.util.Try(e.sql).getOrElse(e.toString)
    def column(a: Attribute) = s"`${a.name}`"
    if (!terms.exists(_.references.nonEmpty)) Some(s"no key term reads a column (${terms.map(term).mkString(", ")})")
    else if (terms.size != keys.size)
      Some(
        s"${terms.size} key terms (${terms.map(term).mkString(", ")}) for ${keys.size} key columns " +
          s"(${keys.map(column).mkString(", ")})"
      )
    else
      terms.zip(keys).collectFirst {
        case (t, k) if t.dataType != k.dataType =>
          s"key term ${term(t)} is ${t.dataType.sql}, but key column ${column(k)} is ${k.dataType.sql}"
        case (t, k) if !supported(t.dataType) =>
          s"key term ${term(t)} and key column ${column(k)} are ${t.dataType.sql}, which change rows can't key exactly"
      }
  }

  private final case class Domain(
      terms: Terms,
      keys: LogicalPlan,
      nonNull: Set[Int] = Set.empty,
      sharedLookup: Boolean = false,
      beforeRank: Boolean = false,
      supported: DataType => Boolean = CdfNetChangeGrouping.lossless,
      bounds: Map[Int, KeyBound] = Map.empty
  ) {
    unsafeKey(terms, keys.output, supported).foreach { reason =>
      throw new Unproven(
        s"Unsafe window key: $reason. Every later change refuses the same way, so REFRESH ... FULL doesn't last"
      )
    }

    def condition: Expression =
      terms.indices
        .map { i =>
          // A projected winner-only expression can be undefined on losers.
          // Only the candidate probe is tolerant; the actual query is unchanged.
          val term = if (beforeRank && !terms(i).isInstanceOf[Attribute]) TryEval(terms(i)) else terms(i)
          if (nonNull(i)) EqualTo(term, keys.output(i)): Expression
          else EqualNullSafe(term, keys.output(i)): Expression
        }
        .reduce(And(_, _))

    // A row the keys select holds a key's value in each column, so it lies within that column's bound, and an input
    // ordered by the column skips the files outside it. Only a column read as it is: the filter evaluates nothing the
    // join would not.
    def restrict(plan: LogicalPlan): LogicalPlan = {
      val within = bounds.toSeq.sortBy(_._1).collect {
        case (i, b) if i < terms.size && terms(i).isInstanceOf[Attribute] && terms(i).dataType == b.dataType =>
          b.expression(terms(i))
      }
      Join(within.reduceOption(And(_, _)).fold(plan)(Filter(_, plan)), keys, LeftSemi, Some(condition), JoinHint.NONE)
    }

    def subset(indices: Seq[Int]): Domain = {
      val kept = indices.map(terms)
      copy(
        kept,
        project(keys, indices.map(keys.output)),
        indices.indices.filter(i => nonNull(indices(i))).toSet,
        sharedLookup = sharedBy(kept),
        bounds = indices.zipWithIndex.flatMap { case (i, at) => bounds.get(i).map(at -> _) }.toMap
      )
    }

    def sharedBy(joinKeys: Terms): Boolean = sharedLookup || !terms.forall(functionOf(_, joinKeys))
  }

  private final case class Link(left: Terms, right: Terms, ordinary: Set[Int]) {
    // A FULL JOIN evaluates the missing operand on a null-extended row. It
    // must not invent a value that hides the key of the surviving side.
    private def nullOnMissingSide(e: Expression): Boolean = {
      val absent = e.transformUp { case a: Attribute => Literal.create(null, a.dataType) }
      absent.foldable && absent.eval() == null
    }

    def coalesced(e: Expression): Option[(Expression, Expression)] = e match {
      // A normalization may collapse several join keys. Restrict both inputs by
      // the same normalized value, but keep the original equality in the join.
      case l: Lower if l.child.dataType == StringType =>
        coalesced(l.child).map { case (a, b) => Lower(a) -> Lower(b) }
      case Coalesce(Seq(a, b)) if nullOnMissingSide(a) && nullOnMissingSide(b) =>
        left.indices
          .find { i =>
            (a.semanticEquals(left(i)) && b.semanticEquals(right(i))) ||
            (b.semanticEquals(left(i)) && a.semanticEquals(right(i)))
          }
          .map(i => left(i) -> right(i))
      case _ => None
    }
  }

  private def joinLink(j: Join, supported: DataType => Boolean): Link = {
    val pairs = UnionRepairKeys.equalities(j, j.right, supported).filter { case (a, _, _) =>
      a.references.nonEmpty && a.references.subsetOf(j.left.outputSet)
    }
    prove(pairs.nonEmpty, "Joined window requires an equality anchor")
    Link(pairs.map(_._1), pairs.map(_._2), pairs.indices.filterNot(i => pairs(i)._3).toSet)
  }

  // Admission only chooses the scoped planner. It proves the shape again against its bound leaves
  // before reusing a stored winner, and repairs the partition normally if a winner is missing.
  def joinedWinner(spark: SparkSession, plan: LogicalPlan, names: Seq[String], changed: String): Boolean =
    WindowRefreshSources.resolve(spark, names).exists { resolve =>
      winnerShape(plan, changed, n => if (n.children.isEmpty) resolve(n) else None).isDefined
    }

  private def winnerShape(
      root: LogicalPlan,
      name: String,
      source: LogicalPlan => Option[String]
  ): Option[(Attribute, Attribute, Int, Int)] = {
    def strip(n: LogicalPlan): LogicalPlan = n match {
      case _ if source(n).isDefined                                           => n
      case a: SubqueryAlias                                                   => strip(a.child)
      case Project(fields, child) if fields.forall(_.isInstanceOf[Attribute]) => strip(child)
      case _                                                                  => n
    }
    def fixed(n: LogicalPlan): Boolean = source(strip(n)).exists(_ != name)
    def above(n: LogicalPlan, key: Attribute, ranked: Window): Boolean = strip(n) match {
      case Join(l, r, Inner | LeftOuter, Some(on), _)
          if fixed(r) && stableInput(n) && on.references.intersect(ranked.outputSet).forall(_.semanticEquals(key)) =>
        above(l, key, ranked)
      case Filter(test, child) if strip(child) eq ranked =>
        WindowRankOne.oneRankAttribute(test).exists(_.semanticEquals(ranked.windowExpressions.head.toAttribute))
      case _ => false
    }
    def direct(e: NamedExpression): Expression = e match {
      case a: Alias => a.child
      case other    => other
    }
    for {
      project <- Option(root).collect { case p: Project if stableInput(p) => p }
      w       <- root.collect { case w: Window => w } match { case Seq(w) => Some(w); case _ => None }
      if w.windowExpressions.size == 1 && (w.windowExpressions.head match {
        case Alias(WindowExpression(_: RowNumber, _), _) => true
        case _                                           => false
      })
      key <- w.partitionSpec match { case Seq(k: Attribute) if k.dataType == IntegerType => Some(k); case _ => None }
      order <- w.orderSpec match {
        case Seq(o) if o.direction == Descending && o.nullOrdering == NullsLast =>
          Option(o.child).collect { case a: Attribute if a.dataType == IntegerType => a }
        case _ => None
      }
      if !key.semanticEquals(order) && above(project.child, key, w)
      j <- Option(strip(w.child)).collect { case j: Join if j.joinType == Inner && fixed(j.right) => j }
      if source(strip(j.left)).contains(name) && strip(j.left).outputSet.contains(order)
      if j.condition.exists {
        case EqualTo(a: Attribute, b: Attribute) =>
          (a.semanticEquals(key) && j.right.outputSet.contains(b)) ||
          (b.semanticEquals(key) && j.right.outputSet.contains(a))
        case _ => false
      }
      if strip(j.left).outputSet.contains(key) && root.collect { case n if source(n).contains(name) => n }.size == 1
      fields = project.projectList.map(direct)
      ki     = fields.indexWhere(_.semanticEquals(key))
      oi     = fields.indexWhere(_.semanticEquals(order))
      if ki >= 0 && oi >= 0 && fields.zipWithIndex.forall { case (e, i) =>
        i == oi || e.references.intersect(w.outputSet).forall(_.semanticEquals(key))
      }
    } yield (key, order, ki, oi)
  }

  private def stableInput(node: LogicalPlan): Boolean =
    node.expressions.forall(e =>
      AppendOnlyProjection.rowLocal(e) &&
        !e.exists(FullSourceSnapshot.changesWithoutCommit) && !e.exists(MvDeterminism.isTimeDependent)
    )

  // Why a node under a window isn't read row by row. An uncorrelated scalar subquery reads its rows whole, and the trace
  // follows it only written as a join to its one row, the spelling a latest-date filter is traced through (#410, #460).
  private def unstable(node: LogicalPlan): String =
    if (
      node.expressions.exists(_.exists {
        case s: ScalarSubquery => s.outerAttrs.isEmpty
        case _                 => false
      })
    )
      "Unstable window input: a scalar subquery, such as dt = (SELECT MAX(dt) FROM s), reads its whole table, so " +
        "the trace can't follow a change to it row by row. Join its one row instead, such as JOIN (SELECT MAX(dt) " +
        "AS max_dt FROM s) m ON dt = m.max_dt, which the refresh traces"
    else "Unstable window input"

  // Staged row bytes nominate a candidate; the physical join checks the built table.
  private[commands] def measuredKeys(frame: DataFrame, count: Long, bytes: Long, limit: Long): DataFrame = {
    if (count <= 0L || bytes <= 0L || bytes >= limit) return frame
    val plan = frame.queryExecution
    plan.analyzed match {
      case leaf: LogicalRDD =>
        val stats    = Statistics(sizeInBytes = BigInt(bytes), rowCount = Some(BigInt(count)))
        val measured = leaf.copy()(plan.sparkSession, Some(stats), None)
        measured.setTagValue(BroadcastBoundedSides.MeasuredDomain, limit)
        StreamingDatasetAccess.ofRows(plan.sparkSession, measured)
      case _ => frame
    }
  }

  private val BytesPerKey = 256L

  // Return complete tiny keys with the count, never a second collect job or a truncated domain.
  // Divide both caps across partitions before any task sends its reply to the driver.
  private[commands] def stagedSize(data: RDD[InternalRow], budget: Long): (Long, Long) = {
    val (size, bytes, _) = stagedKeys(data, budget, keepKeys = false)
    size -> bytes
  }

  private[commands] def stagedKeys(
      data: RDD[InternalRow],
      budget: Long,
      keepKeys: Boolean,
      localRoom: Long = 0L
  ): (Long, Long, Vector[UnsafeRow]) = {
    val partitions = data.getNumPartitions.max(1)
    // Keep the existing row-to-byte cap even for tiny key values.
    val maxBytes                     = math.max(65536L, math.min(localRoom, budget)) / partitions
    val maxRows                      = if (keepKeys) maxBytes / BytesPerKey else 0L
    def plus(a: Long, b: Long): Long = if (a > budget - b) budget else a + b
    if (budget <= 0) (data.count(), 0L, Vector.empty)
    else
      data
        .mapPartitions { rows =>
          var n     = 0L
          var total = 0L
          val keys  = Vector.newBuilder[UnsafeRow]
          rows.foreach { row =>
            n += 1
            if (total < budget) row match {
              case r: UnsafeRow =>
                total = plus(total, r.getSizeInBytes.toLong)
                if (n <= maxRows && total <= maxBytes && total < budget) keys += r.copy()
              case _ => total = budget
            }
          }
          val saved = if (n <= maxRows && total <= maxBytes && total < budget) keys.result() else Vector.empty
          Iterator.single((n, total, saved))
        }
        .fold((0L, 0L, Vector.empty[UnsafeRow])) { case ((n, a, x), (m, b, y)) =>
          val total = plus(a, b)
          (n + m, total, if (total < budget && n == x.size && m == y.size) x ++ y else Vector.empty)
        }
  }

  private val KeyCount = TreeNodeTag[Long]("openivm.window.keyCount")

  /** A staged key set too large to broadcast, with its row count for the filter that stands in for the broadcast. */
  private def unmeasuredKeys(frame: DataFrame, count: Long): DataFrame = {
    frame.queryExecution.analyzed match {
      case leaf: LogicalRDD => leaf.setTagValue(KeyCount, count)
      case _                => ()
    }
    frame
  }

  // Below this size a refresh costs mostly driver work, which computing the whole view does not reduce.
  private val WholeViewMinRows = 100000L
  // The owners' stored rows are counted only where their number of keys makes a majority plausible.
  private val WholeViewProbeFraction = 0.05

  /** How many times fewer than the limit on owned rows a projection's keys must be to go uncounted (see `publish`). */
  private val FewKeysFactor = 10L

  // One in this many rows, chosen by the hash of their values, tells what share of a view changed.
  private val ChangeSample = 16

  /** Whether more than half of the rows of `fresh` are not in `stored`, by a sample. Only the choice of a write may
    * depend on it.
    */
  private def mostlyDiffers(fresh: DataFrame, stored: DataFrame): Boolean = {
    import org.apache.spark.sql.functions.{col, greatest, lit, pmod, sum, xxhash64}
    val columns = stored.columns.toSeq.map(c => col(DistinctPresence.quote(c)))
    def sample(rows: DataFrame, sign: Long) = rows
      .select(xxhash64(columns: _*).as("hash"))
      .where(pmod(col("hash"), lit(ChangeSample)) === 0)
      .withColumn("current", lit(if (sign > 0) 1L else 0L))
      .withColumn("sign", lit(sign))
    val row = sample(fresh, 1L)
      .union(sample(stored, -1L))
      .groupBy("hash")
      .agg(sum("sign").as("net"), sum("current").as("current"))
      .agg(sum(greatest(col("net"), lit(0L))), sum("current"))
      .head()
    !row.isNullAt(0) && row.getLong(0) * 2 > row.getLong(1)
  }

  // Never scan the target to price a dense repair. Logical records exclude deletion vectors; one unknown file
  // leaves the ordinary keyed repair in place.
  private def storedRows(head: Snapshot): Option[Long] = {
    def add(a: Option[Long], b: Option[Long]): Option[Long] =
      for (x <- a; y <- b if y >= 0L && x <= Long.MaxValue - y) yield x + y

    head.checksumOpt.flatMap(c => c.allFiles.filter(_.size == c.numFiles)) match {
      case Some(files) => files.iterator.map(_.numLogicalRecords).foldLeft(Option(0L))(add)
      case None        => head.allFiles.rdd.map(_.numLogicalRecords).fold(Option(0L))(add)
    }
  }

  /** At most how many rows `keys` holds, where every input of it is staged. */
  private def keyCount(keys: LogicalPlan): Option[Long] = keys match {
    case leaf: LogicalRDD  => leaf.getTagValue(KeyCount).orElse(leaf.stats.rowCount.map(_.toLong))
    case _: OneRowRelation => Some(1L)
    case _: Project | _: Filter | _: SubqueryAlias | _: Distinct => keyCount(keys.children.head)
    case u: Union =>
      u.children.foldLeft(Option(0L))((sum, c) => sum.flatMap(n => keyCount(c).map(_ + n)))
    case _ => None
  }

  private def sized(frame: DataFrame, stats: Statistics): DataFrame = {
    val plan = frame.queryExecution
    plan.analyzed match {
      case leaf: LogicalRDD =>
        StreamingDatasetAccess.ofRows(plan.sparkSession, leaf.copy()(plan.sparkSession, Some(stats), None))
      case _ => frame
    }
  }

  // The bytes a staged key set is measured within.
  private def keyBudget(conf: SQLConf): Long =
    math.min(conf.filesOpenCostInBytes, conf.filesMaxPartitionBytes).min(Int.MaxValue.toLong)

  // A computed key can grow after staging. Only a simple subset or rename preserves the measured bound.
  private def measuredDomain(keys: LogicalPlan): Boolean = keys match {
    case leaf: LocalRelation if leaf.getTagValue(BroadcastBoundedSides.MeasuredDomain).isDefined => true
    case leaf: LogicalRDD if leaf.getTagValue(BroadcastBoundedSides.MeasuredDomain).isDefined =>
      true
    case Project(fields, child) =>
      val attrs = fields.collect {
        case a: Attribute           => a
        case Alias(a: Attribute, _) => a
      }
      if (attrs.length == fields.length && AttributeSet(attrs).size == fields.length)
        measuredDomain(child)
      else false
    case _ => false
  }

  private final case class Staged(rows: DataFrame, size: Long, singleWriter: Boolean, bytes: Option[Long] = None)

  // A staged result keeps every partition of its shuffle, so a write of it is sized by the bytes staged for it.
  private def sized(rows: DataFrame, bytes: Option[Long]): DataFrame =
    bytes.fold(rows)(b => WriteSizing.sized(rows, b, computed = true))

  /** Replaces the stored rows of changed keys: the keys, their new rows, whether one writer suffices for these, whether
    * they include rows of other keys, and a commit of these rows that returns false where it can't stand in for a MERGE.
    */
  type Replace = (DataFrame, DataFrame, Boolean, Boolean, DataFrame => Boolean) => Unit

  /** `added` names the column of `current` that marks the rows of view the added input rows make. */
  private final case class Slice(
      keys: DataFrame,
      current: DataFrame,
      writeFields: Seq[String],
      added: Option[String] = None
  )

  /** Rows inserted into `leaf`, the only read of the input `name`, which nothing removed a row from. */
  private final case class Added(leaf: LogicalPlan, name: String, rows: LogicalPlan)
  private final case class GuardedRow(guard: Aggregate, values: AttributeMap[Expression]) {
    def constants(terms: Terms): Terms = terms.map(_.transform { case a: Attribute => values(a) })
  }

  /** A ROW_NUMBER over one input of which only the first rows are read, in terms of its columns. `by` holds the
    * partition, `shown` the columns read above the first rows and `guards` the filters below the window. `hidden`: the
    * window also orders by terms that `orders` leaves out, so a row can become the first one without a change in it.
    */
  private final case class FirstRows(
      name: String,
      by: Terms,
      orders: Seq[SortOrder],
      shown: Terms,
      guards: Terms,
      hidden: Boolean
  ) {
    def covers(other: FirstRows): Boolean = Seq(by -> other.by, guards -> other.guards).forall { case (a, b) =>
      a.forall(x => b.exists(_.semanticEquals(x)))
    }
    def of(rows: LogicalPlan): LogicalPlan = guards.foldLeft(rows)((in, guard) => Filter(guard, in))
  }

  private final class Planner(
      val spark: SparkSession,
      definition: LogicalPlan,
      val cut: CdfCreateSnapshots.Captured,
      before: CdfCreateSnapshots.Captured,
      feeds: Map[String, DataFrame],
      refreshType: Int,
      rawChanges: Map[String, () => DataFrame] = Map.empty,
      strictLookup: Boolean = false,
      appendWinner: Boolean = false,
      profile: RefreshProfile = RefreshProfile.NoOp,
      joinedOwner: Set[String] = Set.empty,
      dry: Boolean = false,
      equalPayloads: () => Boolean = () => false,
      clustered: Seq[String] = Nil
  ) {
    val kind: String          = WindowPartitionKeys.kind(refreshType)
    private val groupedInput  = refreshType == RefreshTypeCode.GroupRecompute && cut.hasLogicalInputs
    private val sources       = new java.util.IdentityHashMap[LogicalPlan, String]()
    private val reducedGroups = new java.util.IdentityHashMap[LogicalPlan, Aggregate]()
    // Whether STRICT CREATE's check finds the view's rows the same whatever order its operators read tied rows in and
    // whichever of equal values they keep, asked only of a shared lookup whose tied payloads differ in their bits.
    private lazy val keepsEqual = equalPayloads()
    // A REPARTITION, COALESCE or REBALANCE hint only redistributes the rows below it, so the refresh traces and reads
    // the plan without it. An inner join on no condition, as a restored program can spell a cross join, is one. An
    // inner join on no equality between its sides, such as a range, is a filter over their cross join.
    private val query = definition.transformUp {
      case r: RepartitionOperation => r.child
      case r: RebalancePartitions  => r.child
      case j @ Join(_, _, Inner, condition, _) if condition.forall(_ == Literal.TrueLiteral) =>
        j.copy(joinType = Cross, condition = None)
      case j @ Join(l, _, Inner, Some(condition), _)
          if refreshType == RefreshTypeCode.WindowPartition &&
            !UnionRepairKeys.equalities(j, j.right, _ => true).exists { case (a, _, _) =>
              a.references.nonEmpty && a.references.subsetOf(l.outputSet)
            } =>
        Filter(condition, j.copy(joinType = Cross, condition = None))
    }
    private var added: Option[Added] = None
    private val bound =
      cut.bind(spark, query, (leaf, s) => sources.put(leaf, s.name), pinSmallInputs = true).transformUp {
        case a: Aggregate
            if refreshType == RefreshTypeCode.WindowPartition && a.groupingExpressions.nonEmpty && a.child
              .exists(_.isInstanceOf[Window]) =>
          partitionSet(a).fold[LogicalPlan](a) { reduced =>
            reducedGroups.put(reduced, a)
            reduced
          }
        case f @ Filter(rank, j @ Join(l, _, LeftOuter, _, _))
            if !reducedGroups.isEmpty && WindowRankOne.oneRankAttribute(rank).exists(l.outputSet.contains) =>
          rankBelowTotal(rank, j).getOrElse(f)
        case j @ Join(_, r, LeftAnti | LeftSemi, Some(on), _)
            if refreshType == RefreshTypeCode.WindowPartition && rowLocalPrefix(r) =>
          val membership =
            if (safeProbe(on) && safeOwnerInput(r) && r.exists(_.isInstanceOf[Join])) {
              val refs = on.references.intersect(r.outputSet)
              // A lookup-only commit must still reach the existing change proof.
              membershipPrefix(r, refs)
                .filter(q => !changedInput(r) || changedInput(j.left) || changedInput(q))
                .fold(j)(q => j.copy(right = q))
            } else j
          partitionMembership(membership, on).getOrElse(membership)
        // Keep the owner side of a grid on the left, and a parameter on the right: one row, such as the bounds of a
        // calendar, or rows without windows, which the trace compares whole even when they change. Attribute
        // identities and output order still match the original projection.
        case j @ Join(l, r, Inner | Cross, condition, _)
            if condition.forall(_ == Literal.TrueLiteral) && (r.exists(_.isInstanceOf[Window]) &&
              !l.exists(_.isInstanceOf[Window]) && (!changedInput(l) || !CalendarDomain.singleton(r)) ||
              CalendarDomain.singleton(l) && !CalendarDomain.singleton(r)) =>
          Project(j.output, j.copy(left = r, right = l, joinType = Cross, condition = None))
      }

    // Spark can pass the same rank attribute through a projection twice.
    // Refuse conflicting definitions, including aliases to computed terms.
    private def renamedInputs(p: Project, cols: Seq[Attribute]): Option[Seq[Attribute]] = {
      val fields = cols.flatMap { c =>
        val defs = p.projectList.filter(_.exprId == c.exprId)
        if (defs.nonEmpty && defs.tail.forall(_.semanticEquals(defs.head))) WindowRankOne.atWindow(c, List(p))
        else None
      }
      if (fields.size == cols.size) Some(fields) else None
    }

    // The rank must be filtered to one before any other operation can
    // observe the rows. Follow only direct renames to that filter.
    private def rankFields(plan: LogicalPlan, output: Seq[Attribute])(
        simplify: (Window, Seq[Attribute], Seq[Attribute]) => Option[LogicalPlan]
    ): Option[LogicalPlan] = {
      def first(n: LogicalPlan, columns: Seq[Attribute], winner: Option[Attribute]): Option[LogicalPlan] = n match {
        case _ if sources.containsKey(n) || !stableInput(n) => None
        case s: SubqueryAlias                               => first(s.child, columns, winner)
        case p: Project =>
          renamedInputs(p, columns ++ winner.toSeq).flatMap { names =>
            first(p.child, names.take(columns.size), names.drop(columns.size).headOption).map { r =>
              Project(
                r.output.zip(columns).map { case (f, c) =>
                  Alias(f, c.name)(exprId = c.exprId, qualifier = c.qualifier)
                },
                r
              )
            }
          }
        case f: Filter if winner.isEmpty =>
          WindowRankOne.oneRankAttribute(f.condition).flatMap(r => first(f.child, columns, Some(r)))
        case w: Window
            if winner.nonEmpty && w.windowExpressions.size == 1 &&
              w.partitionSpec.nonEmpty && w.partitionSpec.forall(_.isInstanceOf[Attribute]) && w.orderSpec
                .forall(o => safeProbe(o.child)) =>
          val keys = w.partitionSpec.map(_.asInstanceOf[Attribute]).distinct
          val number = w.windowExpressions.head match {
            case a @ Alias(WindowExpression(_: RowNumber, _), _) => winner.exists(_.semanticEquals(a.toAttribute))
            case _                                               => false
          }
          if (number && keys.forall(t => CdfNetChangeGrouping.lossless(t.dataType))) simplify(w, keys, columns)
          else None
        case _ => None
      }
      first(plan, output, None)
    }

    // An unchanged lookup projecting only its partition keys and the
    // integer used to choose the first row needs no peer payload. MAX/MIN
    // ignore NULLs and return NULL for an all-NULL group, like NULLS LAST.
    private def rankLookup(plan: LogicalPlan): Option[LogicalPlan] = {
      if (changedInput(plan) || !plan.exists(_.isInstanceOf[Window])) return None
      rankFields(plan, plan.output) { (w, keys, columns) =>
        w.orderSpec match {
          case Seq(SortOrder(v: Attribute, direction, NullsLast, _))
              if (v.dataType == IntegerType || v.dataType == LongType) && sourceRows(w.child, keys :+ v) &&
                !keys.exists(_.semanticEquals(v)) && columns.exists(_.semanticEquals(v)) &&
                columns.forall(a => a.semanticEquals(v) || keys.exists(_.semanticEquals(a))) =>
            val extreme =
              if (direction == Descending) Max(v).toAggregateExpression() else Min(v).toAggregateExpression()
            val fields = columns.map { a =>
              if (a.semanticEquals(v)) Alias(extreme, a.name)(exprId = a.exprId, qualifier = a.qualifier)
              else a
            }
            Some(Aggregate(keys, fields, w.child))
          case _ => None
        }
      }
    }

    // Native DISTINCT over UNION is also emitted as GROUP BY all
    // columns. Only a set of keys is observed by the two probes below.
    private def deduplication(a: Aggregate): Boolean =
      a.groupingExpressions.nonEmpty && a.groupingExpressions.forall(_.isInstanceOf[Attribute]) &&
        a.aggregateExpressions.forall {
          case c: Attribute =>
            a.groupingExpressions.exists(_.semanticEquals(c)) && CdfNetChangeGrouping.lossless(c.dataType)
          case _ => false
        }

    // A group reading only the partition columns gets exactly one row
    // per complete partition after ROW_NUMBER = 1. Its choice of peer,
    // the peer's payload and the ordering do not enter the group.
    private def partitionSet(a: Aggregate): Option[LogicalPlan] = {
      def first(n: LogicalPlan, columns: Seq[Attribute]): Option[LogicalPlan] =
        rankFields(n, columns) { (w, keys, cols) =>
          if (cols.forall(t => keys.exists(_.semanticEquals(t)))) Some(Project(cols, Distinct(members(w.child, keys))))
          else None
        }

      // A shared rank may be staged for the tie check before Catalyst can
      // prune a SELECT *. Keep every field used for membership, including
      // exclusions, predicates and ordering. Never cross a set operation.
      def memberInput(n: LogicalPlan, needed: AttributeSet): Option[LogicalPlan] = {
        if (sources.containsKey(n) || !needed.subsetOf(n.outputSet) || !stableInput(n)) return None
        n match {
          case a: SubqueryAlias => memberInput(a.child, needed).map(c => a.copy(child = c))
          case f: Filter        => memberInput(f.child, needed ++ f.references).map(c => f.copy(child = c))
          case j @ Join(l, _, LeftAnti | LeftSemi, _, _) =>
            memberInput(l, needed ++ j.references.intersect(l.outputSet)).map(c => j.copy(left = c))
          case p: Project =>
            // Spark can pass the same rank through a projection twice.
            val keep = p.projectList.filter(e => needed.contains(e.toAttribute)).distinct
            if (keep.map(_.exprId).distinct.size != keep.size) return None
            val refs = AttributeSet(keep.flatMap(_.references))
            memberInput(p.child, refs).map(c => p.copy(projectList = keep, child = c))
          case w: Window if w.windowExpressions.exists(_.exists(_.isInstanceOf[RowNumber])) =>
            val refs = needed ++ w.references
            val cols = w.child.output.filter(refs.contains)
            if (cols.isEmpty || cols.size == w.child.output.size) return None
            val child = w.child match {
              case p: Project if !sources.containsKey(p) && stableInput(p) && p.outputSet.size == p.output.size =>
                p.copy(projectList = p.projectList.filter(e => refs.contains(e.toAttribute)))
              case _ => Project(cols, w.child)
            }
            profile.appendStep("window_member_columns_pruned", s"kept=${cols.size};total=${w.child.output.size}", 0L)
            Some(w.copy(child = child))
          case _ => None
        }
      }

      // Only membership matters below the final DISTINCT. Omit a lower
      // deduplication if its output is used solely through its own keys.
      def members(n: LogicalPlan, cols: Seq[Attribute]): LogicalPlan = {
        def hold = Project(cols, memberInput(n, AttributeSet(cols)).getOrElse(n))
        if (sources.containsKey(n) || !stableInput(n)) hold
        else
          n match {
            case p: Project =>
              renamedInputs(p, cols)
                .map { keys =>
                  val bindings = cols.map(c => p.projectList.find(_.exprId == c.exprId).get)
                  Project(bindings, members(p.child, keys.distinct))
                }
                .getOrElse(hold)
            case s: SubqueryAlias                 => members(s.child, cols)
            case Distinct(child)                  => members(child, cols)
            case a: Aggregate if deduplication(a) => members(a.child, cols)
            case u: Union if !u.byName && !u.allowMissingCol && u.outputSet.size == u.output.size =>
              val ix = cols.map(c => u.output.indexWhere(_.exprId == c.exprId))
              if (ix.contains(-1)) hold else u.withNewChildren(u.children.map(c => members(c, ix.map(c.output))))
            case f: Filter => first(f, cols).getOrElse(hold)
            case Join(l, r, LeftOuter, Some(on), _)
                if cols.forall(l.outputSet.contains) && directLookup(r) && safeProbe(on) =>
              members(l, cols)
            case _ => hold
          }
      }
      val observed = a.references.toSeq
      if (observed.isEmpty) None
      else
        first(a.child, observed)
          // The entire set still needs a changed path, but that path can
          // be in another arm of the union.
          .filter(g => !changedInput(a.child) || changedInput(g))
          .map(g => a.copy(child = g))
    }

    // The right side of a membership check exposes no payload. If an
    // inner join of two rank-one inputs reads only partition columns, it
    // asks whether the two partitions exist. Keep both inputs and the
    // exact condition, but avoid the ranks and their duplicate product.
    private def joinedRankKeys(j: Join, needed: AttributeSet): Option[LogicalPlan] = {
      def raw(plan: LogicalPlan, columns: AttributeSet): Option[LogicalPlan] =
        rankFields(plan, columns.toSeq) { (w, keys, refs) =>
          if (refs.nonEmpty && refs.forall(t => keys.exists(_.semanticEquals(t))) && singleSourceInput(w.child))
            Some(Project(refs, w.child))
          else None
        }
      val refs = j.references
      for {
        _     <- j.condition.filter(c => safeProbe(c) && needed.subsetOf(j.left.outputSet))
        left  <- raw(j.left, needed ++ refs.intersect(j.left.outputSet))
        right <- raw(j.right, refs.intersect(j.right.outputSet))
      } yield j.copy(left = left, right = right, joinType = LeftSemi)
    }

    // An existence test needs only the right-hand join columns. A LEFT
    // JOIN on that side can multiply matching rows, but never remove them.
    private def membershipPrefix(
        node: LogicalPlan,
        needed: AttributeSet,
        ranked: Boolean = false
    ): Option[LogicalPlan] = {
      if (sources.containsKey(node) || !needed.subsetOf(node.outputSet) || (ranked && !stableInput(node))) return None
      node match {
        case p: Project if p.outputSet.size == p.output.size =>
          val used = p.projectList.filter(e => needed.contains(e.toAttribute))
          membershipPrefix(p.child, AttributeSet(used.flatMap(_.references)), ranked).map(Project(used, _))
        case d: Distinct if ranked => membershipPrefix(d.child, needed, ranked)
        case a: SubqueryAlias      => membershipPrefix(a.child, needed, ranked)
        case f: Filter => membershipPrefix(f.child, needed ++ f.references, ranked).map(c => f.copy(child = c))
        case j: Join if ranked && j.joinType == Inner => joinedRankKeys(j, needed)
        case Join(l, r, LeftOuter, _, _) if !ranked && needed.subsetOf(l.outputSet) && directLookup(r) => Some(l)
        case _                                                                                         => None
      }
    }

    // A membership test on a partition key admits every candidate or none.
    // Apply it before checking tied winners. A tie in an excluded partition
    // must not prevent the refresh of an owner that probes that partition.
    private def partitionMembership(join: Join, on: Expression): Option[LogicalPlan] = {
      def bind(p: Project, term: Expression): Option[Expression] = {
        val used = term.references.intersect(p.outputSet)
        if (sources.containsKey(p) || used.exists(a => p.output.count(_.exprId == a.exprId) != 1)) None
        else Some(through(term, p.output ++ join.right.output, p.projectList ++ join.right.output))
      }
      def insert(left: LogicalPlan, term: Expression): Option[LogicalPlan] =
        if (safeProbe(term) && left.outputSet.intersect(join.right.outputSet).isEmpty)
          Some(join.copy(left = left, condition = Some(term)))
        else None

      def push(node: LogicalPlan, term: Expression): Option[LogicalPlan] = node match {
        case f: Filter if safeProbe(f.condition) => push(f.child, term).map(c => f.copy(child = c))
        case p: Project                          => bind(p, term).flatMap(push(p.child, _)).map(c => p.copy(child = c))
        case a: SubqueryAlias                    => push(a.child, term).map(c => a.copy(child = c))
        case w: Window
            if w.partitionSpec.nonEmpty && w.windowExpressions.size == 1 &&
              w.windowExpressions.head.exists(_.isInstanceOf[RowNumber]) =>
          val pairs = UnionRepairKeys.equalities(join.copy(left = w, condition = Some(term)), join.right)
          if (
            pairs.isEmpty || pairs.size != splitConjunctivePredicates(term).size ||
            !pairs.forall { case (l, _, _) =>
              l.references.nonEmpty && l.references.subsetOf(w.child.outputSet) &&
              partitionLocal(w, l, expandProject = true)
            }
          ) None
          else {
            // Keep the projection exposing a computed partition expression
            // immediately under the window for subsequent key tracing.
            val input = w.child match {
              case p: Project => bind(p, term).flatMap(insert(p.child, _)).map(c => p.copy(child = c))
              case other      => insert(other, term)
            }
            input.map(c => w.copy(child = c))
          }
        case _ => None
      }
      push(join.left, on)
    }

    private def singleSourceInput(n: LogicalPlan): Boolean = sources.containsKey(n) || (stableInput(n) && (n match {
      case _: Project | _: Filter | _: SubqueryAlias => singleSourceInput(n.children.head)
      case _                                         => false
    }))

    lazy val extrema: Option[WindowExtrema] =
      if (refreshType == RefreshTypeCode.WindowPartition)
        WindowExtrema.lift(spark, bound, singleSourceInput, evaluate = !dry)
      else None

    private lazy val root = extrema.fold(bound)(_.plan)
    private lazy val previous = {
      val byId = mutable.Map.empty[(String, ExprId), LogicalPlan]
      before.bind(spark, query, (leaf, s) => byId(s.name -> leaf.output.head.exprId) = leaf, pinSmallInputs = true)
      byId
    }
    private lazy val executionSession = spark.emptyDataFrame.queryExecution.sparkSession
    private val broadcastBudget       = BroadcastBoundedSides.budget(spark.sessionState.conf)
    // On a single JVM, share one small-file budget across this refresh's local key relations.
    // A non-local exchange retains the existing tiny per-stage reply cap.
    private var localKeyRoom = {
      val cap = math.min(keyBudget(spark.sessionState.conf), broadcastBudget)
      if (!spark.sparkContext.isLocal || cap <= 0L) 0L
      else {
        // Leave headroom for task envelopes, accumulator updates and serialization.
        val resultLimit = spark.sparkContext.getConf.getSizeAsBytes("spark.driver.maxResultSize", "1g")
        if (resultLimit == 0L) cap else math.min(cap, resultLimit / 2L)
      }
    }
    private val cached                  = mutable.ArrayBuffer.empty[RDD[_]]
    private val shared                  = mutable.Map.empty[LogicalPlan, LogicalPlan]
    private def rows(plan: LogicalPlan) = StreamingDatasetAccess.ofRows(spark, filterProbes(plan))

    /** The row count of a staged key set that is too large to broadcast and small enough to filter by. */
    private def filterable(keys: LogicalPlan): Option[Long] =
      if (!spark.sessionState.conf.runtimeFilterBloomFilterEnabled || broadcastable(keys)) None
      else keyCount(keys).filter(n => n > 0L && n <= KeyFilter.MaxKeys)

    /** Drops most rows no key matches ahead of the shuffle that joins an input to a key set too large to broadcast. The
      * join still decides every row, so a false positive only costs its shuffle.
      */
    private def filterProbes(plan: LogicalPlan): LogicalPlan = plan.transformUp {
      case j @ Join(input, keys, LeftSemi, Some(_), _) if !input.isInstanceOf[LogicalRDD] =>
        val pairs = UnionRepairKeys.equalities(j, keys).collect {
          case (term, key, _)
              if term.references.nonEmpty && term.references.subsetOf(input.outputSet) && safeProbe(term) =>
            term -> key
        }
        // The filter is OpenIVM's own expression, built and evaluated in the JVM: a native engine probing a filter
        // the JVM built fails, and a hash it computed could differ. The join reads its keys through the same filter.
        filterable(keys).filter(_ => pairs.nonEmpty).fold[LogicalPlan](j) { count =>
          val unfit =
            if (!pairs.forall { case (term, key) => KeyFilter.matches(term, key) }) Some("types")
            else if (!KeyFilter.keepsValues(input)) Some("values")
            else None
          unfit.fold[LogicalPlan] {
            val held = KeyFilter.of(spark, keys, pairs.map(_._2), count, "window_probe")
            j.copy(
              left = Filter(KeyFilter(held, pairs.map(_._1)), input),
              right = Filter(KeyHeld(held, pairs.map(_._2)), keys)
            )
          } { reason =>
            KeyFilter.skipped("window_probe", reason)
            j
          }
        }
    }

    // An SQL cache still embeds its producer in every physical plan and AQE event.
    // Stage the bounded data once, with its own observable SQL execution. Keep
    // recoverable RDD lineage, but never inline both copies at each lookup fork.
    def stage(
        frame: DataFrame,
        name: String,
        forWrite: Boolean = false,
        forKeys: Boolean = false,
        measure: Boolean = false,
        changedKeys: Boolean = false,
        images: Boolean = false
    ): Staged = {
      // A dry run reads no rows: what it would stage stays an unread relation of the same columns.
      if (dry) return Staged(unread(spark, frame.schema), 1L, singleWriter = false)
      if (writeKeys.nonEmpty && limit.exists(_.exceeded)) throw RepairLimit.Exceeded
      val start     = System.nanoTime()
      val execution = frame.queryExecution
      // The changed keys and the changed images decide which rows the write removes and which it inserts. Where they
      // depend on a floating-point sum they are kept as first computed, so every read returns them or fails. Other
      // staged rows keep their lineage and record whether they may vary (#842).
      val varies = StableGrouping.varies(frame)
      val detach = varies && (changedKeys || images)
      ShuffleSizing.withSized(spark, ShuffleSizing.inputBytes(execution.analyzed)) {
        SQLExecution.withNewExecutionId(execution, Some(name)) {
          val rows = execution.toRdd.map(_.copy()).setName(name)
          val data =
            if (detach) DetachedRows.mark(rows)
            else DetachedRows.staged(rows.persist(StorageLevel.MEMORY_AND_DISK), varies)
          cached += data
          // Staging hides the scan estimates used by CompactCdfWrite. Measure the
          // actual output during the existing count, before any further filtering.
          // A write, or rows that may become one (`measure`), measures all of its bytes on any master, to size its files.
          // A key set measures within its budget on any master, so that a probe can broadcast it (#573).
          val conf  = spark.sessionState.conf
          val small = keyBudget(conf)
          val local = spark.sparkContext.isLocal && conf.numShufflePartitions > 1
          val budget =
            if (forWrite || measure) Long.MaxValue
            else if (forKeys) math.max(small, broadcastBudget)
            else broadcastBudget
          val keep                = (forKeys || changedKeys) && broadcastBudget > 0L
          val (size, bytes, keys) = stagedKeys(data, budget, keep, if (local) localKeyRoom else 0L)
          if (detach) {
            DetachedRows.verify(data)
            profile.appendStep(s"${name}_detached", s"rows=$size", 0L)
          }
          DetachedRows.maybeLose(name, data)
          profile.appendStep(s"${name}_stage", s"rows=$size", (System.nanoTime() - start) / 1000000L)
          val result = StreamingDatasetAccess.fromInternalRows(spark, data, frame.schema)
          val relation =
            if (forKeys && bytes >= small) unmeasuredKeys(result, size)
            else if (size > 0L && keys.size == size && bytes < broadcastBudget && bytes < small) {
              if (local) localKeyRoom = math.max(0L, localKeyRoom - math.max(bytes, size * BytesPerKey))
              val localKeys = LocalRelation(result.queryExecution.analyzed.output, keys)
              localKeys.setTagValue(BroadcastBoundedSides.MeasuredDomain, small)
              StreamingDatasetAccess.ofRows(spark, localKeys)
            } else if (forKeys) measuredKeys(result, size, bytes, small)
            else if (size > 0 && bytes > 0 && bytes < broadcastBudget)
              sized(result, Statistics(sizeInBytes = bytes, rowCount = Some(size)))
            else result
          Staged(relation, size, forWrite && local && bytes < small, Some(bytes).filter(_ => forWrite || measure))
        }
      }
    }

    private def probeKeys(input: LogicalPlan, terms: Terms): LogicalPlan = {
      val projected = project(input, terms)
      if (terms.exists(!_.isInstanceOf[Attribute]) && measuredDomain(input))
        share(projected)
      else projected
    }

    private def share(plan: LogicalPlan): LogicalPlan = {
      // A typed empty domain can stop dependent reads before AQE submits their scans.
      if (plan.maxRows.contains(0L)) return LocalRelation(plan.output)
      val reused = shared.getOrElseUpdate(
        plan.canonicalized, {
          val Staged(frame, size, _, _) = stage(rows(withoutEmptyNets(plan)), s"${kind}_domain", forKeys = true)
          if (size == 0L) LocalRelation(plan.output) else frame.queryExecution.analyzed
        }
      )
      if (reused.maxRows.contains(0L)) return LocalRelation(plan.output)
      require(reused.output.map(_.dataType) == plan.output.map(_.dataType), "Window domain schema changed")
      // Preserve this occurrence's attributes when sharing a repeated branch.
      Project(
        plan.output.zip(reused.output).map { case (original, actual) =>
          Alias(actual, original.name)(
            exprId = original.exprId,
            qualifier = original.qualifier,
            explicitMetadata = Some(original.metadata)
          )
        },
        reused
      )
    }

    // A republished lookup nets to no image, which only its shuffle can tell, and AQE submits the scans of
    // an owner arm together with the keys that would have emptied it. One job finds the nets of a domain that
    // hold a row, so that Catalyst drops an empty one with every read that depends on it before any is submitted.
    private val MaxDomainInputs = 4
    private val netImages       = mutable.Map.empty[Int, Option[Statistics]]
    private def measureNets(
        lookups: Seq[RDD[InternalRow]],
        driving: Option[RDD[(Int, Long, Long, Long)]]
    ): (Long, Long, Long) = {
      val start = System.nanoTime()
      val counts = lookups.map { rdd =>
        val id = rdd.id
        cached += rdd.persist(StorageLevel.MEMORY_AND_DISK)
        rdd.mapPartitions { rows =>
          var (n, size) = (0L, 0L)
          rows.foreach { row =>
            n += 1
            size += row.asInstanceOf[UnsafeRow].getSizeInBytes
          }
          Iterator.single((id, n, size, 0L))
        }
      }
      val measured                = spark.sparkContext.union(driving.toSeq ++ counts).collect().groupBy(_._1)
      val totals                  = measured.getOrElse(-1, Array.empty[(Int, Long, Long, Long)])
      val (count, bytes, removed) = (totals.map(_._2).sum, totals.map(_._3).sum, totals.map(_._4).sum)
      if (lookups.nonEmpty) {
        lookups.foreach { rdd =>
          val parts = measured.getOrElse(rdd.id, Array.empty[(Int, Long, Long, Long)])
          val n     = parts.map(_._2).sum
          netImages(rdd.id) = Some(Statistics(parts.map(_._3).sum, Some(n)))
        }
        val empty = lookups.count(rdd => netImages(rdd.id).exists(_.rowCount.contains(BigInt(0))))
        profile.appendStep(
          s"${kind}_lookup_net_count",
          s"nets=${lookups.size};empty=$empty",
          if (driving.isDefined) 0L else (System.nanoTime() - start) / 1000000L
        )
      }
      (count, bytes, removed)
    }

    private def pendingNets(read: Seq[RDD[InternalRow]]): Seq[RDD[InternalRow]] =
      read.filter(rdd => netImages(rdd.id).isEmpty).map(rdd => rdd.id -> rdd).toMap.values.toSeq

    private def withoutEmptyNets(plan: LogicalPlan): LogicalPlan = {
      val read    = plan.collect { case leaf: LogicalRDD if netImages.contains(leaf.rdd.id) => leaf.rdd }
      val pending = pendingNets(read)
      // If staging only reads the net itself, its own count already prunes an empty domain. There is no
      // independent owner scan for a separate emptiness job to save.
      if (pending.size == 1 && plan.collectLeaves().size == 1) return plan
      pending.grouped(MaxDomainInputs).foreach(group => measureNets(group, None))
      plan.transformDown {
        case leaf: LogicalRDD if netImages.contains(leaf.rdd.id) =>
          val stats = netImages(leaf.rdd.id)
          if (stats.exists(_.rowCount.contains(BigInt(0)))) LocalRelation(leaf.output)
          else leaf.copy()(executionSession, stats, None)
      }
    }

    // Keys that are themselves joined have no size until they run. Count them
    // first, so a small set is broadcast and the input it restricts is not sorted.
    private def counted(d: Domain): Domain =
      if (
        broadcastBudget <= 0L || !d.keys.exists(_.isInstanceOf[Join]) ||
        BroadcastBoundedSides.bound(d.keys).exists(_ <= broadcastBudget)
      ) d
      else d.copy(keys = share(d.keys))

    def release(): Unit = cached.reverseIterator.foreach(_.unpersist())

    // A static calendar or VALUES grid can supply owners without contributing a
    // delta. A changing lookup still has to reach those owners by equality.
    private def fixed(node: LogicalPlan): Boolean = node match {
      case _: LocalRelation | _: OneRowRelation | _: Generate | Join(_, _, Cross, _, _) =>
        !node.isStreaming && FullSourceSnapshot.isConstant(node) &&
        !node.exists(n => n.isInstanceOf[Window] || !n.expressions.forall(AppendOnlyProjection.rowLocal))
      case _ => false
    }

    // Row-local projections, aliases and filters over a fixed relation, as a restored program spells a UNION ALL's
    // constant member: their rows never change, so any of their columns can stand for an owner.
    private def constantRows(node: LogicalPlan): Boolean = node match {
      case _: Project | _: SubqueryAlias | _: Filter =>
        node.collectLeaves().forall(fixed) && !node.isStreaming && FullSourceSnapshot.isConstant(node) &&
        !node.exists(n => n.isInstanceOf[Window] || !n.expressions.forall(AppendOnlyProjection.rowLocal))
      case _ => false
    }

    // A row of constants that a filter on an aggregate over all rows lets through, such as a default member added only
    // while COUNT(*) of the rows with its key is 0: that aggregate, and the constant each column of the row holds. The
    // aggregate yields one row, so the member is at most one row, and its owner is always the same constant key.
    private def guardedRow(p: Project): Option[GuardedRow] = {
      def trace(n: LogicalPlan, columns: Terms): Option[GuardedRow] = n match {
        case _ if sources.containsKey(n)  => None
        case q: Project                   => trace(q.child, through(columns, q.output, q.projectList))
        case _: Filter | _: SubqueryAlias => trace(n.children.head, columns)
        case a: Aggregate if a.groupingExpressions.isEmpty =>
          val values = through(columns, a.output, a.aggregateExpressions)
          if (values.forall(v => v.foldable && v.deterministic && safeProbe(v)))
            Some(GuardedRow(a, AttributeMap(p.output.zip(values))))
          else None
        case _ => None
      }
      trace(p, p.output)
    }

    private lazy val memberGuards = {
      val found = new java.util.IdentityHashMap[Aggregate, java.lang.Boolean]()
      root.foreach {
        case p: Project => guardedRow(p).foreach(row => found.put(row.guard, java.lang.Boolean.TRUE))
        case _          => ()
      }
      found
    }

    private val required  = new java.util.IdentityHashMap[LogicalPlan, AttributeSet]()
    private val firstOnly = new java.util.IdentityHashMap[Window, java.lang.Boolean]()
    // The aggregate values each owner discovery in progress reads (see lookupOwners). An aggregate that isn't listed
    // is checked whole.
    private val discovering = new java.util.IdentityHashMap[Aggregate, AttributeSet]()

    private def calendar(node: LogicalPlan): Boolean = node match {
      case a: SubqueryAlias => calendar(a.child)
      case p: Project       => calendar(p.child)
      case g: Generate      => CalendarDomain.singleton(g.child)
      case _                => false
    }

    // A changed point in a DISTINCT series affects the groups whose ranges contain
    // it. Keep arbitrary non-equijoins out of the window and outer-join proofs.
    private def groupedRange(j: Join): Boolean = {
      def series(n: LogicalPlan): Boolean = n match {
        case a: SubqueryAlias => series(a.child)
        case Project(Seq(Alias(a: Attribute, _)), c) if c.output.size == 1 && a.semanticEquals(c.output.head) =>
          series(c)
        case d: Distinct => d.output.size == 1 && sourceRows(d.child, d.output)
        case _           => false
      }
      def bounds(a: Expression, b: Expression): Boolean =
        a.isInstanceOf[Attribute] && a.references.subsetOf(j.left.outputSet) &&
          b.semanticEquals(j.right.output.head)
      refreshType == RefreshTypeCode.GroupRecompute && j.joinType == Inner &&
      series(j.right) && j.condition.exists(c =>
        splitConjunctivePredicates(c).forall {
          case e @ (_: LessThan | _: LessThanOrEqual | _: GreaterThan | _: GreaterThanOrEqual) =>
            val a = e.children.head
            val b = e.children.last
            bounds(a, b) || bounds(b, a)
          case _ => false
        }
      )
    }

    private def validate(
        node: LogicalPlan,
        needed: AttributeSet,
        first: AttributeSet = AttributeSet.empty,
        observed: Option[AttributeSet] = None
    ): Unit = if (!sources.containsKey(node) && !fixed(node)) {
      if (!stableInput(node)) throw new Unproven(unstable(node))
      node match {
        case _: Project | _: SubqueryAlias | _: Filter | _: Distinct | _: Sort => ()
        case u: Union if !u.byName && !u.allowMissingCol                       => ()
        case a: Aggregate if a.groupingExpressions.nonEmpty                    => ()
        case a: Aggregate if !a.child.exists(_.isInstanceOf[Window]) && a.aggregateExpressions.forall {
              case Alias(AggregateExpression(_: Min | _: Max, Complete, _, None, _), _) => true
              case _                                                                    => false
            } =>
          ()
        case a: Aggregate if memberGuards.containsKey(a) => ()
        case g: Generate if !g.outer && g.generator.isInstanceOf[Explode] =>
          if (calendar(g)) prove(needed.subsetOf(AttributeSet(g.generatorOutput)), "Unexposed calendar boundary")
        case g: Generate
            if !g.outer && (g.generator.isInstanceOf[Stack] || g.generator.isInstanceOf[PosExplode]) &&
              !calendar(g) =>
          ()
        // The trace compares a cross join's parameter side whole: one row, or rows without windows, changed or not.
        case j @ Join(_, r, Cross, None, _) if CalendarDomain.singleton(r) || !r.exists(_.isInstanceOf[Window]) =>
          required.put(j, Option(required.get(j)).getOrElse(AttributeSet.empty) ++ needed)
        case w: Window if w.partitionSpec.nonEmpty =>
          val one = w.windowExpressions match {
            case Seq(a @ Alias(WindowExpression(_: RowNumber, _), _)) => first.contains(a.toAttribute)
            case _                                                    => false
          }
          firstOnly.put(w, one && firstOnly.get(w) != java.lang.Boolean.FALSE)
          required.put(
            w,
            Option(required.get(w)).getOrElse(AttributeSet.empty) ++ observed.getOrElse(w.child.outputSet)
          )
        case j: Join if groupedRange(j) => ()
        // A LEFT JOIN on no equality between its sides, such as a prefix match. The trace replays each side's changed
        // rows, by the columns the condition reads, against the other side whole, so neither side may rank rows.
        case j @ Join(l, r, LeftOuter, Some(on), _)
            if refreshType == RefreshTypeCode.WindowPartition && !anchored(j) && !j.exists(_.isInstanceOf[Window]) &&
              Seq(l, r).forall { side =>
                val compared = side.output.filter(on.references.contains)
                compared.nonEmpty && compared.forall(a => CdfNetChangeGrouping.lossless(a.dataType))
              } =>
          ()
        case j @ Join(_, _, Inner | LeftOuter | FullOuter | LeftAnti | LeftSemi | _: ExistenceJoin, _, _) => link(j)
        case _ => throw new Unproven(s"Unsupported window input: ${node.nodeName}")
      }
      node.children.foreach { child =>
        val used = node match {
          // A projection reads only what its needed columns are computed from.
          case p: Project =>
            AttributeSet(p.projectList.filter(e => needed.contains(e.toAttribute)).flatMap(_.references))
          case _: Aggregate                           => node.references
          case _: Filter | _: SubqueryAlias | _: Sort => needed ++ node.references
          case _                                      => child.outputSet
        }
        def rankOnes(e: Expression) =
          AttributeSet(splitConjunctivePredicates(e).flatMap(WindowRankOne.oneRankAttribute))
        // A semi or anti join filters its left rows without projecting the right.
        def membershipLeft(j: Join): Boolean =
          (child eq j.left) && (j.joinType == LeftAnti || j.joinType == LeftSemi)
        val ranks = node match {
          case f: Filter  => first ++ rankOnes(f.condition)
          case p: Project => AttributeSet(first.toSeq.flatMap(WindowRankOne.atWindow(_, List(p))))
          case _: SubqueryAlias | _: Sort | _: Distinct => first
          case j: Join if membershipLeft(j)             => first
          case j: Join if j.joinType == Inner || ((child eq j.right) && j.joinType != FullOuter) =>
            j.condition.map(rankOnes).getOrElse(AttributeSet.empty)
          case _ => AttributeSet.empty
        }
        // A projection or group can discard the only difference between tied
        // winners. Include predicate columns and stop at multiplicity boundaries.
        val reads = node match {
          case a: Aggregate => Some(a.references)
          case p: Project =>
            val fields = observed.getOrElse(p.outputSet)
            Some(AttributeSet(p.projectList.filter(e => fields.contains(e.toAttribute)).flatMap(_.references)))
          case _: Filter | _: Sort | _: SubqueryAlias => observed.map(_ ++ node.references)
          case j: Join if membershipLeft(j)           => observed.map(_ ++ j.references.intersect(child.outputSet))
          case _                                      => None
        }
        validate(child, used.intersect(child.outputSet), ranks.intersect(child.outputSet), reads)
      }
    }

    // During key discovery each first-place peer must survive a subsequent
    // rn=1 filter. Only the real output needs the original ROW_NUMBER.
    private def rankedPeers(w: Window, input: LogicalPlan, allWinners: Boolean): LogicalPlan = {
      val ranked = w.copy(child = input)
      w.windowExpressions match {
        case Seq(a @ Alias(e @ WindowExpression(_: RowNumber, _), _)) if firstOnly.get(w) == java.lang.Boolean.TRUE =>
          val peer = Alias(e.copy(windowFunction = DenseRank(w.orderSpec.map(_.child))), "openivm_peer_rank")()
          val both = ranked.copy(windowExpressions = w.windowExpressions :+ peer)
          val output =
            if (allWinners) input.output :+ Alias(peer.toAttribute, a.name)(exprId = a.exprId, qualifier = a.qualifier)
            else ranked.output
          Project(output, Filter(EqualTo(peer.toAttribute, Literal(1)), both))
        case _ => ranked
      }
    }

    // Row-local lookups use Spark equality for membership, not for reconstructing values.
    // A probe for either zero must reach both signs; the original rows supply the payload.
    private lazy val projectionLookup = refreshType == RefreshTypeCode.SimpleProjection &&
      ChangePropagationFactory.forSession(spark).mode == ChangeFeedMode.Cdf && rowLocalPrefix(root)
    private def probeType(t: DataType): Boolean =
      t match {
        case FloatType | DoubleType => projectionLookup
        case _                      => CdfNetChangeGrouping.lossless(t)
      }

    private def link(j: Join): Link = joinLink(j, probeType)

    // Whether a join holds an equality between its sides that the trace can probe, as `link` requires.
    private def anchored(j: Join): Boolean =
      UnionRepairKeys.equalities(j, j.right, probeType).exists { case (a, _, _) =>
        a.references.nonEmpty && a.references.subsetOf(j.left.outputSet)
      }

    private def probe(
        terms: Terms,
        keys: LogicalPlan,
        nonNull: Set[Int] = Set.empty,
        sharedLookup: Boolean = false
    ): Domain = Domain(terms, keys, nonNull, sharedLookup, supported = probeType)

    private def grouped(a: Aggregate, terms: Terms): Terms =
      terms.map(through(_, a.output, a.aggregateExpressions))

    // Keep the rank partition on the fact side of a chain of lookups.
    private lazy val rankedPath = refreshType == RefreshTypeCode.WindowPartition && root.exists {
      case Join(l, r, Inner, _, _) => l.exists(_.isInstanceOf[Window]) && directLookup(r)
      case _                       => false
    }

    // A union of paths can publish both endpoints, but its root bounds every path.
    private lazy val joinedPaths = refreshType == RefreshTypeCode.WindowPartition && root.exists {
      case u: Union => u.exists { case Join(_, _, Inner, _, _) => true; case _ => false }
      case _        => false
    }

    // A DISTINCT projection can include a backing COUNT(1). A
    // group field inherited from the preserved input bounds the entire row,
    // even when a changed lookup changes many of its other output columns.
    private lazy val rankedProjection = root match {
      case a: Aggregate
          if refreshType == RefreshTypeCode.WindowPartition &&
            a.child.exists(_.isInstanceOf[Window]) && a.child.exists(_.isInstanceOf[Join]) =>
        a.aggregateExpressions.forall {
          // The compiler also counts rows carrying a negative zero in each
          // floating grouping field. Keep these counts in the replay, but
          // identify each group by the same inherited owner as COUNT(*).
          case Alias(AggregateExpression(Count(Seq(value)), Complete, false, None, _), _) =>
            AppendOnlyProjection.rowLocal(value)
          case e => !e.exists(_.isInstanceOf[AggregateExpression])
        }
      case _ => false
    }
    private lazy val nonNull = root.children.head.constraints.collect { case IsNotNull(t: Attribute) => t.exprId }.toSet

    // Simplify only the probes. The result still uses the original grouping
    // and projection, including any COALESCE on a genuinely nullable column.
    private def ownerTerm(a: Aggregate, term: Expression): Expression =
      if ((a ne root) || !rankedProjection) term
      else term.transformUp { case Coalesce((h: Attribute) +: _) if nonNull(h.exprId) => h }

    private def partitionInput(w: Window, key: Expression): Boolean = {
      val parts = w.child match {
        case p: Project => w.partitionSpec.map(through(_, p.output, p.projectList))
        case _          => w.partitionSpec
      }
      safeProbe(key) && key.references == AttributeSet(parts.flatMap(_.references))
    }

    private def owner(
        node: LogicalPlan,
        key: Expression,
        allowPeer: Boolean,
        inherited: Boolean = false,
        labels: Boolean = false
    ): Boolean = {
      if (labels && key.isInstanceOf[Literal]) return true
      if (key.references.isEmpty || !key.references.subsetOf(node.outputSet)) return false
      def below(child: LogicalPlan, term: Expression = key) = owner(child, term, allowPeer, inherited, labels)
      if (sources.containsKey(node) || fixed(node) || constantRows(node)) true
      else
        node match {
          case p: Project =>
            fixed(p.child) || guardedRow(p).nonEmpty || below(p.child, through(key, p.output, p.projectList))
          case g: Generate => below(g.child)
          case a: Aggregate =>
            val term  = through(key, a.output, a.aggregateExpressions)
            val local = term.references.nonEmpty && functionOf(term, a.groupingExpressions)
            local && (!inherited || below(a.child, ownerTerm(a, term)))
          case w: Window =>
            val peer = allowPeer && key.references.subsetOf(w.child.outputSet) && (!inherited || partitionInput(w, key))
            (peer || partitionLocal(w, key, expandProject = true)) && (!inherited || below(w.child))
          case j: Join if groupedRange(j)         => below(j.left)
          case j: Join if j.joinType == FullOuter => link(j).coalesced(key).nonEmpty
          case j: Join =>
            below(j.left) || (j.joinType == Inner && !(inherited && (joinedPaths || rankedPath)) && below(j.right))
          case u: Union => u.children.forall(c => below(c, through(key, u.output, c.output)))
          case _: Filter | _: SubqueryAlias | _: Distinct | _: Sort => below(node.children.head)
          case _                                                    => false
        }
    }

    private def fullKeys(j: Join, terms: Terms): (Terms, Terms) = {
      val pair = link(j)
      terms.map(e => pair.coalesced(e).getOrElse(throw new Unproven("Missing coalesced full join key"))).unzip
    }

    private def snapshot(node: LogicalPlan, old: Boolean): LogicalPlan =
      if (!old) node else node.transformDown { case n if sources.containsKey(n) => input(n, old = true) }

    // A one-row parameter can still vary if an aggregate below it breaks
    // ties differently. Check from the pinned inputs up, even on a quiet feed.
    private def sharedSnapshot(node: LogicalPlan, old: Boolean): LogicalPlan =
      snapshot(node, old).transformUp { case a: Aggregate =>
        a.copy(child = stableAggregates(a.child, a.groupingExpressions, a.aggregateExpressions))
      }

    private def changedInput(node: LogicalPlan): Boolean =
      node.exists(n => sources.containsKey(n) && feed(sources.get(n)).nonEmpty)

    // Columns a preserved row can carry from an absent outer lookup, or compute from one.
    private def absentColumns(node: LogicalPlan): AttributeSet = {
      val inner = node.children.foldLeft(AttributeSet.empty)(_ ++ absentColumns(_))
      val outer = node match {
        case Join(_, r, LeftOuter, _, _)  => r.outputSet
        case Join(l, _, RightOuter, _, _) => l.outputSet
        case Join(l, r, FullOuter, _, _)  => l.outputSet ++ r.outputSet
        case _                            => AttributeSet.empty
      }
      val absent = inner ++ outer
      absent ++ AttributeSet(node.expressions.flatMap(_.collect {
        case a: Alias if a.references.intersect(absent).nonEmpty => a.toAttribute
      }))
    }

    // A rewrite can republish byte-identical lookup rows, for example a dimension numbered
    // by a global ROW_NUMBER. If the lookup's key can be the value an absent outer lookup
    // defaults to, each such image selects every owner without that lookup. Only those
    // feeds keep one image of each row whose count changed, and only when the feed is the
    // Delta change feed itself: a payload named _change_type is never read as its sign.
    // A strict lookup refresh nets every feed that is not ranked. The images hold the columns the
    // view reads, so a row whose other columns changed, such as the latest version of a history that
    // moved on, cancels too and selects no owner. Ranked inputs and every other feed are used unchanged.
    private lazy val ranked: Set[String] =
      root.collect { case w: Window => w.collect { case n if sources.containsKey(n) => sources.get(n) } }.flatten.toSet
    private lazy val defaulted: Set[String] = root
      .collect { case j: Join =>
        val absent = absentColumns(j.left)
        val keyed = UnionRepairKeys.equalities(j, j.right).exists { case (a, _, _) =>
          a.references.nonEmpty && a.references.subsetOf(j.left.outputSet) && a.references.intersect(absent).nonEmpty
        }
        if (keyed) j.right.collect { case n if sources.containsKey(n) => sources.get(n) }
        else Nil
      }
      .flatten
      .toSet
    private val keyFeeds = mutable.Map.empty[String, DataFrame]
    private val netted   = mutable.SortedSet.empty[String]
    private def keyFeed(name: String): Option[DataFrame] = feed(name).map { feed =>
      keyFeeds.getOrElseUpdate(
        name,
        if (strictLookup || (refreshType == RefreshTypeCode.WindowPartition && defaulted(name)))
          netInput(name).fold(feed) { case (changes, schema) =>
            netted += name
            val images = netUnionImages(changes, schema)
            images.queryExecution.analyzed match {
              case leaf: LogicalRDD => netImages(leaf.rdd.id) = None
              case _                => ()
            }
            images
          }
        else feed
      )
    }

    private def netInput(name: String): Option[(DataFrame, StructType)] =
      cut.sources
        .find(_.name == name)
        .map(_.schema)
        .filter(schema =>
          rawChanges.contains(name) && !ranked(name) && !schema.exists(_.name.equalsIgnoreCase("_change_type"))
        )
        .map(rawChanges(name)() -> _)
        .filter { case (changes, schema) =>
          changes.columns.count(_.equalsIgnoreCase("_change_type")) == 1 &&
          schema.fieldNames.forall(changes.columns.contains)
        }

    // Each row of the input that drives a chain of row-local joins makes its own rows of the view, whatever the
    // other rows of that input are. So the rows inserted into it make rows to append, joined to the current lookups,
    // and only a changed lookup can reach the rows the view already holds. An input that also lost a row, or that
    // the query reads twice, keeps its feed among those that select owners.
    private def feed(name: String): Option[DataFrame] = feeds.get(name).filterNot(_ => added.exists(_.name == name))

    private def addedRows(): Option[Added] = {
      def driving(n: LogicalPlan): Option[LogicalPlan] = n match {
        case _ if sources.containsKey(n)               => Some(n)
        case _: Project | _: SubqueryAlias | _: Filter => driving(n.children.head)
        case Join(l, _, LeftOuter | Inner, _, _)       => driving(l)
        case _                                         => None
      }
      for {
        leaf <- if (strictLookup && rowLocalPrefix(root)) driving(root) else None
        name = sources.get(leaf)
        if feeds.contains(name) && root.collect { case n if sources.get(n) == name => n }.size == 1
        (changes, schema) <- netInput(name)
        rows              <- insertedRows(name, changes, schema)
      } yield {
        val delta = rows.queryExecution.analyzed
        val columns = leaf.output.zip(sourceColumns(leaf, delta)).map { case (a, c) =>
          Alias(c, a.name)(exprId = a.exprId, qualifier = a.qualifier, explicitMetadata = Some(a.metadata))
        }
        Added(leaf, name, Project(columns, delta))
      }
    }

    // The rows the feed adds, each as often as it adds it, unless it also removes a row.
    private def insertedRows(name: String, changes: DataFrame, schema: StructType): Option[DataFrame] = {
      val start = System.nanoTime()
      val net   = netRows(signedImages(changes, schema), schema).persist(StorageLevel.MEMORY_AND_DISK)
      cached += net
      netted += name
      // A driving insert probe and the independent lookup domains can share one Spark action.
      // Bound the fan-out; leave further feeds demand-driven, including the usual empty-net pruning.
      val lookups = feeds.keysIterator.filterNot(_ == name).toList.sorted.take(MaxDomainInputs - 1).flatMap { source =>
        keyFeed(source).map(_.queryExecution.analyzed).collect {
          case leaf: LogicalRDD if netImages.get(leaf.rdd.id).contains(None) => leaf.rdd
        }
      }
      val driving = net.mapPartitions { rows =>
        var (n, size, gone) = (0L, 0L, 0L)
        rows.foreach { case (row, weight) =>
          size += math.abs(weight) * row.asInstanceOf[UnsafeRow].getSizeInBytes
          if (weight > 0L) n += weight else gone -= weight
        }
        Iterator.single((-1, n, size, gone))
      }
      val (count, bytes, removed) = measureNets(lookups, Some(driving))
      profile.appendStep(
        s"${kind}_added_input",
        s"rows=$count;removed=$removed;co_staged=${lookups.size}",
        (System.nanoTime() - start) / 1000000L
      )
      def frame(rows: RDD[InternalRow]) = StreamingDatasetAccess.fromInternalRows(spark, rows, schema)
      if (removed == 0L && count == 0L) Some(frame(spark.sparkContext.emptyRDD).limit(0))
      else if (removed == 0L)
        Some(
          sized(
            frame(net.flatMap { case (row, weight) => Iterator.range(0, Math.toIntExact(weight)).map(_ => row) }),
            Statistics(sizeInBytes = BigInt(bytes), rowCount = Some(BigInt(count)))
          )
        )
      else {
        keyFeeds(name) = sized(frame(net.map(_._1)), Statistics(sizeInBytes = BigInt(bytes)))
        None
      }
    }

    private def sourceColumns(node: LogicalPlan, delta: LogicalPlan): Seq[Attribute] = node.output.map { a =>
      val columns = delta.output.filter(b => b.name == a.name && b.dataType == a.dataType)
      require(columns.size == 1, "Signed window input schema changed")
      columns.head
    }

    def lookupNet: Option[String] =
      if (netted.isEmpty) None
      else Some(s"ranked=${ranked.toSeq.sorted.mkString(",")};netted=${netted.mkString(",")}")

    def emptyLookup(keys: DataFrame): Boolean =
      strictLookup && added.isEmpty && keys.queryExecution.analyzed.maxRows.contains(0L) && rowLocalPrefix(root)

    // The restored definition can lower DISTINCT to GROUP BY with a hidden
    // count. Only predicates on grouping values survive that boundary.
    private def sourceRows(node: LogicalPlan, terms: Terms): Boolean =
      sources.containsKey(node) || (node match {
        case p: Project => sourceRows(p.child, terms.map(through(_, p.output, p.projectList)))
        case f: Filter  => sourceRows(f.child, f.condition +: terms)
        case u: Union   => u.children.forall(c => sourceRows(c, terms.map(through(_, u.output, c.output))))
        case _: SubqueryAlias | _: Distinct | _: Sort => sourceRows(node.children.head, terms)
        case a: Aggregate if a.groupingExpressions.nonEmpty =>
          val mapped = grouped(a, terms)
          mapped.forall(functionOf(_, a.groupingExpressions)) && sourceRows(a.child, mapped)
        case _ => false
      })

    // validate checked determinism and equality anchors. Unlike sourceRows this
    // proves we can read a pinned prefix intact, not push filters through it.
    private def rowLocalPrefix(node: LogicalPlan): Boolean =
      sources.containsKey(node) || (node match {
        case Join(l, r, LeftOuter | Inner, _, _) => rowLocalPrefix(l) && rowLocalPrefix(r)
        case _: Project | _: Filter | _: SubqueryAlias | _: Distinct | _: Sort | _: Union =>
          node.children.forall(rowLocalPrefix)
        case _ => false
      })

    // Compare only the singleton parameters actually used, or the dates they
    // generate. A moved lower bound must not invalidate every user of the upper bound.
    private def boundary(node: LogicalPlan, fields: Seq[Attribute]): Option[LogicalPlan] = {
      if (fields.isEmpty || !changedInput(node)) None
      else {
        prove(fields.forall(a => CdfNetChangeGrouping.lossless(a.dataType)), "Unsupported calendar field")
        def image(old: Boolean) = rows(project(sharedSnapshot(node, old), fields))
        val current             = image(old = false)
        Some(
          share(WindowActiveKeys.changedKeys(current, image(old = true), current.columns.toSeq).queryExecution.analyzed)
        )
      }
    }

    // If a shared parameter itself moves, every owner on either side can
    // depend on it. Enumerate their raw keys without running any windows
    // wherever the keys come from one input. Any other owner keys are read
    // from both images of the node, which INCREMENTAL STRICT proved deterministic.
    private def allOwners(node: LogicalPlan, terms: Terms): LogicalPlan = {
      def within(side: LogicalPlan) = terms.forall(_.references.subsetOf(side.outputSet))
      if (sourceRows(node, terms)) Union(Seq(true, false).map(old => project(snapshot(node, old), terms)))
      else
        node match {
          case p: Project                    => allOwners(p.child, terms.map(through(_, p.output, p.projectList)))
          case w: Window if !within(w.child) => images(node, terms)
          case _: SubqueryAlias | _: Filter | _: Sort | _: Distinct | _: Window => allOwners(node.children.head, terms)
          case u: Union if !u.byName && !u.allowMissingCol =>
            Union(u.children.map(c => allOwners(c, terms.map(through(_, u.output, c.output)))))
          case a: Aggregate
              if a.groupingExpressions.nonEmpty && grouped(a, terms).forall(functionOf(_, a.groupingExpressions)) =>
            allOwners(a.child, grouped(a, terms).map(ownerTerm(a, _)))
          case g: Generate if within(g.child) => allOwners(g.child, terms)
          // A joined row holds a row of each side it keeps, and NULL in every column of a side it null-extends.
          case j: Join if within(j.left) =>
            nullExtended(allOwners(j.left, terms), j.left, terms, j.joinType == RightOuter || j.joinType == FullOuter)
          case j: Join if within(j.right) =>
            nullExtended(allOwners(j.right, terms), j.right, terms, j.joinType == LeftOuter || j.joinType == FullOuter)
          case _ => images(node, terms)
        }
    }

    // The owner keys of rows that null-extend `side`, beside those of its own rows.
    private def nullExtended(owners: LogicalPlan, side: LogicalPlan, terms: Terms, extended: Boolean): LogicalPlan =
      if (!extended) owners
      else {
        val nulls = side.output.map(a => Alias(Literal.create(null, a.dataType), a.name)())
        val bound = side.output.map(_.exprId).zip(nulls.map(_.toAttribute)).toMap
        val keys  = terms.map(_.transform { case a: Attribute if bound.contains(a.exprId) => bound(a.exprId) })
        Union(Seq(owners, project(Project(nulls, OneRowRelation()), keys)))
      }

    // The owner keys of both images of `node`, read whole.
    private def images(node: LogicalPlan, terms: Terms): LogicalPlan =
      Union(Seq(true, false).map(old => project(sharedSnapshot(node, old), terms)))

    // Owners that read both sides of a cross join: a changed row on either side pairs with every row on the other.
    // Replay each side's changed rows, in both images, against the other side's rows in the same image, and keep the
    // pairs that a filter above the join admits there.
    private def crossPairs(j: Join, terms: Terms, condition: Option[Expression]): Option[LogicalPlan] = {
      val referenced = AttributeSet(terms.flatMap(_.references))
      def pairs(onLeft: Boolean): Option[LogicalPlan] = {
        val (side, other) = if (onLeft) (j.left, j.right) else (j.right, j.left)
        val parts         = side.output.filter(referenced.contains)
        prove(parts.nonEmpty, "A grid requires a key on the varying side")
        affected(side, parts).map { keys =>
          prove(!other.exists(_.isInstanceOf[Window]), "A grid's parameter side requires no window")
          val domain = Domain(parts, share(keys))
          Union(Seq(true, false).map { old =>
            val rows   = replay(side, domain, old)
            val whole  = sharedSnapshot(other, old)
            val joined = if (onLeft) j.copy(left = rows, right = whole) else j.copy(left = whole, right = rows)
            project(condition.fold[LogicalPlan](joined)(Filter(_, joined)), terms)
          })
        }
      }
      union(pairs(onLeft = true), pairs(onLeft = false))
    }

    // A LEFT JOIN on no equality between its sides keeps each left row with every right row its condition admits, or
    // with NULLs. A changed left row reaches the owners of its own joined rows. A changed right row reaches those of the
    // left rows it matches in either image, which can also gain or lose the row that null-extends them. Replay each
    // side's changed rows, by the columns the condition reads, against the other side whole.
    private def unanchoredLookup(j: Join, terms: Terms): Option[LogicalPlan] = {
      val on                          = j.condition.get
      def compared(side: LogicalPlan) = side.output.filter(on.references.contains)
      val fromLeft = affected(j.left, compared(j.left)).map { keys =>
        val domain = Domain(compared(j.left), share(keys))
        Union(Seq(true, false).map { old =>
          project(j.copy(left = replay(j.left, domain, old), right = sharedSnapshot(j.right, old)), terms)
        })
      }
      val fromRight = affected(j.right, compared(j.right)).map { keys =>
        val domain = Domain(compared(j.right), share(keys))
        val nulls = j.right.output.map(a =>
          Alias(Literal.create(null, a.dataType), a.name)(exprId = a.exprId, qualifier = a.qualifier)
        )
        val ownLeft = terms.forall(_.references.subsetOf(j.left.outputSet))
        Union(Seq(true, false).flatMap { old =>
          val whole    = sharedSnapshot(j.left, old)
          val changed  = replay(j.right, domain, old)
          val extended = Project(j.left.output ++ nulls, Join(whole, changed, LeftSemi, Some(on), JoinHint.NONE))
          val matched  = Join(whole, changed, Inner, Some(on), JoinHint.NONE)
          project(extended, terms) +: (if (ownLeft) Nil else Seq(project(matched, terms)))
        })
      }
      union(fromLeft, fromRight)
    }

    // A replay supplies keys, not rows for publication. A different winner
    // can hide a tuple even if both winners lie inside the same restriction.
    // Only widen a rank through operators where extra rows cannot hide keys.
    private def replay(node: LogicalPlan, d: Domain, old: Boolean, allowPeers: Boolean = false): LogicalPlan =
      read(node, d.copy(sharedLookup = true), old, allowPeers = allowPeers)

    private def rawWinnerInput(child: LogicalPlan, parts: Terms, fields: Terms): Boolean =
      parts.nonEmpty && fields.nonEmpty && singleSourceInput(child) && (parts ++ fields).forall(t =>
        t.references.nonEmpty && safeProbe(t) && CdfNetChangeGrouping.lossless(t.dataType)
      )

    // A former winner is signed away or still present in the new group.
    // Carry both images of changes and use the current group for surviving rows.
    private def winnerCandidates(child: LogicalPlan, parts: Terms, fields: Terms): Option[LogicalPlan] =
      affected(child, parts ++ fields).map { images =>
        val changes = share(images)
        val keys    = Project(changes.output.take(parts.size), changes)
        val owners  = Project(changes.output.drop(parts.size), changes)
        val current = replay(child, Domain(parts, keys), old = false)
        Union(Seq(owners, project(current, fields)))
      }

    // Read a ranked input without its membership joins. Each join must admit
    // or hide a whole partition, so it cannot reorder rows inside one. Row
    // filters stay: a row they reject must not outrank a visible winner.
    private def unhiddenRows(n: LogicalPlan, needed: AttributeSet, parts: Terms): Option[LogicalPlan] =
      if (!needed.subsetOf(n.outputSet)) None
      else if (sources.containsKey(n)) Some(n)
      else if (!stableInput(n)) None
      else
        n match {
          case a: SubqueryAlias => unhiddenRows(a.child, needed, parts)
          case p: Project if parts.forall(_.references.subsetOf(p.outputSet)) =>
            val kept = p.projectList.filter(e => needed.contains(e.toAttribute)).distinct
            val safe = kept.size == needed.size && kept.forall {
              case a: Alias => candidateProbe(a.child, jsonKey = true)
              case e        => safeProbe(e)
            }
            if (!safe) None
            else
              unhiddenRows(
                p.child,
                AttributeSet(kept.flatMap(_.references)),
                parts.map(through(_, p.output, p.projectList))
              ).map(Project(kept, _))
          case f: Filter if safeProbe(f.condition) =>
            unhiddenRows(f.child, needed ++ f.references, parts).map(c => f.copy(child = c))
          case j @ Join(l, r, LeftSemi | LeftAnti, Some(on), _) =>
            val pairs = UnionRepairKeys.equalities(j, r)
            val whole = pairs.nonEmpty && pairs.size == splitConjunctivePredicates(on).size && pairs.forall {
              case (e, _, _) =>
                e.references.nonEmpty && e.references.subsetOf(l.outputSet) && functionOf(e, parts)
            }
            if (whole) unhiddenRows(l, needed, parts) else None
          case _ => None
        }

    // Only the old and new first rows of a partition can move a value read
    // after ROW_NUMBER = 1. If either has a (partition, order, value) tuple in
    // the signed images, the images supply its value. Otherwise it exists at
    // both cuts. Every row left after removing the signed tuples existed at
    // both cuts too, so none of them can sort before it. Keep all ties.
    private def survivingWinners(w: Window, value: Expression, keys: LogicalPlan): Option[LogicalPlan] = {
      val parts = w.partitionSpec
      // A struct(...) sort key, such as an appended struct(*), orders rows as its fields do (#362).
      val ordering = StructSortKeys.fields(w)
      val fields   = (parts ++ ordering.map(_.child)) :+ value
      if (
        ordering.isEmpty || !ordering
          .forall(o => safeProbe(o.child) && CdfNetChangeGrouping.lossless(o.child.dataType))
      ) return None
      val number = w.windowExpressions match {
        case Seq(Alias(e @ WindowExpression(_: RowNumber, _), _)) => e
        case _                                                    => return None
      }
      unhiddenRows(w.child, AttributeSet(fields.flatMap(_.references)), parts).map { input =>
        val current = project(Domain(parts, keys).restrict(input), fields)
        val signed  = affected(input, fields).map(share)
        val rest = signed.fold(current) { images =>
          val same = current.output
            .zip(images.output)
            .map { case (a, b) => EqualNullSafe(a, b): Expression }
            .reduce(And(_, _))
          Join(current, images, LeftAnti, Some(same), JoinHint.NONE)
        }
        val by     = current.output.take(parts.size)
        val orders = ordering.zip(current.output.drop(parts.size)).map { case (o, a) => o.copy(child = a) }
        val rank = Alias(
          number.copy(
            windowFunction = DenseRank(orders.map(_.child)),
            windowSpec = number.windowSpec.copy(partitionSpec = by, orderSpec = orders)
          ),
          "openivm_survivor_rank"
        )()
        val ranked = w.copy(windowExpressions = Seq(rank), partitionSpec = by, orderSpec = orders, child = rest)
        val first  = Project(Seq(current.output.last), Filter(EqualTo(rank.toAttribute, Literal(1)), ranked))
        profile.appendStep("window_surviving_winners", s"signed=${signed.nonEmpty}", 0L)
        signed.fold[LogicalPlan](first)(images => Union(Seq(Project(Seq(images.output.last), images), first)))
      }
    }

    private def rawCandidates(w: Window, terms: Terms): Option[LogicalPlan] = {
      terms match {
        case Seq(t: Attribute)
            if refreshType == RefreshTypeCode.WindowPartition &&
              w.child.outputSet.contains(t) && w.child.outputSet.size == w.child.output.size &&
              partitionInput(w, t) && singleSourceInput(w.child) && w.partitionSpec
                .forall(e => CdfNetChangeGrouping.lossless(e.dataType)) =>
          winnerCandidates(w.child, w.partitionSpec, terms)
        // A semi or anti join can hide the old winner at the new cut.
        // Discover partitions with the membership predicate intact, then
        // take both signed images and the surviving raw candidates without it.
        case Seq(t)
            if refreshType == RefreshTypeCode.WindowPartition && t.references.nonEmpty &&
              safeProbe(t) && CdfNetChangeGrouping.lossless(t.dataType) && w.partitionSpec
                .forall(p => safeProbe(p) && CdfNetChangeGrouping.lossless(p.dataType)) &&
              w.child.exists { case Join(_, _, LeftSemi | LeftAnti, _, _) => true; case _ => false } =>
          val parts  = w.partitionSpec
          val needed = AttributeSet((parts :+ t).flatMap(_.references))
          for {
            input <- candidateRows(w.child, needed, lookups = true).filter(singleSourceInput)
            keys  <- affected(w.child, parts)
          } yield survivingWinners(w, t, keys).getOrElse {
            val current = project(Domain(parts, keys).restrict(input), terms)
            affected(input, terms).fold(current)(signed => Union(Seq(signed, current)))
          }
        // A second window over the same partition can carry the winner's
        // lookup keys. If none reads a window value, discover them directly
        // from the rows before both windows. Replay still computes both.
        case fields if refreshType == RefreshTypeCode.WindowPartition =>
          w.child match {
            case inner: Window
                if inner.partitionSpec.size == w.partitionSpec.size &&
                  inner.partitionSpec.zip(w.partitionSpec).forall { case (x, y) => x.semanticEquals(y) } &&
                  (w.partitionSpec ++ fields).forall(_.references.subsetOf(inner.child.outputSet)) &&
                  rawWinnerInput(inner.child, w.partitionSpec, fields) =>
              winnerCandidates(inner.child, w.partitionSpec, fields)
            case _ => None
          }
        case _ => None
      }
    }

    // A membership test can be skipped during discovery. For an inner
    // join the probe and partition can come from opposite sides. Any matching row must
    // cross the equality edge. Include losing candidates here and apply
    // the complete rank, filters and residual predicates during repair.
    private def joinedCandidates(node: LogicalPlan, d: Domain, to: Terms, old: Boolean): Option[LogicalPlan] = {
      if (refreshType != RefreshTypeCode.WindowPartition) return None
      if (!node.exists(_.isInstanceOf[Window])) {
        val fields = d.terms ++ to
        if (
          !fields.forall(safeProbe) || !node.exists {
            case Join(_, _, LeftSemi | LeftAnti, _, _) => true
            case _                                     => false
          }
        ) return None
        return candidateRows(node, AttributeSet(fields.flatMap(_.references)), lookups = true)
          .filter(rowLocalPrefix)
          .map(c => project(d.copy(beforeRank = true).restrict(snapshot(c, old)), to))
      }
      def candidates(side: LogicalPlan, fields: Terms): Option[LogicalPlan] = {
        val refs = AttributeSet(fields.flatMap(_.references))
        if (refs.isEmpty || !fields.forall(safeProbe)) None
        else candidateRows(side, refs).filter(safeOwnerInput).map(snapshot(_, old))
      }
      def route(n: LogicalPlan, probe: Terms, desired: Terms): Option[LogicalPlan] = n match {
        case p: Project if p.outputSet.size == p.output.size && !sources.containsKey(p) =>
          def bind(t: Expression) = through(t, p.output, p.projectList)
          route(p.child, probe.map(bind), desired.map(bind))
        case a: SubqueryAlias if !sources.containsKey(a) => route(a.child, probe, desired)
        case j: Join if j.joinType == Inner && !groupedRange(j) && !calendar(j.right) =>
          def side(ts: Terms, p: LogicalPlan) =
            ts.exists(_.references.nonEmpty) && ts.forall(_.references.subsetOf(p.outputSet))
          val pair = link(j)
          def cross(from: LogicalPlan, dst: LogicalPlan, fk: Terms, pk: Terms) =
            for {
              origin <- candidates(from, probe ++ fk)
              target <- candidates(dst, desired ++ pk)
            } yield {
              val terms = project(d.copy(terms = probe).restrict(origin), fk)
              val hits  = Domain(pk, terms, pair.ordinary).restrict(target)
              project(hits, desired)
            }
          if (side(probe, j.left) && side(desired, j.right)) cross(j.left, j.right, pair.left, pair.right)
          else if (side(probe, j.right) && side(desired, j.left)) cross(j.right, j.left, pair.right, pair.left)
          else None
        case _ => None
      }
      route(node, d.terms, to)
    }

    // If the partition expression depends only on the stored raw key,
    // e.g. lower(id), derive the partition from that key. The reverse
    // implication need not hold. The original owner filter runs above
    // the window after we replay the complete partition.
    private def derivedPartitions(child: LogicalPlan, by: Terms, probe: Domain): Option[LogicalPlan] =
      (child, probe.terms) match {
        case (p: Project, Seq(t: Attribute))
            if refreshType == RefreshTypeCode.WindowPartition && probe.beforeRank && probe.nonNull.isEmpty && !sources
              .containsKey(p) &&
              p.outputSet.size == p.output.size && p.outputSet.contains(t) &&
              by.forall(_.references.subsetOf(p.outputSet)) =>
          val parts = by.map(through(_, p.output, p.projectList))
          through(t, p.output, p.projectList) match {
            case raw: Attribute
                if parts.forall(e => e.references == AttributeSet(Seq(raw)) && AppendOnlyProjection.rowLocal(e)) =>
              // A key from the other arm of a union may have no source
              // row. Do not evaluate a throwing expression on such a key.
              Some(project(probe.keys, parts.map(e => TryEval(through(e, Seq(raw), probe.keys.output)))))
            case _ => None
          }
        case _ => None
      }

    // A witness may include all tied candidates. The complete group must
    // replay stably: its result can belong to a different, retained owner.
    private def completeGroups(child: LogicalPlan, by: Terms, probe: Domain, old: Boolean): LogicalPlan = {
      val keys = derivedPartitions(child, by, probe).getOrElse {
        val witnesses =
          joinedCandidates(child, probe, by, old).getOrElse(project(replay(child, probe, old, allowPeers = true), by))
        share(witnesses)
      }
      replay(child, Domain(by, keys), old)
    }

    // Only the reverse probe consumes owner existence. Skipping a LEFT suffix
    // must not skip an expression that can fail, even on an unmatched row.
    private def safeOwnerInput(node: LogicalPlan): Boolean =
      sources.containsKey(node) || (node match {
        case _: Project | _: Filter | _: SubqueryAlias | Join(_, _, LeftOuter | Inner, _, _) =>
          node.expressions.forall {
            case a: Alias => safeProbe(a.child)
            case e        => safeProbe(e)
          } && node.children.forall(safeOwnerInput)
        case _ => false
      })

    // A derived lookup can invalidate its own domain while replaying (e.g.
    // a projected constant join key). Keep those proofs on the original path.
    private def directLookup(node: LogicalPlan, filters: Boolean = false, factHash: Boolean = false): Boolean =
      sources.containsKey(node) || (node match {
        case a: SubqueryAlias                               => directLookup(a.child, filters, factHash)
        case f: Filter if filters && safeProbe(f.condition) => directLookup(f.child, filters, factHash)
        case p: Project =>
          p.outputSet.size == p.output.size && p.projectList.forall {
            case _: Attribute | Alias(_: Attribute, _) => true
            // The fact's physical row identity is recomputed from its two images.
            // A lookup still needs an unmodified key for its reverse probe.
            case Alias(hash: Murmur3Hash, _) if factHash => hash.children.forall(_.isInstanceOf[Attribute])
            case _                                       => false
          } && directLookup(p.child, filters, factHash)
        case _ => false
      })

    private def preservedOwners(node: LogicalPlan, d: Domain, terms: Terms): Option[LogicalPlan] = {
      def skip(n: LogicalPlan, probe: Terms, owners: Terms): Option[LogicalPlan] = n match {
        case a: SubqueryAlias => skip(a.child, probe, owners)
        case p: Project if !sources.containsKey(p) && p.outputSet.size == p.output.size =>
          def bind(e: Expression) = through(e, p.output, p.projectList)
          skip(p.child, probe.map(bind), owners.map(bind))
        case Join(left, right, LeftOuter, _, _)
            if directLookup(right) && (owners ++ probe).forall(_.references.subsetOf(left.outputSet)) &&
              owners.exists(_.references.nonEmpty) && probe.exists(_.references.nonEmpty) =>
          Some(lookupOwners(left, d.copy(terms = probe), owners))
        case _ => None
      }
      if (strictLookup && rowLocalPrefix(root) && (terms ++ d.terms).forall(safeProbe) && safeOwnerInput(node))
        skip(node, d.terms, terms)
      else None
    }

    // A reverse lookup needs witnesses, not the winning row. Extra candidates
    // are safe on the preserved side only. A wider nullable input could hide
    // a null-extended row. The real repair still applies every rank and filter.
    private def candidateRows(
        node: LogicalPlan,
        needed: AttributeSet,
        lookups: Boolean = false
    ): Option[LogicalPlan] = {
      if (!needed.subsetOf(node.outputSet)) return None
      if (sources.containsKey(node)) return Some(node)
      def below(child: LogicalPlan, fields: AttributeSet) = candidateRows(child, fields, lookups)
      def select(child: LogicalPlan, columns: Seq[NamedExpression]): Option[LogicalPlan] = {
        val retained = columns.filter(c => needed.contains(c.toAttribute))
        val used     = if (lookups) retained.distinct else retained
        def safe(e: NamedExpression): Boolean = e match {
          case a: Alias => candidateProbe(a.child, jsonKey = true)
          case t        => safeProbe(t)
        }
        if (lookups && (used.size != needed.size || !used.forall(safe))) None
        else below(child, AttributeSet(used.flatMap(_.references))).map(Project(used, _))
      }
      node match {
        // A guarded constant row can exist without any input row to witness it.
        case p: Project if guardedRow(p).nonEmpty             => None
        case p: Project                                       => select(p.child, p.projectList)
        case a: Aggregate if lookups && deduplication(a)      => below(a.child, needed)
        case a: Aggregate if !lookups && sourceKey(a, needed) => select(a.child, a.aggregateExpressions)
        case g: Generate if !lookups && g.generator.isInstanceOf[Explode] =>
          val fromChild = needed.intersect(g.child.outputSet) ++ g.generator.references
          below(g.child, fromChild).map(c => g.copy(child = c, unrequiredChildIndex = Nil))
        case _: SubqueryAlias | _: Distinct | _: Filter | _: Sort | _: Window =>
          below(node.children.head, needed)
        // Extra left witnesses are safe during discovery. The real replay
        // still checks membership before materializing any rows.
        case Join(l, _, LeftSemi | LeftAnti, _, _) if lookups => below(l, needed)
        case j: Join if !lookups && (j.joinType == LeftOuter || j.joinType.isInstanceOf[ExistenceJoin]) =>
          below(j.left, needed)
        case j @ Join(l, r, Inner | LeftOuter, condition, _) if lookups && directLookup(r) =>
          if (j.joinType == LeftOuter && needed.subsetOf(l.outputSet)) below(l, needed)
          // A nullable lookup carried by the rank winner must retain the
          // missing-owner proof. Keep only the winner-independent prefixes here.
          else if (j.joinType == LeftOuter && l.exists(_.isInstanceOf[Window])) None
          else if (condition.forall(safeProbe))
            below(l, (needed ++ j.references).intersect(l.outputSet)).map { input =>
              // A later lookup can read a null-extended value. Restrict by the preserved
              // witnesses' own keys, never by the later change that would hide other matches.
              val lookup =
                if (j.joinType == LeftOuter && broadcastable(input) && anchored(j))
                  witnessLookup(j, input).getOrElse(byStagedKeys(j, input, link(j), r))
                else r
              j.copy(left = input, right = lookup)
            }
          else None
        case u: Union if lookups && !u.byName && !u.allowMissingCol =>
          val positions = u.output.indices.filter(i => needed.contains(u.output(i)))
          val parts = u.children.map { child =>
            val columns = positions.map(child.output)
            below(child, AttributeSet(columns)).map(Project(columns, _))
          }
          if (parts.forall(_.nonEmpty)) Some(u.copy(children = parts.flatten)) else None
        case _ => None
      }
    }

    private def sourceKey(a: Aggregate, needed: AttributeSet): Boolean =
      grouped(a, needed.toSeq).forall(functionOf(_, a.groupingExpressions))

    private def generatedOwners(node: LogicalPlan, terms: Terms): Boolean =
      node.exists(_.isInstanceOf[Generate]) && terms.forall(owner(node, _, allowPeer = false, inherited = true))

    // A window preserves input keys. A nonempty GROUP BY also preserves
    // them as a set if all requested columns come from its grouping tuple.
    // In particular, do not cross a filter on the rank or aggregate value.
    private def unfilteredKeys(node: LogicalPlan): Boolean = sources.containsKey(node) || (node match {
      case _: Window | _: SubqueryAlias | _: Distinct | _: Sort => unfilteredKeys(node.children.head)
      case p: Project => p.projectList.distinct.size == p.outputSet.size && unfilteredKeys(p.child)
      case a: Aggregate =>
        a.groupingExpressions.nonEmpty && a.groupingExpressions.forall(c =>
          CdfNetChangeGrouping.lossless(c.dataType)
        ) &&
        unfilteredKeys(a.child)
      case _ => false
    })

    // The aggregates under `node` that discovery projecting `observed` from it reaches, each with the outputs whose values
    // it reads: each projection, filter, join condition, window, generator and DISTINCT between them passes on only what
    // it reads, and an aggregate reads its grouping inputs and the inputs of its read values. Any other operator keeps
    // every check on the aggregates below it.
    private def readAggregates(node: LogicalPlan, observed: AttributeSet): Seq[(Aggregate, AttributeSet)] = {
      def below(child: LogicalPlan, used: AttributeSet) = readAggregates(child, used.intersect(child.outputSet))
      if (sources.containsKey(node)) Nil
      else
        node match {
          case a: Aggregate =>
            val values =
              a.aggregateExpressions.filter(_.exists(_.isInstanceOf[AggregateExpression])).map(_.toAttribute)
            val read   = observed.intersect(AttributeSet(values))
            val inputs = a.groupingExpressions ++ a.aggregateExpressions.filter(e => read.contains(e.toAttribute))
            (a -> read) +: below(a.child, AttributeSet(inputs.flatMap(_.references)))
          case p: Project =>
            val used = p.projectList.filter(e => observed.contains(e.toAttribute)).flatMap(_.references)
            below(p.child, AttributeSet(used))
          case _: SubqueryAlias | _: Sort          => below(node.children.head, observed)
          case d: Distinct                         => below(d.child, d.child.outputSet)
          case _: Filter | _: Window | _: Generate => below(node.children.head, observed ++ node.references)
          case j: Join =>
            val used = observed ++ j.references
            below(j.left, used) ++ below(j.right, used)
          case u: Union if !u.byName && !u.allowMissingCol =>
            val positions = u.output.indices.filter(i => observed.contains(u.output(i)))
            u.children.flatMap(c => below(c, AttributeSet(positions.map(c.output))))
          case _ => Nil
        }
    }

    private def lookupOwners(node: LogicalPlan, d: Domain, terms: Terms): LogicalPlan = {
      // Discovery only nominates owners, and the scoped read checks every value it publishes. An aggregate value that
      // neither the probe, the owner terms nor anything between them reads can't hide an owner by rounding, so only the
      // values discovery reads are checked, together with those an enclosing discovery reads.
      def exact = {
        val reached = new java.util.IdentityHashMap[Aggregate, AttributeSet]()
        val order   = mutable.ArrayBuffer.empty[Aggregate]
        readAggregates(node, AttributeSet((d.terms ++ terms).flatMap(_.references))).foreach { case (a, values) =>
          if (!reached.containsKey(a)) order += a
          reached.put(a, Option(reached.get(a)).fold(values)(_ ++ values))
        }
        val previous = order.toList.map { a =>
          a -> discovering.put(a, Option(discovering.get(a)).fold(reached.get(a))(_ ++ reached.get(a)))
        }
        try {
          val input =
            if (sourceRows(node, d.terms ++ terms)) read(node, d, old = false)
            else replay(node, d, old = false, allowPeers = true)
          project(input, terms)
        } finally
          previous.foreach { case (a, before) =>
            if (before == null) discovering.remove(a) else discovering.put(a, before)
          }
      }
      val window    = node.exists(_.isInstanceOf[Window])
      val probes    = d.terms ++ terms
      val safe      = probes.forall(safeProbe)
      val generated = generatedOwners(node, terms)
      val lookup = rankedPath || (window && refreshType == RefreshTypeCode.WindowPartition) ||
        (strictLookup && safeOwnerInput(node))
      if (generated || (lookup && safe)) {
        candidateRows(node, AttributeSet(probes.flatMap(_.references)), lookups = !generated) match {
          case Some(candidates) => return project(d.copy(beforeRank = true).restrict(candidates), terms)
          case None             => ()
        }
      }
      // Walk equality edges backwards. A vanished prefix has its own signed image.
      val trace    = joinedPaths && !sources.containsKey(node) && safe
      def fallback = if (window) exact else preservedOwners(node, d, terms).getOrElse(exact)
      node match {
        case p: Project if window || (trace && p.outputSet.size == p.output.size) =>
          def bind(e: Expression) = through(e, p.output, p.projectList)
          if (window || (d.terms ++ terms).forall(e => safeProbe(bind(e))))
            lookupOwners(p.child, d.copy(terms = d.terms.map(bind)), terms.map(bind))
          else fallback
        case _: SubqueryAlias | _: Distinct | _: Sort if window || trace => lookupOwners(node.children.head, d, terms)
        case f: Filter if window || (trace && safeProbe(f.condition))    => lookupOwners(f.child, d, terms)
        // A window preserves every input row. When neither the probe
        // nor the owner reads the window output, the filtered input itself
        // supplies exactly the same witnesses, including losing rows.
        // A probe projected from winners must tolerate those losers.
        case w: Window
            if refreshType == RefreshTypeCode.WindowPartition &&
              probes.forall(_.references.subsetOf(w.child.outputSet)) && sourceRows(w.child, probes) =>
          project(replay(w.child, d.copy(beforeRank = true), old = false, allowPeers = true), terms)
        case w: Window
            if terms.forall(partitionLocal(w, _, expandProject = true)) &&
              (d.terms ++ terms).forall(_.references.subsetOf(w.child.outputSet)) =>
          lookupOwners(w.child, d.copy(beforeRank = true), terms)
        // A LEFT JOIN can multiply witnesses but cannot remove a key
        // projected only from its preserved input. Replay retains the join.
        case j: Join
            if refreshType == RefreshTypeCode.WindowPartition && j.joinType == LeftOuter &&
              j.left.exists(_.isInstanceOf[Window]) && probes.forall(_.references.subsetOf(j.left.outputSet)) =>
          lookupOwners(j.left, d, terms)
        // A later lookup can probe a value on the nullable side. Retain the
        // exact join, including unmatched rows. Only its driving keys can be
        // obtained without building the grouped and windowed payload.
        case j: Join
            if refreshType == RefreshTypeCode.WindowPartition && j.joinType == LeftOuter &&
              j.left.exists(_.isInstanceOf[Window]) && unfilteredKeys(j.left) &&
              terms.forall(_.references.subsetOf(j.left.outputSet)) && j.condition.forall(safeProbe) &&
              unfilteredKeys(j.right) && !j.right.exists {
                case _: Window    => true
                case a: Aggregate => !deduplication(a)
                case _            => false
              } =>
          val used = (AttributeSet(probes.flatMap(_.references)) ++ j.references).intersect(j.left.outputSet)
          if (used.forall(a => CdfNetChangeGrouping.lossless(a.dataType)))
            candidateRows(j.left, used).fold(fallback) { left =>
              project(d.copy(beforeRank = true).restrict(j.copy(left = left)), terms)
            }
          else fallback
        case j: Join
            if trace && !window && j.joinType == Inner &&
              terms.forall(_.references.subsetOf(j.left.outputSet)) &&
              d.terms.forall(_.references.subsetOf(j.right.outputSet)) &&
              j.condition.forall(safeProbe) && sourceRows(j.right, d.terms) =>
          val pair = link(j)
          val keys = share(project(read(j.right, d, old = false), pair.right))
          lookupOwners(j.left, Domain(pair.left, keys, pair.ordinary), terms)
        case _ => fallback
      }
    }

    // For (F JOIN R) LEFT JOIN L1 ... with every lookup rooted in R,
    // find all changed R keys before touching F. Only the probe is moved.
    private def fanIn(node: Join, fields: Terms): Option[LogicalPlan] = {
      if (node.joinType != LeftOuter || !(strictLookup || rankedPath)) return None
      def loop(n: LogicalPlan, outputs: Terms, suffix: List[(Join, Expression)]): Option[LogicalPlan] = n match {
        case a: SubqueryAlias if !sources.containsKey(a) => loop(a.child, outputs, suffix)
        case p: Project if p.outputSet.size == p.output.size && !sources.containsKey(p) =>
          val mapping = AttributeMap(p.output.zip(p.projectList.map { case a: Alias => a.child; case t => t }))
          def bound(e: Expression) = e.transformUp { case a: Attribute if mapping.contains(a) => mapping(a) }
          loop(p.child, outputs.map(bound), suffix.map { case (j, e) => j -> bound(e) })
        case j @ Join(left, r, LeftOuter, Some(on), _) if directLookup(r) && (!rankedPath || exactLookup(j, link(j))) =>
          loop(left, outputs, (j -> on) :: suffix)
        case j @ Join(f, r, Inner, Some(on), _)
            if suffix.nonEmpty && safeProbe(on) && safeOwnerInput(r) &&
              outputs.forall(e => e.references.subsetOf(j.outputSet) && safeProbe(e)) &&
              suffix.forall { case (_, test) => test.references.intersect(f.outputSet).isEmpty && safeProbe(test) } =>
          // Reassociate the lookup predicates only after proving none references the fact.
          val dimension = suffix.foldLeft(r) { case (acc, (other, pred)) =>
            other.copy(left = acc, condition = Some(pred))
          }
          if (!dimension.resolved) None
          else if (outputs.forall(_.references.subsetOf(f.outputSet))) {
            val attached = j.copy(right = dimension)
            union(affected(f, outputs), reverseLookup(attached, link(j), outputs))
          } else if (strictLookup && !changedInput(f) && outputs.forall(_.references.subsetOf(r.outputSet)))
            affected(dimension, outputs)
          else if (strictLookup && directLookup(f, factHash = true) && sourceRows(r, r.output)) {
            val pair       = link(j)
            val need       = AttributeSet((on +: outputs).flatMap(_.references))
            val factFields = f.output.filter(need.contains)
            // A fact preimage covers a removed or moved fact. Only a dimension
            // change needs to fetch its surviving facts, with both registry images.
            val linked = affected(dimension, pair.right).map { changed =>
              project(counted(probe(pair.left, changed, pair.ordinary)).restrict(f), factFields)
            }
            union(affected(f, factFields), linked).map { probes =>
              val held = if (changedInput(r)) share(probes) else probes
              val facts = Project(
                factFields.zip(held.output).map { case (field, value) =>
                  Alias(value, field.name)(exprId = field.exprId)
                },
                held
              )
              def hit(old: Boolean) = project(j.copy(left = facts, right = snapshot(r, old)), outputs)
              if (changedInput(r)) Union(hit(false), hit(true)) else hit(false)
            }
          } else None
        case _ => None
      }
      loop(node, fields, Nil)
    }

    private def unionArms(plan: LogicalPlan): Seq[LogicalPlan] = plan match {
      case u: Union if !u.byName && !u.allowMissingCol => u.children.flatMap(unionArms)
      case other                                       => Seq(other)
    }

    // A UNION arm tagged by a literal can be ruled out of this probe
    // before walking its lookups. Keep the original plan for publication.
    private def matchingArms(node: LogicalPlan, condition: Expression): LogicalPlan = {
      def impossible(n: LogicalPlan, e: Expression): Boolean = {
        if (e.foldable && safeProbe(e))
          scala.util.Try(e.eval() != true).getOrElse(false)
        else if (sources.containsKey(n)) false
        else
          n match {
            case a: SubqueryAlias => impossible(a.child, e)
            case p: Project if p.outputSet.size == p.output.size =>
              impossible(p.child, through(e, p.output, p.projectList))
            case _ => false
          }
      }
      def select(n: LogicalPlan, tests: Terms): Option[LogicalPlan] = n match {
        case _ if sources.containsKey(n) => None
        case a: SubqueryAlias            => select(a.child, tests).map(c => a.copy(child = c))
        case p: Project if p.outputSet.size == p.output.size =>
          select(p.child, tests.map(through(_, p.output, p.projectList))).map(c => p.copy(child = c))
        case u: Union if !u.byName && !u.allowMissingCol && u.outputSet.size == u.output.size =>
          val arms = unionArms(u)
          val kept = arms.filterNot(c => tests.exists(t => impossible(c, through(t, u.output, c.output))))
          if (kept.isEmpty || kept.size == arms.size) None
          else {
            val child = if (kept.size == 1) kept.head else u.copy(children = kept)
            val columns = child.output.zip(u.output).map { case (f, out) =>
              if (f.exprId == out.exprId) f else Alias(f, out.name)(exprId = out.exprId, qualifier = out.qualifier)
            }
            Some(Project(columns, child))
          }
        case _ => None
      }
      val test = splitConjunctivePredicates(condition).collect {
        case p: EqualTo
            if p.references.nonEmpty && p.references.subsetOf(node.outputSet) &&
              (p.left.foldable || p.right.foldable) && safeProbe(p) =>
          p
      }
      if (test.isEmpty) node else select(node, test).getOrElse(node)
    }

    // A SUM computed from its grouping key alone is zero for every
    // nonempty group that takes this branch. Retain SQL UNKNOWN as well
    // as false. Never infer the sign or identity of a floating result.
    private def zeroTotal(input: Expression, key: Attribute, output: Attribute): Option[Expression] = {
      def zero(e: Expression): Boolean = e match {
        case c: Cast                      => (c.dataType == IntegerType || c.dataType == LongType) && zero(c.child)
        case Literal(n: Int, IntegerType) => n == 0
        case Literal(n: Long, LongType)   => n == 0L
        case _                            => false
      }
      input match {
        case CaseWhen(Seq((cond, value)), _)
            if zero(value) && cond.references == AttributeSet(Seq(key)) &&
              safeProbe(cond) && CdfNetChangeGrouping.lossless(key.dataType) =>
          Some(EqualNullSafe(through(cond, Seq(key), Seq(output)), Literal.TrueLiteral))
        case _ => None
      }
    }

    // Some compiled plans attach the total through a lookup on the same
    // ranked input. The identical left row witnesses group existence. With
    // an independent input the last contributing row could disappear.
    private def sharedTotal(j: Join, pair: Link, keys: LogicalPlan): Option[(Expression, Int)] = {
      if (
        reducedGroups.isEmpty || j.joinType != LeftOuter || pair.right.size != 1 || j.right.output.size != 2 ||
        !exactLookup(j, pair)
      ) return None
      def peel(n: LogicalPlan, e: Expression): (LogicalPlan, Expression) = n match {
        case p: Project       => peel(p.child, through(e, p.output, p.projectList))
        case a: SubqueryAlias => peel(a.child, e)
        case f: Filter        => sink(f.condition, f.child, e)
        case _                => (n, e)
      }
      // Inlining a CTE twice can leave plain renames below only one copy of
      // the same filter. A computed projection must still match as a whole.
      def sink(test: Expression, n: LogicalPlan, e: Expression): (LogicalPlan, Expression) = n match {
        case p: Project if p.projectList.forall {
              case _: Attribute | Alias(_: Attribute, _) => true
              case _                                     => false
            } =>
          sink(through(test, p.output, p.projectList), p.child, through(e, p.output, p.projectList))
        case a: SubqueryAlias => sink(test, a.child, e)
        case _                => (Filter(test, n), e)
      }
      val pos = j.right.output.indexWhere(_.semanticEquals(pair.right.head))
      if (pos < 0) return None
      val (lookup, id) = peel(j.right, pair.right.head)
      val agg          = reducedGroups.get(lookup)
      if (agg == null || agg.groupingExpressions.size != 1 || !agg.groupingExpressions.head.semanticEquals(id))
        return None
      val value = peel(j.right, j.right.output(1 - pos))._2
      val total = agg.aggregateExpressions.find(_.toAttribute.semanticEquals(value))
      (id, total) match {
        case (group: Attribute, Some(Alias(AggregateExpression(s: Sum, Complete, false, None, _), _)))
            if s.dataType == LongType =>
          zeroTotal(s.child, group, keys.output.head).flatMap { zero =>
            val (left, lk)  = peel(j.left, pair.left.head)
            val (right, rk) = peel(agg.child, group)
            val ix          = left.output.indexWhere(_.semanticEquals(lk))
            if (ix >= 0 && ix == right.output.indexWhere(_.semanticEquals(rk)) && left.sameResult(right))
              Some(zero -> pos)
            else None
          }
        case _ => None
      }
    }

    // WHERE d.rn = 1 after the lookup reads only the preserved side, so it
    // commutes with the LEFT JOIN. Move it only if that proves a shared total.
    // Other lookups keep their plan, since some probes stop at a rank filter.
    private def rankBelowTotal(rank: Expression, j: Join): Option[LogicalPlan] = {
      val pushed = j.copy(left = Filter(rank, j.left))
      val proof =
        try {
          val pair = link(pushed)
          sharedTotal(pushed, pair, project(pushed.left, pair.left))
        } catch { case _: Unproven => None }
      proof.map { _ =>
        profile.appendStep("window_shared_total_rank", "filter=preserved_input", 0L)
        pushed
      }
    }

    private def readTotals(j: Join, pair: Link, domain: Domain, old: Boolean): LogicalPlan = {
      val keys = domain.keys
      sharedTotal(j, pair, keys) match {
        case Some((zero, pos)) =>
          val nonzero = read(j.right, domain.copy(keys = Filter(Not(zero), keys)), old)
          // One row per key even when several selected owners share it.
          val fields: Terms = j.right.output.indices.map { i =>
            if (i == pos) keys.output.head else Literal(0L)
          }
          val zeros = Distinct(project(Filter(zero, keys), fields))
          Union(Seq(nonzero, zeros))
        case None => read(j.right, domain, old)
      }
    }

    private def reverseLookup(j: Join, pair: Link, terms: Terms): Option[LogicalPlan] = {
      def lookup(n: LogicalPlan, foreign: Terms, indices: Seq[Int]): Option[LogicalPlan] =
        affected(n, indices.map(foreign)).map { input =>
          val keys     = sharedTotal(j, pair, input).fold(input) { case (zero, _) => Filter(Not(zero), input) }
          val ordinary = indices.indices.filter(i => pair.ordinary(indices(i))).toSet
          val keysOnce =
            if (broadcastBudget > 0L && !broadcastable(keys) && keys.exists(_.isInstanceOf[Window])) share(keys)
            else if (
              j.left.exists(_.isInstanceOf[Window]) && keys.exists {
                case _: Join | _: Window | _: Aggregate => true
                case _                                  => false
              }
            ) share(keys)
            else keys
          // A left-only equality can rule out a match here. The left input's
          // own signed rows remain independent of that condition.
          val prefix =
            if (refreshType == RefreshTypeCode.WindowPartition && j.joinType == LeftOuter)
              j.condition.fold(j.left)(matchingArms(j.left, _))
            else j.left
          lookupOwners(prefix, probe(indices.map(pair.left), keysOnce, ordinary), terms)
        }
      // A lookup by (owner, day) can change along either axis. Follow the
      // signed owner keys and the changed calendar days independently; looking
      // up days through the ranked history would rank every owner first.
      def trace(n: LogicalPlan, foreign: Terms): Option[LogicalPlan] = n match {
        case p: Project => trace(p.child, foreign.map(through(_, p.output, p.projectList)))
        case _: SubqueryAlias | _: Filter | _: Distinct | _: Sort                    => trace(n.children.head, foreign)
        case w: Window if foreign.forall(partitionLocal(w, _, expandProject = true)) => trace(w.child, foreign)
        case a: Aggregate if grouped(a, foreign).forall(functionOf(_, a.groupingExpressions)) =>
          trace(a.child, grouped(a, foreign))
        case Join(left, right, Inner, _, _) if calendar(right) =>
          val l = foreign.indices.filter(i =>
            foreign(i).references.nonEmpty && foreign(i).references.subsetOf(left.outputSet)
          )
          val r = foreign.indices.filter(i =>
            foreign(i).references.nonEmpty && foreign(i).references.subsetOf(right.outputSet)
          )
          if (l.nonEmpty && r.nonEmpty) union(lookup(left, foreign, l), lookup(right, foreign, r))
          else lookup(n, foreign, foreign.indices)
        case _ => lookup(n, foreign, foreign.indices)
      }
      // When the lookup carries every owner key, both signed images already
      // identify the groups. Generated rows inherit these keys too. Replaying
      // their parent aggregate here could needlessly evaluate an unordered sum.
      // Owner alignment alone loses the day axis on a ranked interval.
      // Split the two change sets before descending below the calendar join.
      val splitDays = pair.right.size > 1 && j.right.exists {
        case Join(l, r, Inner, _, _) => calendar(r) && l.exists(_.isInstanceOf[Window])
        case _                       => false
      }
      val aligned = terms.map(t => pair.left.indexWhere(_.semanticEquals(t)))
      if (splitDays) trace(j.right, pair.right)
      else if (
        strictLookup && pair.left.size > 1 && aligned.sorted == pair.left.indices &&
        exactLookup(j, pair) && directLookup(j.right) && (pair.left ++ pair.right).forall(_.isInstanceOf[Attribute])
      )
        affected(j.right, aligned.map(pair.right)).map { delta =>
          val valid =
            aligned.indices.filter(i => pair.ordinary(aligned(i))).map(i => IsNotNull(delta.output(i)): Expression)
          valid.reduceOption(And(_, _)).fold(delta)(Filter(_, delta))
        }
      else if (
        aligned.forall(_ >= 0) && (groupedInput || refreshType == RefreshTypeCode.WindowPartition ||
          (refreshType == RefreshTypeCode.GroupRecompute && generatedOwners(j.left, terms)))
      )
        affected(j.right, aligned.map(pair.right))
      else if (
        refreshType == RefreshTypeCode.WindowPartition &&
        pair.right.forall(safeProbe) && terms.forall(t => safeProbe(t) && functionOf(t, pair.left))
      ) {
        // A deterministic spelling of an equality key is the same on both
        // sides of a match. Read that spelling from the changed side too.
        val projected = terms.map(_.transformDown {
          case e if pair.left.exists(_.semanticEquals(e)) => pair.right(pair.left.indexWhere(_.semanticEquals(e)))
        })
        affected(j.right, projected)
      } else if (j.right.exists(_.isInstanceOf[Generate])) trace(j.right, pair.right)
      else lookup(j.right, pair.right, pair.right.indices)
    }

    // For SUM OVER a complete partition, only the changed owners can
    // move inside an all-zero partition. Keep both signed images even
    // there, and include every surviving neighbour everywhere else.
    private def zeroWindow(w: Window, terms: Terms): Option[Expression] =
      (terms, w.partitionSpec, w.windowExpressions, w.child) match {
        case (
              Seq(owner: Attribute),
              Seq(k: Attribute),
              Seq(Alias(WindowExpression(AggregateExpression(s: Sum, Complete, false, None, _), spec), _)),
              p: Project
            )
            if refreshType == RefreshTypeCode.WindowPartition && w.orderSpec.isEmpty && p.outputSet.contains(owner) &&
              spec.frameSpecification == SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing) =>
          through(k, p.output, p.projectList) match {
            case a: Attribute =>
              zeroTotal(through(s.child, p.output, p.projectList), a, k).filter { _ =>
                rankFields(p, Seq(owner, k)) { (input, parts, cols) =>
                  if (cols.forall(t => parts.exists(_.semanticEquals(t))) && sourceRows(input.child, cols)) Some(input)
                  else None
                }.nonEmpty
              }
            case _ => None
          }
        case _ => None
      }

    private def sumKeys(w: Window, terms: Terms): Option[LogicalPlan] = {
      val cols = terms ++ w.partitionSpec
      for {
        excluded   <- zeroWindow(w, terms)
        candidates <- candidateRows(w.child, AttributeSet(cols.flatMap(_.references)), lookups = true)
        signed     <- affected(w.child, cols)
      } yield {
        val changes = share(signed)
        val owners  = Project(changes.output.init, changes)
        val key     = changes.output.last
        val guard   = through(excluded, w.partitionSpec.map(_.asInstanceOf[Attribute]), Seq(key))
        val groups  = Project(Seq(key), Filter(Not(guard), changes))
        val current = Domain(w.partitionSpec, groups).restrict(candidates)
        Union(Seq(owners, project(current, terms)))
      }
    }

    private def inputOf(name: String): LogicalPlan = root.collectFirst { case n if sources.get(n) == name => n }.get

    private def firstRows(w: Window, owners: Terms = Nil): Option[FirstRows] = {
      def atSource(n: LogicalPlan, terms: Terms): (String, Terms) = n match {
        case _ if sources.containsKey(n) =>
          val name = sources.get(n)
          name -> terms.map(through(_, n.output, sourceColumns(n, inputOf(name))))
        case p: Project => atSource(p.child, terms.map(through(_, p.output, p.projectList)))
        case f: Filter  => atSource(f.child, terms :+ f.condition)
        case _          => atSource(n.children.head, terms)
      }
      if (
        dry || refreshType != RefreshTypeCode.WindowPartition || firstOnly.get(w) != java.lang.Boolean.TRUE ||
        !singleSourceInput(w.child)
      ) None
      else {
        val by    = owners ++ w.partitionSpec.filterNot(p => owners.exists(_.semanticEquals(p)))
        val shown = w.child.output.filter(required.get(w).contains)
        // Without the terms that don't compare exactly, such as a last STRUCT(*), more rows tie for the first one.
        val order            = w.orderSpec.takeWhile(o => CdfNetChangeGrouping.lossless(o.child.dataType))
        val fields           = by ++ order.map(_.child) ++ shown
        val (name, terms)    = atSource(w.child, fields)
        val (keys, rest)     = terms.splitAt(by.size)
        val (sorted, reads)  = rest.splitAt(order.size)
        val (values, guards) = reads.splitAt(shown.size)
        val orders           = order.zip(sorted).map { case (o, e) => o.copy(child = e, sameOrderExpressions = Nil) }
        def exact(e: Expression) = CdfNetChangeGrouping.lossless(e.dataType)
        val proven = keys.exists(_.references.nonEmpty) && terms.take(fields.size).forall(exact) &&
          terms.forall(e => safeProbe(e) && e.references.forall(exact))
        if (proven) Some(FirstRows(name, keys, orders, values, guards, hidden = order.size < w.orderSpec.size))
        else None
      }
    }

    // The bytes of the largest input that looks up the first rows of `name`.
    private def searchedBytes(name: String): BigInt = root
      .collect {
        case j: Join if j.right.exists {
              case w: Window => firstRows(w).exists(_.name == name)
              case _         => false
            } =>
          ShuffleSizing.inputBytes(j.left)
      }
      .foldLeft(BigInt(0))(_ max _)

    // The rows of an input in each partition a batch touches, for all rankings over that input: how often it holds
    // each row now, and the net change of the batch. The rankings share this one read of the input. For a single
    // ranking it would be one read more whenever a first row does change, which only a lookup repays: each key it
    // names is searched for in all rows of the input that reads it, the outdated ones too.
    private val held        = AttributeReference("openivm_held", LongType, nullable = false)()
    private val change      = AttributeReference("openivm_change", LongType, nullable = false)()
    private val touchedRows = mutable.Map.empty[String, Option[LogicalPlan]]
    private def touched(name: String): Option[LogicalPlan] = touchedRows.getOrElseUpdate(
      name, {
        import org.apache.spark.sql.functions.{col, lit, sum}
        val input = inputOf(name)
        val ranks = root.collect { case w: Window => w }.flatMap(firstRows(_)).filter(_.name == name)
        val read = AttributeSet(
          ranks.flatMap(r => r.by ++ r.orders ++ r.shown ++ r.guards).flatMap(_.references)
        )
        val columns     = input.output.filter(read.contains)
        lazy val bytes  = ShuffleSizing.inputBytes(input)
        lazy val search = if (bytes > 0) searchedBytes(name) else BigInt(0)
        lazy val lookup = bytes > 0 && search >= (bytes * 4).max(broadcastBudget)
        // Reading both versions costs about as much as reading such changes, however large the searched input is.
        lazy val rewritten = search >= broadcastBudget && bytes > 0 &&
          ShuffleSizing.inputBytes(rawChanges(name)().queryExecution.analyzed) * 2 >= bytes
        // Both versions of the input in place of its changes.
        def versions(reason: String): LogicalPlan = {
          profile.appendStep("window_lookup_versions", s"input=$name;reason=$reason", 0L)
          val now = Seq(held, change).map(c => Alias(Literal(1L), c.name)(exprId = c.exprId))
          val was = columns.map(c => Alias(c, c.name)()) ++
            Seq(held -> 0L, change -> -1L).map { case (c, n) => Alias(Literal(n), c.name)() }
          Union(Seq(Project(columns ++ now, input), Project(was, snapshot(input, old = true))))
        }
        def counted(rows: DataFrame, step: String, forKeys: Boolean = false) = {
          val staged = stage(rows, step, forKeys = forKeys).rows.queryExecution.analyzed
          Project(
            staged.output.zip(columns ++ Seq(held, change)).map { case (a, c) => Alias(a, c.name)(exprId = c.exprId) },
            staged
          )
        }
        if (
          broadcastBudget <= 0L || ranks.isEmpty || !rawChanges.contains(name) || feed(name).isEmpty ||
          input.output.exists(_.name.equalsIgnoreCase("_change_type")) ||
          (ranks.size < 2 && !lookup && !rewritten)
        ) None
        else if (rewritten) Some(versions("mostly_changed"))
        else {
          val fields = columns.map(c => col(DistinctPresence.quote(c.name)))
          val net = rawChanges(name)()
            .groupBy(fields: _*)
            .agg(sum(NetProjection.changeWeight).as(change.name))
            .where(col(change.name) =!= 0 || lit(ranks.exists(_.hidden)))
            .select(fields ++ Seq(lit(0L), col(change.name)): _*)
          val changes = counted(net, "window_input_changes", forKeys = true)
          // The rows of every changed account hold those of every changed (account, household).
          val widest = ranks.foldLeft(Seq.empty[FirstRows]) { (kept, r) =>
            if (kept.exists(_.covers(r))) kept else kept.filterNot(r.covers) :+ r
          }
          // Repeated keys cannot multiply rows in an existence join. Narrower projections of the measured batch
          // share its byte bound and need no separate distinct shuffle or materialization job.
          val bounded = measuredDomain(changes) && BroadcastBoundedSides.bound(changes).exists(_ <= broadcastBudget)
          val domains = widest
            .map { r =>
              val keys   = project(r.of(changes), r.by)
              val direct = bounded && r.by.forall(_.isInstanceOf[Attribute]) && AttributeSet(r.by).size == r.by.size
              Domain(r.by, if (direct) keys else share(Distinct(keys)))
            }
            .filterNot(_.keys.maxRows.contains(0L))
          // Without a broadcast the read would shuffle the whole input once for each partitioning.
          val sizes = domains.map(d => BroadcastBoundedSides.bound(d.keys))
          if (!sizes.forall(_.exists(_ <= broadcastBudget)) && lookup) Some(versions("many_keys"))
          else if (!sizes.forall(_.exists(_ <= broadcastBudget))) {
            profile.appendStep(
              "window_touched_rows_skipped",
              s"key_bytes=${sizes.map(_.fold("unknown")(_.toString)).mkString(",")};broadcast_budget=$broadcastBudget",
              0L
            )
            None
          } else {
            val marks = domains.map(_ => AttributeReference("openivm_touched", BooleanType, nullable = false)())
            val marked = domains.zip(marks).foldLeft(input) { case (rows, (d, mark)) =>
              Join(rows, d.keys, ExistenceJoin(mark), Some(d.condition), JoinHint.NONE)
            }
            val current = marks.reduceOption[Expression](Or(_, _)).map { any =>
              Project(columns ++ Seq(Literal(1L), Literal(0L)).map(Alias(_, "openivm_count")()), Filter(any, marked))
            }
            Some(counted(rows(current.fold[LogicalPlan](changes)(c => Union(Seq(c, changes)))), "window_touched_rows"))
          }
        }
      }
    )

    // Nothing above ROW_NUMBER() = 1 can tell two versions of a partition apart whose first rows show the same values.
    // The previous rows are the current ones less the net change. A partition is unchanged only if every tied first
    // row of both versions shows one and the same tuple, so that the choice between them does not matter either. A
    // change of a hidden order term leaves no net change, so only that tuple can tell there.
    private def movedFirstRows(w: Window, owners: Terms): Option[LogicalPlan] =
      for {
        first  <- firstRows(w, owners)
        counts <- touched(first.name)
      } yield {
        import org.apache.spark.sql.expressions.{Window => Over}
        import org.apache.spark.sql.functions.{coalesce, col, dense_rank, lit, struct, sum, when}
        val fields                       = first.by ++ first.orders.map(_.child) ++ first.shown
        val data                         = rows(project(first.of(counts), fields ++ Seq(held, change)))
        val columns                      = data.columns.toSeq.map(col)
        val (tuple, Seq(present, moved)) = columns.splitAt(fields.size)
        val (by, rest)                   = tuple.splitAt(first.by.size)
        val (sorted, shown)              = rest.splitAt(first.orders.size)
        val orders = sorted.zip(first.orders).map { case (c, o) =>
          (o.direction, o.nullOrdering) match {
            case (Ascending, NullsFirst)  => c.asc_nulls_first
            case (Ascending, _)           => c.asc_nulls_last
            case (Descending, NullsFirst) => c.desc_nulls_first
            case (Descending, _)          => c.desc_nulls_last
          }
        }
        def leads(exists: Column) =
          exists && dense_rank().over(Over.partitionBy(by: _*).orderBy(exists.desc +: orders: _*)) === 1
        val (now, net) = (col("now"), col("net"))
        val (was, is)  = (col("was"), col("is"))
        val value      = when(was || is, col("shown"))
        val changed = data
          .groupBy(tuple: _*)
          .agg(sum(present).as("now"), sum(moved).as("net"))
          .select(
            by ++ Seq(
              now,
              net,
              struct(lit(1) +: shown: _*).as("shown"),
              leads(now > net).as("was"),
              leads(now > 0).as("is")
            ): _*
          )
          .groupBy(by: _*)
          .agg(
            max(net =!= 0).as("touched"),
            (max(was) && max(is) && min(value) === max(value)).as("same"),
            // An added row that the input does not hold: the two reads disagree on its bytes.
            max(now < net).as("unmatched")
          )
          .where((col("touched") || lit(first.hidden)) && (col("unmatched") || !coalesce(col("same"), lit(false))))
          .select(by.take(owners.size): _*)
        share(changed.queryExecution.analyzed)
      }

    /** Every returned key is a candidate, not necessarily a change. A missing old
      * owner in a reverse lookup is covered by the owner's own preimage.
      */
    private def affected(node: LogicalPlan, terms: Terms): Option[LogicalPlan] = {
      def both(
          child: LogicalPlan,
          parts: Terms,
          apply: LogicalPlan => LogicalPlan,
          outputs: Terms = terms,
          rankedProbe: Boolean = false
      ): Option[LogicalPlan] =
        affected(child, parts).map { keys =>
          val domain = Domain(parts, share(keys))
          Union(Seq(true, false).map { old =>
            val routed =
              if (rankedProbe && outputs.forall(_.references.subsetOf(child.outputSet)))
                joinedCandidates(child, domain, outputs, old)
              else None
            routed.getOrElse(project(apply(replay(child, domain, old)), outputs))
          })
        }
      if (fixed(node)) None
      // Every row under this node holds the same constant key, such as a lookup that projects a literal join key, so
      // any change under it can only reach that one key.
      else if (terms.nonEmpty && terms.forall(t => t.references.isEmpty && t.deterministic))
        if (!changedInput(node)) None
        else Some(Project(terms.zipWithIndex.map { case (e, i) => Alias(e, s"openivm_domain_$i")() }, OneRowRelation()))
      else if (sources.containsKey(node)) keyFeed(sources.get(node)).map { feed =>
        val delta = feed.queryExecution.analyzed
        project(delta, terms.map(through(_, node.output, sourceColumns(node, delta))))
      }
      else
        node match {
          // A guarded constant row holds one owner, its constant key, so any change under it can only move that owner.
          case p: Project if guardedRow(p).nonEmpty =>
            if (!changedInput(p)) None
            else {
              val keys = guardedRow(p).get.constants(terms).zipWithIndex.map { case (e, i) =>
                Alias(e, s"openivm_domain_$i")()
              }
              Some(Project(keys, OneRowRelation()))
            }
          case p: Project => affected(p.child, terms.map(through(_, p.output, p.projectList)))
          case f: Filter
              if sourceRows(f, terms) ||
                (refreshType == RefreshTypeCode.SimpleProjection && rowLocalPrefix(f)) =>
            val needed = f.references ++ AttributeSet(terms.flatMap(_.references))
            val attrs  = f.output.filter(needed.contains)
            affected(f.child, attrs).map { images =>
              def bind(e: Expression) = through(e, attrs, images.output)
              project(Filter(bind(f.condition), images), terms.map(bind))
            }
          case Filter(condition, j @ Join(l, r, Cross, None, _))
              if !terms
                .forall(_.references.subsetOf(l.outputSet)) && !terms.forall(_.references.subsetOf(r.outputSet)) =>
            crossPairs(j, terms, Some(condition))
          case f: Filter if refreshType == RefreshTypeCode.WindowPartition =>
            val subset = matchingArms(f.child, f.condition)
            affected(if ((subset ne f.child) && !changedInput(subset)) f.child else subset, terms)
          case _: Filter | _: SubqueryAlias | _: Distinct | _: Sort => affected(node.children.head, terms)
          case g: Generate if calendar(g) =>
            boundary(g, g.generatorOutput).map(keys =>
              project(keys, terms.map(through(_, g.generatorOutput, keys.output)))
            )
          case g: Generate if terms.forall(_.references.subsetOf(g.child.outputSet)) => affected(g.child, terms)
          // EXPLODE is row-local: both change images already witness every affected generated key.
          case g: Generate if g.generator.isInstanceOf[Explode] && directLookup(g.child, filters = true) =>
            val used    = g.generator.references ++ AttributeSet(terms.flatMap(_.references))
            val columns = g.child.output.filter(used.contains)
            affected(g.child, columns).map { images =>
              val child = Project(
                columns.zip(images.output).map { case (original, image) =>
                  Alias(image, original.name)(exprId = original.exprId, qualifier = original.qualifier)
                },
                images
              )
              project(g.copy(child = child, unrequiredChildIndex = Nil), terms)
            }
          // Each generated row comes from one input row. Find the changed input rows by the input columns the key
          // inherits, or else those the generator reads, replay them in both images and generate them again.
          case g: Generate =>
            val child     = g.child.outputSet
            val inherited = terms.flatMap(_.references).collect { case a: Attribute if child.contains(a) => a }.distinct
            val parts =
              if (inherited.nonEmpty) inherited
              else g.generator.references.toSeq.collect { case a: Attribute if child.contains(a) => a }.distinct
            prove(parts.nonEmpty, "A generated window key requires input columns")
            both(g.child, parts, rows => g.copy(child = rows))
          case j @ Join(left, right, Cross, None, _) if terms.forall(_.references.subsetOf(left.outputSet)) =>
            boundary(right, right.output.filter(required.get(j).contains)) match {
              case Some(keys) if !keys.maxRows.contains(0L) => Some(allOwners(left, terms))
              // Rows a parameter adds or drops reach every owner even when no column of it is read above the join,
              // unless it is one row.
              case None if changedInput(right) && !CalendarDomain.singleton(right) => Some(allOwners(left, terms))
              case _ =>
                affected(left, terms).orElse {
                  if (changedInput(right)) Some(project(LocalRelation(left.output), terms)) else None
                }
            }
          // A cross join pairs each row on its right with every row on its left, so any change to the left's rows, even
          // to how many there are, reaches every owner on the right. Only an image of the columns read above the join
          // that nets to no change reaches none.
          case j @ Join(left, right, Cross, None, _) if terms.forall(_.references.subsetOf(right.outputSet)) =>
            prove(!left.exists(_.isInstanceOf[Window]), "A grid's parameter side requires no window")
            val reached = changedInput(left) &&
              boundary(left, left.output.filter(required.get(j).contains)).forall(!_.maxRows.contains(0L))
            if (reached) Some(allOwners(right, terms))
            else
              affected(right, terms).orElse {
                if (changedInput(left)) Some(project(LocalRelation(right.output), terms)) else None
              }
          case j @ Join(_, _, Cross, None, _) => crossPairs(j, terms, None)
          case u: Union =>
            val arms = u.children.flatMap(c => affected(c, terms.map(through(_, u.output, c.output))))
            arms.headOption.map(first => if (arms.size == 1) first else Union(arms))
          // A one-row parameter, such as the latest date of a table, moves as a whole. Its old and new values are the
          // candidates, and an equality lookup takes each to the owners it selects (#410).
          case a: Aggregate if a.groupingExpressions.isEmpty && refreshType == RefreshTypeCode.WindowPartition =>
            if (changedInput(a)) Some(images(a, terms)) else None
          case a: Aggregate =>
            val mapped = grouped(a, terms)
            if (mapped.forall(functionOf(_, a.groupingExpressions))) affected(a.child, mapped.map(ownerTerm(a, _)))
            else
              winnerOwners(mapped) match {
                case Some((_, owners)) =>
                  val fields = owners.map(_.transformUp { case GetStructField(s: CreateNamedStruct, i, _) =>
                    s.valExprs(i)
                  })
                  val groups = a.groupingExpressions
                  if (refreshType == RefreshTypeCode.WindowPartition && rawWinnerInput(a.child, groups, fields))
                    winnerCandidates(a.child, groups, fields)
                  else both(a.child, groups, identity, owners)
                case None =>
                  val groups = a.groupingExpressions
                  both(a.child, groups, child => a.copy(child = stableAggregates(child, groups, mapped)))
              }
          case w: Window if terms.forall(partitionLocal(w, _, expandProject = true)) =>
            movedFirstRows(w, terms).orElse(affected(w.child, terms))
          case w: Window =>
            // A partition can lose its old winner or acquire another owner. Include
            // every candidate in both images, without assuming a digest is unique.
            if (firstOnly.get(w) == java.lang.Boolean.TRUE)
              rawCandidates(w, terms).orElse(
                both(w.child, w.partitionSpec, rankedPeers(w, _, allWinners = true), rankedProbe = true)
              )
            else if (terms.forall(_.references.subsetOf(w.child.outputSet)))
              sumKeys(w, terms).orElse(both(w.child, w.partitionSpec, identity))
            // A key that includes the window's own result (DISTINCT over ROW_NUMBER) needs
            // the replayed complete partitions ranked again, under the stable-peer checks.
            else both(w, w.partitionSpec, identity)
          case j: Join if j.joinType == FullOuter =>
            val (left, right) = fullKeys(j, terms)
            union(affected(j.left, left), affected(j.right, right))
          case j: Join if groupedRange(j) =>
            prove(
              terms.forall(_.references.subsetOf(j.left.outputSet)) && sourceRows(j.left, terms),
              "A range needs preserved group keys"
            )
            // If several rows publish the same point, only the first insert and
            // last removal affect membership. The left feed covers changed bounds
            // and deleted groups, so only unchanged owners need a reverse lookup.
            val points = boundary(j.right, j.right.output).filterNot(_.maxRows.contains(0L))
            val matched = points.map { delta =>
              val predicate = j.condition.map(_.transformUp {
                case a: Attribute if j.right.outputSet.contains(a) => delta.output.head
              })
              project(Join(sharedSnapshot(j.left, old = false), delta, LeftSemi, predicate, JoinHint.NONE), terms)
            }
            union(affected(j.left, terms), matched)
          case j @ Join(_, _, LeftOuter, Some(_), _) if !anchored(j) => unanchoredLookup(j, terms)
          case j: Join if terms.forall(_.references.subsetOf(j.left.outputSet)) =>
            fanIn(j, terms).orElse {
              val pair = link(j)
              union(affected(j.left, terms), reverseLookup(j, pair, terms))
            }
          case j: Join if j.joinType == Inner && terms.forall(_.references.subsetOf(j.right.outputSet)) =>
            affected(j.copy(left = j.right, right = j.left), terms)
          case j: Join if refreshType == RefreshTypeCode.GroupRecompute =>
            // A lookup ID may span many fact groups. Trace the preserved group terms
            // first, then obtain the complete mixed key from both images of those owners.
            val anchor = link(j).left
            val preserved = terms.filter { e =>
              e.references.nonEmpty && e.references.subsetOf(j.left.outputSet) &&
              !anchor.exists(_.semanticEquals(e))
            }
            both(j, anchor ++ preserved, identity)
          case j: Join =>
            // A grouping key computed from both sides can change on a match
            // transition, including from or to a null-extended left row.
            val pair = link(j)
            val right = affected(j.right, pair.right).map { ids =>
              val valid = pair.ordinary.toSeq.sorted.map(i => IsNotNull(ids.output(i)): Expression)
              valid.reduceOption(And(_, _)).fold(ids)(Filter(_, ids))
            }
            val ordinary = pair.ordinary.toSeq.sorted
            if (
              ordinary.nonEmpty && (j.joinType == LeftOuter || j.joinType == Inner) && nullableKeys(j.left, pair.left)
            )
              splitNullKeys(j, pair, terms, ordinary, right)
            else
              union(affected(j.left, pair.left), right).map { ids =>
                val keys = share(ids)
                Union(Seq(true, false).map { old =>
                  val l = replay(j.left, probe(pair.left, keys), old, allowPeers = true)
                  // Extra matches on a nullable side can remove a null-extended row.
                  val r =
                    replay(j.right, probe(pair.right, keys, pair.ordinary), old, allowPeers = j.joinType == Inner)
                  project(j.copy(left = l, right = r), terms)
                })
              }
          case _ => throw new Unproven(s"Untracked window input: ${node.nodeName}")
        }
    }

    // Keys taken only from the nullable side of a nested LEFT JOIN over ranked input
    // cannot restrict its preserved side while they may be NULL.
    private def nullableKeys(node: LogicalPlan, terms: Terms): Boolean = node match {
      case p: Project => nullableKeys(p.child, terms.map(through(_, p.output, p.projectList)))
      case _: SubqueryAlias | _: Filter | _: Distinct | _: Sort => nullableKeys(node.children.head, terms)
      case j: Join if j.joinType == LeftOuter =>
        terms.forall(e => e.references.nonEmpty && e.references.subsetOf(j.right.outputSet)) &&
        j.exists(_.isInstanceOf[Window])
      case _ => false
    }

    // A NULL ordinary key never matches above, so its left rows reach the output
    // null-extended. Take those from the changed rows' own images; replay only
    // non-NULL keys, which the nested lookup can restrict first.
    private def splitNullKeys(
        j: Join,
        pair: Link,
        terms: Terms,
        ordinary: Seq[Int],
        right: Option[LogicalPlan]
    ): Option[LogicalPlan] = {
      val needed = j.left.output.filter(a => terms.exists(_.references.contains(a)))
      val images = affected(j.left, needed ++ pair.left).map(share)
      val n      = needed.size
      union(images.map(i => project(i, i.output.drop(n))), right).map { ids =>
        val keys    = share(ids)
        val present = Filter(ordinary.map(i => IsNotNull(keys.output(i)): Expression).reduce(And(_, _)), keys)
        val matched: LogicalPlan = Union(Seq(true, false).map { old =>
          val l = replay(j.left, Domain(pair.left, present, pair.ordinary), old, allowPeers = true)
          val r = replay(j.right, Domain(pair.right, present, pair.ordinary), old, allowPeers = j.joinType == Inner)
          project(j.copy(left = l, right = r), terms)
        })
        images.filter(_ => j.joinType == LeftOuter).fold(matched) { i =>
          val missing = Filter(ordinary.map(k => IsNull(i.output(n + k)): Expression).reduce(Or(_, _)), i)
          val extended = Project(
            needed.zip(i.output).map { case (a, c) => Alias(c, a.name)(exprId = a.exprId, qualifier = a.qualifier) } ++
              j.right.output
                .map(a => Alias(Literal.create(null, a.dataType), a.name)(exprId = a.exprId, qualifier = a.qualifier)),
            missing
          )
          Union(Seq(matched, project(extended, terms)))
        }
      }
    }

    private def union(a: Option[LogicalPlan], b: Option[LogicalPlan]): Option[LogicalPlan] =
      (a.toList ++ b).reduceOption { (x, y) =>
        // Only the owner domain is a set. Never deduplicate the competing input rows.
        if (groupedInput && x.sameResult(y)) x else Union(Seq(x, y))
      }

    // The parent selected by a tied extremum may be any candidate in the
    // affected group, including one that no longer exists at the new cut.
    private def winnerOwners(mapped: Terms): Option[(MaxMinBy, Terms)] = {
      val calls = mapped.flatMap(_.collect { case a: AggregateExpression => a })
      calls.find(_.aggregateFunction.isInstanceOf[MaxMinBy]).map {
        case winner @ AggregateExpression(by: MaxMinBy, Complete, false, None, _)
            if !by.orderingExpr.nullable && calls.forall(_.semanticEquals(winner)) =>
          by -> mapped.map(_.transformDown { case _: AggregateExpression => by.valueExpr })
        case _ => throw new Unproven("Cannot trace independent MIN_BY or MAX_BY owners")
      }
    }

    private def extremum(by: MaxMinBy): Column => Column = by match {
      case _: MaxBy => max(_: Column)
      case _: MinBy => min(_: Column)
    }

    private def comparablePayload(t: DataType): Boolean = t match {
      case NullType              => true
      case ArrayType(element, _) => comparablePayload(element)
      case s: StructType         => s.fields.forall(f => comparablePayload(f.dataType))
      case other                 => CdfNetChangeGrouping.supports(other)
    }

    // Spark projects STRUCT(*) sort keys to aliases below the window. Rows
    // tied on that struct must agree on every lossless field it contains.
    private def peerPayload(w: Window, values: Terms): Terms = {
      if (!w.orderSpec.exists(_.child.dataType.isInstanceOf[StructType])) return values
      val ordered = w.partitionSpec ++ w.orderSpec.map(_.child)
      val fields  = StructSortKeys.fields(w).map(_.child)
      values.filterNot { value =>
        (UniqueKeys.exact(value.dataType) && ordered.exists(_.semanticEquals(value))) || functionOf(value, fields)
      }
    }

    /** Checks that the tied peers of `w`, replayed in every partition, agree on their payload. */
    private def wholePeers(w: Window, old: Boolean): Unit = {
      val calls    = w.windowExpressions.flatMap(_.collect { case e: WindowExpression => e })
      val numbered = calls.exists(_.windowFunction.isInstanceOf[RowNumber])
      if (numbered || calls.exists(positionSensitive)) {
        stableLookup(
          sharedSnapshot(w.child, old),
          w.partitionSpec ++ w.orderSpec.map(_.child),
          peerPayload(w, w.child.output),
          if (numbered) "ROW_NUMBER" else "window"
        )
        ()
      }
    }

    // An unchanged lookup can feed a retained owner and a newly selected
    // one. Replaying a tie is safe only if the possible payloads agree.
    private def stableLookup(
        input: LogicalPlan,
        peers: Terms,
        values: Terms,
        operator: String,
        predicate: Option[Expression] = None,
        best: Option[Column => Column] = None,
        singleContributor: Boolean = false
    ): LogicalPlan = {
      import org.apache.spark.sql.functions.{col, count, countDistinct, lit, struct}
      val payload = if (singleContributor) values else values.filterNot(functionOf(_, peers))
      if (payload.isEmpty || input.maxRows.contains(0L)) return input
      val selected = share(input)
      if (!dry && !selected.maxRows.contains(0L)) {
        val data           = rows(project(predicate.fold(selected)(Filter(_, selected)), peers ++ payload))
        val (keys, fields) = data.schema.fields.toSeq.splitAt(peers.size)
        val comparable     = fields.forall(f => comparablePayload(f.dataType))
        def ambiguous(measure: Column): Boolean = {
          val variants = data.groupBy(keys.map(f => col(f.name)): _*).agg(measure.as("variants"))
          val tied = best match {
            case Some(pick) =>
              val order = col(keys.last.name)
              variants
                .where(order.isNotNull)
                .groupBy(keys.init.map(f => col(f.name)): _*)
                .agg(pick(struct(order, col("variants"))).as("best"))
                .where("best.variants > 1")
            case None => variants.where("variants > 1")
          }
          !tied.isEmpty
        }
        val measure =
          if (singleContributor) count(col(fields.head.name))
          // Without a lossless payload comparison only a single peer is provably safe.
          else if (!comparable) count(lit(1))
          else countDistinct(struct(fields.map(f => FloatingPointBits.groupingKey(col(f.name), f.dataType)): _*))
        // Payloads that differ only in their bits, as 0.0 and -0.0 or two NaNs do, agree where the view's rows can't
        // tell them apart (#589). Spark counts values that compare equal once.
        prove(
          !ambiguous(measure) || !singleContributor && comparable && keepsEqual &&
            !ambiguous(countDistinct(struct(fields.map(f => col(f.name)): _*))),
          s"Ambiguous shared $operator lookup"
        )
      }
      selected
    }

    // In a GROUP BY there is no order within the group. A RANGE or whole
    // window frame consumes complete peer groups in their specified order.
    private def stableAggregates(
        input: LogicalPlan,
        peers: Terms,
        expressions: Terms,
        window: Boolean = false
    ): LogicalPlan =
      expressions.flatMap(_.collect { case a: AggregateExpression => a }).foldLeft(input) { (rows, call) =>
        val function = call.aggregateFunction
        val name     = function.prettyName.toUpperCase(java.util.Locale.ROOT)
        function match {
          case _: Count => rows
          case _: Min | _: Max =>
            if (CdfNetChangeGrouping.lossless(call.dataType)) rows
            else stableLookup(rows, peers ++ function.children, function.children, name, call.filter)
          case _: Sum | _: Average =>
            // AVG of integers also accumulates in double. A grouped reduction
            // can merge partial sums differently even for repeated equal inputs.
            val floating = function.aggBufferAttributes.exists(a => a.dataType == DoubleType || a.dataType == FloatType)
            if (!floating) rows
            else stableLookup(rows, peers, function.children, name, call.filter, singleContributor = !window)
          case by: MaxMinBy =>
            stableLookup(rows, peers :+ by.orderingExpr, Seq(by.valueExpr), name, call.filter, Some(extremum(by)))
          case _ =>
            val nonNull = function match {
              case f: First if f.ignoreNulls    => Some(IsNotNull(f.child))
              case l: Last if l.ignoreNulls     => Some(IsNotNull(l.child))
              case a: AnyValue if a.ignoreNulls => Some(IsNotNull(a.child))
              case _                            => None
            }
            val predicate = (call.filter.toSeq ++ nonNull).reduceOption(And(_, _))
            stableLookup(rows, peers, function.children, name, predicate)
        }
      }

    // A ROWS boundary can split peers even for a commutative aggregate.
    // ROW_NUMBER has a narrower boundary proof when owners are not shared.
    private def positionSensitive(e: WindowExpression): Boolean = e.windowFunction match {
      case _: RowNumber | _: Rank | _: DenseRank | _: PercentRank | _: CumeDist => false
      case _: AggregateExpression =>
        e.windowSpec.frameSpecification match {
          case SpecifiedWindowFrame(RangeFrame, _, _) |
              SpecifiedWindowFrame(RowFrame, UnboundedPreceding, UnboundedFollowing) =>
            false
          case _ => true
        }
      case _ => true
    }

    // A current winner must not move across the boundary of a partial
    // repair. Compare the best order on each side, only for the selected
    // groups. Equal winners on the same side (including copies) are safe.
    private def unsplit(
        input: LogicalPlan,
        owners: Domain,
        groups: Terms,
        order: Expression,
        operator: String,
        pick: Column => Column = max(_: Column)
    ): LogicalPlan = {
      import org.apache.spark.sql.functions.{col, when}
      val selected = share(input)
      if (dry || selected.maxRows.contains(0L)) return selected
      val member  = AttributeReference("openivm_selected", BooleanType, nullable = false)()
      val marked  = Join(selected, owners.keys, ExistenceJoin(member), Some(owners.condition), JoinHint.NONE)
      val data    = rows(project(marked, groups ++ Seq(order, member)))
      val columns = data.columns.toSeq.map(col)
      val inside  = columns.last
      val score   = columns(groups.size)
      val split = data
        .groupBy(columns.take(groups.size): _*)
        .agg(
          pick(when(inside, score)).as("selected"),
          pick(when(!inside, score)).as("retained")
        )
        .where("selected = retained")
      prove(split.isEmpty, s"Ambiguous $operator winner crosses the window repair boundary")
      selected
    }

    // A non-null equality on an optionally exposed extremum can only match
    // one of the original values. Re-evaluate the complete groups afterwards.
    private def candidate(term: Expression): Expression = term match {
      case CaseWhen(Seq((_, value)), otherwise) if otherwise.forall {
            case Literal(null, _) => true
            case _                => false
          } =>
        candidate(value)
      case AggregateExpression(Min(arg), Complete, false, None, _) => arg
      case AggregateExpression(Max(arg), Complete, false, None, _) => arg
      case field @ GetStructField(AggregateExpression(by: MaxMinBy, Complete, false, None, _), _, _)
          if !by.orderingExpr.nullable =>
        field.copy(child = by.valueExpr)
      case _ => throw new Unproven("Cannot bound the aggregate lookup key")
    }

    /** The input column that one row of each group of `a` holds wherever the group's key `term` does, so that row
      * selects the group, or None. A NULL key needs a row that holds NULL there too: a grouped MIN or MAX is NULL only
      * when all of its group's values are, and a MAX_BY or MIN_BY field is its winner's own. A CASE that is NULL
      * outside one branch, or an aggregate over all rows, can be NULL with no such row.
      */
    private def witness(a: Aggregate, term: Expression, nonNull: Boolean): Option[Expression] =
      scala.util.Try(candidate(term)).toOption.filter { _ =>
        nonNull || a.groupingExpressions.nonEmpty && (term match {
          case AggregateExpression(_: Min | _: Max, Complete, false, None, _)                   => true
          case GetStructField(AggregateExpression(_: MaxMinBy, Complete, false, None, _), _, _) => true
          case _                                                                                => false
        })
      }

    private def input(node: LogicalPlan, old: Boolean): LogicalPlan =
      if (old) previous(sources.get(node) -> node.output.head.exprId) else node

    // The guarded constant row at the cut. Its aggregate reads all of its input, except that a conjunct under it that
    // fixes an owner of that input to a constant, as WHERE key = '0000' does for a default member, bounds the read to
    // that owner's rows: the only rows the conjunct keeps.
    private def guardedRows(p: Project, old: Boolean): LogicalPlan = {
      val guard = guardedRow(p).get.guard
      def bounded(n: LogicalPlan): Option[LogicalPlan] = n match {
        case a: SubqueryAlias => bounded(a.child).map(c => a.copy(child = c))
        case f: Filter =>
          splitConjunctivePredicates(f.condition)
            .collectFirst {
              case EqualTo(t, v) if fixedOwner(f.child, t, v) => t -> v
              case EqualTo(v, t) if fixedOwner(f.child, t, v) => t -> v
            }
            .map { case (t, v) =>
              val key =
                Project(Seq(Alias(Literal.create(v.eval(), t.dataType), "openivm_domain_0")()), OneRowRelation())
              f.copy(child = read(f.child, probe(Seq(t), key, Set(0)), old))
            }
        case _ => None
      }
      val input = bounded(guard.child)
      profile.appendStep("window_guarded_row", s"bounded=${input.nonEmpty}", 0L)
      val counted = input.fold(sharedSnapshot(guard, old)) { rows =>
        guard.copy(child = stableAggregates(rows, Nil, guard.aggregateExpressions))
      }
      def rebuild(n: LogicalPlan): LogicalPlan =
        if (n eq guard) counted else n.withNewChildren(Seq(rebuild(n.children.head)))
      rebuild(p)
    }

    private def fixedOwner(input: LogicalPlan, term: Expression, value: Expression): Boolean =
      value.foldable && value.deterministic && value.dataType == term.dataType && term.references.nonEmpty &&
        term.references.subsetOf(input.outputSet) && safeProbe(term) && CdfNetChangeGrouping.lossless(term.dataType) &&
        scala.util.Try(value.eval()).toOption.exists(_ != null) && owner(input, term, allowPeer = false)

    private def read(
        node: LogicalPlan,
        d: Domain,
        old: Boolean,
        guards: List[Expression] = Nil,
        allowPeers: Boolean = false
    ): LogicalPlan = {
      def throughChild(child: LogicalPlan, expressions: Terms, widen: Boolean = false): LogicalPlan = {
        def bind(e: Expression) = through(e, node.output, expressions)
        val terms               = d.terms.map(bind)
        // A key that is constant below this node, such as a UNION ALL arm's literal label, selects all of the child's
        // rows or none. Read those rows whole. Each window inside them is then replayed in every partition, so its
        // tied peers must agree on their payload, as they must where a window's key selects no partition (#482).
        if (terms.forall(t => t.references.isEmpty && t.deterministic && d.supported(t.dataType))) {
          child.foreach {
            case w: Window => wholePeers(w, old)
            case _         =>
          }
          val matches = terms.indices.map { i =>
            if (d.nonNull(i)) EqualTo(terms(i), d.keys.output(i)): Expression
            else EqualNullSafe(terms(i), d.keys.output(i)): Expression
          }
          val rows = guards.map(bind).foldLeft(sharedSnapshot(child, old))((rows, guard) => Filter(guard, rows))
          Join(rows, d.keys, LeftSemi, Some(matches.reduce(And(_, _))), JoinHint.NONE)
        } else read(child, d.copy(terms = terms), old, guards.map(bind), widen)
      }
      prove(d.terms.forall(_.references.subsetOf(node.outputSet)), "Window key crosses a computed boundary")
      if (d.keys.maxRows.contains(0L)) LocalRelation(node.output)
      else if (
        fixed(node) || (node match {
          // A UNION's constant member: its key terms are literals, not owners.
          case p: Project => fixed(p.child)
          case _          => false
        })
      )
        d.restrict(sharedSnapshot(node, old))
      else if (sources.containsKey(node)) {
        // Keep the key semi-join below DISTINCT and Sort, but above the
        // source predicates that make its expressions safe to evaluate.
        counted(d).restrict(guards.foldLeft(input(node, old))((rows, guard) => Filter(guard, rows)))
      } else
        node match {
          case p: Project if guardedRow(p).nonEmpty => d.restrict(guardedRows(p, old))
          case p: Project                           => p.copy(child = throughChild(p.child, p.projectList, allowPeers))
          case f: Filter if sourceRows(f, d.terms)  => read(f.child, d, old, f.condition :: guards)
          case f: Filter if refreshType == RefreshTypeCode.SimpleProjection && rowLocalPrefix(f) =>
            // A projected key may only be defined on rows that survive the join filter.
            // Keep the guard on the probe too, even if Catalyst pushes it below the filter.
            f.copy(child = read(f.child, d.copy(terms = guarded(f, d.terms)), old, allowPeers = allowPeers))
          case f: Filter =>
            val present  = splitConjunctivePredicates(f.condition).collect { case IsNotNull(e) => e }
            val required = d.terms.indices.filter(i => present.exists(_.semanticEquals(d.terms(i))))
            f.copy(child = read(f.child, d.copy(nonNull = d.nonNull ++ required), old, allowPeers = allowPeers))
          case _: SubqueryAlias | _: Distinct | _: Sort =>
            node.withNewChildren(Seq(read(node.children.head, d, old, guards, allowPeers)))
          case g: Generate =>
            val inherited = d.terms.indices.filter(i => d.terms(i).references.subsetOf(g.child.outputSet))
            if (inherited.size == d.terms.size) g.copy(child = read(g.child, d, old))
            else if (groupedInput && g.generator.isInstanceOf[Stack])
              throw new Unproven("STACK must inherit the group owner")
            // Each generated row comes from one input row: read the rows of the inherited key, then generate.
            else if (inherited.nonEmpty) d.restrict(g.copy(child = read(g.child, d.subset(inherited), old)))
            else {
              prove(!g.child.exists(_.isInstanceOf[Window]), "Generated day requires a window owner")
              d.restrict(sharedSnapshot(g, old))
            }
          case j @ Join(left, right, Cross, None, _) =>
            def keys(side: LogicalPlan) = d.terms.indices.filter(i => d.terms(i).references.subsetOf(side.outputSet))
            val onLeft                  = keys(left).nonEmpty
            val owners                  = if (onLeft) keys(left) else keys(right)
            if (owners.isEmpty) {
              // Every owner term reads both sides, so neither side alone restricts the pairs: read both whole.
              prove(!j.exists(_.isInstanceOf[Window]), "A grid requires a key on the varying side")
              d.restrict(j.copy(left = sharedSnapshot(left, old), right = sharedSnapshot(right, old)))
            } else {
              // A one-row parameter, such as the latest date of a table, selects all of the other side's rows or none.
              // A ranked side is then read whole, so each of its windows, whose order STRICT proved total, ranks every
              // row as the view did.
              prove(
                onLeft || !left.exists(_.isInstanceOf[Window]) || CalendarDomain.singleton(right),
                "A grid's parameter side requires no window"
              )
              def grid(domain: Domain) =
                if (onLeft) j.copy(left = read(left, domain, old), right = sharedSnapshot(right, old))
                else j.copy(left = sharedSnapshot(left, old), right = read(right, domain, old))
              if (owners.size == d.terms.size) grid(d) else d.restrict(grid(d.subset(owners)))
            }
          case u: Union => u.withNewChildren(u.children.map(c => throughChild(c, c.output, allowPeers)))
          case w: Window =>
            val peers = w.partitionSpec ++ w.orderSpec.map(_.child)
            val calls = w.windowExpressions.flatMap(_.collect { case e: WindowExpression => e }).filterNot {
              case WindowExpression(_: AggregateExpression, spec) =>
                spec.frameSpecification == SpecifiedWindowFrame(RowFrame, CurrentRow, CurrentRow)
              case _ => false
            }
            val numbered = calls.exists(_.windowFunction.isInstanceOf[RowNumber])
            val local    = d.terms.forall(partitionLocal(w, _, expandProject = true))
            val partial  = d.sharedLookup || !local
            // A key over the window's own result cannot be probed below it. When the
            // domain carries every partition term, those terms alone select complete
            // partitions; otherwise probe with the key terms that exist below the window
            // (a superset) and complete their groups. With neither, any partition can hold
            // a selected row, so replay them all, but only from a window-free input, since
            // nothing here checks the ties of an inner window. The restriction above still
            // applies the whole key.
            val byPartition = w.partitionSpec.map(p => d.terms.indexWhere(_.semanticEquals(p)))
            val below       = d.terms.indices.filter(i => d.terms(i).references.subsetOf(w.child.outputSet))
            val direct      = w.partitionSpec.nonEmpty && byPartition.forall(_ >= 0)
            val whole       = !direct && below.isEmpty
            val scope =
              if (local || below.size == d.terms.size || whole) d
              else if (direct) d.subset(byPartition)
              else d.subset(below)
            val input =
              if (local) read(w.child, d, old)
              else if ((scope ne d) && direct) read(w.child, scope, old)
              else if (whole) {
                prove(!w.child.exists(_.isInstanceOf[Window]), "Window key crosses a computed boundary")
                sharedSnapshot(w.child, old)
              } else
                zeroWindow(w, scope.terms) match {
                  case Some(zero) =>
                    val field = scope.terms.head
                    val only  = If(zero, field, Literal.create(null, field.dataType))
                    // Split a zero partition by owner without changing its sum.
                    completeGroups(w.child, w.partitionSpec :+ only, scope.copy(beforeRank = true), old)
                  case None => completeGroups(w.child, w.partitionSpec, scope.copy(beforeRank = true), old)
                }
            // With every partition replayed, the repair boundary lies above the window, where
            // unsplit can't compare its sides: tied ROW_NUMBER peers must agree on their payload.
            def checkPeers(rows: LogicalPlan): LogicalPlan =
              if (((d.sharedLookup || whole) && numbered) || calls.exists(positionSensitive)) {
                val payload = if (firstOnly.get(w) == java.lang.Boolean.TRUE) {
                  val fields = required.get(w) ++ AttributeSet(d.terms.flatMap(_.references))
                  w.child.output.filter(fields.contains)
                } else w.child.output
                stableLookup(rows, peers, peerPayload(w, payload), if (numbered) "ROW_NUMBER" else "window")
              } else {
                val stable = stableAggregates(rows, peers, calls, window = true)
                if (numbered && !scope.terms.forall(functionOf(_, peers)))
                  unsplit(stable, scope, peers, Literal(1), "ROW_NUMBER")
                else stable
              }
            // Only rank-one probes need to discard losers before checking.
            // Otherwise stage the input, keeping the rank visible to PrefixRangeMin.
            val checked =
              if (!partial) w.copy(child = input)
              else if (firstOnly.get(w) == java.lang.Boolean.TRUE) {
                val winners = rankedPeers(w, input, allWinners = allowPeers)
                if (allowPeers) winners else checkPeers(winners)
              } else w.copy(child = checkPeers(input))
            if (local) checked else d.restrict(checked)
          // A one-row parameter is computed from its whole input. Read it whole, as its owners were found (#410).
          case a: Aggregate if a.groupingExpressions.isEmpty && refreshType == RefreshTypeCode.WindowPartition =>
            d.restrict(sharedSnapshot(a, old))
          case a: Aggregate =>
            def aggregate(input: LogicalPlan): LogicalPlan = {
              val checked =
                if (!d.sharedLookup) input
                else {
                  val read   = Option(discovering.get(a))
                  val values = a.aggregateExpressions.filter(e => read.forall(_.contains(e.toAttribute)))
                  stableAggregates(input, a.groupingExpressions, values)
                }
              a.copy(child = checked)
            }
            val mapped = grouped(a, d.terms)
            val common = mapped.indices.filter(i => functionOf(mapped(i), a.groupingExpressions))
            if (common.size == mapped.size && (a eq root) && rankedProjection)
              aggregate(read(a.child, d.copy(terms = mapped.map(ownerTerm(a, _))), old))
            else if (common.size == mapped.size)
              aggregate(throughChild(a.child, a.aggregateExpressions))
            else {
              // Independent extrema need not occur on one row. Use one witness
              // plus group-invariant terms, then check the complete tuple above.
              // A key that no row holds (see witness) can't select its groups, so read them all.
              val witnesses =
                mapped.indices.filterNot(common.contains).map(i => i -> witness(a, mapped(i), d.nonNull(i)))
              val seed = witnesses.collectFirst { case (i, Some(c)) if c.references.nonEmpty => i -> c }.toSeq
              val all =
                if (witnesses.exists(_._2.isEmpty) || common.isEmpty && seed.isEmpty) sharedSnapshot(a.child, old)
                else {
                  val probe = d.subset(common ++ seed.map(_._1)).copy(terms = common.map(mapped) ++ seed.map(_._2))
                  completeGroups(a.child, a.groupingExpressions, probe, old)
                }
              val checked = winnerOwners(mapped).fold(all) { case (by, owners) =>
                val name = by.prettyName.toUpperCase(java.util.Locale.ROOT)
                unsplit(all, d.copy(terms = owners), a.groupingExpressions, by.orderingExpr, name, extremum(by))
              }
              d.restrict(aggregate(checked))
            }
          case j: Join if j.joinType == FullOuter =>
            val (left, right) = fullKeys(j, d.terms)
            j.copy(left = read(j.left, d.copy(terms = left), old), right = read(j.right, d.copy(terms = right), old))
          // Read the left rows the domain selects, or all of them, and join each with the whole right side.
          case j @ Join(l, r, LeftOuter, Some(_), _) if !anchored(j) =>
            val own                       = d.terms.indices.filter(i => d.terms(i).references.subsetOf(l.outputSet))
            val keyed                     = own.exists(i => d.terms(i).references.nonEmpty)
            def joined(left: LogicalPlan) = j.copy(left = left, right = sharedSnapshot(r, old))
            if (keyed && own.size == d.terms.size) joined(read(l, d, old))
            else if (keyed) d.restrict(joined(read(l, d.subset(own), old)))
            else d.restrict(joined(sharedSnapshot(l, old)))
          case j: Join if groupedRange(j) =>
            prove(
              d.terms.forall(_.references.subsetOf(j.left.outputSet)) && sourceRows(j.left, d.terms),
              "A range lookup needs preserved group keys"
            )
            j.copy(left = read(j.left, d, old), right = sharedSnapshot(j.right, old))
          case j: Join =>
            val pair  = link(j)
            val left  = d.terms.indices.filter(i => d.terms(i).references.subsetOf(j.left.outputSet))
            val right = d.terms.indices.filter(i => d.terms(i).references.subsetOf(j.right.outputSet))
            // Restricting a nullable side first is safe only when the domain cannot
            // admit a null-extended row. Retain every residual ON predicate.
            def lookupFirst(domain: Domain): LogicalPlan = {
              val r = share(read(j.right, domain.subset(right), old))
              val keys =
                probe(pair.left, probeKeys(r, pair.right), pair.ordinary, sharedLookup = domain.sharedBy(pair.right))
              domain.restrict(j.copy(left = read(j.left, keys, old), right = r))
            }
            lazy val absentLookup =
              if (j.joinType == LeftOuter && left.isEmpty && right.nonEmpty && j.exists(_.isInstanceOf[Window]))
                withoutMissing(j, d, right)
              else None
            lazy val mixed =
              if (left.isEmpty && right.isEmpty && (j.joinType == Inner || j.joinType == LeftOuter))
                oneSidedSplit(j, d)
              else None
            if (
              right.nonEmpty && !(left.nonEmpty && calendar(j.right)) && (j.joinType == Inner || right
                .exists(i => d.nonNull(i) && d.terms(i).isInstanceOf[Attribute]))
            ) lookupFirst(d)
            else if (absentLookup.nonEmpty) {
              val (domain, hit) = absentLookup.get
              if (hit) Union(Seq(lookupFirst(domain), withoutLookup(j, pair, domain, old))) else lookupFirst(domain)
            } else if (
              left.isEmpty && !j.exists(_.isInstanceOf[Window]) &&
              (refreshType != RefreshTypeCode.SimpleProjection || rowLocalPrefix(j) ||
                (d.sharedLookup && j.joinType == LeftOuter &&
                  sourceRows(j.left, j.left.output) && sourceRows(j.right, j.right.output)))
            ) {
              // Every domain term reads the nullable side, so a reverse lookup or a key
              // carried into a lookup subtree can match a null-extended row. Read the
              // whole join at the cut and restrict the complete tuple after it (null-safe).
              // An outer projection must also read its prefix intact or both inputs as source rows.
              d.restrict(sharedSnapshot(j, old))
            } else if (mixed.nonEmpty) {
              // Select the preserved rows whose own operands reach the domain, plus the
              // remaining ones linked to a lookup row whose operands reach it. Rejoin
              // them in full and restrict the complete tuple.
              val (own, lookup) = mixed.get
              val byOwn         = d.subset(Seq(0)).copy(terms = Seq(own))
              val viaOwn        = byOwn.restrict(read(j.left, d.subset(Seq(0)).copy(terms = Seq(own)), old))
              val r             = share(read(j.right, d.subset(Seq(0)).copy(terms = Seq(lookup)), old))
              val linked =
                Domain(pair.left, probeKeys(r, pair.right), pair.ordinary, sharedLookup = d.sharedBy(pair.right))
              val other = d.subset(Seq(0)).copy(terms = Seq(own))
              val viaLookup =
                Join(read(j.left, linked, old), other.keys, LeftAnti, Some(other.condition), JoinHint.NONE)
              val l = share(Union(viaOwn, viaLookup))
              val keys =
                Domain(pair.right, probeKeys(l, pair.left), pair.ordinary, sharedLookup = d.sharedBy(pair.left))
              d.restrict(j.copy(left = l, right = read(j.right, keys, old)))
            } else if (left.isEmpty && refreshType == RefreshTypeCode.WindowPartition) {
              // No domain term reads the preserved side alone, as when a lookup above keys on a value computed from
              // both sides, and the join ranks rows. Read the whole join at the cut and restrict the complete tuple:
              // each window inside then ranks all of its rows, in the order STRICT proved total, as the view did.
              d.restrict(sharedSnapshot(j, old))
            } else {
              prove(left.nonEmpty, "Cannot restrict the preserved window input")
              val complete    = left.size == d.terms.size
              val bound       = if (complete) d else d.subset(left)
              val selected    = read(j.left, bound, old)
              val linked      = pair.left.map(term => bound.terms.indexWhere(_.semanticEquals(term)))
              val sharedRight = d.sharedBy(pair.left)
              def membership = (j.joinType == LeftAnti || j.joinType == LeftSemi) && safeOwnerInput(
                j.right
              ) && sourceRows(j.right, pair.right)
              val windowJoin = refreshType == RefreshTypeCode.WindowPartition
              val direct     = windowJoin || (strictLookup && j.joinType == LeftOuter)
              // A source-side filter stays on the pinned lookup scan. The
              // original LEFT JOIN already restricts it to the selected rows.
              val filtered = windowJoin && j.joinType == LeftOuter && complete && linked.contains(-1)
              val extreme  = if (windowJoin && j.joinType == LeftOuter) rankLookup(j.right) else None
              // A direct owner can bound both ranked and aggregate inputs
              // before the remaining equality predicates are applied.
              lazy val indexes =
                if (linked.forall(_ >= 0)) linked.indices
                else if (complete && !sharedRight && !d.sharedLookup && sharedGroup(j)) {
                  // Keep all residual ON conditions, including any expression
                  // that is not part of the window partition.
                  val matching = linked.indices.filter(i =>
                    linked(i) >= 0 && owner(j.right, pair.right(i), allowPeer = false, inherited = true)
                  )
                  if (matching.map(linked).toSet == bound.terms.indices.toSet) matching else Nil
                } else if (complete && bound.terms.size == 1 && rankedGroup(j))
                  linked.indices
                    .find(i =>
                      linked(i) == 0 &&
                        owner(j.right, pair.right(i), allowPeer = false, inherited = true)
                    )
                    .toList
                else Nil
              val joined =
                if (extreme.nonEmpty) j.copy(left = selected, right = extreme.get)
                else if (
                  (joinedPaths && j.joinType == Inner && sourceRows(j.right, j.right.output)) ||
                  (windowJoin && membership) || (direct && directLookup(j.right, filters = filtered))
                ) {
                  // Original join predicates already restrict the lookup to the bounded prefix.
                  // Avoid a second semi join and materializing the same prefix twice.
                  j.copy(left = selected, right = byStagedKeys(j, selected, pair, snapshot(j.right, old)))
                } else if (indexes.nonEmpty) {
                  val carried = bound.subset(indexes.map(linked))
                  val keys = carried.copy(
                    terms = indexes.map(pair.right),
                    nonNull = carried.nonNull ++ indexes.indices.filter(i => pair.ordinary(indexes(i))),
                    sharedLookup = sharedRight
                  )
                  val right =
                    if (
                      windowJoin && (j.joinType == LeftSemi || j.joinType == LeftAnti) &&
                      j.right.exists(_.isInstanceOf[Window]) && j.condition.exists(safeProbe)
                    ) {
                      membershipPrefix(j.right, j.references.intersect(j.right.outputSet), ranked = true)
                        .getOrElse(j.right)
                    } else j.right
                  j.copy(left = selected, right = read(right, keys, old))
                } else bySelected(j, selected, pair, sharedRight, old)
              if (complete) joined else d.restrict(joined)
            }
          case _ => throw new Unproven(s"Untracked window input: ${node.nodeName}")
        }
    }

    private def guarded(f: Filter, terms: Terms): Terms = terms.map {
      case a: Attribute => a
      case term         => If(f.condition, term, Literal.create(null, term.dataType))
    }

    private def bySelected(
        j: Join,
        selected: LogicalPlan,
        pair: Link,
        sharedLookup: Boolean,
        old: Boolean = false
    ): Join = {
      val l    = share(selected)
      val keys = probe(pair.right, probeKeys(l, pair.left), pair.ordinary, sharedLookup = sharedLookup)
      j.copy(left = l, right = readTotals(j, pair, keys, old))
    }

    // The current rows of the owners in `d`, and the rows the added input rows make, which `isAdded` marks. The two
    // are joined once to the lookups above the first join, since most of the time goes into reading those lookups.
    private val isAdded = AttributeReference("openivm_added_row", BooleanType, nullable = false)()
    private def withAdded(node: LogicalPlan, d: Domain, more: Added): LogicalPlan = {
      def optional(n: LogicalPlan): Boolean = !sources.containsKey(n) && (n match {
        case _: Project | _: SubqueryAlias | _: Filter => optional(n.children.head)
        case Join(_, _, LeftOuter, _, _)               => true
        case _                                         => false
      })
      def alone(n: LogicalPlan): LogicalPlan = n match {
        case _ if n eq more.leaf => more.rows
        case j: Join =>
          val pair = link(j)
          val left = alone(j.left)
          val keys = probe(pair.right, project(left, pair.left), pair.ordinary)
          j.copy(left = left, right = share(read(j.right, keys, old = false)))
        case _ => n.withNewChildren(Seq(alone(n.children.head)))
      }
      node match {
        case p: Project if optional(p) =>
          val terms = d.terms.map(through(_, p.output, p.projectList))
          p.copy(projectList = p.projectList :+ isAdded, child = withAdded(p.child, d.copy(terms = terms), more))
        case a: SubqueryAlias if optional(a) => a.copy(child = withAdded(a.child, d, more))
        case f: Filter if optional(f) =>
          f.copy(child = withAdded(f.child, d.copy(terms = guarded(f, d.terms)), more))
        case j: Join if j.joinType == LeftOuter && d.terms.forall(_.references.subsetOf(j.left.outputSet)) =>
          val pair = link(j)
          val left = withAdded(j.left, d, more)
          if (directLookup(j.right)) j.copy(left = left, right = byStagedKeys(j, left, pair, j.right))
          else bySelected(j, left, pair, d.sharedBy(pair.left))
        case _ =>
          def marked(rows: LogicalPlan, value: Boolean) =
            Project(node.output :+ Alias(Literal(value), isAdded.name)(exprId = isAdded.exprId), rows)
          Union(Seq(marked(read(node, d, old = false), value = false), marked(alone(node), value = true)))
      }
    }

    private def broadcastable(plan: LogicalPlan) = BroadcastBoundedSides.bound(plan).exists(_ <= broadcastBudget)

    // Rows carrying every value `terms` take on the rows of `plan`, and possibly more, read only from
    // relations this planner staged, from lookups it restricted by them, and from inputs small enough to broadcast:
    // never from a large source scan. TRY keeps a term from failing on a row that the query filters before it
    // evaluates the term.
    private val restricted = new java.util.IdentityHashMap[LogicalPlan, java.lang.Boolean]()
    private def stagedValues(plan: LogicalPlan, terms: Terms): Option[LogicalPlan] = {
      def within(side: LogicalPlan) = terms.forall(_.references.subsetOf(side.outputSet))
      def tolerant(e: Expression)   = if (e.isInstanceOf[Attribute]) e else TryEval(e)
      if (!terms.forall(e => e.deterministic && e.references.nonEmpty) || !within(plan)) None
      else
        plan match {
          case _: LogicalRDD | _: LocalRelation  => Some(project(plan, terms.map(tolerant)))
          case _ if restricted.containsKey(plan) => Some(project(plan, terms.map(tolerant)))
          case _ if broadcastable(plan)          => Some(project(plan, terms.map(tolerant)))
          case p: Project                   => stagedValues(p.child, terms.map(through(_, p.output, p.projectList)))
          case _: Filter | _: SubqueryAlias => stagedValues(plan.children.head, terms)
          case u: Union if !u.byName && !u.allowMissingCol =>
            val arms = u.children.map(c => stagedValues(c, terms.map(through(_, u.output, c.output))))
            if (arms.forall(_.nonEmpty)) Some(Union(arms.flatten)) else None
          case Join(l, _, Inner | LeftOuter | LeftSemi | LeftAnti, _, _) if within(l) => stagedValues(l, terms)
          case Join(_, r, Inner, _, _) if within(r)                                   => stagedValues(r, terms)
          // A row without a match carries the value the terms take on an absent lookup.
          case Join(_, r, LeftOuter, _, _) if within(r) =>
            stagedValues(r, terms).map { matched =>
              val absent    = terms.map(_.transformUp { case a: Attribute => Literal.create(null, a.dataType) })
              val unmatched = absent.zipWithIndex.map { case (e, i) => Alias(TryEval(e), s"openivm_domain_$i")() }
              Union(matched, Project(unmatched, LocalRelation(Nil, Seq(InternalRow.empty))))
            }
          case _ => None
        }
    }

    // A key taken unchanged from a preserved input can only lose values through filters and inner
    // joins. Probe by that entire small input, not the changed owners, so the same matches are
    // complete for both reverse discovery and the forward read of this occurrence at the current cut.
    private val witnesses = new java.util.IdentityHashMap[LogicalPlan, LogicalPlan]()
    private def witnessLookup(j: Join, input: LogicalPlan): Option[LogicalPlan] = {
      def origin(node: LogicalPlan, key: Attribute): Option[(LogicalPlan, Attribute)] = node match {
        case _ if !node.outputSet.contains(key) => None
        case _ if sources.containsKey(node)     => Some(node -> key)
        case _: SubqueryAlias | _: Filter       => origin(node.children.head, key)
        case p: Project if p.outputSet.size == p.output.size =>
          through(key, p.output, p.projectList) match {
            case a: Attribute => origin(p.child, a)
            case _            => None
          }
        case Join(l, r, Inner, _, _) => origin(l, key).orElse(origin(r, key))
        case _                       => None
      }
      if (
        !strictLookup || dry || broadcastBudget <= 0L || broadcastable(j.right) ||
        !j.right.output.forall(_.dataType == IntegerType)
      ) return None
      Option(witnesses.get(j.right)).orElse {
        for {
          original <- root.collect { case q: Join if q.right eq j.right => q } match {
            case Seq(q) if q.joinType == LeftOuter && !changedInput(q.left) && changedInput(q.right) => Some(q)
            case _                                                                                   => None
          }
          (left, right) <- original.condition.collect {
            case EqualTo(a: Attribute, b: Attribute)
                if a.dataType == IntegerType && original.right.outputSet.contains(b) =>
              a -> b
          }
          (source, column) <- origin(original.left, left)
          if broadcastable(source)
          witness <- j.condition.collect {
            case EqualTo(a: Attribute, b: Attribute) if b.semanticEquals(right) => a
          }
          (relation, field) <- origin(input, witness)
          if (relation eq source) && field.semanticEquals(column)
        } yield {
          val matches = share(probe(Seq(right), project(source, Seq(column)), Set(0)).restrict(j.right))
          witnesses.put(j.right, matches)
          restricted.put(matches, java.lang.Boolean.TRUE)
          matches
        }
      }
    }

    // The join's own predicate restricts a lookup to the selected rows, but a lookup too large to broadcast
    // is first sorted whole against them. Where staged relations hold the join keys of those rows, read the
    // lookup by them: a lookup row whose key none of them has matches no selected row.
    private def byStagedKeys(j: Join, selected: LogicalPlan, pair: Link, lookup: LogicalPlan): LogicalPlan = {
      val held = witnesses.get(lookup)
      if (held != null && (lookup eq j.right)) {
        profile.appendStep("left_join_reused_matches", "", 0L)
        return held
      }
      val scoped = strictLookup || refreshType == RefreshTypeCode.WindowPartition
      if (!scoped || j.joinType != LeftOuter || broadcastBudget <= 0L || broadcastable(lookup)) lookup
      else {
        val large = mutable.ArrayBuffer.empty[Domain]
        pair.left.indices.iterator
          .filter(i => pair.right(i).references.nonEmpty && pair.left(i).dataType == pair.right(i).dataType)
          .flatMap { i =>
            stagedValues(selected, Seq(pair.left(i))).map { values =>
              counted(probe(Seq(pair.right(i)), values, if (pair.ordinary(i)) Set(0) else Set.empty))
            }
          }
          .find { domain =>
            val small = broadcastable(domain.keys)
            if (!small && filterable(domain.keys).nonEmpty) large += domain
            small
          }
          .orElse(large.headOption)
          .fold(lookup) { domain =>
            val read = domain.restrict(lookup)
            restricted.put(read, java.lang.Boolean.TRUE)
            read
          }
      }
    }

    // COALESCE returns its first non-null operand. If every operand reads one join
    // side and each lookup operand is NULL on a null-extended row, the value on any
    // joined row is the COALESCE of one side's operands alone. Probe each side with
    // only its own operands; TRY keeps operands that the query short-circuits from failing.
    private def oneSidedSplit(j: Join, d: Domain): Option[(Expression, Expression)] = {
      val l = j.left.outputSet
      val r = j.right.outputSet
      def absent(e: Expression) =
        e.transformUp { case a: Attribute if r.contains(a) => Literal.create(null, a.dataType) }
      def split(e: Expression): Option[(Expression, Expression)] = e match {
        case c: Coalesce if c.deterministic =>
          val (own, lookup) = c.children.partition(_.references.subsetOf(l))
          val nullOnMissing = lookup.forall { x =>
            val missing = absent(x)
            missing.foldable && missing.eval() == null
          }
          if (own.isEmpty || lookup.isEmpty || !lookup.forall(_.references.subsetOf(r)) || !nullOnMissing) None
          else {
            def side(xs: Seq[Expression]) = if (xs.size == 1) xs.head else Coalesce(xs)
            Some(side(own) -> side(lookup))
          }
        case u: UnaryExpression if u.deterministic =>
          split(u.child).map { case (o, k) => (u.withNewChildren(Seq(o)), u.withNewChildren(Seq(k))) }
        case _ => None
      }
      if (d.terms.size != 1) None else split(d.terms.head).map { case (o, k) => (TryEval(o), TryEval(k)) }
    }

    // A null-extended row evaluates each lookup term as if the lookup were absent,
    // for example COALESCE(lookup.x, 'UNKNOWN'). If no affected key equals those
    // values, no such row can reach the domain and the lookup can be cut first.
    // Otherwise report the hit, so the owners without a lookup row are read too.
    private def withoutMissing(j: Join, d: Domain, right: Seq[Int]): Option[(Domain, Boolean)] = {
      val absent = right.map { i =>
        i -> d.terms(i).transformUp {
          case a: Attribute if j.right.outputSet.contains(a) => Literal.create(null, a.dataType)
        }
      }
      if (!absent.forall { case (_, e) => e.foldable && e.deterministic }) None
      else {
        val keys = share(d.keys)
        val hit = absent
          .map { case (i, e) =>
            val value = Literal.create(e.eval(), e.dataType)
            if (d.nonNull(i)) EqualTo(keys.output(i), value): Expression
            else EqualNullSafe(keys.output(i), value): Expression
          }
          .reduce(And(_, _))
        Some(d.copy(keys = keys) -> (dry || !(keys.maxRows.contains(0L) || rows(Filter(hit, keys)).isEmpty)))
      }
    }

    // The preserved rows whose join key has no lookup row, null-extended. Only an exact
    // equi-join guarantees that a key with a lookup row never null-extends. Find the
    // missing keys among the window-free rows that carry them, then read just their owners.
    private def exactLookup(j: Join, pair: Link): Boolean = {
      val conjuncts = j.condition.toSeq.flatMap(splitConjunctivePredicates)
      conjuncts.size == pair.left.size && conjuncts.forall(c =>
        c.isInstanceOf[EqualTo] || c.isInstanceOf[EqualNullSafe]
      )
    }

    private def withoutLookup(j: Join, pair: Link, d: Domain, old: Boolean): LogicalPlan = {
      prove(exactLookup(j, pair), "Residual lookup predicate on a missing lookup row")
      def carried(node: LogicalPlan, terms: Terms): Option[LogicalPlan] =
        if (!node.exists(_.isInstanceOf[Window]))
          if (terms.forall(safeProbe)) Some(project(sharedSnapshot(node, old), terms)) else None
        else
          node match {
            case p: Project => carried(p.child, terms.map(through(_, p.output, p.projectList)))
            // A window keeps its input's rows, and a filter or group above it only drops or merges them, so the keys
            // below carry every key above. A key no row above holds selects no preserved row when read.
            case w: Window if terms.forall(_.references.subsetOf(w.child.outputSet)) => carried(w.child, terms)
            case _: SubqueryAlias | _: Filter | _: Distinct | _: Sort => carried(node.children.head, terms)
            case a: Aggregate if grouped(a, terms).forall(functionOf(_, a.groupingExpressions)) =>
              carried(a.child, grouped(a, terms))
            case u: Union if !u.byName && !u.allowMissingCol =>
              val arms = u.children.map(c => carried(c, terms.map(through(_, u.output, c.output))))
              if (arms.forall(_.isDefined)) Some(Union(arms.flatten)) else None
            case Join(l, r, jt, _, _) =>
              def from(side: LogicalPlan) =
                if (terms.forall(_.references.subsetOf(side.outputSet))) carried(side, terms) else None
              jt match {
                case Inner                           => from(l).orElse(from(r))
                case LeftOuter | LeftSemi | LeftAnti => from(l)
                case _                               => None
              }
            case _ => None
          }
      // The lookup's keys, exactly. A window keeps its input's rows one for one, and a projection, DISTINCT or sort
      // above it neither drops nor adds a key, so its input holds the same keys. Any other operator above a window,
      // such as a filter on its result, can drop a key that its input holds.
      def present(node: LogicalPlan, terms: Terms): Option[LogicalPlan] =
        if (!node.exists(_.isInstanceOf[Window])) Some(project(sharedSnapshot(node, old), terms))
        else
          node match {
            case p: Project => present(p.child, terms.map(through(_, p.output, p.projectList)))
            case w: Window if terms.forall(_.references.subsetOf(w.child.outputSet)) => present(w.child, terms)
            case _: SubqueryAlias | _: Distinct | _: Sort => present(node.children.head, terms)
            case _                                        => None
          }
      val keys = carried(j.left, pair.left).getOrElse(throw new Unproven("Cannot bound owners without a lookup row"))
      val lookup =
        present(j.right, pair.right).getOrElse(throw new Unproven("Cannot bound owners without a lookup row"))
      val matched = pair.left.indices
        .map { i =>
          if (pair.ordinary(i)) EqualTo(keys.output(i), lookup.output(i)): Expression
          else EqualNullSafe(keys.output(i), lookup.output(i)): Expression
        }
        .reduce(And(_, _))
      val missing = share(Join(Distinct(keys), lookup, LeftAnti, Some(matched), JoinHint.NONE))
      val owners  = read(j.left, Domain(pair.left, missing, sharedLookup = d.sharedBy(pair.right)), old)
      val absent = j.right.output.map { a =>
        Alias(Literal.create(null, a.dataType), a.name)(exprId = a.exprId, qualifier = a.qualifier)
      }
      d.restrict(Project(j.left.output ++ absent, owners))
    }

    // Use every lossless field from both images. Floating payloads stay in the
    // matching slice so DISTINCT can see every current owner of each tuple.
    private def distinctUnion(target: StructType, head: Option[Snapshot]): (DataFrame, DataFrame) = {
      validate(root, root.outputSet)
      // Delta stores an empty partition value as NULL.
      val texts = head.fold(Set.empty[String])(NetProjection.textPartitions)
      def stored(plan: LogicalPlan) =
        NetProjection
          .storedPartitions(rows(AppendOnlyProjection.groupsAsDistinct(plan)), texts)
          .queryExecution
          .analyzed
      // Equal input rows are shown once and different ones each, also where they show the same. So the keys select
      // input rows, below DISTINCT, by what these show.
      def owned(node: LogicalPlan, terms: Terms, filters: Terms, keys: LogicalPlan): LogicalPlan = node match {
        case p: Project =>
          def expand(e: Expression) = through(e, p.output, p.projectList)
          p.copy(child = owned(p.child, terms.map(expand), filters.map(expand), keys))
        case f: Filter        => f.copy(child = owned(f.child, terms, filters :+ f.condition, keys))
        case a: SubqueryAlias => a.copy(child = owned(a.child, terms, filters, keys))
        case Distinct(child) =>
          val input = AppendOnlyProjection.belowDistinct(child)
          // A view of one split is read sooner than its keys are bounded.
          val layout = head
            .filter(SnapshotFacts.bytes(_) > spark.sessionState.conf.filesMaxPartitionBytes)
            .toSeq
            .flatMap(_.metadata.partitionColumns ++ clustered)
          // A partition is often computed from a time the view shows too, such as its day. Unlike the partition, that
          // time also bounds the files of the inputs.
          val read   = terms.map(_.transformUp { case c: Cast if c.child.dataType == c.dataType => c.child })
          val placed = keys.output.zip(read).filter { case (k, _) => layout.contains(k.name) }
          val from   = AttributeSet(placed.flatMap(_._2.references))
          val near =
            placed.map(_._1) ++ keys.output.zip(read).collect { case (k, a: Attribute) if from.contains(a) => k }
          Distinct(
            Domain(read, keys, bounds = bound(keys, near.map(_.name)))
              .restrict(filters.reduceOption(And(_, _)).fold(input)(Filter(_, input)))
          )
        case _ => throw new Unproven("Missing DISTINCT projection")
      }
      val images = AppendOnlyProjection
        .distinctUnionRows(stored(query))
        .flatMap(AppendOnlyProjection.projectCdfUnionAppends(spark, _, cut.sources.map(_.name), feeds, Nil))
        .getOrElse(throw new Unproven("Incomplete DISTINCT UNION input coverage"))
      val view     = stored(root)
      val current  = rows(view)
      val complete = images.schema.size == current.schema.size && UnionRepairKeys.matches(images, current, target)
      val plan     = images.queryExecution.analyzed
      val fields   = plan.output.filter(a => CdfNetChangeGrouping.lossless(a.dataType))
      prove(
        complete && fields.nonEmpty && plan.output.forall(a => CdfNetChangeGrouping.supports(a.dataType)),
        "Unsafe DISTINCT UNION key"
      )
      val domain                   = if (fields.size == plan.output.size) images else rows(Project(fields, plan))
      val Staged(keys, size, _, _) = stage(domain.distinct(), s"${kind}_domain", forKeys = true)
      val terms                    = fields.map(a => view.output(plan.output.indexWhere(_.exprId == a.exprId)))
      keys -> (if (size == 0L) current.limit(0) else rows(owned(view, terms, Nil, keys.queryExecution.analyzed)))
    }

    // An empty target implies an empty preserved side of a final LEFT JOIN.
    // Every new row must have a changed owner on that side. The right
    // inputs still participate in the scoped read. Stop at any operator
    // that can hide a row, including filters on optional columns.
    private def preservedPrefix(node: LogicalPlan, terms: Terms): Option[(LogicalPlan, Terms)] =
      if (sources.containsKey(node)) None
      else
        node match {
          case p: Project if p.outputSet.size == p.output.size =>
            preservedPrefix(p.child, terms.map(through(_, p.output, p.projectList)))
          case _: SubqueryAlias | _: Sort => preservedPrefix(node.children.head, terms)
          case Join(l, _, LeftOuter, _, _)
              if terms.exists(_.references.nonEmpty) &&
                terms.forall(_.references.subsetOf(l.outputSet)) =>
            preservedPrefix(l, terms).orElse(Some(l -> terms))
          case _ => None
        }

    // A lookup-only change on an exact equality already names its preserved
    // owners. The scoped replay keeps the original filter; testing it during
    // discovery would read the preserved input again just to recover the key.
    private def singleLookupOwner(fields: Seq[Attribute]): Option[(Attribute, LogicalPlan)] = {
      def step(node: LogicalPlan, terms: Terms, filters: Terms): Option[(Int, LogicalPlan)] = node match {
        case p: Project if !sources.containsKey(p) && p.outputSet.size == p.output.size =>
          def bind(e: Expression) = through(e, p.output, p.projectList)
          step(p.child, terms.map(bind), filters.map(bind))
        case a: SubqueryAlias if !sources.containsKey(a) => step(a.child, terms, filters)
        case f: Filter if !sources.containsKey(f) && safeProbe(f.condition) =>
          step(f.child, terms, filters :+ f.condition)
        case j @ Join(left, right, LeftOuter, _, _)
            if !changedInput(left) && changedInput(right) && directLookup(left, filters = true) &&
              directLookup(right) && filters.forall(_.references.subsetOf(left.outputSet)) =>
          val pair = link(j)
          val owner =
            if (
              pair.left.size == 1 && exactLookup(j, pair) &&
              (pair.left ++ pair.right).forall(_.isInstanceOf[Attribute])
            ) terms.indexWhere(_.semanticEquals(pair.left.head))
            else -1
          if (owner < 0) None
          else
            affected(right, pair.right).map { keys =>
              owner -> (if (pair.ordinary(0)) Filter(IsNotNull(keys.output.head), keys) else keys)
            }
        case _ => None
      }
      if (strictLookup) step(root, fields, Nil).map { case (owner, keys) => fields(owner) -> keys }
      else None
    }

    // Prefer a complete composite key published by the preserved side.
    // Aligned lookups can report it directly. Other lookup keys still go
    // through reverseLookup to find every surviving owner.
    private def lookupTuple(fields: Seq[Attribute]): Seq[Attribute] = {
      def step(n: LogicalPlan, terms: Terms, common: Seq[Int]): Seq[Int] = n match {
        case _ if sources.containsKey(n) => common
        case p: Project if p.outputSet.size == p.output.size =>
          step(p.child, terms.map(through(_, p.output, p.projectList)), common)
        case a: SubqueryAlias => step(a.child, terms, common)
        case j: Join if j.joinType == LeftOuter && terms.forall(_.references.subsetOf(j.left.outputSet)) =>
          val pair = link(j)
          val idx  = pair.left.map(k => terms.indexWhere(_.semanticEquals(k))).sorted
          if (
            idx.size < 2 || idx.head < 0 || idx.distinct != idx || !directLookup(j.right) ||
            !exactLookup(j, pair) || !(pair.left ++ pair.right).forall(_.isInstanceOf[Attribute])
          ) step(j.left, terms, common)
          else if (common.isEmpty || common == idx) step(j.left, terms, idx)
          else Nil
        case _ => Nil
      }
      step(root, fields, Nil).map(fields)
    }

    // The driving rows of (F JOIN R) LEFT JOIN L1 ... take their lookup keys from R. While F loses no row, the
    // fields of R alone name every owner a changed R, L1 ... can reach, without reading F to find it. They select no
    // more than the rows of a changed lookup key as long as they hold every field of R that a later lookup reads.
    private def firstLookupOwner(fields: Seq[Attribute]): Seq[Attribute] = {
      def step(n: LogicalPlan, terms: Terms, read: AttributeSet): Seq[Int] = n match {
        case _ if sources.containsKey(n)  => Nil
        case _: SubqueryAlias | _: Filter => step(n.children.head, terms, read)
        case p: Project =>
          def bind(e: Expression) = through(e, p.output, p.projectList)
          step(p.child, terms.map(bind), AttributeSet(read.toSeq.flatMap(a => bind(a).references)))
        case j: Join if j.joinType == LeftOuter && terms.forall(_.references.subsetOf(j.left.outputSet)) =>
          val used = read ++ AttributeSet(link(j).left.flatMap(_.references))
          step(j.left, terms, used.intersect(j.left.outputSet))
        case Join(f, r, Inner, _, _)
            if directLookup(f, filters = true) && !changedInput(f) && sourceRows(r, r.output) =>
          val own =
            terms.indices.filter(i => terms(i).isInstanceOf[Attribute] && terms(i).references.subsetOf(r.outputSet))
          val keys = read.intersect(r.outputSet)
          if (keys.nonEmpty && keys.subsetOf(AttributeSet(own.flatMap(terms(_).references)))) own else Nil
        case _ => Nil
      }
      if (strictLookup && rowLocalPrefix(root)) step(root, fields, AttributeSet.empty).map(fields) else Nil
    }

    // The rank and its grouped companion can share a coarser owner than
    // their complete join tuple. The original join still matches every field.
    private def rankedGroup(j: Join): Boolean =
      joinedOwner.size == 1 && j.joinType == Inner && j.left.exists(_.isInstanceOf[Window]) &&
        j.right.exists(_.isInstanceOf[Aggregate]) && !j.right.exists(_.isInstanceOf[Window])

    // A window can join a fact to a summary of that same fact on more
    // columns than identify its owner. Only use the direct composite key
    // when it is carried by every changed input of a grouped lookup.
    private def sharedGroup(j: Join): Boolean = {
      if (
        joinedOwner.size <= 1 || j.joinType != LeftOuter || j.right.exists(_.isInstanceOf[Window]) ||
        !j.right.exists(_.isInstanceOf[Aggregate])
      ) return false
      val facts = j.left.collect { case n if sources.containsKey(n) => sources.get(n) }.toSet
      j.right.exists(n => sources.containsKey(n) && facts(sources.get(n)))
    }

    // Normalized and raw spellings of the same key can both be exposed
    // by a view. Keep the unmodified attribute when it determines the
    // complete tuple. A computed key alone cannot be inverted this way.
    private def rawOwner(fields: Seq[Attribute]): Option[Attribute] = {
      // Drop a digest only alongside its raw owner. Discovery never computes or inverts the digest;
      // matching the raw key routes both signed images even when the same key also appears in a ranked lookup.
      def spelling(e: Expression): Boolean = e match {
        case Sha2(bytes: Cast, Literal(224 | 256 | 384 | 512, IntegerType)) if bytes.dataType == BinaryType =>
          bytes.child match {
            case c: ConcatWs => c.children.forall(x => x.dataType == StringType && safeProbe(x))
            case _           => safeProbe(bytes)
          }
        case _ => safeProbe(e)
      }
      def single(node: LogicalPlan, terms: Terms): Option[Attribute] = {
        val raw = terms.indexWhere {
          case a: Attribute if CdfNetChangeGrouping.lossless(a.dataType) =>
            terms.forall(t => t.deterministic && spelling(t) && functionOf(t, Seq(a)))
          case _ => false
        }
        if (raw >= 0) Some(fields(raw))
        else if (sources.containsKey(node)) None
        else
          node match {
            case p: Project if p.outputSet.size == p.output.size =>
              single(p.child, terms.map(through(_, p.output, p.projectList)))
            case _: SubqueryAlias | _: Filter | _: Sort | _: Distinct => single(node.children.head, terms)
            case _                                                    => None
          }
      }
      if (refreshType == RefreshTypeCode.WindowPartition && fields.size > 1) single(root, fields)
      else None
    }

    private lazy val validateRoot: Unit = validate(root, root.outputSet)
    private lazy val splitAdded: Unit   = added = addedRows()

    /** Whether most rows of a lookup input with `atLeast` rows changed in the columns the view reads. Tracing them to
      * their owners would select most of the view as well.
      */
    def mostlyChanged(atLeast: Long): Boolean = !dry && strictLookup && {
      validateRoot
      splitAdded
      val leaves = root.collect { case n if sources.containsKey(n) => sources.get(n) -> n }.toMap
      val images = leaves.keys.toSeq.sorted.flatMap { name =>
        keyFeed(name).map(_.queryExecution.analyzed).collect {
          case leaf: LogicalRDD if netImages.contains(leaf.rdd.id) => name -> leaf.rdd
        }
      }
      // insertedRows already measured independent lookup nets in the driving job. Reuse those counts here
      // and leave all measured images available to the bounded repair if a whole write is declined.
      pendingNets(images.map(_._2)).grouped(MaxDomainInputs).foreach(group => measureNets(group, None))
      // An updated row leaves two images, so more images than rows means that more than half of them changed.
      images.exists { case (name, rdd) =>
        netImages(rdd.id).flatMap(_.rowCount).exists { changed =>
          changed >= atLeast && {
            val total = rows(leaves(name)).count()
            total >= atLeast && changed > total
          }
        }
      }
    }

    // Whether ownerKeys has picked the owner columns its trace follows, which a refresh from a keyed feed can pick
    // otherwise (see untraced).
    var pickedOwners = false

    // The bounds of the owners' keys in the columns the view is laid out by.
    private var bounded: Seq[KeyBound] = Nil
    def keyBounds: Seq[KeyBound]       = bounded

    /** Bounds `keys` in those of `columns` they hold, by the position of each. */
    private def bound(keys: LogicalPlan, columns: Seq[String]): Map[Int, KeyBound] = {
      bounded = if (columns.isEmpty || dry) Nil else KeyBound.of(rows(keys), columns)
      if (bounded.nonEmpty)
        profile.appendStep(
          s"${kind}_key_bounds",
          s"columns=${bounded.size};ranges=${bounded.map(_.ranges.size).sum}",
          0L
        )
      val resolve = spark.sessionState.conf.resolver
      keys.output.indices.flatMap { i =>
        bounded.find(b => resolve(b.column, keys.output(i).name)).map(i -> _)
      }.toMap
    }

    // The columns a repair compares and writes rows by, known before any of its keys is.
    var writeKeys: Seq[String]             = Nil
    private var limit: Option[RepairLimit] = None

    /** `trace`, or None once it took longer than `within` allows. */
    def limited[A](within: Option[RepairLimit])(trace: => A): Option[A] = {
      limit = within
      try RepairLimit.bounded(spark, within.map(_.limitMs))(trace)
      finally limit = None
    }

    private def ownerKeys(leading: Option[String], emptyOrdinal: => Boolean): (Domain, Seq[String]) = {
      validateRoot
      pickedOwners = true
      // A dry run reads no rows. It traces the added input as a changed one, which a refresh that finds a removal does.
      if (!dry) splitAdded
      // A folded extremum looks constant within each partition. It changes
      // between versions, so it must never become part of the repair key.
      val labels = extrema.toSeq.flatMap(_.labels.keys).map(root.output).map(_.exprId).toSet
      val candidates = root.output.filter(a =>
        !labels(a.exprId) && leading.forall(_ == a.name) && CdfNetChangeGrouping.lossless(a.dataType)
      )
      val localKeys = candidates.filter(owner(root, _, allowPeer = false))
      // Use inherited group fields as the owner of generated rows. When a
      // sequence shrinks, the same owner also covers its old trailing rows.
      // A grouped window over UNION ALL can expose both the partition and a
      // mutable measure (like a running count). The count cannot identify
      // partitions before reranking. Trace through to the source keys first.
      val windowUnion = refreshType == RefreshTypeCode.WindowPartition && root.isInstanceOf[Aggregate] &&
        root.exists(_.isInstanceOf[Window]) && root.exists(_.isInstanceOf[Union]) && !root.exists(_.isInstanceOf[Join])
      // Only the preserved side needs to identify a group for the read. An
      // optional match can change the other fields, including a projected hash.
      // Keep those fields on the write so untouched sibling groups stay untouched.
      val lookupGroup = refreshType == RefreshTypeCode.GroupRecompute && localKeys.size > 1 && root.exists {
        case Join(l, r, LeftOuter, _, _) => sourceRows(l, l.output) && sourceRows(r, r.output)
        case _                           => false
      }
      val inherited =
        if (
          lookupGroup || windowUnion || rankedProjection || ((joinedPaths || rankedPath) && localKeys.size > 1) || root
            .exists {
              case g: Generate => !calendar(g); case _ => false
            }
        )
          localKeys.filter(owner(root, _, allowPeer = false, inherited = true))
        else Nil
      // A raw spelling of a normalized partition key may move between
      // winners. Include both images and retain the existing peer checks.
      lazy val peers =
        if (rankedProjection) localKeys.filter(owner(root, _, allowPeer = true, inherited = true)) else Nil
      val primary =
        if (strictLookup) lookupTuple(localKeys)
        else if (
          joinedOwner.nonEmpty && leading.isEmpty && localKeys.size > 1 &&
          !root.exists(n => n.isInstanceOf[Generate] || n.isInstanceOf[Union]) &&
          root.exists { case j: Join => rankedGroup(j) || sharedGroup(j); case _ => false }
        ) {
          // Recheck the suggested column against the pinned plan. Use signed
          // images to derive its domain, never the outer filter on the result.
          val matched =
            localKeys.filter(a => joinedOwner.contains(a.name) && owner(root, a, allowPeer = false, inherited = true))
          if (matched.map(_.name).toSet == joinedOwner) matched else Nil
        } else Nil
      val selected =
        if (primary.nonEmpty) primary
        // A literal arm label narrows a real key. Never key a repair on labels alone.
        else if (windowUnion && inherited.nonEmpty)
          localKeys.filter(owner(root, _, allowPeer = false, inherited = true, labels = true))
        else if (inherited.nonEmpty) inherited
        else if (peers.nonEmpty) peers
        else if (localKeys.nonEmpty) localKeys
        else if (projectionLookup && leading.isEmpty)
          root.output.filter(a =>
            LeftJoinAffectedKeys.floatingOwner(a.name, a.dataType) && owner(root, a, allowPeer = false)
          )
        else candidates.filter(owner(root, _, allowPeer = true))
      // Only coarsen the read. Compare and publish changed tuples using
      // the original partition (including a date or other payload key).
      val composite = primary.size > 1 && primary.size < localKeys.size && !strictLookup
      if (composite) profile.appendStep("window_shared_group_keys", s"fields=${primary.size}", 0L)
      val first  = firstLookupOwner(selected)
      val fields = if (first.nonEmpty) first else rawOwner(selected).fold(selected)(Seq(_))
      prove(fields.nonEmpty, "No stored window owner")
      // A self-join can read by one owner shared by many rows. Write by its stored
      // peers as well, so unchanged siblings stay in place. Never probe by them.
      val selfJoin = refreshType == RefreshTypeCode.WindowPartition && leading.isEmpty && extrema.isEmpty &&
        fields.size == 1 && cut.sources.size == 1 && sources.size() > 1 && root.exists(_.isInstanceOf[Join])
      val written =
        if (lookupGroup || composite) localKeys
        else if (first.nonEmpty) selected
        else if (selfJoin) candidates.filter(a => fields.contains(a) || owner(root, a, allowPeer = true))
        else fields
      writeKeys = written.map(_.name)
      val preserved = leading.flatMap(_ => preservedPrefix(root, fields)).filter(_ => emptyOrdinal)
      // Narrow discovery reads independently of the tuple used to diff and publish.
      val (readFields, affectedKeys) = singleLookupOwner(fields) match {
        case Some((field, domain)) => Seq(field) -> domain
        case None =>
          val keys = preserved match {
            case Some((input, keys)) => affected(input, keys).getOrElse(LocalRelation(fields))
            case None =>
              affected(root, fields)
                .orElse(added.map(_ => LocalRelation(fields)))
                .getOrElse(throw new Unproven("No tracked window changes"))
          }
          fields -> keys
      }
      // Only the owner domain is a set. Common CTE prefixes in separate UNION
      // arms often yield the same change plan. Read each such key source once,
      // without changing the multiplicities of any rows in the defining query.
      val unique = affectedKeys match {
        case _: Union =>
          val seen = mutable.HashSet.empty[LogicalPlan]
          val arms = unionArms(affectedKeys).filter(p => !p.deterministic || seen.add(p.canonicalized))
          if (arms.size == 1) arms.head else Union(arms)
        case other => other
      }
      val keys = share(rows(unique).toDF(readFields.map(_.name): _*).distinct().queryExecution.analyzed)
      probe(readFields, keys).copy(bounds = bound(keys, clustered)) -> writeKeys
    }

    def lookupRows(target: StructType): Slice = {
      prove(rowLocalPrefix(root), "Cannot trace staged changes through a non-local lookup")
      scoped(target, Some("openivm_left_key"))
    }

    // A shared input can feed both the driving rows and an aggregated
    // window lookup. If the bag of every column read by either occurrence
    // is unchanged, it cannot move any owner on either side of the join.
    def sameWindowInputs(): Boolean = {
      if (
        feeds.size != 1 || rawChanges.size != 1 || extrema.nonEmpty ||
        !root.exists(_.isInstanceOf[Aggregate]) || !root.exists(_.isInstanceOf[Join])
      ) return false
      val name = rawChanges.head._1
      if (root.collect { case n if name == sources.get(n) => n }.size < 2) return false
      val schema = cut.sources.find(_.name == name).get.schema
      val sign   = CdfChangePropagation.SignColumn
      if (schema.exists(f => f.name.equalsIgnoreCase("_change_type") || f.name.equalsIgnoreCase(sign))) return false
      validateRoot
      val used = scala.util
        .Try(CdfNetChangeGrouping.readColumns(root, n => Option(sources.get(n)), Set(name)))
        .toOption
        .flatMap(_.get(name))
        .filter(names => names.nonEmpty && names.size < schema.size)
      used.exists { columns =>
        val changes = rawChanges(name)().withColumn(sign, NetProjection.changeWeight)
        CdfNetChangeGrouping.projectionUnchanged(changes, columns)
      }
    }

    // An existing winner proves membership in the unchanged inner join. If nothing above the
    // rank depends on its order except the projected order itself, each lookup row (including
    // duplicates and null extensions) survives with just that value replaced.
    def appendedWinners(
        stored: DataFrame,
        located: => Option[DataFrame]
    ): Option[(LocalRelation, LocalRelation, LocalRelation)] = {
      val budget = BroadcastBoundedSides.budget(spark.sessionState.conf, Some(keyBudget(spark.sessionState.conf)))
      if (!appendWinner || dry || extrema.nonEmpty || budget <= 0L || feeds.size != 1) return None
      val (name, feedRows) = feeds.head
      def local(frame: DataFrame, label: String): Option[LocalRelation] = {
        val execution = frame.queryExecution
        SQLExecution.withNewExecutionId(execution, Some(label)) {
          val (n, _, data) = stagedKeys(execution.toRdd, budget, keepKeys = true)
          if (n > 0 && n == data.size) Some(LocalRelation(execution.analyzed.output, data)) else None
        }
      }
      for {
        shape <- winnerShape(root, name, n => Option(sources.get(n)))
        (key, order, ki, oi) = shape
        if root.output.map(a => a.name -> a.dataType) == stored.schema.fields.toSeq.map(f => f.name -> f.dataType)
        if Set(key.name, order.name).size == 2 && Seq(key, order).forall(a =>
          feedRows.schema.fields.count(f => f.name.equalsIgnoreCase(a.name)) == 1 &&
            feedRows.schema.fields.exists(f => f.name == a.name && f.dataType == a.dataType)
        )
        positions <- located
        _ = validateRoot
        arrivals <- local(
          feedRows.select(Seq(key, order).map(a => feedRows.col(DistinctPresence.quote(a.name))): _*),
          "window_arrivals"
        )
        if arrivals.data.forall(r => !r.anyNull)
        best = arrivals.data.groupBy(_.getInt(0)).map { case (k, rs) => k -> rs.map(_.getInt(1)).max }
        old <- local(positions, "window_winners")
        groups = old.data.filterNot(_.isNullAt(ki)).groupBy(_.getInt(ki))
        if best.keys.forall(k =>
          groups.get(k).exists(rs => rs.forall(r => !r.isNullAt(oi) && r.getInt(oi) == rs.head.getInt(oi)))
        )
      } yield {
        val changed       = best.filter { case (k, v) => v > groups(k).head.getInt(oi) }
        val removed       = changed.keysIterator.flatMap(groups).toVector
        val projectStored = UnsafeProjection.create(old.output.take(stored.schema.size), old.output)
        val updated = removed.map { row =>
          val result = projectStored(row).copy()
          result.setInt(oi, changed(row.getInt(ki)))
          result
        }
        val keys = changed.keysIterator.map(k => InternalRow(k)).toVector
        (
          LocalRelation(Seq(old.output(ki)), keys),
          LocalRelation(old.output.take(stored.schema.size), updated),
          LocalRelation(old.output, removed)
        )
      }
    }

    // A constant leading member plus one rank-one dedupe over a single
    // changing table. Multiplicity alone cannot change any displayed rank.
    def sameRankMembers(): Boolean = {
      import org.apache.spark.sql.functions.{coalesce, col, count, lit, sum}
      if (
        cut.sources.size != 1 || rawChanges.size != 1 || sources.size() != 1 ||
        cut.sources.head.schema.exists(_.name.equalsIgnoreCase("_change_type"))
      ) return false
      val name    = cut.sources.head.name
      val input   = sources.keySet().iterator().next()
      val windows = root.collect { case w: Window => w }
      if (windows.size != 1 || !rawChanges.contains(name)) return false
      def simple(n: LogicalPlan): Boolean = sources.containsKey(n) || (stableInput(n) && (n match {
        case _: Project | _: Filter | _: SubqueryAlias | _: Sort | _: Window => simple(n.children.head)
        case u: Union if !u.byName && !u.allowMissingCol                     => u.children.forall(simple)
        case _: OneRowRelation                                               => true
        case _                                                               => false
      }))
      if (!simple(root) || !windows.head.child.exists(sources.containsKey)) return false
      validateRoot
      if (firstOnly.get(windows.head) != java.lang.Boolean.TRUE) return false
      val names = CdfNetChangeGrouping
        .readColumns(root, n => Option(sources.get(n)), Set(name))
        .getOrElse(name, Set.empty[String])
      val fields = cut.sources.head.schema.fields.filter(f => names(f.name)).toSeq
      if (fields.isEmpty || fields.size != names.size || !fields.forall(f => CdfNetChangeGrouping.supports(f.dataType)))
        return false
      def cols         = fields.zipWithIndex.map { case (f, i) => CdfNetChangeGrouping.key(f).as("member_key_" + i) }
      val namesByIndex = fields.indices.map(i => "member_key_" + i)
      val keys         = namesByIndex.map(col)
      val net = rawChanges(name)()
        .select(cols :+ NetProjection.changeWeight.as("change"): _*)
        .groupBy(keys: _*)
        .agg(sum("change").as("net"))
        .filter(col("net") =!= lit(0L))
      // Count the stored rows of the touched tuples alone, before the join: a tuple can have millions of them.
      val touched = net.select(namesByIndex.map(k => col(k).as("touched_" + k)): _*)
      val held = rows(input)
        .select(cols: _*)
        .join(touched, namesByIndex.map(k => col(k) <=> col("touched_" + k)).reduce(_ && _), "left_semi")
        .groupBy(keys: _*)
        .agg(count(lit(1L)).as("held"))
      val on = namesByIndex.map(k => net(k) <=> held(k)).reduce(_ && _)
      // Only a touched tuple crossing zero changes the set. For signed
      // weight n and post-image count c the pre-image count is c - n.
      // Both must be positive for every nonzero n, including NULL keys.
      net
        .join(held, on, "left_outer")
        .select(net("net"), coalesce(held("held"), lit(0L)).as("current"))
        .where(col("current") === 0L || col("current") <= col("net"))
        .isEmpty
    }

    private def numberWithinOwners(scope: PrivateOrdinal.Scope): (DataFrame, DataFrame) = {
      def field(n: LogicalPlan): Attribute = {
        val name   = scope.inputs(sources.get(n))
        val fields = n.output.filter(a => a.name == name && a.dataType == scope.output.dataType)
        prove(fields.size == 1, "Ambiguous private ordinal key")
        fields.head
      }
      // ROW_NUMBER uses an Int. The input to DISTINCT is a projection/filter
      // of one pinned source, so its row count bounds the largest ordinal.
      if (!dry) prove(rows(scope.numbered).count() <= Int.MaxValue, "Private ordinal can overflow")
      val inputs = root.collect { case n if sources.containsKey(n) => n }.groupBy(n => sources.get(n))
      val images = inputs.values.toSeq.flatMap(ns => affected(ns.head, Seq(field(ns.head))))
      prove(images.nonEmpty, "Missing private ordinal input")
      val keys = stage(
        rows(images.reduce((l, r) => Union(l, r))).toDF(scope.output.name).distinct(),
        "window_ordinal_owners"
      ).rows
      val domain = keys.queryExecution.analyzed
      val scoped = root.transformUp { case n if sources.containsKey(n) => Domain(Seq(field(n)), domain).restrict(n) }
      keys -> rows(scoped)
    }

    /** The rows of a recomputed group that holds at most one row, such as a COUNT(*) over all of a grouped join's
      * groups, read whole from the pinned input. Such a view keeps no owner to repair it by: any change can move its
      * row (#498).
      */
    def oneRow: Boolean = refreshType == RefreshTypeCode.GroupRecompute && root.maxRows.exists(_ <= 1L)

    def wholeRow: Option[DataFrame] = if (oneRow) Some(rows(root)) else None

    def repeatable(meta: MvMetadata): Boolean = RepairLimit.repeatable(meta, root)

    def priorKeysAbsent(stored: DataFrame, candidates: DataFrame): Boolean = {
      val keys = stored.select(candidates.columns.toIndexedSeq.map(k => stored.col(DistinctPresence.quote(k))): _*)
      rows(UnionRepairKeys.restrict(keys, candidates).queryExecution.analyzed).isEmpty
    }

    def disjointAppend: Option[(DataFrame, Seq[String])] = {
      if (
        dry || feeds.size != 2 || sources.size() != 2 || extrema.nonEmpty ||
        !before.readsOnlySnapshots || !cut.readsOnlySnapshots || before.hasLogicalInputs || cut.hasLogicalInputs ||
        spark.sessionState.conf.ignoreMissingFiles || spark.sessionState.conf.ignoreCorruptFiles ||
        MvDeterminism.varyingExpressions(query).nonEmpty
      ) return None
      val unsorted = root.transformDown { case s: Sort if !s.global => s.child }
      def join(n: LogicalPlan): Option[Join] = n match {
        case j: Join if j.joinType == LeftOuter || j.joinType == Inner => Some(j)
        case _: Project | _: Filter | _: SubqueryAlias                 => join(n.children.head)
        case _                                                         => None
      }
      // A join operand must pass unchanged through every lower rank as a partition column.
      def origin(n: LogicalPlan, a: Attribute): Option[(String, String)] =
        if (!n.outputSet.contains(a)) None
        else if (sources.containsKey(n)) {
          def physical(p: LogicalPlan, v: Attribute): Option[String] = p match {
            case project: Project => WindowRankOne.atWindow(v, List(project)).flatMap(physical(project.child, _))
            case s: SubqueryAlias => physical(s.child, v)
            case l: org.apache.spark.sql.execution.datasources.LogicalRelation if l.outputSet.contains(v) =>
              Some(v.name)
            case _ => None
          }
          physical(n, a).map(sources.get(n) -> _)
        } else
          n match {
            case p: Project => WindowRankOne.atWindow(a, List(p)).flatMap(origin(p.child, _))
            case w: Window if w.partitionSpec.exists(_.semanticEquals(a)) => origin(w.child, a)
            case _: Generate | _: Filter | _: SubqueryAlias | _: Sort     => origin(n.children.head, a)
            case _                                                        => None
          }
      for {
        ranked <- WindowRankOne.exposedOwners(unsorted)
        (w, keys) = ranked
        j <- join(w.child)
        pairs = UnionRepairKeys
          .equalities(j, j.right)
          .collect {
            case (l: Attribute, r: Attribute, _) if j.left.outputSet.contains(l) =>
              for (a <- origin(j.left, l); b <- origin(j.right, r) if a._1 != b._1) yield a -> b
          }
          .flatten
        if pairs.nonEmpty
        _ = validateRoot
        slice <- WindowAppendCut.select(spark, before, cut, pairs)
      } yield slice.initialRows(spark, query) -> keys
    }

    /** The view's rows at the end of the cut, not restricted to any owner. */
    def wholeView: DataFrame = rows(root)

    /** Whether the keys are what whole rows show, as of a UNION, rather than an owner of many rows. */
    def keyedByRow: Boolean = refreshType == RefreshTypeCode.GroupRecompute && query.exists(_.isInstanceOf[Union])

    /** The rows of `stored`, a table of `bytes`, that hold one of `keys`. */
    def owned(stored: DataFrame, bytes: Long, keys: DataFrame): DataFrame = {
      val held = UnionRepairKeys.restrict(stored, keys)
      if (bytes < spark.sessionState.conf.getConf(SQLConf.RUNTIME_BLOOM_FILTER_APPLICATION_SIDE_SCAN_SIZE_THRESHOLD))
        held
      else rows(held.queryExecution.analyzed)
    }

    def uniqueOwners(keys: DataFrame): Boolean = {
      val names    = keys.columns.toSet
      val unsorted = root.transformDown { case s: Sort if !s.global => s.child }
      WindowRankOne.uniqueOn(unsorted, unsorted.output.filter(a => names(a.name)), allowNested = true)
    }

    def scoped(
        target: StructType,
        leading: Option[String],
        emptyOrdinal: => Boolean = false,
        head: Option[Snapshot] = None
    ): Slice = {
      def sameKey(pair: (DataFrame, DataFrame)): Slice = Slice(pair._1, pair._2, pair._1.columns.toSeq)
      if (refreshType == RefreshTypeCode.GroupRecompute && query.exists(_.isInstanceOf[Union]))
        return sameKey(distinctUnion(target, head))
      val scope =
        if (refreshType == RefreshTypeCode.WindowPartition && leading.isEmpty)
          PrivateOrdinal.analyze(root, n => Option(sources.get(n)), stableInput)
        else None
      val slice = scope match {
        case Some(proof) => sameKey(numberWithinOwners(proof))
        case None =>
          val (domain, identity) = ownerKeys(leading, emptyOrdinal)
          val keys               = rows(domain.keys)
          added.fold(Slice(keys, rows(read(root, domain, old = false)), identity)) { more =>
            Slice(keys, rows(withAdded(root, domain, more)), identity, Some(isAdded.name))
          }
      }
      val output = slice.added.fold(slice.current)(slice.current.drop(_))
      require(UnionRepairKeys.matches(slice.keys, output, target), "Window output schema changed")
      slice
    }
  }

  // A match inside a joined lookup can move its enclosing owner even when
  // the new lookup row matches no owner. Reconstruct the prior input only
  // when tracing such a key needs both images, not for a left-deep probe.
  def withStagedLookupKeys(
      spark: SparkSession,
      meta: MvMetadata,
      cut: CdfCreateSnapshots.Captured,
      active: Set[String],
      pins: Seq[SparkTimeTravelSql.ResolvedSnapshotPin],
      query: LogicalPlan,
      target: StructType
  )(apply: (DataFrame, DataFrame) => Unit): Unit = {
    import org.apache.spark.sql.functions.col
    import CdfChangePropagation.SignColumn
    import DistinctPresence.quote

    val sourceOf = WindowRefreshSources
      .resolve(spark, meta.sourceTables)
      .getOrElse(throw new Unproven("Ambiguous staged lookup source"))
    val key = query.output.filter(_.name == "openivm_left_key")
    prove(
      key.size == 1 && cut.sources.forall(_.tracked) && active.subsetOf(cut.versions.keySet) &&
        !pins.exists(p => active(p.emitsResolved)) &&
        SparkTimeTravelSql.resolvedVersionPins(pins).forall { case (s, v) => cut.versions.get(s).contains(v) },
      "Incomplete staged lookup coverage"
    )
    val feeds = active.iterator.map { name =>
      name -> spark.table(quote(StagingDeltaView.deltaViewName(name)))
    }.toMap
    // Regroup only the columns that determine the owner and its predicates.
    // Unused input payloads need not be comparable (for example a MAP).
    lazy val needed = RetainedProjection.derive(Project(key, query), sourceOf)
    def previous(source: CdfCreateSnapshots.Source, changes: DataFrame): DataFrame = {
      val projection = needed
        .getOrElse(source.name, throw new Unproven("Missing lookup preimage"))
        .copy(predicate = None)
      val columns = projection.columns
      prove(
        columns.nonEmpty && projection
          .schema(source.schema)
          .fields
          .forall(f => CdfNetChangeGrouping.supports(f.dataType)),
        "Unsafe lookup preimage"
      )
      val raw     = CdfCreateSnapshots.readSnapshot(spark, source)
      val names   = MvProjectionSource.outputNames(spark, source.name)
      val current = MvProjectionSource.project(raw, source.schema, names = names)
      val inverse = changes.select(
        (columns.map(n => col(quote(n))) :+
          (-col(SignColumn).cast("long")).as(SignColumn)): _*
      )
      projection.restore(NetProjection.replacement(projection.select(current), inverse), source.schema)
    }
    val prior = cut.withInputs(cut.sources.flatMap { source =>
      feeds.get(source.name).map(changes => source.name -> (() => previous(source, changes)))
    }.toMap)
    val planner = new Planner(
      spark,
      query,
      cut,
      prior,
      feeds,
      RefreshTypeCode.SimpleProjection,
      equalPayloads = () => viewKeepsEqual(spark, meta, query)
    )
    try {
      val Slice(keys, current, _, _) = planner.lookupRows(target)
      // A temp view is lazy. Evaluate the full payload before the callback can guard or delete old rows.
      val fresh = planner.stage(current, s"${planner.kind}_selected_rows")
      cut.verify(spark)
      apply(keys, fresh.rows)
    } finally planner.release()
  }

  def containsText(dataType: DataType): Boolean = dataType match {
    case _: StringType          => true
    case ArrayType(element, _)  => containsText(element)
    case MapType(key, value, _) => containsText(key) || containsText(value)
    case s: StructType          => s.fields.exists(f => containsText(f.dataType))
    case _                      => false
  }

  private def signedImages(changes: DataFrame, schema: StructType): DataFrame = {
    val columns = schema.fieldNames.toIndexedSeq.map(n => changes.col(DistinctPresence.quote(n)))
    changes.select(columns :+ NetProjection.changeWeight.cast("long"): _*)
  }

  /** The rows whose count the changes move, by their bytes, each with the difference. */
  private def netRows(signed: DataFrame, schema: StructType): RDD[(InternalRow, Long)] =
    signed.queryExecution.toRdd
      .mapPartitions { rows =>
        val image = UnsafeProjection.create(schema)
        rows.map(row => (image(row).copy(): InternalRow) -> row.getLong(schema.size))
      }
      .reduceByKey((a, b) => Math.addExact(a, b))
      .filter(_._2 != 0L)

  def withChangedImages(current: DataFrame, prior: DataFrame)(use: (DataFrame, Boolean) => Unit): Unit = {
    val schema = current.schema
    val fields = schema.fieldNames.toSeq.map(DistinctPresence.quote)
    val signed = current.selectExpr(fields :+ "1L": _*).union(prior.selectExpr(fields :+ "-1L": _*))
    val counts = signed.queryExecution.toRdd
      .mapPartitions { rows =>
        val image = UnsafeProjection.create(schema)
        rows.map { row =>
          val weight = if (row.getLong(schema.size) > 0L) (1L, 0L) else (0L, 1L)
          (image(row).copy(): InternalRow) -> weight
        }
      }
      .reduceByKey { (a: (Long, Long), b: (Long, Long)) =>
        (Math.addExact(a._1, b._1), Math.addExact(a._2, b._2))
      }
      .persist(org.apache.spark.storage.StorageLevel.MEMORY_AND_DISK)
    try {
      val (cancels, changed) = counts.values.aggregate((false, false))(
        (flags, count) => (flags._1 || (count._1 > 0L && count._2 > 0L), flags._2 || count._1 != count._2),
        (a, b) => (a._1 || b._1, a._2 || b._2)
      )
      val changes = counts.flatMap { case (row, (in, out)) =>
        val count = Math.subtractExact(in, out)
        val kind  = org.apache.spark.unsafe.types.UTF8String.fromString(if (count > 0) "insert" else "delete")
        val image: InternalRow = new JoinedRow(row, InternalRow(kind))
        Iterator.iterate(0L)(_ + 1L).takeWhile(_ < Math.abs(count)).map(_ => image)
      }
      if (changed)
        use(
          StreamingDatasetAccess
            .fromInternalRows(current.sparkSession, changes, schema.add("_change_type", StringType)),
          cancels
        )
    } finally {
      counts.unpersist()
    }
  }

  // Key discovery needs one copy of each surviving image. Group by the source bytes
  // (including floating-point bits), before Catalyst can push a partial filter or
  // projection onto values that existed only between the two cuts.
  private def netUnionImages(changes: DataFrame, schema: StructType): DataFrame = {
    val signed = signedImages(changes, schema)
    val frame =
      StreamingDatasetAccess.fromInternalRows(changes.sparkSession, netRows(signed, schema).map(_._1), schema)
    // Netting only drops rows, so the images are no larger than the changes read.
    BroadcastBoundedSides
      .bound(signed.queryExecution.optimizedPlan)
      .fold(frame)(bytes => sized(frame, Statistics(bytes)))
  }

  val MissingSettings = "sql_settings_missing"

  /** Whether an older build created this INCREMENTAL STRICT view without recording its SQL settings, so that every
    * incremental refresh refuses it until it is rebuilt once. A view with a Delta subscription is not rebuilt for that.
    */
  def lacksSettings(meta: MvMetadata): Boolean =
    meta.refreshPolicy == RefreshPolicy.IncrementalStrict && !meta.properties.contains(ClockedCdf.Property) &&
      !meta.properties.contains(DeltaSourcePolicy.Property) && (meta.refreshType match {
        case RefreshTypeCode.FullRefresh | RefreshTypeCode.Static | RefreshTypeCode.ClockWindowRecompute => false
        case RefreshTypeCode.WindowPartition => !meta.properties.contains(WindowSettingsKey)
        case _                               => !SettingsKeys.exists(meta.properties.contains)
      })

  private def missingSettings(meta: MvMetadata, kind: String): Nothing = {
    val view = MvCommandHelper.sqlIdent(meta.name)
    throw new Unproven(
      s"Missing $kind SQL settings, because an older build created $view. Rebuild it once: run REFRESH MATERIALIZED " +
        s"VIEW $view FULL, or repeat its CREATE MATERIALIZED VIEW IF NOT EXISTS, which does the same"
    )
  }

  def requireWindowBaseline(meta: MvMetadata): String =
    meta.properties.getOrElse(WindowSettingsKey, missingSettings(meta, "window"))

  def requireSettings(spark: SparkSession, meta: MvMetadata, analyzed: => LogicalPlan): Unit = {
    // Preimages must reproduce the stored keys. A session can change the
    // meaning of deterministic expressions such as CAST(ts AS DATE) or size(NULL).
    val baseline =
      if (meta.refreshType == RefreshTypeCode.WindowPartition) requireWindowBaseline(meta)
      else
        meta.properties.get(SettingsKey).orElse(meta.properties.get(IncrementalSettingsKey)).getOrElse {
          val kind = meta.refreshType match {
            case RefreshTypeCode.GroupRecompute   => "grouped"
            case RefreshTypeCode.SimpleProjection => if (outerJoin(analyzed)) "outer join" else "projection"
            case RefreshTypeCode.AggregateGroup | RefreshTypeCode.SimpleAggregate | RefreshTypeCode.AggregateHaving =>
              "aggregate"
            case _ => "incremental"
          }
          missingSettings(meta, kind)
        }
    prove(
      baseline.startsWith(s"${SparkRelease(spark.version)}:semantic:") || baseline.startsWith(spark.version + ":"),
      s"Spark version changed; recreate the view on this runtime (saved ${baseline.takeWhile(_ != ':')}, current ${spark.version})"
    )
    if (!matchesSettings(spark, baseline, analyzed)) {
      val differs = settingsDifference(spark, baseline, analyzed)
      throw new Unproven(
        "Restore the baseline spark.sql.* settings and defaults (including spark.sql.session.timeZone and " +
          s"spark.sql.legacy.sizeOfNull), run ${MvCommandHelper.fullRefreshRecovery("...")} or recreate the view" +
          (if (differs.isEmpty) "" else differs.mkString(" (the baseline matches with ", ", ", ")"))
      )
    }
  }

  // Diagnostics only: name a public setting, or the binary style, whose change reproduces the baseline.
  private val namedSettings = Seq(
    "spark.sql.ansi.enabled",
    "spark.sql.legacy.sizeOfNull",
    "spark.sql.datetime.java8API.enabled"
  )

  private def settingsDifference(spark: SparkSession, baseline: String, plan: LogicalPlan): Seq[String] =
    recorded(spark, baseline).toSeq.flatMap { scope =>
      val semantic = baseline.contains(":semantic:")
      effectiveInputs(
        spark,
        SqlSettingsDigestInput.unusedCatalogOptions(spark, Seq(plan)),
        semantic,
        plan
      ).flatMap { input =>
        if (
          scope.raw && formatsBinary(plan) &&
          baseline.startsWith(scope.digest(spark, input, exact = false, semantic = semantic))
        )
          Seq("the binary output style excluded, but this refresh plan renders binary values as text")
        else
          namedSettings
            .filterNot(scope.excluded)
            .filter { key =>
              Seq(input - key, input.updated(key, "true"), input.updated(key, "false"))
                .exists(candidate => candidate != input && scope.matches(spark, candidate, baseline, plan))
            }
            .map(key => s"a different $key")
      }.distinct
    }

  private[commands] def comparableResult(schema: StructType, keys: Seq[String]): Boolean =
    WindowActiveKeys.comparable(schema, keys) && !schema.exists(f =>
      f.name.equalsIgnoreCase("openivm_active_sign") || f.name.equalsIgnoreCase("openivm_active_net")
    )

  // Determinism alone does not make a predicate safe on transient change images.
  private[commands] def safeProbe(e: Expression): Boolean = candidateProbe(e, jsonKey = false)

  private def candidateProbe(e: Expression, jsonKey: Boolean): Boolean = e match {
    // Only the discovery projection may decode a JSON key. Never move a
    // computed path, numeric conversion or its source filter across a join.
    case g: GetJsonObject if jsonKey && g.children.last.isInstanceOf[Literal] => g.children.forall(safeProbe)
    case _: Attribute | _: Literal                                            => true
    case c: Cast                                                              =>
      // A temporal upcast can overflow when converting days to microseconds.
      val from     = c.child.dataType
      val to       = c.dataType
      val widening = from.isInstanceOf[NumericType] && to.isInstanceOf[NumericType] && Cast.canUpCast(from, to)
      (from == to || from == NullType || widening || (from == StringType && to == BinaryType)) && candidateProbe(
        c.child,
        jsonKey
      )
    case _: BinaryComparison | _: And | _: Or | _: Not | _: In | _: InSet | _: IsNull | _: IsNotNull | _: If |
        _: CaseWhen | _: Coalesce | _: NullIf | _: Lower | _: Upper | _: StringTrim | _: GetStructField =>
      e.children.forall(candidateProbe(_, jsonKey))
    case other if SparkExpressionCompat.isCommonExpressionBinding(other) =>
      other.children.forall(candidateProbe(_, jsonKey))
    case _ => false
  }

  // The existing key proof can replace a whole output bucket. Pushing that key below
  // every aggregate additionally requires one inherited owner shared by all lookups.
  def groupedInput(root: LogicalPlan): Option[ClockedCdf.Plan] = {
    def aligned(node: LogicalPlan, key: Expression, belowGroup: Boolean, probes: Terms = Nil): Boolean =
      key.references.nonEmpty && key.references.subsetOf(node.outputSet) && (node match {
        case p: Project =>
          def expand(e: Expression) = through(e, p.output, p.projectList)
          aligned(p.child, expand(key), belowGroup, probes.map(expand))
        case f: Filter                  => aligned(f.child, key, belowGroup, f.condition +: probes)
        case _: SubqueryAlias | _: Sort => aligned(node.children.head, key, belowGroup, probes)
        case g: Generate if belowGroup && !g.outer && g.generator.isInstanceOf[Stack] =>
          // Generated filters stay above STACK, but the owner moves below them.
          aligned(g.child, key, belowGroup, Seq(key))
        case _ if belowGroup => WindowRefreshSources.identifier(node).isDefined && probes.forall(safeProbe)
        case a: Aggregate if a.groupingExpressions.size == 1 =>
          val group = a.groupingExpressions.head
          // sourceRows can replay a HAVING or outer filter expressed entirely in grouping keys.
          val replayed =
            probes.map(through(_, a.output, a.aggregateExpressions)).filter(functionOf(_, a.groupingExpressions))
          group.semanticEquals(through(key, a.output, a.aggregateExpressions)) && aligned(
            a.child,
            group,
            belowGroup = true,
            probes = replayed
          )
        case j: Join if j.joinType == LeftOuter =>
          UnionRepairKeys.equalities(j, j.right) match {
            case Seq((left, right, _)) if key.semanticEquals(left) =>
              aligned(j.left, left, belowGroup = false) && aligned(j.right, right, belowGroup = false)
            case _ => false
          }
        case _ => false
      })

    if (!root.exists(_.isInstanceOf[Join]) || !comparableResult(root.schema, Nil) || root.exists(n => !stableInput(n)))
      None
    else
      root.output
        .find(a => CdfNetChangeGrouping.lossless(a.dataType) && aligned(root, a, belowGroup = false))
        .map(a => GroupedInput(root, a.name))
  }

  private final case class GroupedInput(frozen: LogicalPlan, owner: String) extends ClockedCdf.Plan {
    val refreshType                                    = RefreshTypeCode.GroupRecompute
    val refreshTypeName                                = "GROUP_RECOMPUTE"
    val reason                                         = "group_recompute_keys"
    override def byteExactOwnerProbes: Boolean         = true
    override def unchanged(previous: Instant): Boolean = true

    def changes(input: ClockedCdf.Inputs): Option[ClockedCdf.Update] = Some(
      ClockedCdf.Update(
        reason,
        () => {
          val feeds = input.batches.map(b => b.baseTable -> input.read(b)).toMap
          prove(
            feeds.size == input.batches.size && feeds.keySet == input.meta.sourceTables.toSet,
            "Incomplete grouped input coverage"
          )
          val planner =
            new Planner(
              input.spark,
              frozen,
              input.pinned,
              input.before,
              feeds,
              refreshType,
              profile = input.profile,
              equalPayloads = () => viewKeepsEqual(input.spark, input.meta, frozen)
            )
          publish(planner, input.meta, input.target, None, input.profile, Some(owner)) { (keys, rows, _, _, located) =>
            if (!located(rows)) WindowActiveKeys.replaceKeys(input.target, keys, rows)
          }
        }
      )
    )
  }

  private def unread(spark: SparkSession, schema: StructType): DataFrame =
    StreamingDatasetAccess.fromInternalRows(spark, spark.sparkContext.emptyRDD[InternalRow], schema)

  /** The inputs whose change the STRICT refresh of `definition` couldn't trace to the window partitions it repairs, with
    * the refresh's reason. CREATE and EXPLAIN build the owner trace and the read a refresh builds, for a change to each
    * input alone and then to every input together, so a refusal names a single input wherever one suffices. They read
    * no rows: a change, and each set of keys a refresh would stage, is an unread relation of the same columns, and a
    * key with no lookup row is taken to reach an owner. A check of the
    * rows themselves, such as a tie between shared values, stays with the refresh. Unless `fixedOwners` says every
    * refresh picks the window's owners as this trace does, only a refusal that doesn't depend on them counts.
    */
  def untraced(
      spark: SparkSession,
      definition: LogicalPlan,
      refreshType: Int,
      sources: Seq[String],
      schemas: Map[String, StructType],
      prefix: Seq[String],
      fixedOwners: Boolean
  ): Option[(Seq[String], String)] = {
    val query = windowQuery(definition)
    val cut   = CdfCreateSnapshots.capture(spark, sources, schemas, Nil, query)
    val ordinal =
      if (refreshType != RefreshTypeCode.WindowPartition) None
      else
        OrdinalSuffix.analyze(
          query,
          composite = true,
          scopedInputs = true,
          prefix = Some(OrdinalSuffix.Recorded(prefix))
        )
    val inputs = cut.sources.filter(_.tracked)
    (inputs.map(Seq(_)) :+ inputs).distinct.iterator
      .map { changed =>
        val feeds = changed.map { source =>
          val feed = source.schema
            .add("_change_type", StringType)
            .add("_commit_version", LongType)
            .add("_commit_timestamp", TimestampType)
          source.name -> unread(spark, feed)
        }.toMap
        try {
          val planner = new Planner(spark, ordinal.fold(query)(_.unnumbered), cut, cut, feeds, refreshType, dry = true)
          try {
            // A view of one row is read whole, so the refresh traces no owner for it.
            if (!planner.oneRow) planner.scoped(query.schema, leadingOwner(ordinal, None))
            None
          } catch {
            case e: Unproven if fixedOwners || !planner.pickedOwners => Some(changed.map(_.name) -> e.reason)
          }
        } catch { case NonFatal(_) => None }
      }
      .collectFirst { case Some(found) => found }
  }

  def refresh(
      spark: SparkSession,
      meta: MvMetadata,
      view: String,
      target: String,
      analyzed: LogicalPlan,
      schemas: Map[String, StructType],
      locked: Map[String, CdfChangePropagation.ResolvedSource],
      batches: Map[String, CdfChangeBatch],
      feeds: Map[String, DataFrame],
      layouts: Map[String, RefreshPolicyTransition.LayoutBatch],
      lookupInserts: Boolean,
      profile: RefreshProfile,
      joinedOwner: Set[String],
      leadingPredicate: DataFrame => Option[String],
      aged: AgedCdf.Feeds = Map.empty
  )(replace: Replace): Unit = {
    val query = windowQuery(analyzed)
    // Outer projections already checked their baseline before choosing a writer.
    if (meta.refreshType != RefreshTypeCode.SimpleProjection) requireSettings(spark, meta, analyzed)
    val capture = CdfCreateSnapshots.capture(spark, meta.sourceTables, schemas, Nil, query, locked)
    prove(capture.sources.forall(_.tracked) && batches.keySet == feeds.keySet, "Incomplete window input coverage")
    // A change to a column the query does not read, or a comment, keeps every value it reads (#297).
    lazy val read  = SourceReadColumns.of(analyzed)
    val offsets    = CdfWatermarkCatalog.getAll(spark, view, meta.sourceTables)
    val retracting = mutable.Set.empty[String]
    val starts = capture.sources.map { s =>
      val saved = meta.changeWatermarks.get(s.name).collect { case ChangeWatermark.DeltaVersion(v) => v }
      val start = saved.getOrElse(throw new Unproven("Missing window input watermark"))
      prove(offsets.get(s.name).forall(v => v >= 0 && v <= start), "Window watermark exceeds the committed cut")
      val end = batches.get(s.name).fold(start)(_.endVersionInclusive)
      require(
        start >= 0 && end <= s.version && batches.get(s.name).forall(_.startVersionExclusive == start) &&
          CdfCreateSnapshots.trackedAtCreate(meta.properties, s.name, s.dataPath, s.tableId, start),
        "Window input does not match its recorded cut"
      )
      val log = locked
        .get(s.name)
        .map(_.log)
        .orElse(DeltaTableVersion.deltaLogOption(spark, s.name))
        .getOrElse(throw new Unproven("Missing Delta window input"))
      val layout = layouts.get(s.name).flatMap(_.projectedVersion).map { version =>
        val names = MvProjectionSource.outputNames(spark, s.name)
        CdfCreateSnapshots.ProjectedLayout(version, s.schema.fieldNames.toSeq.map(names.physical))
      }
      // The signed feed carries every row a RESTORE changes. Only a commit that changes how rows are read refuses.
      val prior =
        try
          CdfCreateSnapshots.verifyChanges(
            log,
            s.tableId,
            start,
            end,
            allowMaintenance = true,
            layout = layout,
            read = read.get(s.name),
            keepContract = true,
            startUnread = aged.keysIterator.exists(_.baseTable == s.name),
            observe = (_, actions) => if (DeltaSourceChanges.mayRetract(actions)) retracting += s.name
          )
        catch { case history: CdfCreateSnapshots.UnverifiedHistory => throw new UnverifiedInput(s.name, history) }
      s.name -> (prior, end)
    }.toMap
    val cut = capture.atVersions(starts.map { case (s, (_, end)) => s -> end })
    val before = capture
      .atVersions(starts.map { case (s, (start, _)) => s -> start })
      .withCollectedHistory(spark, aged.keysIterator.map(_.baseTable).toSet)
    val ordinal =
      if (meta.refreshType == RefreshTypeCode.WindowPartition)
        OrdinalSuffix.analyze(
          query,
          composite = true,
          scopedInputs = true,
          prefix = Some(recordedPrefix(meta.properties))
        )
      else None
    val union          = meta.refreshType == RefreshTypeCode.GroupRecompute && query.exists(_.isInstanceOf[Union])
    lazy val projected = ClockedCdf.projectedSchemas(spark, query, meta.sourceTables)
    // An update of only columns the query does not read leaves images that cancel, yet each would name a key to repair
    // (#544). The caller nets the feeds it passes; the images read here are netted here.
    lazy val valueDetermined = CdfNetChangeGrouping.valueDetermined(query)
    def netted(source: CdfCreateSnapshots.Source, changes: DataFrame): DataFrame =
      if (retracting(source.name) && valueDetermined)
        NetProjection.withoutCancelledImages(changes, projected(source).fieldNames.toSeq)
      else changes
    // A string can determine a partition or a reverse lookup even if the
    // stored owner is numeric. Keep its bytes intact in both change images.
    // Record which feeds are the unmerged Delta change feed read here.
    val strictLookup =
      meta.refreshType == RefreshTypeCode.SimpleProjection && meta.refreshPolicy == RefreshPolicy.IncrementalStrict
    val signedLookup = strictLookup && !spark.sessionState.conf.ignoreMissingFiles &&
      !spark.sessionState.conf.ignoreCorruptFiles
    val signed = cut.sources.flatMap { source =>
      batches.get(source.name).map { batch =>
        val multiple = union && batch.endVersionInclusive - batch.startVersionExclusive > 1L
        // Opening another Delta scan for a numeric fact is unnecessary. Only
        // ask for the signed images if its default row could select other owners.
        lazy val changes = ClockedCdf
          .readChanges(spark, source, projected(source), batch, locked, byteExact = true, staged = aged.get(batch))
        val rows: (DataFrame, Option[() => DataFrame]) =
          // A registered layout diff already contains only endpoint images.
          if (layouts.contains(source.name)) (feeds(source.name), None)
          else if (multiple) (netUnionImages(changes, source.schema), None)
          else if (containsText(source.schema)) (netted(source, changes), Some(() => changes))
          else if (signedLookup) (feeds(source.name), Some(() => changes))
          else (feeds(source.name), None)
        source.name -> rows
      }
    }.toMap
    val planner = new Planner(
      spark,
      ordinal.fold(query)(_.unnumbered),
      cut,
      before,
      signed.map { case (name, (rows, _)) => name -> rows },
      meta.refreshType,
      rawChanges = signed.collect { case (name, (_, Some(read))) => name -> read },
      strictLookup = strictLookup,
      appendWinner =
        feeds.size == 1 && retracting.isEmpty && layouts.isEmpty && aged.isEmpty && joinedOwner.isEmpty && locked.isEmpty,
      profile = profile,
      joinedOwner =
        if (ordinal.isEmpty && meta.refreshType == RefreshTypeCode.WindowPartition) joinedOwner else Set.empty,
      equalPayloads = () => viewKeepsEqual(spark, meta, analyzed),
      clustered = PublishedTable.backingClusterKeys(meta)
    )
    WindowRepairPlanning.scoped(spark, meta.refreshType == RefreshTypeCode.WindowPartition) {
      publish(
        planner,
        meta,
        target,
        ordinal,
        profile,
        lookupInserts = lookupInserts,
        inputAppends = retracting.isEmpty && layouts.isEmpty && aged.isEmpty,
        allowDisjointSlice = !analyzed.exists(_.expressions.exists(SubqueryExpression.hasSubquery)),
        digest = query.exists(_.expressions.exists(_.exists {
          case _: Sha2 | _: Md5 => true
          case _                => false
        })),
        leadingPredicate = leadingPredicate
      )(replace)
    }
  }

  private def publish(
      planner: Planner,
      meta: MvMetadata,
      target: String,
      ordinal: Option[OrdinalSuffix],
      profile: RefreshProfile,
      groupedOwner: Option[String] = None,
      lookupInserts: Boolean = false,
      inputAppends: Boolean = false,
      allowDisjointSlice: Boolean = false,
      digest: Boolean = false,
      leadingPredicate: DataFrame => Option[String] = _ => None
  )(replace: Replace): Unit = {
    val spark = planner.spark
    val table = StatementRelations.table(spark, target)
    val log = DeltaTableVersion
      .deltaLogFromPlan(table.queryExecution.analyzed)
      .getOrElse(throw new Unproven("Missing Delta window target"))
    val head     = DeltaTableVersion.loadedSnapshot(log)
    val identity = MvCommandHelper.normalizeDeltaPath(log.dataPath) -> head.metadata.id
    // A RESTORE back to the recorded version returns the target to that version's rows and contract, as the
    // refresh's target check accepts, so only the commits after it need proof (#330).
    val provenFrom = scala.util
      .Try(
        DeltaCommitClassifier
          .unchangedSuffixStart(log, meta.lastVersion, head.version)
          .filter(restored =>
            restored > meta.lastVersion &&
              DeltaInputRefresh.compatibleTarget(
                StatementSnapshots.version(log, meta.lastVersion),
                StatementSnapshots.version(log, restored)
              )
          )
      )
      .toOption
      .flatten
      .getOrElse(meta.lastVersion)
    require(
      meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(head.metadata.id) &&
        MvCommandHelper.deltaPhysicalIdentity(spark, meta.location).contains(identity) &&
        CdfCreateSnapshots.verifyChanges(
          log,
          head.metadata.id,
          provenFrom,
          head.version,
          allowMaintenance = true
        ) == head.version,
      "Window target changed"
    )
    val window = meta.refreshType == RefreshTypeCode.WindowPartition
    val kind   = planner.kind
    val limit  = RepairLimit.of(spark, meta)
    try {
      val stored = LocatedReplace.read(spark, meta.location, head)
      def verifyTarget(): Unit = {
        planner.cut.verify(spark)
        require(
          MvCommandHelper.deltaPhysicalIdentity(spark, target).contains(identity) &&
            log.update().version == head.version,
          "Window target changed before write"
        )
      }
      // Empty CTAS can still have a Parquet file. Limit this extra check to
      // targets small enough to read for the cost of opening a file.
      lazy val emptyOrdinal = ordinal.exists(o => !o.hasConstant && o.clock.isEmpty) &&
        (SnapshotFacts.files(head) == 0L && head.numOfFiles == 0L || (EmptyWindowInputs.mayBeEmpty(head) &&
          SnapshotFacts.bytes(head) <= spark.sessionState.conf.filesOpenCostInBytes && stored.isEmpty))
      if (window && ordinal.isEmpty && planner.sameWindowInputs()) {
        verifyTarget()
        profile.appendStep("window_execution_scope", "scope=unchanged_projection;changed_keys=0;selected_rows=0", 0L)
        return
      }
      if (ordinal.exists(o => o.fixedRanks == 1L && o.clock.isEmpty) && planner.sameRankMembers()) {
        verifyTarget()
        profile.appendStep("window_execution_scope", "scope=stable_membership;changed_keys=0;selected_rows=0", 0L)
        return
      }
      planner.wholeRow match {
        case Some(whole) =>
          val fresh = planner.stage(whole, s"${kind}_whole_row", forWrite = true)
          require(
            UnionRepairKeys.matches(spark.emptyDataFrame, fresh.rows, table.schema),
            "Window output schema changed"
          )
          // A row that compares equal keeps the target as it is. One that can't be compared, such as a map, is replaced.
          val same = scala.util
            .Try(fresh.rows.exceptAll(stored).isEmpty && stored.exceptAll(fresh.rows).isEmpty)
            .getOrElse(false)
          verifyTarget()
          if (!same)
            replace(spark.emptyDataFrame, sized(fresh.rows, fresh.bytes), fresh.singleWriter, false, _ => false)
          profile.appendStep(
            s"${kind}_execution_scope",
            s"scope=whole_row;changed_keys=${if (same) 0 else 1};selected_rows=${fresh.size}",
            0L
          )
          return
        case None => ()
      }
      if (
        window && ordinal.isEmpty && !spark.sparkContext.isLocal &&
        spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_COLLECT_STATS) &&
        head.checksumOpt.fold(head.sizeInBytes)(_.tableSizeBytes) <= keyBudget(spark.sessionState.conf)
      ) {
        val copy = !spark.sessionState.conf.getConf(DeltaSQLConf.MERGE_USE_PERSISTENT_DELETION_VECTORS)
        val repair = planner.appendedWinners(
          stored,
          LocatedReplace.locate(stored, head, 256L, allowDistributed = true, wholeKeys = true, compactCopy = copy)
        )
        repair match {
          case Some((keys, fresh, removed)) =>
            val changed = StreamingDatasetAccess.ofRows(spark, keys)
            val updated = StreamingDatasetAccess.ofRows(spark, fresh)
            val held    = StreamingDatasetAccess.ofRows(spark, removed)
            verifyTarget()
            val count = keys.data.size
            if (count > 0)
              replace(
                changed,
                updated,
                true,
                false,
                rows => {
                  val files = LocatedReplace.commit(log, head, held, rows, 1, Some(changed))
                  files.foreach(n => profile.appendStep("window_located_replace", s"files=$n;writers=1", 0L))
                  files.nonEmpty
                }
              )
            profile.appendStep("window_appended_winners", s"changed_keys=$count", 0L)
            profile.appendStep(
              "window_execution_scope",
              s"scope=affected_partitions;changed_keys=$count;selected_rows=${fresh.data.size}",
              0L
            )
            return
          case None => ()
        }
      }
      if (
        window && inputAppends && ordinal.isEmpty && !DeltaInputs.recordedPolicies(meta).values.exists(_.skip) &&
        allowDisjointSlice && planner.repeatable(meta)
      ) {
        val appended = planner.disjointAppend.exists { case (slice, keys) =>
          val fresh      = planner.stage(slice, "window_append_candidates", forWrite = true)
          val staged     = unmeasuredKeys(fresh.rows, fresh.size)
          val candidates = staged.select(keys.map(k => staged.col(DistinctPresence.quote(k))): _*)
          val partitions = NetProjection.textPartitions(head).intersect(candidates.columns.toSet)
          val storedKeys = NetProjection.storedPartitions(candidates, partitions)
          val small      = storedRows(head).exists(n => fresh.size < n * LeftJoinKeyedRepairGuard.MaxAffectedFraction)
          if (
            !small || !UnionRepairKeys.matches(candidates, fresh.rows, table.schema) ||
            (fresh.size > 0L && !profile.timeStep("window_prior_key_probe")(
              planner.priorKeysAbsent(stored, storedKeys)
            ))
          ) false
          else {
            verifyTarget()
            if (fresh.size > 0) CompactCdfWrite.appendSlice(sized(fresh.rows, fresh.bytes), meta)
            profile.appendStep(
              "window_execution_scope",
              s"scope=disjoint_input_slice;changed_keys=${fresh.size};selected_rows=${fresh.size}",
              0L
            )
            true
          }
        }
        if (appended) return
      }
      // One new row can change every row of a large owner. Where the owners hold most of the view, computing it once
      // costs less than reading, comparing and replacing the rows of the owners.
      lazy val keyless = ordinal.isEmpty && groupedOwner.isEmpty && planner.extrema.isEmpty &&
        table.schema.forall(f => CdfNetChangeGrouping.supports(f.dataType))
      lazy val wholeLimit =
        if (keyless)
          storedRows(head).filter(_ >= WholeViewMinRows).map(_ * LeftJoinKeyedRepairGuard.MaxAffectedFraction)
        else None
      // A view whose owners were selected without a change to most of its rows keeps them, so that the views that read
      // its feed see only what changed.
      def writeWhole(reason: String): Boolean = {
        val rows  = planner.wholeView
        val fresh = planner.stage(ranged(rows).getOrElse(rows), s"${kind}_whole_view", forWrite = true)
        require(
          UnionRepairKeys.matches(spark.emptyDataFrame, fresh.rows, table.schema),
          "Window output schema changed"
        )
        val differs = profile.timeStep(s"${kind}_whole_view_sample")(mostlyDiffers(fresh.rows, stored))
        if (differs) {
          verifyTarget()
          replace(spark.emptyDataFrame, sized(fresh.rows, fresh.bytes), fresh.singleWriter, false, _ => false)
        }
        profile.appendStep(
          s"${kind}_whole_view",
          s"by=$reason;written=$differs;rows=${fresh.size}",
          0L
        )
        differs
      }
      def ranged(rows: DataFrame): Option[DataFrame] =
        if (window && FeatureGate.windowSnapshotCacheEnabled(spark)) PrefixRangeMin(rows).map { faster =>
          profile.appendStep("window_prefix_range_min", "", 0L)
          faster
        }
        else None
      val byInput = planner.mostlyChanged(WholeViewMinRows) && wholeLimit.nonEmpty
      if (byInput && writeWhole("input")) return
      // Any columns that compare exactly can name the rows that differ, also where the search ended before choosing some.
      val comparable = table.schema.fields.toSeq.filter(f => CdfNetChangeGrouping.lossless(f.dataType)).map(_.name)
      val applied    = limit.filter(_ => keyless && comparable.nonEmpty && planner.repeatable(meta))
      val traced = planner.limited(applied) {
        planner.scoped(
          table.schema,
          leadingOwner(ordinal, groupedOwner),
          emptyOrdinal,
          Some(head)
        )
      }
      profile.appendStep(
        s"${kind}_repair_limit",
        s"decision=${if (traced.isEmpty) "recompute" else "repair"};" +
          applied.fold(s"limit=${if (limit.isEmpty) "none" else "not_repeatable"}")(l =>
            s"limit_ms=${l.limitMs};traced_ms=${l.elapsedMs}"
          ),
        0L
      )
      // Past the limit every row of the view is compared, and the rows of the keys that differ are written as usual.
      val Slice(keys, scoped, writeFields, marker) = traced.getOrElse {
        val rows = planner.wholeView
        require(UnionRepairKeys.matches(spark.emptyDataFrame, rows, table.schema), "Window output schema changed")
        Slice(spark.emptyDataFrame, rows, if (planner.writeKeys.isEmpty) comparable else planner.writeKeys)
      }
      if (
        window && traced.nonEmpty && ordinal.isEmpty && marker.isEmpty && planner.extrema.isEmpty &&
        keys.columns.forall(writeFields.contains)
      ) {
        val partitions = NetProjection.textPartitions(head).intersect(keys.columns.toSet)
        if (partitions.nonEmpty) {
          val physical  = NetProjection.storedPartitions(keys, partitions)
          val ambiguous = partitions.iterator.map(k => physical.col(DistinctPresence.quote(k)).isNull).reduce(_ || _)
          if (!physical.where(ambiguous).isEmpty) {
            // The stored bucket cannot distinguish logical NULL and empty owners. Rank both before selecting it.
            val current = NetProjection.storedPartitions(planner.wholeView, partitions)
            val fresh =
              planner.stage(UnionRepairKeys.restrict(current, physical), "window_stored_partition", forWrite = true)
            verifyTarget()
            replace(physical.distinct(), sized(fresh.rows, fresh.bytes), fresh.singleWriter, false, _ => false)
            profile.appendStep(
              "window_execution_scope",
              s"scope=stored_partition_owners;selected_rows=${fresh.size}",
              0L
            )
            return
          }
        }
      }
      // The stored rows of the owners hold their keys' values, so a view ordered by a key column reads only the files
      // that can hold them.
      val ordered = PublishedTable.orderedBacking(meta) || planner.keyedByRow
      val candidates = (if (traced.isEmpty || !ordered) Nil else planner.keyBounds)
        .map(b => b.sql(DistinctPresence.quote(b.column)))
        .reduceOption((a, b) => s"$a AND $b")
        .fold(stored)(p => LocatedReplace.read(spark, meta.location, head, Some(p)))
      def ofOwners(rows: DataFrame): DataFrame =
        if (traced.isEmpty) rows else planner.owned(rows, SnapshotFacts.bytes(head), keys)
      planner.lookupNet.foreach(detail => profile.appendStep(s"${kind}_lookup_net", detail, 0L))
      prove(comparableResult(stored.schema, writeFields), "Unsupported window result schema")
      if (traced.nonEmpty && planner.emptyLookup(keys)) {
        verifyTarget()
        profile.appendStep(s"${kind}_execution_scope", "scope=affected_keys;changed_keys=0;selected_rows=0", 0L)
        return
      }
      val most = !byInput && traced.nonEmpty && keyCount(keys.queryExecution.analyzed)
        .filter(_ >= WholeViewMinRows * WholeViewProbeFraction)
        .exists { owners =>
          wholeLimit.exists { limit =>
            // A projection's keys far below the limit could hold most of the view only through many copies.
            if (
              (meta.refreshType == RefreshTypeCode.SimpleProjection || planner.keyedByRow) &&
              owners * FewKeysFactor <= limit
            ) false
            else if (owners <= limit && planner.uniqueOwners(keys)) {
              profile.appendStep(s"${kind}_affected_count_bound", s"rows_at_most=$owners", 0L)
              false
            } else
              profile.timeStep(s"${kind}_affected_count")(UnionRepairKeys.restrict(candidates, keys).count()) > limit
          }
        }
      if (most && writeWhole("owners")) return
      val optimized = ranged(scoped)
      // A ranked view writes these rows too when no suffix restages them, so they are measured either way.
      def select = planner.stage(
        optimized.getOrElse(scoped),
        s"${kind}_selected_rows",
        forWrite = ordinal.isEmpty,
        measure = true
      )
      // Constraint propagation copies a condition on all columns of a row for every subset that a projection renames.
      val selected = if (planner.keyedByRow) MvCommandHelper.withBoundedWritePlanning(spark)(select) else select
      def marked(name: String, added: Boolean) =
        selected.rows.where(selected.rows.col(name) === added).drop(name)
      // The rows of the added input rows. The rows read again for the owners in `keys` hold them too.
      val added = marker.map(marked(_, added = true))
      val fresh = marker.fold(selected)(name => selected.copy(rows = marked(name, added = false)))
      // Neither a stored ordinal nor an arriving row can shift the suffix.
      if (fresh.size == 0L && emptyOrdinal) {
        verifyTarget()
        profile.appendStep(s"${kind}_execution_scope", "scope=affected_partitions;changed_keys=0;selected_rows=0", 0L)
        return
      }
      // A small target and a measured repair fit one writer even when the scan ran on executors.
      val conf          = spark.sessionState.conf
      val copyOnWrite   = !conf.getConf(DeltaSQLConf.MERGE_USE_PERSISTENT_DELETION_VECTORS)
      val compactWindow = window && (copyOnWrite || !DeletionVectorUtils.deletionVectorsWritable(head))
      val compactRepair =
        !spark.sparkContext.isLocal && (compactWindow || meta.refreshType == RefreshTypeCode.SimpleProjection) &&
          conf.getConf(DeltaSQLConf.DELTA_COLLECT_STATS) &&
          fresh.bytes.exists(_ < keyBudget(conf)) &&
          head.checksumOpt.fold(head.sizeInBytes)(_.tableSizeBytes) <= keyBudget(conf)
      // Deletion vectors remove a projection's located rows by position, so a repair of any size reads the view once
      // rather than again in both scans of a MERGE.
      val vectored = (meta.refreshType == RefreshTypeCode.SimpleProjection || planner.keyedByRow) &&
        LocatedReplace.useVectors(head, spark)
      // Read the stored rows of the owners once, with their positions: their comparison and their removal both use them.
      val located =
        if (
          traced.isEmpty || ordinal.nonEmpty || planner.extrema.nonEmpty || !keys.columns.forall(writeFields.contains)
        )
          None
        else
          LocatedReplace
            .locate(
              candidates,
              head,
              fresh.size,
              allowDistributed = compactRepair || vectored,
              wholeKeys = true,
              compactCopy = compactRepair && copyOnWrite,
              anySize = vectored
            )
            .map(rows =>
              planner.stage(
                ofOwners(rows),
                s"${kind}_stored_rows",
                measure = fresh.singleWriter && added.isEmpty
              )
            )
      val (current, prior) = ordinal.flatMap { o =>
        // Staging already computed the rows; a small result need not revisit every shuffle partition to renumber it.
        val changed = sized(fresh.rows, fresh.bytes.filter(_ <= keyBudget(conf)))
        o.suffix(keys, changed, stored)
      } match {
        case Some((tail, numbered, offset)) =>
          val staged = planner.stage(numbered, "window_ordinal_suffix", forWrite = true)
          profile.appendStep("window_ordinal_suffix", s"prefix=$offset;rows=${staged.size}", 0L)
          staged -> tail
        case None => fresh -> located.fold(ofOwners(candidates))(s => LocatedReplace.rows(s.rows))
      }
      // A fixed UNION member may share the leading key, but never the positive rank.
      val fields = ordinal.filter(_.hasConstant).fold(writeFields)(o => Seq(o.rank))
      if (ordinal.exists(_.function != OrdinalSuffix.Number)) {
        val sign = DistinctPresence.SignColumn
        val net = planner.stage(
          NetProjection.consolidated(
            current.rows
              .withColumn(sign, org.apache.spark.sql.functions.lit(1L))
              .unionByName(prior.withColumn(sign, org.apache.spark.sql.functions.lit(-1L)))
          ),
          "window_changed_images",
          images = true
        )
        verifyTarget()
        if (net.size != 0L) {
          val region = prior.queryExecution.analyzed match {
            case Filter(condition, _) =>
              condition.transform { case a: AttributeReference => a.withQualifier(Nil) }.sql
            case _ => throw new Unproven("Missing window repair boundary")
          }
          val leading = ordinal.get.order.head
          val changed = leadingPredicate(net.rows.select(net.rows.col(DistinctPresence.quote(leading))).distinct())
          CompactCdfWrite.publishWindowImages(
            sized(changed.fold(current.rows)(current.rows.where), current.bytes),
            NetProjection.images(net.rows),
            meta,
            head.version,
            changed.fold(region)(keys => s"($region) AND ($keys)")
          )
        }
        profile.appendStep(
          "window_execution_scope",
          s"scope=affected_partitions;changed_tuples=${net.size};selected_rows=${fresh.size}",
          0L
        )
        return
      }
      // Matching counts only nominate this shortcut. Even a new day can share a digest with an old
      // winner, so prove disjointness on the complete null-safe owner keys at the pinned target.
      if (
        window && inputAppends && digest && traced.nonEmpty && ordinal.isEmpty && planner.extrema.isEmpty &&
        added.isEmpty && current.size > 0L && keys.columns.toSeq == fields &&
        keyCount(keys.queryExecution.analyzed).forall(_ == current.size) && planner.uniqueOwners(keys) &&
        located.fold(profile.timeStep("window_prior_key_probe")(prior.select().isEmpty))(_.size == 0L)
      ) {
        verifyTarget()
        CompactCdfWrite.appendSlice(sized(current.rows, current.bytes), meta)
        profile.appendStep(
          "window_execution_scope",
          s"scope=affected_partitions;changed_keys=${current.size};selected_rows=${current.size}",
          0L
        )
        return
      }
      // Inserts into the nullable side may displace a NULL-extended row.
      // Only append after ruling out *every* prior row of the complete keys.
      // Reuse a non-empty probe for the ordinary multiset comparison.
      val checked =
        if (
          lookupInserts && added.isEmpty && current.singleWriter && current.size > 0 && fields.size > 1 &&
          SnapshotFacts.bytes(head) <= spark.sessionState.conf.filesOpenCostInBytes
        )
          Some(planner.stage(prior, s"${kind}_prior", measure = true))
        else None
      val appendOnly = checked.exists(_.size == 0L)
      val diff =
        if (appendOnly) current.rows.select(fields.map(c => current.rows.col(DistinctPresence.quote(c))): _*).distinct()
        else {
          val held = checked.fold(prior)(_.rows)
          // An owner whose stored rows only gain the added ones keeps them.
          val expected = added.fold(held)(rows => held.unionByName(UnionRepairKeys.restrict(rows, keys)))
          val compact = current.singleWriter && added.isEmpty && current.bytes.exists { bytes =>
            checked.orElse(located).flatMap(_.bytes).exists(_ < keyBudget(conf) - bytes)
          }
          if (compact) profile.appendStep(s"${kind}_compact_diff", "", 0L)
          WindowActiveKeys.changedKeys(current.rows, expected, fields, compact)
        }
      val Staged(changed, size, _, _) = planner.stage(diff, s"${kind}_changed_keys", changedKeys = true)
      val retained = planner.extrema
        .map { extrema =>
          prove(ordinal.isEmpty, "A global ordinal cannot move independently of extrema")
          planner.stage(extrema.retained(stored, keys), "window_retained_extrema", forWrite = true)
        }
        .filter(_.size > 0L)
      verifyTarget()
      lazy val updated = UnionRepairKeys.restrict(current.rows, changed)
      // The rows of a changed owner already hold its added ones.
      val appended =
        added.map(rows => if (size == 0L) rows else UnionRepairKeys.restrict(rows, changed, exclude = true))
      // A changed key outside the owners would have stored rows that were not read.
      def replaceLocated(rows: DataFrame): Boolean = located.exists { held =>
        UnionRepairKeys.restrict(changed, keys, exclude = true).isEmpty && {
          val writers =
            // A writer creates the files of its partitions in turn, so even a few rows of many partitions take several.
            if (head.metadata.partitionColumns.nonEmpty) size.min(spark.sparkContext.defaultParallelism.toLong).toInt
            else if (current.singleWriter || compactRepair) 1
            else current.rows.rdd.getNumPartitions.max(1)
          val files =
            LocatedReplace.commit(log, head, UnionRepairKeys.restrict(held.rows, changed), rows, writers, Some(changed))
          files.foreach(n => profile.appendStep(s"${kind}_located_replace", s"files=$n;writers=$writers", 0L))
          files.nonEmpty
        }
      }
      retained match {
        case Some(extra) =>
          val columns   = keys.columns.toSeq.map(name => extra.rows.col(DistinctPresence.quote(name)))
          val extraKeys = extra.rows.select(columns: _*).distinct()
          val bytes     = for { c <- current.bytes; e <- extra.bytes } yield c + e
          replace(
            changed.unionByName(extraKeys),
            sized(updated.unionByName(extra.rows), bytes),
            false,
            false,
            _ => false
          )
          profile.appendStep("window_retained_extrema", s"rows=${extra.size}", 0L)
        case None if appendOnly => CompactCdfWrite.appendSlice(current.rows.coalesce(1), meta)
        case None if size != 0 =>
          replace(
            changed,
            sized(appended.fold(updated)(updated.unionByName(_)), current.bytes),
            current.singleWriter,
            appended.nonEmpty,
            replaceLocated
          )
        // No stored row changes, so the added rows are the whole commit and the stored rows are not read.
        case None =>
          appended.filterNot(_.isEmpty).foreach { rows =>
            val writers = if (current.singleWriter) 1 else spark.sparkContext.defaultParallelism
            CompactCdfWrite.appendSlice(rows.coalesce(writers), meta)
          }
      }
      val scope = meta.refreshType match {
        case RefreshTypeCode.GroupRecompute   => "affected_groups"
        case RefreshTypeCode.SimpleProjection => "affected_keys"
        case _                                => "affected_partitions"
      }
      profile.appendStep(
        s"${kind}_execution_scope",
        s"scope=$scope;changed_keys=$size;selected_rows=${fresh.size}",
        0L
      )
    } finally planner.release()
  }
}
