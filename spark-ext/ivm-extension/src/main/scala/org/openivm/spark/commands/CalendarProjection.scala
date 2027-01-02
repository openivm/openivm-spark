package org.openivm.spark.commands

import org.apache.spark.sql.{DataFrame, Row, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{
  Alias,
  And,
  Attribute,
  BinaryComparison,
  Cast,
  Coalesce,
  CurrentDate,
  Expression,
  GreaterThan,
  GreaterThanOrEqual,
  IsNull,
  LessThan,
  LessThanOrEqual,
  Literal,
  Not,
  Or,
  PredicateHelper
}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.logical.{Filter, LogicalPlan, Project, SubqueryAlias, Union}
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.delta.files.TahoeBatchFileIndex
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.types.{ArrayType, DataType, DateType, MapType, StringType, StructType, TimestampType}
import org.openivm.spark.common.{DeltaSourceChanges, MvProjectionSource, RefreshTypeCode, StatementSnapshots}

import java.time.{Instant, ZoneId}
import scala.util.Try

/** Project both CDF images through the previous predicate. When the day moves,
  * add the signed boundary of the two predicates over the new pinned snapshot.
  * Each source row then contributes its new visibility minus its old visibility.
  */
private[commands] object CalendarProjection extends PredicateHelper {
  import ClockedCdf.{Inputs, Plan, Update}
  import DistinctPresence.SignColumn

  private val MaxDayFiles = 4096
  final case class DaySlice(value: Int, bytes: BigInt, cut: CdfCreateSnapshots.Captured)
  final case class RankingExpiry(name: String, floor: Int, feed: DataFrame, appended: Option[DaySlice])

  private def dated(e: Expression): Boolean = e.exists(_.isInstanceOf[CurrentDate])

  private def canProject(t: DataType): Boolean = t match {
    case _: ArrayType | _: MapType | _: StructType => true
    case _                                         => CdfNetChangeGrouping.supports(t)
  }

  private def onDay(condition: Expression, day: Int): Expression =
    condition.transform { case _: CurrentDate => Literal(day, DateType) }

  def plan(
      spark: SparkSession,
      query: LogicalPlan,
      sources: Seq[String],
      now: Instant,
      static: Boolean = false,
      precise: Boolean = false
  ): Option[Projection] = {
    val zone                           = spark.sessionState.conf.sessionLocalTimeZone
    val sourceOf                       = WindowRefreshSources.resolve(spark, sources).getOrElse(return None)
    val inlined                        = InlineCTE(alwaysInline = true)(query)
    def moving(e: Expression): Boolean = if (precise) MaintainedReads.clocked(e) else dated(e)
    // Each path must have exactly one clock-sensitive filter. Multiple date
    // comparisons within that same predicate are evaluated together.
    def valid(node: LogicalPlan, filtered: Boolean): Boolean = node match {
      case p: Project =>
        p.projectList.forall(e => AppendOnlyProjection.rowLocal(e) && (!precise || !moving(e))) && valid(
          p.child,
          filtered
        )
      case a: SubqueryAlias => valid(a.child, filtered)
      case f: Filter if moving(f.condition) =>
        val bound = if (precise) EvaluationClock.bind(f.condition, zone, 0L) else onDay(f.condition, 0)
        !filtered && AppendOnlyProjection.rowLocal(bound) &&
        f.condition.collect { case c: CurrentDate => c }.forall(_.timeZoneId.forall(_ == zone)) &&
        valid(f.child, true)
      case f: Filter => AppendOnlyProjection.rowLocal(f.condition) && valid(f.child, filtered)
      case u: Union if !u.byName && !u.allowMissingCol => u.children.forall(valid(_, filtered))
      case leaf => filtered && sourceOf(leaf).nonEmpty && !leaf.output.exists(_.name.equalsIgnoreCase(SignColumn))
    }
    val names = inlined.output.map(_.name.toLowerCase(java.util.Locale.ROOT))
    // Nested payloads can be projected and appended verbatim, but cannot be
    // consolidated by SQL equality. Repair an exposed calendar key instead.
    val slice =
      if (inlined.output.forall(a => CdfNetChangeGrouping.supports(a.dataType))) None
      else {
        val filters = inlined.collect { case f: Filter if dated(f.condition) => f.condition }
        val terms   = filters.flatMap(splitConjunctivePredicates).filter(dated)
        def exposed(predicates: Seq[Expression]): Option[Attribute] =
          inlined.output.find(a =>
            CdfNetChangeGrouping.lossless(a.dataType) && predicates.exists(_.references.exists(_.semanticEquals(a)))
          )
        val key = exposed(terms).orElse(exposed(filters))
        if (key.isEmpty) return None
        key.map(_.name)
      }
    if (
      names.isEmpty || names.distinct != names || names.exists(_.startsWith("openivm_")) ||
      !inlined.output.forall(a => canProject(a.dataType)) || !valid(inlined, static)
    ) None
    else Some(Projection(inlined, ZoneId.of(zone, ZoneId.SHORT_IDS), now, slice, static, precise))
  }

  final case class Projection(
      query: LogicalPlan,
      zone: ZoneId,
      now: Instant,
      slice: Option[String],
      static: Boolean = false,
      precise: Boolean = false
  ) extends Plan {
    val reason          = if (static) "signed_source_projection" else "calendar_projection_cdf"
    val refreshType     = RefreshTypeCode.SimpleProjection
    val refreshTypeName = "SIMPLE_PROJECTION"

    private def day(t: Instant): Int = t.atZone(zone).toLocalDate.toEpochDay.toInt
    private val today                = day(now)
    override def unchanged(previous: Instant): Boolean =
      static || (if (precise) previous == now else day(previous) == today)

    private def moving(e: Expression): Boolean = if (precise) MaintainedReads.clocked(e) else dated(e)

    private def bind(e: Expression, at: Instant): Expression =
      if (precise) EvaluationClock.bind(e, zone.getId, DateTimeUtils.instantToMicros(at)) else onDay(e, day(at))

    // Under the included predicate a row can fail a range bound only if the other bound is stricter.
    // Keep that inequality visible to partition pruning, rather than negating the whole old window.
    private def outside(term: Expression, date: Instant, other: Instant): Expression = {
      val included = bind(term, date)
      val excluded = bind(term, other)
      val default  = Not(Coalesce(Seq(excluded, Literal(false))))
      (included, excluded) match {
        case (a: BinaryComparison, b: BinaryComparison)
            if a.left.semanticEquals(b.left) && a.right.foldable && b.right.foldable =>
          val tighter = a match {
            case _: GreaterThan | _: GreaterThanOrEqual => Some(LessThan(a.right, b.right))
            case _: LessThan | _: LessThanOrEqual       => Some(GreaterThan(a.right, b.right))
            case _                                      => None
          }
          tighter
            .flatMap(e => Try(e.eval()).toOption)
            .collect {
              case true  => Not(excluded)
              case false => Literal.FalseLiteral
            }
            .getOrElse(default)
        case _ => default
      }
    }

    private def at(date: Instant, excluding: Option[Instant] = None): LogicalPlan = query.transformDown {
      case f: Filter if moving(f.condition) =>
        val included = bind(f.condition, date)
        f.copy(condition = excluding.fold(included) { other =>
          val band = splitConjunctivePredicates(f.condition).filter(moving).map(outside(_, date, other)).reduce(Or)
          And(included, band)
        })
    }

    val frozen: LogicalPlan               = at(now)
    def freeze(e: Expression): Expression = onDay(e, today)

    private def projectedFeed(input: Inputs, plan: LogicalPlan): Option[DataFrame] = {
      val changes = input.batches.map(b => b.baseTable -> input.read(b)).toMap
      def feed(source: String): DataFrame = changes.getOrElse(
        source, {
          val schema = input.pinned.sources.find(_.name == source).get.schema.add("_change_type", StringType)
          input.spark.createDataFrame(java.util.Collections.emptyList[Row](), schema)
        }
      )
      NetProjection.signed(input.spark, plan, input.meta.sourceTables, feed, canProject)
    }

    def signedChanges(input: Inputs): Option[DataFrame] = {
      val old = input.previous
      projectedFeed(input, if (unchanged(old)) frozen else at(old)).map { signed =>
        def boundary(added: Instant, removed: Instant, weight: Int): DataFrame =
          input.pinned.initialRows(input.spark, at(added, Some(removed))).withColumn(SignColumn, lit(weight))
        if (unchanged(old)) signed
        else signed.union(boundary(now, old, 1)).union(boundary(old, now, -1))
      }
    }

    def writeSigned(input: Inputs, signed: DataFrame): Unit = {
      val partitions = input.calendarFeedTarget.toSeq.flatMap(_.metadata.partitionColumns)
      val columns = query.output
        .filter(a =>
          CdfNetChangeGrouping.lossless(a.dataType) &&
            (partitions.contains(a.name) || a.dataType == DateType || a.dataType == TimestampType)
        )
        .map(_.name)
      NetProjection.write(
        NetProjection.consolidated(input.asStored(signed)),
        input.target,
        input.meta.location,
        input.meta.lastVersion
      ) { (rows, _) =>
        if (columns.isEmpty) None
        else
          WindowActiveKeys.literalPredicate(
            rows.select(columns.map(n => col(DistinctPresence.quote(n))): _*).distinct(),
            columns,
            maxRows = 64,
            maxBytes = 16384
          )
      }
    }

    private def canExpire(input: Inputs): Boolean = {
      val previous = day(input.previous)
      !(
        static || previous >= today || slice.nonEmpty || !input.regional || !input.rowsProven ||
          (!input.insertOnly && input.batches.nonEmpty) || input.originalTables.nonEmpty || input.reconcileOwners ||
          input.agedPrior.nonEmpty || input.checkOutput || input.meta.sourceTables.size != 1 ||
          !input.policies.get(input.meta.sourceTables.head).exists(_.skip) || query.exists(_.isInstanceOf[Union])
      )
    }

    // When the log feed is a single plain append, its files can prove both the STRING domain and
    // absence: every current file for that day must be one of those inserts. Retained inputs and
    // compensation are not described by Delta partition metadata.
    private def appendedDay(input: Inputs, key: Attribute, floor: Int): Option[DaySlice] = {
      if (!input.pinned.readsOnlySnapshots || !input.before.readsOnlySnapshots || input.pinned.sources.size != 1)
        return None
      val source = input.pinned.sources.head
      val direct = query.collectLeaves() match {
        case Seq(l: LogicalRelation) => l.output.exists(_.semanticEquals(key))
        case _                       => false
      }
      if (!direct || !input.policies.get(source.name).exists(_.mode == "log")) return None

      // A union, a difference between rewritten files or a CDF scan is not a plain log append.
      def batch(plan: LogicalPlan): Option[TahoeBatchFileIndex] = plan match {
        case p: Project => batch(p.child)
        case l: LogicalRelation =>
          l.relation match {
            case r: HadoopFsRelation => Option(r.location).collect { case t: TahoeBatchFileIndex => t }
            case _                   => None
          }
        case _ => None
      }
      for {
        index <- batch(input.read(input.batches.head).queryExecution.analyzed)
        files = index.addFiles if files.nonEmpty && files.size <= MaxDayFiles && files.forall(_.deletionVector == null)
        day <- files.head.partitionValues.get(key.name) if day != null && day.matches("[0-9]{8}") && day.toInt >= floor
        if files.forall(_.partitionValues.get(key.name).contains(day))
        if index.deltaLog.dataPath == new org.apache.hadoop.fs.Path(source.dataPath)
        head = StatementSnapshots.at(index.deltaLog, source.version)
        if head.metadata.id == source.tableId && head.metadata.partitionColumns == Seq(key.name) &&
          head.metadata.partitionSchema.fields.head.dataType == StringType &&
          head.metadata.configuration.getOrElse("delta.columnMapping.mode", "none") == "none" &&
          head.checksumOpt.forall(_.numFiles <= MaxDayFiles)
        active = Try(LockedDeltaScan.committedFiles(head, input.spark.sessionState.conf, whole = true)).toOption.flatten
          .getOrElse(head.allFiles.take(MaxDayFiles + 1).toIndexedSeq)
        if active.size <= MaxDayFiles && active.forall(
          _.partitionValues.get(key.name).exists(d => d != null && d.matches("[0-9]{8}"))
        )
        fresh = active.filter(_.partitionValues(key.name) == day)
        if fresh.forall(_.deletionVector == null) && fresh.map(_.path).toSet == files.map(_.path).toSet
      } yield {
        // Read the snapshot's own descriptors, not a projected change image. The normal binding
        // still applies the entire definition, including its filters and ranking tie breakers.
        val cut = input.pinned.withInput(
          source.name,
          () => head.deltaLog.createDataFrame(head, fresh.toList, isStreaming = false)
        )
        DaySlice(day.toInt, fresh.iterator.map(f => BigInt(f.size)).sum, cut)
      }
    }

    // The view exposes CAST(day AS INT), not the source STRING. Lexical order and equality survive
    // that cast only on a proven fixed-width digit domain. At an insert-only cut the old predicate
    // over accepted inputs covers both the prior winners and every row eligible under the new floor.
    def numericExpiry(input: Inputs): Option[RankingExpiry] = {
      if (!canExpire(input)) return None
      val terms = query.collect { case f: Filter => splitConjunctivePredicates(f.condition).filter(dated) }.flatten
      (query, terms) match {
        case (Project(Seq(a @ Alias(key: Attribute, _)), _), Seq(GreaterThanOrEqual(date: Attribute, bound)))
            if key.semanticEquals(date) && key.dataType == StringType && bound.dataType == StringType =>
          def threshold(d: Int): Option[Int] = Some(onDay(bound, d))
            .filter(_.foldable)
            .flatMap(e => Try(e.eval()).toOption.flatMap(Option(_)))
            .map(_.toString)
            .filter(_.matches("[0-9]{8}"))
            .map(_.toInt)
          val name = DistinctPresence.quote(a.name)
          for {
            old  <- threshold(day(input.previous))
            next <- threshold(today) if next >= old
            feed <- projectedFeed(input, frozen)
            appended = input.profile.timeStep("calendar_partition_check")(appendedDay(input, key, next))
            domain = query.transformDown {
              case f: Filter if dated(f.condition) =>
                f.copy(condition = Or(IsNull(date), bind(f.condition, input.previous)))
            }
            if appended.nonEmpty || input.pinned
              .initialRows(input.spark, domain)
              .where(s"$name IS NULL OR length($name) <> 8 OR $name RLIKE '[^0-9]'")
              .isEmpty
          } yield RankingExpiry(a.name, next, feed, appended)
        case _ => None
      }
    }

    // A rising lower bound only removes old rows. If the predicate's DATE survives the projection unchanged,
    // the committed target itself supplies every expired occurrence, including duplicates and skipped deletes.
    def expiring(input: Inputs): Option[(String, Int, DataFrame)] = {
      if (!canExpire(input)) return None
      for {
        floor <- forwardFloor(input.previous)
        (date, next) = floor
        key <- query.output
          .find(_.semanticEquals(date))
          .orElse(query match {
            case p: Project =>
              p.projectList.collectFirst {
                case a @ Alias(child: Attribute, _) if child.semanticEquals(date) => a.toAttribute
              }
            case _ => None
          })
        feed <- projectedFeed(input, frozen)
      } yield (key.name, next, feed)
    }

    def forwardFloor(at: Instant): Option[(Attribute, Int)] = {
      val previous = day(at)
      if (static || previous >= today || query.exists(_.isInstanceOf[Union])) return None
      val terms = query.collect { case f: Filter => splitConjunctivePredicates(f.condition).filter(dated) }.flatten
      terms match {
        case Seq(GreaterThanOrEqual(date: Attribute, bound))
            if date.dataType == DateType && bound.dataType == DateType =>
          def threshold(d: Int): Option[Int] =
            Some(onDay(bound, d)).filter(_.foldable).flatMap(e => Try(e.eval()).toOption.collect { case n: Int => n })
          for {
            old  <- threshold(previous)
            next <- threshold(today) if next >= old
          } yield date -> next
        case _ => None
      }
    }

    private def expiry(input: Inputs): Option[Update] =
      expiring(input).map { case (key, next, feed) =>
        Update(
          "calendar_projection_expiry",
          () => {
            val stored = StatementClockProjection.previousRows(input.spark, input.meta)
            val expired = stored
              .where(s"${DistinctPresence.quote(key)} < ${Literal(next, DateType).sql}")
              .select(query.output.map(a => col(DistinctPresence.quote(a.name))): _*)
              .withColumn(SignColumn, lit(-1))
            writeSigned(input, feed.unionByName(expired))
          }
        )
      }

    def changes(input: Inputs): Option[Update] = expiry(input).orElse(standardChanges(input))

    def retainedReadableChanges(input: Inputs): Option[ClockedCdf.Result] = {
      if (!static || EvaluationClock.dependsOn(query) || query.exists(_.expressions.exists(!_.deterministic))) None
      else if (input.batches.isEmpty) Some(ClockedCdf.Unchanged)
      else
        projectedFeed(input, frozen).map { feed =>
          Update(
            "retained_projection_append",
            () => WriteSizing.append(feed.drop(SignColumn), input.meta.location),
            keepsHistory = true
          )
        }
    }

    def retainedChanges(
        input: Inputs,
        proofs: Map[String, RetainedProjectionDays],
        changes: Map[String, DeltaSourceChanges.Plan]
    ): Option[ClockedCdf.Result] = {
      if (precise || slice.nonEmpty || day(input.previous) > today) return None
      val sourceOf = WindowRefreshSources.resolve(input.spark, input.meta.sourceTables).getOrElse(return None)
      if (static && EvaluationClock.dependsOn(query)) return None
      if (query.exists(_.expressions.exists(!_.deterministic))) return None
      if (proofs.keySet != input.meta.sourceTables.toSet) return None

      final case class Range(source: String, column: String, output: Int, low: String, high: String, oldHigh: String)
      def value(e: Expression, at: Int): Option[String] = {
        val bound = onDay(e, at)
        if (bound.dataType != StringType || !bound.foldable) None
        else Try(bound.eval()).toOption.flatMap(Option(_)).map(_.toString).filter(_.matches("[0-9]{8}"))
      }
      def leaf(
          node: LogicalPlan,
          output: Seq[Expression],
          conditions: Seq[Expression]
      ): Option[Vector[Range]] = {
        def direct(e: Expression): Expression =
          e.transformUp { case c: Cast if c.child.dataType == c.dataType => c.child }
        if (static) return for {
          name  <- sourceOf(node)
          proof <- proofs.get(name)
          key   <- node.output.find(a => a.name == proof.column && a.dataType == StringType)
          index = output.indexWhere(e => direct(e).semanticEquals(key)) if index >= 0
        } yield Vector(Range(name, proof.column, index, "00000000", "99999999", "99999999"))
        val predicates = conditions.flatMap(splitConjunctivePredicates).map(direct)
        if (predicates.exists(e => MaintainedReads.clocked(e) && !dated(e))) return None
        val terms = predicates.filter(dated)
        val lower = terms.collect { case GreaterThanOrEqual(a: Attribute, bound) => a -> bound }
        val upper = terms.collect { case LessThanOrEqual(a: Attribute, bound) => a -> bound }
        for {
          name <- sourceOf(node)
          lo   <- lower.headOption if lower.size == 1 && upper.size == 1 && terms.size == 2
          hi = upper.head
          if lo._1.semanticEquals(hi._1) && lo._1.dataType == StringType
          index = output.indexWhere(e => direct(e).semanticEquals(lo._1)) if index >= 0
          oldLow  <- value(lo._2, day(input.previous))
          oldHigh <- value(hi._2, day(input.previous))
          low     <- value(lo._2, today) if low >= oldLow
          high    <- value(hi._2, today) if high >= oldHigh && low <= high && oldLow <= oldHigh
        } yield Vector(Range(name, lo._1.name, index, low, high, oldHigh))
      }
      def descend(
          node: LogicalPlan,
          output: Seq[Expression],
          conditions: Seq[Expression]
      ): Option[Vector[Range]] = node match {
        case p: Project =>
          if (p.projectList.exists(e => MaintainedReads.clocked(e) || !e.deterministic)) None
          else {
            val bindings = p.projectList.map {
              case a: Alias => a.exprId -> a.child
              case a        => a.exprId -> a
            }.toMap
            def through(e: Expression): Expression =
              e.transform { case a: Attribute if bindings.contains(a.exprId) => bindings(a.exprId) }
            descend(p.child, output.map(through), conditions.map(through))
          }
        case a: SubqueryAlias => descend(a.child, output, conditions)
        case f: Filter =>
          if (!f.condition.deterministic) None
          else descend(f.child, output, conditions :+ f.condition)
        case u: Union if !u.byName && !u.allowMissingCol =>
          val branches = u.children.map { child =>
            val bindings = u.output.map(_.exprId).zip(child.output).toMap
            def through(e: Expression): Expression =
              e.transform { case a: Attribute if bindings.contains(a.exprId) => bindings(a.exprId) }
            descend(child, output.map(through), conditions.map(through))
          }
          if (branches.forall(_.nonEmpty)) Some(branches.flatMap(_.get).toVector) else None
        case other => leaf(other, output, conditions)
      }
      val ranges = descend(query, query.output, Seq.empty).getOrElse(return None)
      if (ranges.isEmpty || ranges.map(r => (r.output, r.low, r.high, r.oldHigh)).distinct.size != 1)
        return None
      if (ranges.map(_.source).toSet != input.meta.sourceTables.toSet) return None
      val range = ranges.head
      val snapshots = ranges.map { r =>
        val source = input.pinned.sources.find(_.name == r.source).get
        val head   = StatementSnapshots.at(input.pinned.verifiedLog(input.spark, source), source.version)
        val proof  = proofs(r.source)
        val fields = head.metadata.partitionSchema.fields
        if (
          proof.column != r.column || proof.acceptedHigh > r.high || fields.length != 1 ||
          fields.head.name != r.column || fields.head.dataType != StringType ||
          head.metadata.configuration.getOrElse("delta.columnMapping.mode", "none") != "none"
        ) return None
        val files = head.allFiles.take(MaxDayFiles + 1)
        if (files.length > MaxDayFiles) return None
        val days = RetainedProjectionDays.values(files.toSeq.map(_.partitionValues), r.column).getOrElse(return None)
        r.source -> days
      }.toMap
      val missing = changes.toSeq.flatMap { case (name, change) =>
        val files = change.missingAppendFiles.getOrElse(return None)
        RetainedProjectionDays.values(files.map(_.partitionValues), proofs(name).column).getOrElse(return None)
      }.toSet
      val entering =
        if (static) Set.empty[String]
        else {
          val days = snapshots.values.flatten.toSet ++ proofs.values.flatMap(_.skipped)
          days.filter(d => d > range.oldHigh && d >= range.low && d <= range.high)
        }
      val repair = missing.filter(d => d >= range.low && d <= range.high) ++ entering
      // Each branch contributes to a UNION bag: a correction in any branch defeats snapshot reconstruction of its day.
      if (repair.nonEmpty && proofs.values.exists(p => p.unknown || p.skipped.exists(repair))) return None
      val feeds = changes.map { case (name, change) =>
        val column = proofs(name).column
        val files  = change.acceptedAppendFiles.getOrElse(return None)
        val admitted = files
          .filter { file =>
            val value = RetainedProjectionDays.values(Seq(file.partitionValues), column).getOrElse(return None).head
            value >= range.low && value <= range.high && !repair(value)
          }
          .map(_.path)
          .toSet
        val rows = MvProjectionSource.project(
          change.changeFeed(input.spark, admitted),
          input.pinned.sources.find(_.name == name).get.schema,
          Seq("_change_type"),
          MvProjectionSource.outputNames(input.spark, name)
        )
        name -> rows
      }
      val active   = input.batches.filter(b => changes.get(b.baseTable).exists(_.accepted.nonEmpty))
      val fed      = input.copy(batches = active, read = b => feeds(b.baseTable))
      val appended = projectedFeed(fed, frozen).getOrElse(return None)
      val key      = DistinctPresence.quote(query.output(range.output).name)
      val previous = StatementClockProjection
        .previousRows(input.spark, input.meta)
        .select(query.output.map(a => col(DistinctPresence.quote(a.name))): _*)
      def selected(rows: DataFrame): DataFrame = rows.where(col(key).isin(repair.toSeq.sorted: _*))
      val signed =
        if (repair.isEmpty) appended
        else {
          val current = input.pinned
            .withInputs(input.pinned.sources.map { source =>
              source.name -> (() =>
                CdfCreateSnapshots
                  .readSnapshot(input.spark, source)
                  .where(col(DistinctPresence.quote(proofs(source.name).column)).isin(repair.toSeq.sorted: _*))
              )
            }.toMap)
            .initialRows(input.spark, frozen)
          appended
            .unionByName(current.withColumn(SignColumn, lit(1)))
            .unionByName(selected(previous).withColumn(SignColumn, lit(-1)))
        }
      if (active.isEmpty && repair.isEmpty && unchanged(input.previous)) Some(ClockedCdf.Unchanged)
      else
        Some(
          Update(
            if (repair.nonEmpty) "retained_projection_day_recovery"
            else if (static) "retained_projection_append"
            else "retained_calendar_projection",
            () => {
              val expired = previous.where(s"$key < '${range.low}'").withColumn(SignColumn, lit(-1))
              writeSigned(input, if (static || unchanged(input.previous)) signed else signed.unionByName(expired))
            },
            keepsHistory = true
          )
        )
    }

    private def standardChanges(input: Inputs): Option[Update] = signedChanges(input).map { signed =>
      if (input.insertOnly && unchanged(input.previous))
        Update(
          "calendar_projection_append",
          () => WriteSizing.append(signed.drop(SignColumn), input.meta.location)
        )
      else if (slice.isDefined)
        Update(
          "calendar_projection_slice",
          () => {
            val key          = slice.get
            val affected     = signed.select(signed.col(DistinctPresence.quote(key)).as(key)).distinct()
            lazy val current = input.pinned.initialRows(input.spark, frozen)
            input.replaceKeys(affected, _ => current)(keys => UnionRepairKeys.restrict(current, keys))
          }
        )
      else
        Update(
          "calendar_projection_net",
          () => writeSigned(input, signed)
        )
    }
  }
}
