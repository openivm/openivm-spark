package org.openivm.spark.commands

import org.openivm.spark.common.SparkRelease

import org.apache.hadoop.fs.Path
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.SPARK_VERSION
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.analysis.EliminateSubqueryAliases
import org.apache.spark.sql.catalyst.expressions.{CurrentDate, CurrentTimestamp, Literal, Now}
import org.apache.spark.sql.catalyst.optimizer.{InlineCTE, PushDownPredicates}
import org.apache.spark.sql.catalyst.plans.logical.{LocalRelation, LogicalPlan}
import org.apache.spark.sql.catalyst.util.DateTimeUtils
import org.apache.spark.sql.delta.{DeltaLog, Snapshot}
import org.apache.spark.sql.delta.files.TahoeFileIndex
import org.apache.spark.sql.execution.{FileSourceScanExec, SQLExecution}
import org.apache.spark.sql.execution.columnar.InMemoryRelation
import org.apache.spark.sql.functions.{col, expr, lit, sum}
import org.apache.spark.sql.openivm.StreamingDatasetAccess
import org.apache.spark.sql.types.{DataType, StructType, TimestampType}
import org.openivm.spark.common._
import org.openivm.spark.compiler.{CompiledRefresh, SparkTimeTravelSql}

import java.io.FileNotFoundException
import java.time.Instant
import java.time.temporal.ChronoUnit
import scala.util.Try

/** A clock-dependent query is incremental only if its plan accounts for clock motion
  * as well as signed input changes. Pin one instant across all scans and retries.
  */
private[commands] object ClockedCdf {
  val Property = "_ivm_clocked_cdf_v1"

  /** Why a refresh did not run a clocked program: a whole-table replacement rewrote an input in a range the refresh
    * could not read as the difference of its rows (#574).
    */
  val InputReplacedReason = "clocked_input_replaced"

  private[commands] final case class MissingPriorInputFile(source: String, cause: Throwable, raced: Boolean = false)
      extends RuntimeException(cause)

  private def readInstant(saved: String): Instant = Instant.parse(saved.takeWhile(_ != '|'))

  def recordedInstant(meta: MvMetadata): Option[Instant] =
    meta.properties.get(Property).flatMap(saved => Try(readInstant(saved)).toOption)

  def verifyCollectedAliases(collected: Map[String, Snapshot]): Unit = {
    val byPath = collected.groupBy { case (_, end) => MvCommandHelper.normalizeDeltaPath(end.deltaLog.dataPath) }
    byPath.valuesIterator.filter(_.size > 1).foreach { aliases =>
      if (aliases.valuesIterator.map(s => s.metadata.id -> s.version).toSet.size != 1) {
        val inputs = aliases.toSeq.sortBy(_._1).map { case (name, end) =>
          s"$name (id=${end.metadata.id}, version=${end.version})"
        }
        throw new IllegalStateException(
          s"Conflicting clocked CDF snapshots for one Delta path: ${inputs.mkString(", ")}. Retry REFRESH."
        )
      }
    }
  }

  trait Plan {
    def frozen: LogicalPlan
    def reason: String
    def refreshType: Int
    def refreshTypeName: String
    def byteExactOrder: Boolean       = false
    def byteExactOwnerProbes: Boolean = false
    final def textWindow(source: CdfCreateSnapshots.Source): Boolean =
      byteExactOwnerProbes && refreshType == RefreshTypeCode.WindowPartition && WindowPartitionKeys.containsText(
        source.schema
      )
    def unchanged(previous: Instant): Boolean = false
    // Only plans that cannot emit a row without this input can name a driver.
    def drivingTable: Option[String] = None
    // Only plans declaring their prior reads can relocate them past maintenance.
    def beforeImagePlans: Seq[LogicalPlan] = Nil
    // A plan that reads each input only at the version a refresh captures needs no proof that the log rebuilds an
    // earlier one.
    def readsPriorInputs: Boolean = true
    // A plan that consumes only the net row count can sum the original change signs directly.
    def readsOnlyCounts: Boolean = false
    // Whether the exact calendar writer can publish the difference between all rows of the plan and the stored ones.
    def publishesWhole: Boolean = false
    // How long computing all rows may take, in milliseconds, to do so before any repair of the view was measured.
    def unknownMs: Long = 0L
    def changes(input: Inputs): Option[Result]
  }

  final case class Inputs(
      spark: SparkSession,
      meta: MvMetadata,
      previous: Instant,
      pinned: CdfCreateSnapshots.Captured,
      batches: Seq[CdfChangeBatch],
      read: CdfChangeBatch => DataFrame,
      insertOnly: Boolean,
      writeSlice: SliceWriter,
      keyPredicate: DataFrame => Option[String] = _ => None,
      // A predicate over the MERGE target `v` that holds for every row with one of the keys. It may hold for others.
      keyPruning: DataFrame => Option[String] = _ => None,
      profile: RefreshProfile = RefreshProfile.NoOp,
      // An incremental consumer may read this target's change feed. The plan checks the
      // previous and proposed result before the caller starts any target write.
      checkOutput: Boolean = false,
      originalTables: Set[String] = Set.empty,
      reconcileOwners: Boolean = false,
      agedPrior: Option[AgedCdf] = None,
      // The inputs whose pending commits keep every row, by name: reading their changes costs nothing.
      keptRows: Set[String] = Set.empty,
      // How the refresh replays each input whose whole read a clock-window view keeps as state, by name.
      policies: Map[String, MaintainedReads.Policy] = Map.empty,
      // Whether the cut holds each input's accepted rows as the view's last refresh read them plus the changes in
      // `batches`, so a clock-window refresh may rewrite only the region those changes and the clock reach.
      regional: Boolean = true,
      // Whether the view's table holds rows its CREATE loaded or a refresh of this build wrote, so that each stored
      // row outside such a region is already the definition's (#597).
      rowsProven: Boolean = false,
      calendarFeedTarget: Option[Snapshot] = None,
      // Only a verified cut without rewrites, metadata drift or skipped mutations can supply these rows.
      appended: Option[CdfChangeBatch => DataFrame] = None
  ) {
    lazy val before: CdfCreateSnapshots.Captured = pinned.before(batches)

    private lazy val textPartitions = NetProjection.textPartitions(
      calendarFeedTarget.getOrElse(
        StatementSnapshots.at(DeltaLog.forTable(spark, new Path(meta.location)), meta.lastVersion)
      )
    )

    /** `rows` of the view as its table stores them, to compare them with the stored ones. */
    def asStored(rows: DataFrame): DataFrame = NetProjection.storedPartitions(rows, textPartitions)

    // Delta must apply the same partition and data filters as the actual scan.
    // A retired file outside this relation is not evidence of a missing input.
    def priorRows(rows: DataFrame): DataFrame = {
      var required = Option.empty[(AgedCdf, String)]
      if (originalTables.nonEmpty || agedPrior.nonEmpty) {
        agedPrior.foreach(_.requireDirect(rows))
        rows.queryExecution.sparkPlan.collectWithSubqueries { case scan: FileSourceScanExec => scan }.foreach { scan =>
          scan.relation.location match {
            case index: TahoeFileIndex =>
              val aged = agedPrior.flatMap(proof => proof.source(index.deltaLog, index.metadata.id).map(proof -> _))
              if (reconcileOwners || originalTables(index.metadata.id) || aged.nonEmpty) {
                required = required.orElse(aged)
                val files = index.matchingFiles(scan.partitionFilters, scan.dataFilters)
                try DeltaSourceChanges.verifyFiles(index.deltaLog, files)
                catch {
                  case missing: FileNotFoundException =>
                    aged.map(_._2).orElse(pinned.sources.find(_.tableId == index.metadata.id).map(_.name)) match {
                      case Some(source) => throw MissingPriorInputFile(source, missing)
                      case None         => throw missing
                    }
                }
              }
            case _ => ()
          }
        }
      }
      required.fold(rows) { case (proof, source) => proof.detachPrior(rows, source) }
    }

    // Discover the required prior reads before staging the intent. Recent
    // inputs with no displaced files keep the normal lazy execution boundary.
    def prepared(step: String, prepare: () => () => Unit): Update =
      if (originalTables.nonEmpty || agedPrior.nonEmpty) Update(step, prepare()) else Update(step, () => prepare()())

    // OPTIMIZE need not preserve the winner of a tie. The committed target
    // still has the exact prior bag, including owners no longer in the output.
    def reconcile(plan: Plan, keys: Seq[String], clock: Option[(String, Long)] = None): Update = {
      val current    = priorRows(pinned.initialRows(spark, plan.frozen))
      val targetRows = priorRows(StatementClockProjection.previousRows(spark, meta))
      val prior = clock.fold(targetRows) { case (column, micros) =>
        targetRows.withColumn(column, expr(s"timestamp_micros($micros)"))
      }
      // Give the semi-join independent key attributes on the two sides.
      def owners(rows: DataFrame): DataFrame = rows.select(keys.map(k => col(DistinctPresence.quote(k)).as(k)): _*)
      Update(
        plan.reason,
        () =>
          // Use one evaluation for both the comparison and the replacement.
          WindowRankOne.withStagedChanges(current) { fresh =>
            val changed =
              if (WindowPartitionKeys.comparableResult(fresh.schema, keys))
                owners(WindowActiveKeys.changedKeys(fresh, prior, keys))
              else owners(fresh).unionByName(owners(prior)).distinct()
            replaceKeys(changed, _ => fresh, clock)(keys => UnionRepairKeys.restrict(fresh, keys))
          }
      )
    }

    // For small deltas, the same predicate on group or partition keys
    // restricts both the input and the replacement. Keep large keys in Spark.
    def replaceKeys(
        keys: => DataFrame,
        selected: String => DataFrame,
        clock: Option[(String, Long)] = None,
        keepDistinct: Boolean = false,
        alternatives: Seq[DataFrame] = Nil,
        exactCalendar: Boolean = false,
        probeAppend: Boolean = false
    )(joined: DataFrame => DataFrame): Unit = {
      lazy val exact = keys
      val slices     = if (alternatives.nonEmpty) alternatives else Seq(exact)
      if (!writeSlice(KeySlice(slices, selected, clock, keepDistinct, exactCalendar = exactCalendar))) {
        // Plan before persisting: CacheManager disables AQE (3.5) or its final-stage coalescing (4.1)
        // when cached output partitioning is fixed. Even opting in leaves the final stage fixed on 3.5.
        // This refresh-owned cache stores the already planned RDD and never changes the caller's cache policy.
        val staged = StreamingDatasetAccess.fromInternalRows(spark, exact.queryExecution.toRdd, exact.schema).persist()
        try {
          if (clock.nonEmpty || !staged.isEmpty) {
            val fresh = joined(staged)
            val written = exactCalendar && clock.isEmpty && PublishedChanges.replaceSlice(meta, fresh) { prior =>
              UnionRepairKeys.restrict(prior, staged)
            }
            // One direct append can still replace a winner. Probe the full staged tuple, including
            // NULLs, against the verified target version before bypassing the keyed MERGE.
            def absent: Boolean = calendarFeedTarget.exists { head =>
              head.version == meta.lastVersion && UnionRepairKeys.matches(staged, fresh, head.metadata.schema) &&
              profile.timeStep("digest_prior_key_probe") {
                val old = StatementClockProjection.previousRows(spark, meta)
                UnionRepairKeys.restrict(old, staged).select().isEmpty
              }
            }
            if (!written) {
              if (probeAppend && clock.isEmpty && absent) CompactCdfWrite.appendSlice(fresh, meta)
              else WindowActiveKeys.replaceKeys(target, staged, fresh, clock)
            }
          }
        } finally staged.unpersist()
      }
    }

    def target: String = {
      import MvCommandHelper._
      sqlIdent(if (meta.usesBackingDataTable) dataTableId(meta.name) else meta.name)
    }
  }

  final case class KeySlice(
      alternatives: Seq[DataFrame],
      selected: String => DataFrame,
      clock: Option[(String, Long)],
      keepDistinct: Boolean,
      calendarTarget: Option[Snapshot] = None,
      exactCalendar: Boolean = false,
      whole: Boolean = false,
      // How long the search for the keys may take; then the writer throws [[RepairLimit.Exceeded]] and writes nothing.
      limitMs: Option[Long] = None
  ) {
    def predicate(select: (DataFrame, Boolean) => Option[String]): Option[String] = if (whole) Some("true")
    else {
      val tests = alternatives.map(select(_, keepDistinct))
      if (tests.exists(_.isEmpty)) None
      else {
        val active = tests.flatten.filterNot(_ == "false")
        Some(if (active.isEmpty) "false" else active.mkString(" OR "))
      }
    }

    // All rows need the new statement timestamp. Preserve the old bag outside
    // the changed groups without feeding those rows through the query again.
    def withClock(spark: SparkSession, meta: MvMetadata, predicate: String): DataFrame = {
      val (column, micros) = clock.get
      val old              = StatementClockProjection.previousRows(spark, meta)
      val retained = LockedDeltaScan
        .pinned(old, meta.lastVersion)
        .where(s"NOT coalesce(($predicate), false)")
        .withColumn(column, org.apache.spark.sql.functions.expr(s"timestamp_micros($micros)"))
      retained.unionByName(selected(predicate).where(predicate))
    }
  }

  type SliceWriter = KeySlice => Boolean

  /** The step of an update that computes the whole view and writes the rows that differ. */
  val WholeStep = "calendar_recompute_diff"

  sealed trait Result
  case object Unchanged extends Result
  final case class Update(
      step: String,
      write: () => Unit,
      uniformClock: Option[ForwardedClock.Stamp] = None,
      textWindow: Option[ExactTextCdf.ClockedWindow] = None,
      // Once `write` ran, the rows it rewrote outside the region it could not prove, removed and appended (#597).
      repaired: () => Option[(Long, Long)] = () => None,
      keepsHistory: Boolean = false,
      // Once `write` ran, why no repair could write the view.
      refused: () => Option[String] = () => None
  ) extends Result
  final case class RangeUpdate(pinned: CdfCreateSnapshots.Captured, prepared: RangeAggregateState.Prepared)
      extends Result

  // A range program must always advance a verified generation. Seeding it
  // from current source rows is only allowed at CREATE or a new baseline.
  private final case class RangeGroups(frozen: LogicalPlan) extends Plan {
    val reason          = "range_input_groups"
    val refreshType     = RefreshTypeCode.GroupRecompute
    val refreshTypeName = "GROUP_RECOMPUTE"
    def changes(input: Inputs): Option[Result] = for {
      previous <- input.meta.properties.get(RangeAggregateState.Property)
      update <- RangeAggregateState.prepare(
        input.spark,
        input.meta.location,
        frozen,
        input.pinned,
        Some(previous),
        input.batches,
        verifiedRead = Some(input.read)
      )
    } yield RangeUpdate(input.pinned, update)
  }

  private def ranges(spark: SparkSession, analyzed: LogicalPlan, sources: Seq[String], now: Instant): Option[Plan] =
    if (!RangeAggregateState.candidate(analyzed)) None
    else
      Try {
        val clock     = Literal.create(java.sql.Timestamp.from(now), TimestampType)
        val frozen    = analyzed.transformAllExpressions { case _: CurrentTimestamp => clock }
        val schemas   = sources.map(name => name -> spark.table(name).schema).toMap
        val snapshots = CdfCreateSnapshots.capture(spark, sources, schemas, Nil, frozen)
        RangeAggregateState.analyze(spark, snapshots, frozen).map(_ => RangeGroups(frozen))
      }.toOption.flatten

  /** Whether a table's columns hold the columns a plan writes, by name and type in order. Delta stores every nested
    * type nullable, so array elements, map values or struct fields that the plan never makes null are no difference.
    */
  def sameColumns(stored: Seq[(String, DataType)], written: Seq[(String, DataType)]): Boolean =
    stored.size == written.size && stored.zip(written).forall { case ((name, kind), (other, planned)) =>
      name == other && DataType.equalsIgnoreNullability(kind, planned)
    }

  def requireComplete(
      actual: DataFrame,
      expected: DataFrame,
      mismatch: String = "The recorded clocked baseline is incomplete under strict file reads"
  ): Unit = require(!differs(actual, expected), mismatch)

  /** Whether `actual` and `expected`, two frames of the same columns, hold different bags of rows. */
  def differs(actual: DataFrame, expected: DataFrame): Boolean = {
    def columns(frame: DataFrame) = frame.schema.fields.map(f => f.name -> f.dataType).toSeq
    require(sameColumns(columns(actual), columns(expected)), "Cannot verify a changed clocked baseline schema")
    val (left, right) = (FloatingPointBits.comparable(actual), FloatingPointBits.comparable(expected))
    val names         = left.columns.indices.map(i => s"openivm_compare_$i")
    val sign          = "openivm_compare_sign"
    val net           = "openivm_compare_net"
    // Rename by position so a user column cannot collide with the signed count.
    val signed = left
      .toDF(names: _*)
      .withColumn(sign, lit(1L))
      .union(right.toDF(names: _*).withColumn(sign, lit(-1L)))
    val difference = signed.groupBy(names.map(col): _*).agg(sum(col(sign)).as(net)).where(col(net) =!= lit(0L))
    nonEmpty(difference)
  }

  /** Whether `difference`, rows a proof derives from tables, has any. Cached rows prove nothing about the tables. */
  def nonEmpty(difference: DataFrame): Boolean = {
    val any = difference.select()
    require(
      any.queryExecution.withCachedData.collectWithSubqueries { case _: InMemoryRelation => true }.isEmpty,
      "Cannot prove a clocked baseline from cached rows"
    )
    WideConstraints.planning(any)(RowExists(any))
  }

  // A settings match proves which options were used, not whether every file was actually read.
  def verifyBaseline(
      spark: SparkSession,
      query: LogicalPlan,
      previous: Instant,
      cut: CdfCreateSnapshots.Captured,
      head: Snapshot,
      version: Long,
      storedProof: Boolean = false
  ): Unit = {
    val conf = spark.sessionState.conf
    require(!conf.ignoreMissingFiles && !conf.ignoreCorruptFiles, "Baseline verification requires strict file reads")
    val bound = EvaluationClock
      .bind(spark, query, DateTimeUtils.instantToMicros(previous))
      .getOrElse(throw new IllegalArgumentException("Cannot replay the recorded clock"))
    val log = head.deltaLog
    val target =
      CdfCreateSnapshots.Source("target", log.dataPath.toString, head.metadata.id, version, head.schema, false)
    val held       = CdfCreateSnapshots.readSnapshot(spark, target)
    val partitions = NetProjection.textPartitions(head)
    def expected(plan: LogicalPlan): DataFrame =
      NetProjection.storedPartitions(cut.initialRows(spark, plan), partitions)
    if (storedProof) {
      val changed = FloatingSums.derivation(bound) match {
        case Some(d) => FloatingSums.differs(held, expected(d.plan), d)
        case None    => differs(held, expected(bound))
      }
      if (changed) throw new ExactTextCdf.StoredRowsChanged(version)
    } else requireComplete(held, expected(bound))
    cut.verify(spark)
    val after = log.update()
    require(
      after.version == head.version && after.metadata.id == head.metadata.id,
      "Clocked target changed during proof"
    )
  }

  final case class Program(
      plan: Plan,
      now: Instant,
      signature: String,
      proofQuery: Option[LogicalPlan],
      pushedIntoUnions: Boolean = false,
      // The view's query as written, before a plan froze its clock or folded its subqueries.
      definition: Option[LogicalPlan] = None,
      normalizedSignature: Option[String] = None
  ) {
    def usesRanges: Boolean = plan.isInstanceOf[RangeGroups]
    def proveGroups: Boolean = plan.readsPriorInputs && !usesRanges &&
      plan.frozen.exists(_.isInstanceOf[org.apache.spark.sql.catalyst.plans.logical.Aggregate])

    def classification: MvCommandHelper.EffectiveClassification =
      MvCommandHelper.EffectiveClassification(
        plan.refreshTypeName,
        plan.refreshType,
        plan.refreshTypeName,
        plan.reason,
        emitsCascadeViewDelta = true
      )

    // The executable program is the typed Catalyst plan, not native SQL.
    def compiled: CompiledRefresh = CompiledRefresh(plan.refreshType, plan.refreshTypeName, "", "")

    def state: Map[String, String] =
      Map(Property -> s"$now|${normalizedSignature.getOrElse(signature)}") ++
        (if (pushedIntoUnions) Map(UnionPushdownProperty -> "true") else Map.empty) ++
        (plan match {
          case sample: AnyRowsLimit          => Map(AnyRowsLimit.Property -> sample.limit.toString)
          case window: ClockWindow.Recompute => ClockWindow.state(window.spark, window.admission)
          case _                             => Map.empty
        })

    def idle(meta: MvMetadata): Boolean =
      recordedInstant(meta).exists { instant =>
        meta.properties(Property) == s"$instant|$signature" && plan.unchanged(instant)
      }

    def previous(properties: Map[String, String]): Instant = checkedInstant(properties, signature)

    def normalizedPrevious(properties: Map[String, String]): Map[String, String] =
      normalizedSignature.map(modern => Property -> s"${previous(properties)}|$modern").toMap

    def changes(input: Inputs, head: Snapshot): Option[Result] = {
      // A zero-row CTAS may publish an empty Parquet file. Check the
      // stored version rather than treating small file sizes as empty.
      def emptyTarget: Boolean = head.checksumOpt.exists(_.numFiles == 0L) ||
        ((input.originalTables.nonEmpty ||
          head.checksumOpt.exists(_.tableSizeBytes <= input.spark.sessionState.conf.filesOpenCostInBytes)) &&
          LockedDeltaScan
            .pinned(StatementClockProjection.previousRows(input.spark, input.meta), input.meta.lastVersion)
            .isEmpty)
      def emptyDriver(name: String): Boolean = input.pinned.emptySources(name) ||
        (input.originalTables.nonEmpty && input.pinned.emptyExactInput(input.spark, name))
      val proven = plan match {
        case _: ClockWindow.Recompute =>
          val recorded =
            if (FeatureGate.clockWindowRegionProofEnabled(input.spark))
              ExactTextCdf.clockWindowProven(input.spark, input.meta, head, definition)
            else None
          recorded.foreach { version =>
            input.profile.appendStep("stored_rows_proof", s"proof=clock_window;outcome=reused;version=$version", 0L)
          }
          recorded.nonEmpty
        case _ => true
      }
      if (proven && input.batches.isEmpty && plan.unchanged(input.previous)) Some(Unchanged)
      else if (plan.drivingTable.exists(emptyDriver) && emptyTarget)
        Some(Update("clocked_empty_driver", () => ()))
      else if (!proven) plan.changes(input.copy(rowsProven = false))
      else {
        val checked = input.copy(
          rowsProven = true,
          calendarFeedTarget = Some(head).filter(s =>
            org.apache.spark.sql.delta.commands.cdc.CDCReader.isCDCEnabledOnTable(s.metadata, input.spark)
          )
        )
        definition
          .filterNot(_ => plan.isInstanceOf[AnyRowsLimit])
          .flatMap(AppendState.changes(plan, _, checked, head))
          .orElse(plan.changes(checked))
      }
    }

    /** The saved proof of `meta`'s rows, moved to the ends of `batches`, whose change rows cancel: the definition gives
      * the same rows there. `None` when no saved proof covers the inputs' starts, which leaves the rows unproven.
      */
    def carriedProof(
        spark: SparkSession,
        meta: MvMetadata,
        schemas: Map[String, StructType],
        batches: Seq[CdfChangeBatch],
        locked: Map[String, CdfChangePropagation.ResolvedSource],
        collected: Map[String, Snapshot]
    ): Option[(String, String)] =
      if (!meta.properties.contains(ExactTextCdf.ClockedGroupRowsProperty)) None
      else {
        val pinned = CdfCreateSnapshots.capture(spark, meta.sourceTables, schemas, Nil, plan.frozen, locked, collected)
        val ends   = batches.map(b => b.baseTable -> b.endVersionInclusive).toMap
        val starts = pinned.before(batches)
        def window(cut: CdfCreateSnapshots.Captured) = new ExactTextCdf.ClockedWindow(
          spark,
          meta,
          cut,
          meta.properties(Property),
          durableGroups = true,
          definition = definition
        )
        val head = DeltaTableVersion.requireSnapshot(spark, meta.location)
        if (
          ends.forall { case (name, end) => pinned.versions.get(name).contains(end) } &&
          starts.versions.forall { case (name, start) =>
            meta.changeWatermarks.get(name).contains(ChangeWatermark.DeltaVersion(start))
          } && window(starts).groupedRecorded(head)
        ) window(pinned).groupedEvidence(head)
        else None
      }

    def refresh(
        spark: SparkSession,
        meta: MvMetadata,
        schemas: Map[String, StructType],
        batches: Seq[CdfChangeBatch],
        appends: Map[String, CdfChangeAvailability.ProvenAppend],
        insertOnly: => Boolean,
        writeSlice: (MvMetadata, KeySlice) => Boolean = (_, _) => false,
        locked: Map[String, CdfChangePropagation.ResolvedSource] = Map.empty,
        keyPredicate: DataFrame => Option[String] = _ => None,
        keyPruning: DataFrame => Option[String] = _ => None,
        collected: Map[String, Snapshot] = Map.empty,
        checkOutput: => Boolean = false,
        aged: AgedCdf.Feeds = Map.empty,
        staging: Option[AgedCdf] = None,
        profile: RefreshProfile = RefreshProfile.NoOp
    ): Option[Result] = {
      val last   = previous(meta.properties)
      val pinned = CdfCreateSnapshots.capture(spark, meta.sourceTables, schemas, Nil, plan.frozen, locked, collected)
      val inputs = pinned.sources.map(s => s.name -> s).toMap
      lazy val projected = projectedSchemas(spark, plan.frozen, meta.sourceTables)
      // A table only an unused CTE names has no relation in the plan and no projection, so no change to it can reach
      // the view (#424): its batches are not read. A source the plan reads still refuses without a projection.
      val unread = inputs.values.collect {
        case s if !CdfCreateSnapshots.reads(plan.frozen, s) && Try(projected(s)).isFailure => s.name
      }.toSet
      val changed = batches.map(b => b.baseTable -> b).toMap
      require(changed.size == batches.size && changed.keySet.subsetOf(inputs.keySet))
      require(appends.isEmpty || appends.keySet == changed.keySet)
      val watermarks = meta.changeWatermarks
      def refuse(rejected: WindowPartitionKeys.Unproven): Nothing =
        if (meta.refreshPolicy == RefreshPolicy.IncrementalStrict)
          throw Incrementalization.refusedRefresh(
            MvCommandHelper.sqlIdent(meta.name),
            meta.refreshType,
            changed.keys.toSeq.sorted,
            rejected.reason,
            rejected
          )
        else throw rejected
      // A change to a column the plan does not read, or a comment, keeps every value it reads (#297).
      lazy val read = SourceReadColumns.of(plan.frozen)
      inputs.foreach { case (name, s) =>
        val start = changed.get(name).fold(s.version)(_.startVersionExclusive)
        require(
          s.tracked && watermarks.get(name).contains(ChangeWatermark.DeltaVersion(start)),
          s"Clocked CDF source '$name' has no matching watermark at version $start"
        )
        require(
          CdfCreateSnapshots.trackedAtCreate(meta.properties, name, s.dataPath, s.tableId, start),
          s"Clocked CDF source '$name' does not match the recorded Delta identity at version $start"
        )
      }
      val conf = spark.sessionState.conf
      var onlyAppends = appends.isEmpty && aged.isEmpty && unread.isEmpty &&
        !conf.ignoreMissingFiles && !conf.ignoreCorruptFiles
      val verified = batches.map { batch =>
        val name = batch.baseTable
        val s    = inputs(name)
        require(
          batch.hasBaseline && batch.endVersionInclusive == s.version,
          s"Clocked CDF source '$name' range (${batch.startVersionExclusive}, ${batch.endVersionInclusive}] " +
            s"does not match captured version ${s.version}"
        )
        if (appends.nonEmpty) {
          require(appends(name) == CdfChangeAvailability.ProvenAppend(s.dataPath, s.tableId))
          (batch, false, false)
        } else {
          val log = collected
            .get(name)
            .map(_.deltaLog)
            .orElse(locked.get(name).map(_.log))
            .orElse(DeltaTableVersion.deltaLogOption(spark, name))
            .getOrElse(throw new IllegalStateException(s"Clocked CDF source '$name' has no readable Delta log"))
          val feed      = !LogInputs.isLogInput(log)
          var keepsRows = !aged.contains(batch)
          // A staged feed can hold any change.
          var retracts = aged.contains(batch)
          // The signed feed carries every row a RESTORE changes, such as one that takes an upstream view's failed
          // refresh back out. Only a commit that changes how rows are read refuses (#441).
          val start = CdfCreateSnapshots.verifyChanges(
            log,
            s.tableId,
            batch.startVersionExclusive,
            s.version,
            allowMaintenance = true,
            remedy = if (meta.properties.contains(DeltaSourcePolicy.Property)) ""
            else
              s". Recompute it in place with ${MvCommandHelper.fullRefreshRecovery(MvCommandHelper.sqlIdent(meta.name))}.",
            read = read.get(name),
            keepContract = true,
            startUnread = !plan.readsPriorInputs,
            replacementDiff = aged.get(batch).exists(_.replacementDiff),
            observe = (previous, actions) => {
              import org.apache.spark.sql.delta.actions.{CommitInfo, Metadata}
              // Read the original pinned CDF interval, not the compacted files. A property-only
              // commit can preserve the snapshot too, but is not evidence of an unchanged contract.
              def maintenance = feed && actions.exists {
                case c: CommitInfo =>
                  DeltaCommitClassifier.isOptimize(c.operation) ||
                  c.operation == "VACUUM START" || c.operation == "VACUUM END"
                case _ => false
              } && !actions.exists(_.isInstanceOf[Metadata]) && DeltaSourceChanges.preservesSnapshot(previous, actions)
              onlyAppends &&= previous.id == s.tableId && (DeltaCommitClassifier.onlyAppendedFiles(
                actions
              ) || maintenance)
              keepsRows &&= DeltaSourceChanges.addsNoChangeRows(previous, actions, feed)
              retracts ||= DeltaSourceChanges.mayRetract(actions)
            }
          )
          (batch.copy(startVersionExclusive = start), keepsRows, retracts)
        }
      }
      val before = verified.map(_._1)
      // An input whose pending commits only rewrite files, record maintenance or change properties that do not
      // govern how rows are read, as OPTIMIZE, VACUUM and ALTER TABLE ... SET TBLPROPERTIES do, has no change rows.
      // Its reader returns them as a scan the optimizer cannot prove empty, so every join the feed reaches would
      // read its other inputs first (#507).
      val keptRows = verified.collect { case (batch, true, _) => batch.baseTable }.toSet
      if (keptRows.nonEmpty) profile.appendStep("clocked_rows_kept", s"inputs=${keptRows.size}", 0L)
      // An update of only columns the plan does not read leaves images that cancel, yet each would name a key to
      // repair (#544). Only a range that can take a row out holds such images.
      lazy val cancelling = {
        val sources =
          if (!plan.readsOnlyCounts && CdfNetChangeGrouping.valueDetermined(plan.frozen))
            verified.collect { case (batch, false, true) => batch.baseTable }.toSet
          else Set.empty[String]
        if (sources.nonEmpty) profile.appendStep("change_images_netted", s"inputs=${sources.size}", 0L)
        sources
      }
      // Rebind only the before-image files. The signed feed and the published
      // watermark still describe the entire interval collected by the caller.
      val agedNames         = aged.keysIterator.map(_.baseTable).toSet
      lazy val baselineRows = pinned.before(before).withCollectedHistory(spark, agedNames)
      val snapshots =
        if (before == batches && agedNames.isEmpty) pinned
        else pinned.withInputs(Map.empty, Some(baselineRows))
      val target = DeltaTableVersion.deltaLogOption(spark, meta.location).get
      val head   = target.update()
      require(meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(head.metadata.id))
      // A change of the table's columns refuses first and names them. Delta stores every nested type nullable, so
      // nested nullability is no change.
      DeltaInputRefresh
        .changedColumns(
          spark,
          MvCommandHelper.metaName(meta.name),
          meta,
          head,
          plan.frozen.output.map(a => a.name -> Some(a.dataType))
        )
        .foreach(refused => throw refused)
      require(
        DeltaInputRefresh.provesMaintenance(target, meta.lastVersion, head),
        "Unproven clocked target maintenance"
      )
      val current = meta.copy(lastVersion = head.version)
      proofQuery.foreach { query =>
        require(!usesRanges, "Cannot verify a lenient range-state baseline")
        verifyBaseline(
          spark,
          query,
          last,
          baselineRows,
          head,
          head.version
        )
      }
      // A quiet cut does not use stored groups, and certifies them only by a proof saved for the cut before it.
      // Clock-window recompute can still repair an unproven region, so let it retain its proof.
      val checkGroups = proveGroups &&
        (batches.exists(batch => !keptRows(batch.baseTable)) || !plan.unchanged(last) ||
          plan.isInstanceOf[ClockWindow.Recompute])
      val windowed   = pinned.sources.exists(plan.textWindow)
      val textWindow = windowed || checkGroups || proveGroups && batches.nonEmpty
      val durableGroups = textWindow && !plan.isInstanceOf[ClockWindow.Recompute] &&
        !meta.properties.contains(DeltaSourcePolicy.Property) && proofQuery.isEmpty
      var provedGroups = false
      def certified(update: Update): Update =
        if (!textWindow) update
        else
          update.copy(textWindow =
            Some(
              new ExactTextCdf.ClockedWindow(
                spark,
                meta,
                pinned,
                state(Property),
                durableGroups = provedGroups,
                definition = definition
              )
            )
          )
      // Computes the view once at this cut and writes the rows that differ. That compares every stored row, so it needs
      // neither the proof, which computes the whole view at the previous cut, nor a repair.
      val costs = new RepairLimit.Costs(spark, meta)
      lazy val wholeRows: Option[DataFrame] = {
        val conf = spark.sessionState.conf
        // Files that hold milliseconds store other values than the query returns, so the write proves nothing.
        val lossless = conf.parquetOutputTimestampType != SQLConf.ParquetOutputTimestampType.TIMESTAMP_MILLIS
        if (
          lossless && plan.publishesWhole && agedNames.isEmpty && !conf.ignoreMissingFiles &&
          !conf.ignoreCorruptFiles && !meta.properties.get(TieOrder.DependentKey).contains("true") &&
          !RepairLimit.returnsFloatSums(plan.frozen)
        ) Some(pinned.initialRows(spark, plan.frozen)).filter(PublishedChanges.acceptsSlice(current, _))
        else None
      }
      val comparable = SnapshotFacts.bytes(head) <= RepairLimit.MaxComparedBytes
      def writeWhole(rows: DataFrame): Unit =
        require(
          writeSlice(current, KeySlice(Nil, _ => rows, None, keepDistinct = false, exactCalendar = true, whole = true)),
          "The view's rows were not published"
        )
      def wholeUpdate(proofDue: Boolean): Option[Update] =
        if (!costs.enabled || !plan.publishesWhole) None
        else {
          val wanted = if (proofDue) costs.replacesProof else comparable && costs.computeFirst(plan.unknownMs)
          val rows   = if (wanted) wholeRows else None
          profile.appendStep(
            "window_repair_limit",
            s"decision=${if (rows.nonEmpty) "compute_first" else "repair"};${costs.detail};proof_due=$proofDue",
            0L
          )
          rows.map(whole => Update(WholeStep, () => writeWhole(whole)))
        }
      // A repair that looks for its keys longer than computing the view takes gives way to that computation.
      var searchMs = if (plan.publishesWhole && comparable) costs.limitMs else None
      // Nor does a repair that cannot be built fail a STRICT refresh that may compute the view.
      def computed(refusal: String): Option[DataFrame] =
        if (
          meta.refreshPolicy != RefreshPolicy.IncrementalStrict || !comparable || !costs.computable ||
          !meta.properties.get(TieOrder.DependentKey).contains("false") ||
          DeltaTableVersion.requireLatest(spark, meta.location) != head.version
        ) None
        else {
          wholeRows.foreach(_ =>
            profile.appendStep("window_repair_limit", s"decision=compute_first;repair_refused=$refusal", 0L)
          )
          wholeRows
        }
      def limited(update: Update): Update =
        if (searchMs.isEmpty && !costs.computable) update
        else {
          var refusal = Option.empty[String]
          update.copy(
            refused = () => refusal,
            write = () =>
              try update.write()
              catch {
                case RepairLimit.Exceeded =>
                  profile.appendStep("window_repair_limit", s"decision=recompute;limit_ms=${searchMs.get}", 0L)
                  searchMs = None
                  wholeRows.fold(update.write())(writeWhole)
                case refused: WindowPartitionKeys.Unproven =>
                  writeWhole(computed(refused.reason).getOrElse(refuse(refused)))
                  refusal = Some(refused.reason)
              }
          )
        }
      if (textWindow && proofQuery.isEmpty) {
        val prior = pinned.before(batches).withCollectedHistory(spark, agedNames)
        val cut = new ExactTextCdf.ClockedWindow(
          spark,
          meta,
          pinned.before(batches),
          meta.properties(Property),
          durableGroups = durableGroups,
          definition = definition
        )
        val useDurableGroups = cut.supportsGroupedEvidence
        provedGroups = useDurableGroups && cut.groupedRecorded(head)
        if (
          !provedGroups && !cut.warmKnown && (checkGroups || windowed && !cut.known && prior.properties
            .get(CdfCreateSnapshots.Property) != meta.properties.get(CdfCreateSnapshots.Property))
        ) {
          for (update <- wholeUpdate(proofDue = true)) {
            provedGroups = useDurableGroups
            return Some(certified(update))
          }
          // The head keeps the recorded rows (proven above); log cleanup may have removed their version (#315).
          profile.timeStep("stored_rows_proof") {
            verifyBaseline(
              spark,
              StatementSnapshots.analysis(spark, meta.querySql),
              last,
              baselineRows,
              head,
              head.version,
              storedProof = checkGroups
            )
          }
          cut.remember(meta.lastVersion)
          provedGroups = useDurableGroups
        }
      }
      if (proofQuery.isEmpty && (!batches.forall(b => keptRows(b.baseTable)) || !plan.unchanged(last)))
        for (update <- wholeUpdate(proofDue = false)) return Some(certified(update))
      def repaired = changes(
        Inputs(
          spark,
          current,
          last,
          snapshots,
          batches.filterNot(batch => unread.contains(batch.baseTable)),
          batch => {
            val source = inputs(batch.baseTable)
            // Keep the Catalyst bytes for collected feeds too. They still use the
            // collected relation's range, identity, schema and scan-time file checks.
            val captured = collected.contains(source.name)
            val direct = !conf.ignoreMissingFiles && !conf.ignoreCorruptFiles && !aged.contains(batch) &&
              (captured || locked.get(source.name).exists(s => !LogInputs.isLogInput(s.log)))
            val exact = plan.byteExactOrder || plan.textWindow(source)
            if (direct && !exact)
              profile.appendStep(
                if (captured) "clocked_collected_change_feed" else "clocked_locked_change_feed",
                "",
                0L
              )
            def read(byteExact: Boolean): DataFrame =
              readChanges(
                spark,
                source,
                projected(source),
                batch,
                locked,
                byteExact,
                collected = collected.get(batch.baseTable),
                staged = aged.get(batch)
              )
            val feed =
              if (exact || direct) read(byteExact = true)
              else {
                // Delta can decode invalid UTF-8 as U+FFFD. In that case recover the
                // original bytes before deriving a key, bound, or hash (#562).
                val rows = read(byteExact = false)
                val logInput = aged.get(batch).isEmpty && collected.get(batch.baseTable).isEmpty &&
                  LogInputs.logOf(spark, source.dataPath).isDefined
                if (ExactChanges.rereads(spark, logInput, rows)) read(byteExact = true) else rows
              }
            // The same columns as an empty relation let the optimizer drop each join the feed reaches.
            if (keptRows(batch.baseTable))
              StreamingDatasetAccess.ofRows(
                spark,
                LocalRelation(feed.queryExecution.analyzed.output.map(_.newInstance()))
              )
            else if (cancelling(batch.baseTable)) {
              val columns  = projected(source).fieldNames.toSeq
              val multiple = batches.count(b => !unread.contains(b.baseTable)) > 1
              // Range state folds each net feed once without testing emptiness. Only aged feeds need detaching.
              if (multiple && (!usesRanges || aged.contains(batch))) probeImages(feed, columns, profile, staging)
              else {
                val net = NetProjection.withoutCancelledImages(feed, columns)
                if (multiple) staging.foreach(_.requireDirect(net))
                net
              }
            } else feed
          },
          appends.nonEmpty || insertOnly,
          slice => writeSlice(current, slice.copy(limitMs = searchMs)),
          keyPredicate,
          keyPruning,
          profile = profile,
          checkOutput = checkOutput,
          agedPrior = staging.filter(_ => aged.nonEmpty && plan.beforeImagePlans.nonEmpty),
          keptRows = keptRows,
          appended =
            if (!onlyAppends) None
            else
              Some { batch: CdfChangeBatch =>
                val source = inputs(batch.baseTable)
                readChanges(
                  spark,
                  source,
                  projected(source),
                  batch,
                  locked,
                  byteExact = true,
                  collected = collected.get(batch.baseTable)
                ).drop("_change_type")
              },
          policies = plan match {
            case window: ClockWindow.Recompute =>
              lazy val targets = DeltaSourcePolicy.managedTargets(spark)
              window.admission.maintained
                .flatMap(_.inputs)
                .distinct
                .flatMap { name =>
                  inputs.get(name).map { s =>
                    name -> new MaintainedReads.Policy(
                      "cdf",
                      skip = false,
                      read = read.get(name),
                      isManaged = () =>
                        DeltaSourcePolicy.isManaged(
                          StatementSnapshots.latest(pinned.verifiedLog(spark, s)).metadata,
                          s.tableId,
                          targets
                        )
                    )
                  }
                }
                .toMap
            case _ => Map.empty[String, MaintainedReads.Policy]
          }
        ),
        head
      )
      val (found, refusal) =
        try {
          spark.conf.getOption(RepairLimit.TestRefusalKey).foreach(why => throw new WindowPartitionKeys.Unproven(why))
          repaired -> None
        } catch { case refused: WindowPartitionKeys.Unproven => None -> Some(refused) }
      found match {
        case Some(u: Update) => Some(certified(limited(u)))
        case Some(other)     => Some(other)
        case None =>
          computed(refusal.fold("no_repair")(_.reason)) match {
            case Some(rows) =>
              Some(certified(Update(WholeStep, () => writeWhole(rows), refused = () => refusal.map(_.reason))))
            case None => refusal.fold(Option.empty[Result])(refuse)
          }
      }
    }
  }

  // The multi-input path probes for an empty net to prune unrelated joins.
  // Keep its exact rows for the repair: tiny complete bags locally, larger
  // ones in the refresh-owned disk checkpoint, never a truncated prefix.
  private[commands] def probeImages(
      feed: DataFrame,
      columns: Seq[String],
      profile: RefreshProfile,
      staging: Option[AgedCdf] = None
  ): DataFrame = {
    val spark  = feed.sparkSession
    var packed = false
    val netted = NetProjection.withoutCancelledImages(feed, columns, _ => packed = true)
    def local(rows: Seq[org.apache.spark.sql.catalyst.InternalRow]): DataFrame =
      StreamingDatasetAccess.ofRows(
        spark,
        LocalRelation(feed.queryExecution.analyzed.output.map(_.newInstance()), rows)
      )
    if (!packed && staging.isEmpty) {
      if (netted.isEmpty) local(Nil) else netted
    } else {
      val conf      = spark.sessionState.conf
      val limit     = math.min(conf.filesOpenCostInBytes, conf.filesMaxPartitionBytes)
      val execution = netted.queryExecution
      val staged    = staging.map(_.stage(netted))
      val (count, _, images) = SQLExecution.withNewExecutionId(execution, Some("clocked_net_probe")) {
        WindowPartitionKeys.stagedKeys(staged.getOrElse(execution.toRdd), limit, keepKeys = true)
      }
      staged.foreach(data => require(data.isCheckpointed, "CDF net images did not detach from the source"))
      if (images.size != count) {
        staged.fold(netted) { data =>
          profile.appendStep("clocked_probe_staged", s"rows=$count", 0L)
          StreamingDatasetAccess.fromInternalRows(spark, data, netted.schema)
        }
      } else {
        profile.appendStep("clocked_probe_reused", s"rows=$count", 0L)
        local(images)
      }
    }
  }

  /** Follow all occurrences of an input, including predicates and owner keys. Apply no row
    * filter to the feed: a row can cross the predicate between its two change images.
    */
  def projectedSchemas(
      spark: SparkSession,
      query: LogicalPlan,
      sources: Seq[String]
  ): CdfCreateSnapshots.Source => StructType = {
    val identify = WindowRefreshSources
      .resolve(spark, sources)
      .getOrElse(
        throw new CdfCreateSnapshots.UnverifiedHistory("Ambiguous CDF source projection")
      )
    val projections = RetainedProjection.derive(query, identify)
    source =>
      projections
        .getOrElse(
          source.name,
          throw new CdfCreateSnapshots.UnverifiedHistory(s"Cannot bind CDF projection for '${source.name}'")
        )
        .schema(source.schema)
  }

  def readChanges(
      spark: SparkSession,
      source: CdfCreateSnapshots.Source,
      projected: StructType,
      batch: CdfChangeBatch,
      locked: Map[String, CdfChangePropagation.ResolvedSource],
      byteExact: Boolean,
      includeTimestamp: Boolean = false,
      collected: Option[Snapshot] = None,
      staged: Option[AgedCdf.Feed] = None
  ): DataFrame = {
    val metadata = if (includeTimestamp) Seq("_change_type", "_commit_timestamp") else Seq("_change_type")
    lazy val names = locked
      .get(source.name)
      .fold(MvProjectionSource.outputNames(spark, source.name))(s =>
        MvProjectionSource.outputNames(s.rows.queryExecution.analyzed)
      )
    val raw =
      if (staged.nonEmpty) staged.get.physical(source, byteExact)
      else if (byteExact && collected.isEmpty) {
        // DeltaCDFRelation converts strings to JVM Rows. Use its underlying
        // change DataFrame directly so malformed UTF-8 cannot move a key.
        val conf = spark.sessionState.conf
        require(!conf.ignoreMissingFiles && !conf.ignoreCorruptFiles, "Byte-exact CDF requires strict file reads")
        val log =
          locked.get(source.name).map(_.log).orElse(DeltaTableVersion.deltaLogOption(spark, source.dataPath)).get
        val end = StatementSnapshots.version(log, source.version)
        require(end.version == source.version && end.metadata.id == source.tableId)
        CollectedChangeFeed.changes(
          spark,
          end,
          batch.startVersionExclusive + 1L,
          source.version,
          projected.fieldNames.toSeq.map(names.physical) ++ metadata
        )
      } else
        collected.fold(
          // A log input is read from its Delta log (LogInputs).
          LogInputs
            .logOf(spark, source.dataPath)
            .fold(
              InlineDeletionVectors.read(
                spark,
                DeltaLog.forTable(spark, source.dataPath),
                batch.startVersionExclusive,
                source.version
              )((first, last) =>
                spark.read
                  .format("delta")
                  .option("ignoreMissingFiles", "false")
                  .option("ignoreCorruptFiles", "false")
                  .option("readChangeFeed", "true")
                  .option("startingVersion", first)
                  .option("endingVersion", last)
                  .load(source.dataPath)
              )
            )(log => LogInputs.changes(spark, log, batch.startVersionExclusive, source.version))
        ) { end =>
          require(
            end.version == source.version && end.metadata.id == source.tableId &&
              MvCommandHelper.normalizeDeltaPath(end.deltaLog.dataPath) ==
              MvCommandHelper.normalizeDeltaPath(new Path(source.dataPath)),
            s"Clocked CDF source '${source.name}' did not bind the collected CDF range: captured " +
              s"${source.dataPath} (id=${source.tableId}, version=${source.version}), collected " +
              s"${end.deltaLog.dataPath} (id=${end.metadata.id}, version=${end.version})"
          )
          CollectedChangeFeed.read(spark, source.name, batch.startVersionExclusive + 1L, end, byteExact = byteExact)
        }
    val rows = MvProjectionSource.project(raw, projected, metadata, names)
    if (projected == source.schema) rows
    else {
      // Positional plan rebinding still needs the original input width, not values for unread slots.
      val shape = StructType(source.schema.fields.toSeq ++ metadata.map(rows.schema(_)))
      RetainedProjection(projected.fieldNames.toSeq ++ metadata, None).restore(rows, shape)
    }
  }

  /** Whether the query reads the clock. Without it only static keyed plans are
    * admitted, so the view changes only through its sources.
    */
  def timed(analyzed: LogicalPlan): Boolean =
    analyzed.exists(_.expressions.exists(_.exists {
      case _: CurrentTimestamp | _: CurrentDate | _: Now => true
      case _                                             => false
    }))

  def admit(
      spark: SparkSession,
      policy: RefreshPolicy,
      sql: String,
      analyzed: LogicalPlan,
      sources: Seq[String],
      properties: Map[String, String] = Map.empty
  ): Option[Program] =
    if (
      (policy == RefreshPolicy.Incremental || policy == RefreshPolicy.IncrementalStrict) &&
      ChangePropagationFactory.forSession(spark).mode == ChangeFeedMode.Cdf
    )
      prepare(
        spark,
        sql,
        analyzed,
        sources,
        staticKeys = policy == RefreshPolicy.IncrementalStrict,
        properties = properties
      )
    else None

  private val SavedSignature = """([0-9][0-9A-Za-z.+_-]*):(?:semantic:)?(?:effective:)?[a-f0-9]{64}:([a-f0-9]{64})""".r

  private def checkedInstant(properties: Map[String, String], signature: String): Instant = {
    def refuse(reason: String): Nothing = throw new OpenIvmInputSignatureException(reason)
    def invalid: Nothing                = refuse("The saved input signature is missing or invalid.")
    val saved                           = properties.getOrElse(Property, invalid)
    val instant                         = Try(readInstant(saved)).getOrElse(invalid)
    if (saved != s"$instant|$signature") {
      val current = signature.takeWhile(_ != ':')
      saved.stripPrefix(s"$instant|") match {
        case SavedSignature(_, query) if !signature.endsWith(s":$query") =>
          refuse("The input subscription query changed.")
        // Only the semantic form holds across the builds of a Spark line.
        case text @ SavedSignature(writer, _)
            if SparkRelease(writer) != current || (writer != SPARK_VERSION && !text.contains(":semantic:")) =>
          refuse(s"The input subscription was recorded on Spark $writer; the current runtime is Spark $SPARK_VERSION.")
        case SavedSignature(_, _) => refuse(s"The input subscription SQL settings changed on Spark $current.")
        case _                    => invalid
      }
    }
    instant
  }

  final case class Settings(
      signature: String,
      scope: String,
      lenient: Boolean,
      readFlags: (Boolean, Boolean),
      normalized: Option[(String, String)] = None
  ) {
    def previous(properties: Map[String, String]): Instant = checkedInstant(properties, signature)
  }

  private[commands] val legacySettingsForTesting = new scala.util.DynamicVariable(false)

  def settings(
      spark: SparkSession,
      sql: String,
      clockPlan: LogicalPlan,
      scopePlan: LogicalPlan,
      registered: Option[Map[String, String]]
  ): Settings = {
    val query    = RewriteLineage.sha256Utf8(sql)
    val recorded = registered.flatMap(_.get(Property))
    val legacy   = recorded.exists(_.dropWhile(_ != '|').matches("""\|[^:]+:[a-f0-9]{64}:[a-f0-9]{64}"""))
    def semantic = FullSourceSnapshot.clockSettings(
      spark,
      clockPlan,
      scopePlan,
      legacy = false,
      semantic = !legacySettingsForTesting.value
    )
    def candidates(values: Iterator[(String, String, Boolean, (Boolean, Boolean))]) =
      values.map { case (clock, scope, lenient, flags) =>
        Settings(s"$clock:$query", scope, lenient, flags)
      }
    val modern = candidates(semantic)
    val live   = modern.next()
    recorded
      .filter(saved =>
        saved.endsWith(s":$query") &&
          (saved.contains(s"|${SparkRelease(spark.version)}:semantic:") || saved.contains(s"|${spark.version}:"))
      )
      .flatMap { saved =>
        Try(readInstant(saved)).toOption.flatMap { instant =>
          def matches(s: Settings) = saved == s"$instant|${s.signature}"
          if (matches(live)) Some(live)
          else
            modern.find(matches).orElse {
              candidates(FullSourceSnapshot.clockSettings(spark, clockPlan, scopePlan, legacy)).find(matches).map {
                matched =>
                  val replacement = candidates(semantic)
                    .find(s => s.readFlags == matched.readFlags && s.lenient == matched.lenient)
                    .map(s => s.signature -> s.scope)
                  matched.copy(normalized = replacement)
              }
            }
        }
      }
      .getOrElse(live)
  }

  /** Marks a view whose plan was recognized only after each filter above a UNION ALL was pushed into its branches. */
  val UnionPushdownProperty = "_ivm_clocked_union_pushdown"

  /** `analyzed` with each filter pushed into the branches of a UNION ALL below it and merged with the filters there,
    * as Spark's optimizer does. A branch then has one clock filter, which per-branch recognizers accept.
    */
  def pushedIntoUnions(analyzed: LogicalPlan): Option[LogicalPlan] = Try {
    var current = EliminateSubqueryAliases(InlineCTE(alwaysInline = true)(analyzed))
    var changed = true
    var rounds  = 0
    while (changed && rounds < 16) {
      val next = PushDownPredicates(current)
      changed = !next.fastEquals(current)
      current = next
      rounds += 1
    }
    current
  }.toOption.filter(pushed => !pushed.fastEquals(analyzed) && pushed.output == analyzed.output)

  def prepare(
      spark: SparkSession,
      sql: String,
      analyzed: LogicalPlan,
      sources: Seq[String],
      instant: Instant = EvaluationClock.instant(),
      staticKeys: Boolean = true,
      sourceLocal: Boolean = false,
      registered: Option[MvMetadata] = None,
      properties: Map[String, String] = Map.empty
  ): Option[Program] = {
    if (SparkTimeTravelSql.hasSnapshotPin(sql)) return None
    // A strict keyed plan can reuse the same pinned source and target checks.
    // These plans need no work on a clock tick without a source commit.
    val now = instant.truncatedTo(ChronoUnit.MICROS)
    def recognized(query: LogicalPlan): Option[Plan] = {
      if (sources.isEmpty) return None
      val timed = ClockedCdf.timed(query)
      val keyed =
        if (!timed && staticKeys)
          KeyedMembership
            .plan(spark, query, sources)
            .orElse(if (sourceLocal) None else NullableTupleAnti.plan(spark, query, sources))
            .orElse(LatestDistinctSnapshot.plan(spark, query, sources))
            .orElse(CalendarKeyed.static(spark, query, sources, instant, sourceLocal))
            .orElse(CalendarAggregate.plan(spark, query, sources, now, static = true))
            .orElse {
              if (!sourceLocal) None
              else
                CalendarProjection
                  .plan(spark, query, sources, now, static = true)
                  .orElse(ScalarCountProduct.plan(spark, query, sources, now, direct = true))
                  .orElse(CalendarKeyed.sourceKeys(spark, query, sources, now))
            }
        else None
      if (!timed && keyed.isEmpty) None
      else
        // Test the history proof on the shared CTE graph before other recognizers
        // inline it once per consumer. A time axis may feed every step in the query.
        keyed
          .orElse(CalendarHistory.plan(spark, query, sources, now))
          .orElse(CalendarProjection.plan(spark, query, sources, now))
          .orElse(InventorySnapshot.plan(spark, query, sources, now))
          .orElse(CalendarAggregate.plan(spark, query, sources, now))
          .orElse(CalendarRanking.plan(spark, query, sources, now))
          .orElse(CalendarKeyed.plan(spark, query, sources, now))
          .orElse(ClockedUnionPartition.plan(spark, query, sources, now))
          .orElse(RankedAggregateSpine.plan(spark, query, sources, now))
          .orElse(ClockedLookupWindows.plan(spark, query, sources, now))
          .orElse(CalendarSpan.plan(spark, query, now))
          .orElse(ScalarCountProduct.plan(spark, query, sources, now))
          // Range groups open their own physical CDF instead of using the subscription's accepted input.
          .orElse(if (sourceLocal) None else ranges(spark, query, sources, now))
          .orElse(if (timed) CalendarKeyed.timestampFlag(spark, query, sources, now) else None)
          .filter(valid)
    }
    def valid(p: Plan): Boolean =
      p.frozen.output.map(a => a.name -> a.dataType) == analyzed.output.map(a => a.name -> a.dataType) &&
        MvDeterminism.varyingExpressions(p.frozen).isEmpty &&
        !p.frozen.exists(_.expressions.exists(_.exists(FullSourceSnapshot.changesWithoutCommit)))
    // A registered view reads the lookup limit its own properties set; CREATE passes the statement's.
    def windowed: Option[Plan] =
      ClockWindow
        .plan(
          spark,
          analyzed,
          sources,
          now,
          refuseOversized = registered.isEmpty,
          properties = registered.fold(properties)(_.properties)
        )
        .filter(valid)
    // A registered view keeps the plan family it was created with; only a new one tries the later fallbacks.
    val bounded =
      sourceLocal && sources.size == 1 && registered.fold(AnyRowsLimit.enabled(spark))(AnyRowsLimit.recorded)
    lazy val sample = AnyRowsLimit.plan(analyzed).filter(valid).filter { p =>
      registered.forall(_.properties.get(AnyRowsLimit.Property).contains(p.limit.toString))
    }
    val chosen: Option[(Plan, Boolean)] = registered match {
      case Some(meta) if AnyRowsLimit.recorded(meta)                              => sample.map(_ -> false)
      case None if bounded && sample.isDefined                                    => sample.map(_ -> false)
      case Some(meta) if meta.refreshType == RefreshTypeCode.ClockWindowRecompute => windowed.map(_ -> false)
      case Some(meta) if meta.properties.contains(UnionPushdownProperty) =>
        pushedIntoUnions(analyzed).flatMap(recognized).map(_ -> true)
      case Some(_) => recognized(analyzed).map(_ -> false)
      case None =>
        recognized(analyzed)
          .map(_ -> false)
          .orElse(pushedIntoUnions(analyzed).flatMap(recognized).map(_ -> true))
          .orElse(if (FeatureGate.clockWindowEnabled(spark)) windowed.map(_ -> false) else None)
    }
    chosen.map { case (p, pushed) =>
      val signed = settings(spark, sql, analyzed, analyzed, registered.map(_.properties))
      val conf   = spark.sessionState.conf
      // A plan that reads its inputs only at the captured cut rewrites whatever rows the view holds: it proves none.
      val prove = p.readsPriorInputs && signed.lenient && registered.nonEmpty && !conf.ignoreCorruptFiles &&
        !conf.ignoreMissingFiles
      Program(
        p,
        now,
        signed.signature,
        if (prove) Some(analyzed) else None,
        pushed,
        Some(analyzed),
        // Subscription intents remain replayable under the old signature until the catalog publishes both proofs.
        if (registered.exists(_.properties.contains(DeltaSourcePolicy.Property))) None else signed.normalized.map(_._1)
      )
    }
  }
}
