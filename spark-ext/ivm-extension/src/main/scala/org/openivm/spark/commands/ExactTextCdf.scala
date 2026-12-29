package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, Expression}
import org.apache.spark.sql.catalyst.expressions.aggregate.{Max, Min}
import org.apache.spark.sql.catalyst.optimizer.InlineCTE
import org.apache.spark.sql.catalyst.plans.{Inner, LeftOuter}
import org.apache.spark.sql.catalyst.plans.logical.{
  Aggregate,
  Distinct,
  Filter,
  Join,
  LogicalPlan,
  Project,
  SubqueryAlias,
  Union,
  Window
}
import org.apache.spark.sql.functions.{col, count, lit}
import org.apache.spark.sql.delta.Snapshot
import org.apache.spark.sql.types.StringType
import org.openivm.spark.common._
import org.openivm.spark.compiler.{SparkExpressionPrepass, SparkTimeTravelSql}

import java.util.concurrent.ConcurrentHashMap

import scala.collection.mutable
import scala.util.Try
import scala.util.control.NonFatal

/** STRING inputs must stay in Catalyst until the projection, key or extremum has been evaluated. */
private[commands] object ExactTextCdf {
  private def text(e: Expression): Boolean = e match {
    case a: Attribute           => a.dataType == StringType
    case Alias(a: Attribute, _) => a.dataType == StringType
    case _                      => false
  }

  def applies(meta: MvMetadata, query: => LogicalPlan): Boolean = {
    val multiple = meta.sourceTables.size > 1
    if (!multiple && (meta.sourceTables.isEmpty || meta.queryHasJoin)) return false

    // Local subscriptions can have pending positives under the legacy expression decoder.
    val ordinarySingle = !multiple && !meta.properties.contains(DeltaSourcePolicy.Property)
    def readsText(e: Expression): Boolean =
      ordinarySingle && e.references.exists(text) && AppendOnlyProjection.rowLocal(e)
    def extrema(e: Expression): Boolean = e.exists {
      case m: Min => readsText(m.child)
      case m: Max => readsText(m.child)
      case _      => false
    }
    def source(plan: LogicalPlan): Boolean = plan match {
      case a: SubqueryAlias                                                  => source(a.child)
      case p: Project if p.projectList.forall(AppendOnlyProjection.rowLocal) => source(p.child)
      case f: Filter                                                         => source(f.child)
      case Join(left, right, Inner | LeftOuter, Some(_), _) if multiple      => source(left) && source(right)
      case other => WindowRefreshSources.identifier(other).nonEmpty
    }
    def filtersText(plan: LogicalPlan): Boolean = plan.exists {
      case f: Filter           => f.condition.references.exists(text)
      case j: Join if multiple => j.condition.exists(_.references.exists(text))
      case _                   => false
    }
    def projection(plan: LogicalPlan): Boolean = plan match {
      case p: Project =>
        source(p.child) && (p.projectList.exists(e => text(e) || readsText(e)) || filtersText(p.child))
      case u: Union if multiple && !u.byName && !u.allowMissingCol => u.children.forall(projection)
      case _                                                       => false
    }
    lazy val expanded = InlineCTE(alwaysInline = true)(query)
    def grouped(plan: LogicalPlan): Boolean = plan match {
      case p: Project       => grouped(p.child)
      case a: SubqueryAlias => grouped(a.child)
      case a: Aggregate =>
        source(a.child) && a.groupingExpressions.nonEmpty &&
        (a.groupingExpressions.exists(e => text(e) || readsText(e)) || a.aggregateExpressions.exists(extrema) ||
          filtersText(a.child))
      case _ => false
    }
    val candidate = meta.refreshType match {
      case RefreshTypeCode.SimpleProjection           => projection(expanded)
      case RefreshTypeCode.GroupRecompute if multiple => false
      case RefreshTypeCode.AggregateGroup | RefreshTypeCode.GroupRecompute =>
        expanded match {
          case Distinct(p: Project) if !multiple => projection(p)
          case other                             => grouped(other)
        }
      case _ => false
    }
    candidate && !EvaluationClock.dependsOn(query) &&
    query.output.forall(a => CdfNetChangeGrouping.supports(a.dataType)) &&
    (!multiple || query.find(node => !node.expressions.forall(AppendOnlyProjection.rowLocal)).isEmpty)
  }

  def window(meta: MvMetadata, query: => LogicalPlan): Boolean =
    meta.refreshType == RefreshTypeCode.WindowPartition && meta.sourceTables.size == 1 && !meta.queryHasJoin &&
      query.exists {
        case w: Window => w.partitionSpec.exists(_.dataType == StringType)
        case _         => false
      } && !EvaluationClock.dependsOn(query)

  // A quiet peer can affect every signed row. Its identity and version are part of the proof
  // even if neither the active source's start nor the target version changed.
  private final case class Key(
      target: String,
      id: String,
      version: Long,
      sources: Seq[CdfCreateSnapshots.Source],
      sql: String,
      clock: Option[String] = None,
      subscription: Option[String] = None,
      build: Option[String] = None
  )
  private val verified = ConcurrentHashMap.newKeySet[Key]()

  /** The rows a view stores at `version` are not the rows its definition gives at the input versions its last
    * refresh recorded, such as rows an earlier build derived differently (#363). Raised before any write.
    */
  final class StoredRowsChanged(val version: Long)
      extends IllegalStateException(
        s"its historical CDF text cut does not hold: the rows it stores at version $version are not the rows its " +
          "definition gives at the input versions its last refresh recorded"
      )

  object StoredRowsChanged {

    /** The rebaseline reason of each input of a view whose stored rows changed. */
    val Reason = "stored_rows_changed"

    /** INCREMENTAL STRICT's refusal of a refresh of `view`, which only a recompute keeps exact. */
    def refusal(view: String, changed: StoredRowsChanged): AnalysisException =
      RecordedProjection.error(
        s"$view cannot refresh incrementally: ${changed.getMessage}, so no change can be applied to them, and " +
          "INCREMENTAL STRICT never recomputes a view. Let a refresh recompute it with ALTER MATERIALIZED VIEW " +
          s"$view SET REFRESH POLICY AUTO, recompute it once in place with ALTER MATERIALIZED VIEW $view SET " +
          s"REFRESH POLICY FULL, then ALTER MATERIALIZED VIEW $view SET REFRESH POLICY INCREMENTAL STRICT, rebuild " +
          s"it with CREATE OR REPLACE MATERIALIZED VIEW and the same definition, or DROP MATERIALIZED VIEW $view and " +
          "CREATE it again. No source cursor or target rows were advanced."
      )
  }

  /** Whether the rows `meta` stores are not the rows its definition gives at the input versions its last refresh
    * recorded (#363). This is the proof the view's next refresh makes first, made without collecting a change or
    * writing anything, so that a same-SQL CREATE OR REPLACE, as dbt's --full-refresh issues, rebuilds such a view.
    * A passing proof is remembered for that refresh. True where VACUUM removed the files the proof reads, which only a
    * rebuild recovers (#413). False wherever the refresh would not make the proof or it cannot be made here: the next
    * refresh decides those views itself.
    */
  def storedRowsChanged(spark: SparkSession, meta: MvMetadata): Boolean =
    ChangePropagationFactory.forSession(spark).mode == ChangeFeedMode.Cdf && meta.lastVersion >= 0L &&
      meta.refreshPolicy != RefreshPolicy.Full && meta.timeTravelPins.isEmpty &&
      !meta.properties.contains(DeltaSourcePolicy.Property) &&
      !SparkTimeTravelSql.hasSnapshotPin(meta.querySql) &&
      (try {
        val query   = spark.sql(meta.querySql).queryExecution.analyzed
        val clocked = meta.properties.contains(ClockedCdf.Property)
        val program =
          if (clocked)
            ClockedCdf
              .prepare(spark, meta.querySql, query, meta.sourceTables, registered = Some(meta))
              .filter(_.proveGroups)
          else None
        (if (clocked) program.nonEmpty
         else applies(meta, query) || window(meta, query) || ExactDecimalSums.unproven(meta, query)) && {
          val schemas  = MvCommandHelper.collectSourceSchemas(query)._2
          val captured = CdfCreateSnapshots.capture(spark, meta.sourceTables, schemas, Nil, query)
          // The cursor a refresh starts from: the later of the recorded watermark and its receipt.
          val receipts = CdfWatermarkCatalog.getAll(spark, MvCommandHelper.metaName(meta.name), meta.sourceTables)
          val versions = meta.sourceTables.map { source =>
            val saved = meta.changeWatermarks.get(source).collect { case ChangeWatermark.DeltaVersion(v) => v }
            source -> (receipts.get(source).toSeq ++ saved).max
          }.toMap
          val head    = DeltaTableVersion.requireSnapshot(spark, meta.location)
          val version = MvStateLag.readVersion(meta, head)
          program match {
            case Some(p) =>
              val prior = captured.atVersions(versions)
              require(
                prior.sources.forall(s =>
                  CdfCreateSnapshots.trackedAtCreate(meta.properties, s.name, s.dataPath, s.tableId, s.version)
                )
              )
              ClockedCdf.verifyBaseline(
                spark,
                query,
                p.previous(meta.properties),
                prior,
                head,
                version,
                storedProof = true
              )
            case None => new Cut(meta, captured).verify(spark, query, version, versions)
          }
          false
        }
      } catch {
        case _: StoredRowsChanged                                                        => true
        case NonFatal(missing) if CdfChangeAvailability.isChangeDataUnavailable(missing) => true
        case NonFatal(_)                                                                 => false
      })

  private def record(key: Key): Unit = {
    if (verified.size() >= 4096) verified.clear()
    verified.add(key)
    ()
  }

  /** Forgets every proof this JVM made, as a new driver starts with none. */
  private[spark] def forgetProofsForTesting(): Unit = verified.clear()

  private val Proven = """([^@]+)@(\d{1,18}):([0-9a-f]{64})""".r

  /** The property in which CREATE and each refresh of a clock-window view record that a version of its table holds the
    * rows its definition gives at the instant its clocked state records, as `<table id>@<version>:<digest>` (#597). The
    * digest covers the view's table and definition, that state, whose instant only the write that recorded it has, and
    * the build. While its table still holds that version's rows, a refresh of the same build may rewrite only the
    * region its clock's move and its inputs' changes reach; any other refresh compares the whole view.
    */
  val ClockWindowRowsProperty = "_ivm_clock_window_rows_proven_v1"

  private def clockWindowDigest(spark: SparkSession, meta: MvMetadata, id: String, clock: String): Option[String] =
    MaintenanceBuild.fingerprint(spark).map { build =>
      MaintenanceBuild.sha256(Seq("clock-window-rows-v1", build, meta.location, id, meta.querySql, clock))
    }

  /** The record, for [[ClockWindowRowsProperty]], of a write that left `version` of `meta`'s table `id` with the rows
    * its definition gives at `clock`, the clocked state it records. `None` when this build cannot be identified.
    */
  def clockWindowRows(
      spark: SparkSession,
      meta: MvMetadata,
      id: String,
      version: Long,
      clock: String
  ): Option[(String, String)] =
    clockWindowDigest(spark, meta, id, clock).map(d => ClockWindowRowsProperty -> s"$id@$version:$d")

  /** The version `meta` records for its clock-window rows, when this build recorded it at the clocked state `meta`
    * holds and `head` of its table still holds that version's rows: no commit since changed rows, but a RESTORE back to
    * rows proven equal, and the schema is the same.
    */
  def clockWindowProven(spark: SparkSession, meta: MvMetadata, head: Snapshot): Option[Long] =
    (meta.properties.get(ClockWindowRowsProperty), meta.properties.get(ClockedCdf.Property)) match {
      case (Some(Proven(id, version, digested)), Some(clock))
          if id == head.metadata.id && meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(id) &&
            version.toLong <= head.version && clockWindowDigest(spark, meta, id, clock).contains(digested) =>
        Some(version.toLong).filter { recorded =>
          Try {
            DeltaCommitClassifier.unchangedSuffixStart(head.deltaLog, recorded, head.version).isDefined &&
            DeltaCommitClassifier.stateAt(head.deltaLog, recorded, head).exists(_.schema == head.schema)
          }.getOrElse(false)
        }
      case _ => None
    }

  // The same physical input versions can represent different retained bags or different clock ticks.
  final class ClockedWindow(
      spark: SparkSession,
      meta: MvMetadata,
      inputs: CdfCreateSnapshots.Captured,
      clock: String,
      subscription: Option[String] = None
  ) {
    private val key = Key(
      meta.location,
      meta.properties(MvMetadata.TargetDeltaTableIdKey),
      meta.lastVersion,
      inputs.sources,
      meta.querySql,
      Some(clock),
      subscription.map(RewriteLineage.sha256Utf8),
      MaintenanceBuild.fingerprint(spark)
    )
    def known: Boolean                = key.build.nonEmpty && verified.contains(key)
    def remember(version: Long): Unit = if (key.build.nonEmpty) record(key.copy(version = version))
  }

  final class Cut(meta: MvMetadata, captured: CdfCreateSnapshots.Captured) {
    private val inputs = captured.sources.map(s => s.name -> s).toMap
    require(
      inputs.nonEmpty && inputs.size == captured.sources.size && inputs.keySet == meta.sourceTables.toSet &&
        captured.sources.forall(_.tracked),
      "Incomplete CDF text input cut"
    )
    private val targetId = meta.properties.getOrElse(
      MvMetadata.TargetDeltaTableIdKey,
      throw new IllegalStateException("Unverifiable CDF text target identity")
    )
    private def key(targetVersion: Long, cut: CdfCreateSnapshots.Captured): Key =
      Key(meta.location, targetId, targetVersion, cut.sources, meta.querySql)

    def remember(targetVersion: Long): Unit = record(key(targetVersion, captured))

    def source(batch: CdfChangeBatch): CdfCreateSnapshots.Source = {
      require(
        inputs.get(batch.baseTable).exists(_.version == batch.endVersionInclusive) &&
          batch.startVersionExclusive >= 0L && batch.startVersionExclusive < batch.endVersionInclusive,
        "CDF text feed differs from the collected cut"
      )
      inputs(batch.baseTable)
    }

    /** @param targetVersion a version of the target with the rows of its recorded version, such as the proven head */
    def verifyBatches(
        spark: SparkSession,
        query: LogicalPlan,
        view: String,
        batches: Seq[CdfChangeBatch],
        targetVersion: Long = meta.lastVersion
    ): Unit = {
      val changed = batches.map(b => source(b).name -> b.startVersionExclusive).toMap
      require(changed.size == batches.size, "Duplicate CDF text input range")
      // A quiet input has no batch. Its collected end must still equal its effective starting cursor.
      val quiet = captured.versions -- changed.keySet
      if (quiet.nonEmpty) {
        val saved   = meta.changeWatermarks
        val offsets = CdfWatermarkCatalog.getAll(spark, view, quiet.keys.toSeq)
        require(
          quiet.forall { case (name, start) =>
            saved.get(name).exists {
              case ChangeWatermark.DeltaVersion(v) =>
                v >= 0L && offsets.get(name).forall(_ >= 0L) && math.max(v, offsets.getOrElse(name, v)) == start
              case _ => false
            }
          },
          "CDF text input does not match the collected watermark"
        )
      }
      verify(spark, query, targetVersion, quiet ++ changed)
    }

    def verify(spark: SparkSession, query: LogicalPlan, targetVersion: Long, versions: Map[String, Long]): Unit = {
      require(
        versions.keySet == inputs.keySet && versions.forall { case (name, v) =>
          v >= 0L && v <= inputs(name).version
        },
        "Unverifiable CDF text cursor"
      )
      val history = versions.collect { case (name, v) if v < inputs(name).version => name }.toSet
      val prior   = captured.atVersions(versions).withCollectedHistory(spark, history)
      if (meta.properties.get(CdfCreateSnapshots.Property) == prior.properties.get(CdfCreateSnapshots.Property)) return
      require(
        prior.sources.forall(s =>
          CdfCreateSnapshots.trackedAtCreate(meta.properties, s.name, s.dataPath, s.tableId, s.version)
        ),
        "Unverifiable CDF text source identity"
      )
      val proof = key(targetVersion, prior)
      if (verified.contains(proof)) return
      if (provenEarlier(spark, proof)) {
        record(proof)
        return
      }
      val rows = StatementClockProjection.previousRows(spark, meta.copy(lastVersion = targetVersion))
      // Spark adds the values of a FLOAT or DOUBLE SUM or AVG in no fixed order, so CREATE, a refresh that sums a
      // changed group again and this derivation can each store other last digits (#563). Such a value of a group of n
      // values whose magnitudes sum to S need only lie within 2 * g(n - 1) * S of the derived one, what two orders of
      // adding them can differ by (see FloatingSums); groups, their number of rows and every other value compare
      // exactly. So this proof cannot tell a missing or extra row, or a changed value, from rounding when its effect on
      // the group's sum is within that bound, unless it also changes a group or a stored count.
      def derived(plan: LogicalPlan): (DataFrame, Option[FloatingSums.Derivation]) =
        FloatingSums.derivation(plan) match {
          case Some(floating) => prior.initialRows(spark, floating.plan) -> Some(floating)
          case None           => prior.initialRows(spark, plan)          -> None
        }
      // A legacy retraction can shift a count between two still-present keys. Presence-only
      // views recheck membership against the source and do not consume the backing count.
      val (expected, stored, floating) = InlineCTE(alwaysInline = true)(query) match {
        case Distinct(input: Project)
            if inputs.size == 1 && meta.refreshType == RefreshTypeCode.AggregateGroup &&
              !meta.properties.get(DistinctPresence.Property).contains("true") =>
          val keys = prior.initialRows(spark, input)
          val counts = keys
            .groupBy(keys.columns.toSeq.map(k => col(DistinctPresence.quote(k))): _*)
            .agg(count(lit(1)).as(DistinctPresence.CountColumn))
          val held = MvProjectionSource.project(
            rows,
            query.schema,
            Seq(DistinctPresence.CountColumn),
            PublicOutputNames.of(meta.properties)
          )
          (counts, held, None)
        case a: Aggregate if inputs.size == 1 && meta.usesBackingDataTable && !a.groupingExpressions.exists(text) =>
          // Public rows can hide a derived group key or its count. Replay CREATE's physical projection.
          val sql = meta.properties.getOrElse(
            SparkExpressionPrepass.RestoredInitialLoadProperty,
            throw new IllegalArgumentException("Unverifiable historical CDF text cut: missing grouping state")
          )
          val (physical, floating) = derived(spark.sql(sql).queryExecution.analyzed)
          (physical, rows, floating)
        case _ =>
          val (definition, floating) = derived(query)
          val names                  = PublicOutputNames.of(meta.properties)
          val held                   = MvProjectionSource.project(rows, query.schema, names = names)
          // Cancellation can hide a lost input inside the rounding bound. Replay the recorded count
          // expressions by group, without guessing which argument a hidden count belongs to.
          floating.filter(_ => meta.usesBackingDataTable).foreach { proof =>
            val counts = rows.columns.toSeq.filter { name =>
              name.startsWith("openivm_nonnull_sum_count_") || name.startsWith("openivm_count_")
            }
            if (counts.nonEmpty) {
              val sql = meta.properties.getOrElse(
                SparkExpressionPrepass.RestoredInitialLoadProperty,
                throw new IllegalArgumentException("Unverifiable historical CDF text cut: missing count state")
              )
              val physical = prior.initialRows(spark, spark.sql(sql).queryExecution.analyzed)
              val columns = (proof.keys.map(k => names.physical(k.name)) ++ counts).distinct
                .map(n => col(DistinctPresence.quote(n)))
              if (ClockedCdf.differs(rows.select(columns: _*), physical.select(columns: _*)))
                throw new StoredRowsChanged(targetVersion)
            }
          }
          (definition, held, floating)
      }
      val changed = floating.fold(ClockedCdf.differs(stored, expected))(FloatingSums.differs(stored, expected, _))
      if (changed) throw new StoredRowsChanged(targetVersion)
      record(proof)
    }

    // Whether this JVM proved the same cut at an earlier version of the target that `proof`'s version still holds the
    // rows of: no commit since changed rows except a RESTORE back to rows proven equal, and the schema is the same.
    // OPTIMIZE leaves such a version, and so does a refresh that a repeated unique key refused, whose RESTORE the next
    // refresh starts from (#455). Proving it again would read the view and its definition's rows again.
    private def provenEarlier(spark: SparkSession, proof: Key): Boolean = {
      val earlier = mutable.ArrayBuffer.empty[Long]
      val known   = verified.iterator()
      while (known.hasNext) {
        val other = known.next()
        if (other.version < proof.version && other.copy(version = proof.version) == proof) earlier += other.version
      }
      earlier.nonEmpty && Try {
        val head = DeltaTableVersion.requireSnapshot(spark, meta.location)
        val log  = head.deltaLog
        head.metadata.id == proof.id && DeltaCommitClassifier.stateAt(log, proof.version, head).exists { target =>
          earlier.exists { version =>
            DeltaCommitClassifier.unchangedSuffixStart(log, version, proof.version).isDefined &&
            DeltaCommitClassifier.stateAt(log, version, head).exists(_.schema == target.schema)
          }
        }
      }.getOrElse(false)
    }
  }
}
