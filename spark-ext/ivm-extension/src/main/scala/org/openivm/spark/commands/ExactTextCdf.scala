package org.openivm.spark.commands

import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{Alias, Attribute, Cast, DateFormatClass, Expression, Literal}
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
import org.apache.spark.sql.catalyst.util.CharVarcharUtils
import org.apache.spark.sql.functions.{col, count, lit}
import org.apache.spark.sql.delta.Snapshot
import org.apache.spark.sql.types.{
  ArrayType,
  BooleanType,
  ByteType,
  DataType,
  DateType,
  DecimalType,
  DoubleType,
  IntegerType,
  LongType,
  MapType,
  ShortType,
  StringType,
  StructField,
  StructType,
  TimestampNTZType,
  TimestampType
}
import org.openivm.spark.common._
import org.openivm.spark.compiler.{SparkExpressionPrepass, SparkTimeTravelSql}

import java.util.concurrent.ConcurrentHashMap

import scala.collection.mutable
import scala.util.Try
import scala.util.control.NonFatal

/** STRING inputs must stay in Catalyst until the projection, key or extremum has been evaluated. */
private[commands] object ExactTextCdf {
  private def textAttribute(e: Expression): Boolean = e match {
    case a: Attribute           => a.dataType == StringType
    case Alias(a: Attribute, _) => a.dataType == StringType
    case _                      => false
  }

  private def text(e: Expression): Boolean = e.dataType == StringType && AppendOnlyProjection.rowLocal(e)

  def applies(meta: MvMetadata, query: => LogicalPlan): Boolean = {
    val multiple = meta.sourceTables.size > 1
    if (!multiple && (meta.sourceTables.isEmpty || meta.queryHasJoin)) return false

    // Local subscriptions can have pending positives under the legacy expression decoder.
    val ordinarySingle = !multiple && !meta.properties.contains(DeltaSourcePolicy.Property)
    def readsText(e: Expression): Boolean =
      ordinarySingle && e.exists(text) && AppendOnlyProjection.rowLocal(e)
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
      case f: Filter           => f.condition.exists(text)
      case j: Join if multiple => j.condition.exists(_.exists(text))
      case _                   => false
    }
    def projection(plan: LogicalPlan): Boolean = plan match {
      case p: Project =>
        source(p.child) && (p.projectList.exists(e => text(e) || readsText(e)) || filtersText(p.child))
      case u: Union if !u.byName && !u.allowMissingCol => u.children.forall(projection)
      case _                                           => false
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
          case Distinct(child) if !multiple => projection(child)
          case other                        => grouped(other)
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
      build: Option[String] = None,
      fromCreate: Boolean = false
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
          "ordinary INCREMENTAL STRICT refresh never recomputes a view. " +
          s"Run ${MvCommandHelper.fullRefreshRecovery(view)} " +
          "to rebuild it once in place without changing its policy, let a refresh recompute it with " +
          s"ALTER MATERIALIZED VIEW $view SET REFRESH POLICY AUTO, switch to FULL with ALTER MATERIALIZED VIEW " +
          s"$view SET REFRESH POLICY FULL, or DROP MATERIALIZED VIEW $view and CREATE it again. " +
          "No source cursor or target rows were advanced."
      )
  }

  /** Whether the rows `meta` stores are not the rows its definition gives at the input versions its last refresh
    * recorded (#363). This is the proof the view's next refresh makes first, made without collecting a change or
    * writing anything, so that a same-SQL CREATE OR REPLACE rebuilds such a view. A passing proof is remembered for
    * that refresh. True where VACUUM removed the files the proof reads, which only a rebuild recovers (#413). False
    * wherever the refresh would not make the proof or it cannot be made here: the next refresh decides those views
    * itself.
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

  /** The property in which a refresh records, for the first refresh of a later driver, that the rows of a version of
    * the view's table are the rows its definition gives at the input versions it consumed, as
    * `<table id>@<version>:<digest>` (see [[Cut.evidence]]). The digest covers the view's table, definition and input
    * cut, and the build and session settings that derived the rows. A record proves nothing to a refresh that differs
    * in any of them, or whose version of the table a later commit changed rows of (#481).
    */
  val ProvenProperty = "_ivm_stored_rows_proven_v1"

  private val Proven = """([^@]+)@(\d{1,18}):([0-9a-f]{64})""".r

  /** Records `proven`, a [[Cut.evidence]], on `name`'s view once its refresh has published the state it describes. A
    * record that is lost costs the next driver's first refresh the proof that reads the view and its definition's
    * rows, never a reuse that no proof covers.
    */
  def rememberProven(spark: SparkSession, name: TableIdentifier, proven: (String, String)): Unit =
    MvCatalog.lookupStored(spark, name).foreach { meta =>
      if (!meta.properties.get(proven._1).contains(proven._2))
        MvCatalog.updateProperties(spark, meta.name, meta.properties + proven)
    }

  private def nonemptyDateKey(plan: LogicalPlan, key: Attribute): Boolean = plan match {
    case _ if !plan.outputSet.contains(key) => false
    case Project(columns, child) =>
      columns.find(_.exprId == key.exprId).exists {
        case a: Attribute                 => nonemptyDateKey(child, a)
        case Alias(a: Attribute, _)       => nonemptyDateKey(child, a)
        case Alias(d: DateFormatClass, _) => d.right == Literal("yyyyMMdd")
        case _                            => false
      }
    case f: Filter        => nonemptyDateKey(f.child, key)
    case s: SubqueryAlias => nonemptyDateKey(s.child, key)
    case j: Join =>
      j.children.filter(_.outputSet.contains(key)) match {
        case Seq(child) => nonemptyDateKey(child, key)
        case _          => false
      }
    case _ => false
  }

  // Partition values pass through Delta's text representation, independently of the Parquet write.
  def preservesCreateRows(spark: SparkSession, plan: LogicalPlan, target: Snapshot, nested: Boolean): Boolean = {
    def rebases(key: String) =
      spark.conf.getOption(s"spark.sql.parquet.${key}RebaseModeInWrite").exists(_.equalsIgnoreCase("LEGACY"))
    val encoding = spark.sessionState.conf.parquetOutputTimestampType.toString
    def field(f: StructField, integralDouble: Boolean = false): Boolean =
      CharVarcharUtils.getRawType(f.metadata).isEmpty &&
        !f.metadata.contains("delta.generationExpression") && !f.metadata.contains("delta.identity.start") &&
        (integralDouble || lossless(f.dataType))
    def lossless(dataType: DataType): Boolean = dataType match {
      case DateType | TimestampNTZType => !rebases("datetime")
      case TimestampType =>
        encoding match {
          case "INT96"            => !rebases("int96")
          case "TIMESTAMP_MICROS" => !rebases("datetime")
          case _                  => false
        }
      case ArrayType(element, _) if nested  => lossless(element)
      case MapType(key, value, _) if nested => lossless(key) && lossless(value)
      case s: StructType if nested          => s.fields.forall(field(_))
      case other                            => CdfNetChangeGrouping.lossless(other)
    }
    val stored    = target.metadata.schema
    val byName    = plan.output.groupBy(_.name)
    lazy val root = InlineCTE(alwaysInline = true)(plan)
    !RepairLimit.addsFloatingValues(plan) && stored.size == plan.output.size && stored.fields.forall { output =>
      byName.get(output.name).exists {
        case Seq(input) =>
          val exactDouble = input.dataType == DoubleType && CdfNetChangeGrouping.valueDetermined(plan) && (root match {
            case Project(columns, _) =>
              columns.exists {
                case a @ Alias(c: Cast, _) if a.exprId == input.exprId && c.deterministic =>
                  Seq[DataType](ByteType, ShortType, IntegerType, LongType).contains(c.child.dataType)
                case _ => false
              }
            case _ => false
          })
          DataType.equalsIgnoreNullability(input.dataType, output.dataType) &&
          field(StructField(input.name, input.dataType, input.nullable, input.metadata), exactDouble) &&
          field(output, exactDouble)
        case _ => false
      }
    } && target.metadata.partitionSchema.fields.forall { partition =>
      partition.dataType match {
        case BooleanType | ByteType | ShortType | IntegerType | LongType | DateType | _: DecimalType => true
        case StringType =>
          root.output.filter(_.name == partition.name) match {
            case Seq(key) => nonemptyDateKey(root, key)
            case _        => false
          }
        case _ => false
      }
    }
  }

  /** The property in which CREATE and each refresh of a clock-window view record that a version of its table holds the
    * rows its definition gives at the instant its clocked state records, as `<table id>@<version>:<digest>` (#597). The
    * digest covers the view's table and definition, the definitions of the catalog views it reads (#816), that state,
    * whose instant only the write that recorded it has, and the build. While its table still holds that version's
    * rows, a refresh of the same build may rewrite only the
    * region its clock's move and its inputs' changes reach; any other refresh compares the whole view.
    */
  val ClockWindowRowsProperty = "_ivm_clock_window_rows_proven_v1"
  private val CreateOrigin    = "create:"

  private def clockWindowDigest(
      spark: SparkSession,
      meta: MvMetadata,
      id: String,
      clock: String,
      definition: Option[LogicalPlan],
      origin: String,
      createTarget: => Option[String]
  ): Option[String] =
    for {
      build <- MaintenanceBuild.fingerprint(spark)
      views <- definition.flatMap(RefreshEvidence.viewDefinitions)
      create <-
        if (origin.isEmpty) Some(Nil)
        else
          for {
            cut    <- meta.properties.get(CdfCreateSnapshots.Property)
            target <- createTarget
          } yield Seq(cut, target)
    } yield MaintenanceBuild.sha256(
      Seq(origin + "clock-window-rows-v2", build, meta.location, id, meta.querySql, views, clock) ++ create
    )

  /** The record, for [[ClockWindowRowsProperty]], of a write that left `version` of `meta`'s table `id` with the rows
    * its definition gives at `clock`, the clocked state it records. `None` when this build cannot be identified.
    */
  def clockWindowRows(
      spark: SparkSession,
      meta: MvMetadata,
      id: String,
      version: Long,
      clock: String,
      definition: Option[LogicalPlan],
      createTarget: Option[Snapshot] = None
  ): Option[(String, String)] = {
    val origin = if (createTarget.nonEmpty) CreateOrigin else ""
    clockWindowDigest(spark, meta, id, clock, definition, origin, createTarget.flatMap(targetFingerprint(_, version)))
      .map(d => ClockWindowRowsProperty -> s"$origin$id@$version:$d")
  }

  private def targetFingerprint(target: Snapshot, version: Long): Option[String] =
    Try(SourceHistory.recordTarget(target, version).values.headOption).toOption.flatten

  def clockWindowCreated(meta: MvMetadata): Boolean =
    meta.properties.get(ClockWindowRowsProperty).exists(_.startsWith(CreateOrigin))

  /** The version `meta` records for its clock-window rows, when this build recorded it at the clocked state `meta`
    * holds and `head` of its table still holds that version's rows: no commit since changed rows, but a RESTORE back to
    * rows proven equal, and the schema is the same.
    */
  def clockWindowProven(
      spark: SparkSession,
      meta: MvMetadata,
      head: Snapshot,
      definition: Option[LogicalPlan]
  ): Option[Long] =
    (meta.properties.get(ClockWindowRowsProperty), meta.properties.get(ClockedCdf.Property)) match {
      case (Some(proof), Some(clock)) =>
        val origin = if (proof.startsWith(CreateOrigin)) CreateOrigin else ""
        proof.stripPrefix(origin) match {
          case Proven(id, version, digest)
              if id == head.metadata.id && meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(id) &&
                version.toLong <= head.version && clockWindowDigest(
                  spark,
                  meta,
                  id,
                  clock,
                  definition,
                  origin,
                  targetFingerprint(head, version.toLong)
                ).contains(digest) =>
            val recorded = version.toLong
            Option(recorded).filter { _ =>
              Try {
                if (origin.nonEmpty)
                  recorded <= meta.lastVersion && !spark.sessionState.conf.ignoreMissingFiles &&
                  !spark.sessionState.conf.ignoreCorruptFiles &&
                  DeltaInputRefresh.provesMaintenance(head.deltaLog, recorded, head)
                else
                  DeltaCommitClassifier.unchangedSuffixStart(head.deltaLog, recorded, head.version).isDefined &&
                  DeltaCommitClassifier.stateAt(head.deltaLog, recorded, head).exists(_.schema == head.schema)
              }.getOrElse(false)
            }
          case _ => None
        }
      case _ => None
    }

  val ClockedGroupRowsProperty = "_ivm_clocked_group_rows_proven_v1"

  // The same physical input versions can represent different retained bags or different clock ticks.
  final class ClockedWindow(
      spark: SparkSession,
      meta: MvMetadata,
      inputs: CdfCreateSnapshots.Captured,
      clock: String,
      subscription: Option[String] = None,
      durableGroups: Boolean = false,
      definition: Option[LogicalPlan] = None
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
    def known: Boolean = key.build.nonEmpty && (
      verified.contains(key) || (key.subscription.nonEmpty && FeatureGate.clockWindowRegionProofEnabled(spark) &&
        verified.contains(key.copy(fromCreate = true)))
    )

    def remember(version: Long, fromCreate: Boolean = false): Unit =
      if (key.build.nonEmpty) record(key.copy(version = version, fromCreate = fromCreate))

    private lazy val groupedSources = inputs.sources.sortBy(_.name)

    def supportsGroupedEvidence: Boolean =
      durableGroups && subscription.isEmpty && inputs.readsOnlySnapshots && inputs.emptySources.isEmpty &&
        !inputs.hasLogicalInputs && groupedSources.nonEmpty &&
        groupedSources.map(_.name) == meta.sourceTables.distinct.sorted && groupedSources.forall(_.tracked)

    def warmKnown: Boolean = !supportsGroupedEvidence && known

    private def groupedDigest(head: Snapshot, version: Long, origin: String): Option[String] = Try {
      val conf = spark.sessionState.conf
      require(
        supportsGroupedEvidence && key.id == head.metadata.id && !conf.ignoreMissingFiles && !conf.ignoreCorruptFiles
      )
      for {
        build  <- key.build
        target <- SourceHistory.recordTarget(head, version).values.headOption
        history = SourceHistory.record(spark, inputs)
        if history.size == groupedSources.size
        views <- definition.flatMap(RefreshEvidence.viewDefinitions)
      } yield MaintenanceBuild.sha256(
        Seq(origin + ClockedGroupRowsProperty, build, meta.location, key.id, meta.querySql, views, clock, target) ++
          groupedSources.flatMap(s =>
            Seq(
              s.name,
              s.dataPath,
              s.tableId,
              s.version.toString,
              s.schema.json,
              history(SourceHistory.Prefix + s.name)
            )
          )
      )
    }.toOption.flatten

    def groupedEvidence(head: Snapshot, fromCreate: Boolean = false): Option[(String, String)] = {
      val origin = if (fromCreate) CreateOrigin else ""
      groupedDigest(head, head.version, origin)
        .map(d => ClockedGroupRowsProperty -> s"$origin${key.id}@${head.version}:$d")
    }

    def createdGroups: Boolean = meta.properties.get(ClockedGroupRowsProperty).exists(_.startsWith(CreateOrigin))

    def groupedRecorded(head: Snapshot): Boolean =
      meta.properties.get(ClockedGroupRowsProperty).exists { proof =>
        val origin = if (createdGroups) CreateOrigin else ""
        proof.stripPrefix(origin) match {
          case Proven(id, version, digest) if id == key.id && version.toLong <= meta.lastVersion =>
            val recorded = version.toLong
            if (createdGroups && !FeatureGate.clockWindowRegionProofEnabled(spark)) false
            else
              groupedDigest(head, recorded, origin).contains(digest) &&
              Try(DeltaInputRefresh.provesMaintenance(head.deltaLog, recorded, head)).getOrElse(false)
          case _ => false
        }
      }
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
    // A source read before a replacement gave it its table ID is known by the ID it had there (#503).
    private def key(targetVersion: Long, cut: CdfCreateSnapshots.Captured): Key =
      Key(
        meta.location,
        targetId,
        targetVersion,
        cut.sources.map(s =>
          ReplacedTableIds.earlier(s.dataPath, s.tableId, s.version).fold(s)(id => s.copy(tableId = id))
        ),
        meta.querySql
      )

    def remember(targetVersion: Long): Unit = record(key(targetVersion, captured))

    // The settings Spark evaluates the definition under, as other recorded state signs them. Read once, so that the
    // proof a refresh makes and the record it leaves agree.
    private var settings = Option.empty[String]
    private def signed(spark: SparkSession): String = settings.getOrElse {
      val conf = spark.sessionState.conf
      val read = Seq(
        conf.ansiEnabled.toString,
        conf.caseSensitiveAnalysis.toString,
        conf.sessionLocalTimeZone,
        spark.conf.get("spark.sql.storeAssignmentPolicy"),
        spark.conf.getOption("spark.sql.session.collation.default").getOrElse("")
      ).mkString(",")
      settings = Some(read)
      read
    }

    // Everything the rows of a version of the view's table at `cut` depend on, other than that version.
    private def digest(spark: SparkSession, cut: CdfCreateSnapshots.Captured): Option[String] =
      MaintenanceBuild.fingerprint(spark).map { build =>
        val sources = cut.sources.sortBy(_.name).flatMap { s =>
          Seq(s.name, s.dataPath, s.tableId, s.version.toString, s.schema.json, s.tracked.toString)
        }
        MaintenanceBuild.sha256(
          Seq("stored-rows-v1", build, signed(spark), meta.location, targetId, meta.querySql) ++
            Seq(meta.refreshType.toString) ++ sources
        )
      }

    /** The record, for [[ProvenProperty]], of a refresh that published `targetVersion` of the view's table with the
      * rows its definition gives at this cut, as [[remember]] notes for this driver. `None` when this build cannot be
      * identified, which leaves the next driver to prove the rows.
      */
    def evidence(spark: SparkSession, targetVersion: Long): Option[(String, String)] =
      digest(spark, captured).map(d => ProvenProperty -> s"$targetId@$targetVersion:$d")

    def source(batch: CdfChangeBatch): CdfCreateSnapshots.Source = {
      require(
        inputs.get(batch.baseTable).exists(_.version == batch.endVersionInclusive) &&
          batch.startVersionExclusive >= 0L && batch.startVersionExclusive < batch.endVersionInclusive,
        "CDF text feed differs from the collected cut"
      )
      inputs(batch.baseTable)
    }

    /** As [[verify]], from the starts of `batches` and the collected ends of the inputs that have none.
      *
      * @param targetVersion a version of the target with the rows of its recorded version, such as the proven head
      */
    def verifyBatches(
        spark: SparkSession,
        query: LogicalPlan,
        view: String,
        batches: Seq[CdfChangeBatch],
        targetVersion: Long = meta.lastVersion
    ): String = {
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

    /** Proves that `targetVersion` of the view's table holds the rows its definition gives at `versions` of its inputs
      * (#363), and returns how, as the refresh profile's `stored_rows_proof` step reports it: the cut is the one CREATE
      * loaded; this driver, or a refresh of this build, already proved that version or an earlier one whose rows it
      * still holds; or the stored rows were compared with the definition's. Raises [[StoredRowsChanged]] before any
      * write when they differ.
      */
    def verify(spark: SparkSession, query: LogicalPlan, targetVersion: Long, versions: Map[String, Long]): String = {
      signed(spark)
      require(
        versions.keySet == inputs.keySet && versions.forall { case (name, v) =>
          v >= 0L && v <= inputs(name).version
        },
        "Unverifiable CDF text cursor"
      )
      val history = versions.collect { case (name, v) if v < inputs(name).version => name }.toSet
      val prior   = captured.atVersions(versions).withCollectedHistory(spark, history)
      if (meta.properties.get(CdfCreateSnapshots.Property) == prior.properties.get(CdfCreateSnapshots.Property))
        return "outcome=skipped;reason=create_cut"
      require(
        prior.sources.forall(s =>
          CdfCreateSnapshots.trackedAtCreate(meta.properties, s.name, s.dataPath, s.tableId, s.version)
        ),
        "Unverifiable CDF text source identity"
      )
      val proof = key(targetVersion, prior)
      if (verified.contains(proof)) return s"outcome=reused;from=session;version=$targetVersion"
      provenEarlier(spark, proof) match {
        case Some(version) =>
          record(proof)
          return s"outcome=reused;from=session;version=$version"
        case None => ()
      }
      recorded(spark, proof, prior) match {
        case Some(version) =>
          record(proof)
          return s"outcome=reused;from=recorded;version=$version"
        case None => ()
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
        case a: Aggregate
            if inputs.size == 1 && meta.usesBackingDataTable && !a.groupingExpressions.exists(textAttribute) =>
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
      s"outcome=proved;version=$targetVersion"
    }

    // The earlier version of the target at which this JVM proved the same cut, when `proof`'s version still holds its
    // rows. Proving it again would read the view and its definition's rows again.
    private def provenEarlier(spark: SparkSession, proof: Key): Option[Long] = {
      val earlier = mutable.ArrayBuffer.empty[Long]
      val known   = verified.iterator()
      while (known.hasNext) {
        val other = known.next()
        if (other.version < proof.version && other.copy(version = proof.version) == proof) earlier += other.version
      }
      holding(spark, proof, earlier.toSeq)
    }

    // The version of the target that a refresh of this build recorded with the rows its definition gives at `cut`
    // (#481), when `proof`'s version still holds those rows. A new driver has no proof of its own to reuse.
    private def recorded(spark: SparkSession, proof: Key, cut: CdfCreateSnapshots.Captured): Option[Long] =
      meta.properties.get(ProvenProperty).flatMap {
        case Proven(id, version, digested)
            if id == proof.id && version.toLong <= proof.version && digest(spark, cut).contains(digested) =>
          holding(spark, proof, Seq(version.toLong))
        case _ => None
      }

    // The first of `versions` whose rows `proof`'s version of the target still holds: no commit since changed rows
    // except a RESTORE back to rows proven equal, and the schema is the same. OPTIMIZE and VACUUM leave such a version,
    // and so does a refresh that a repeated unique key refused, whose RESTORE the next refresh starts from (#455).
    private def holding(spark: SparkSession, proof: Key, versions: Seq[Long]): Option[Long] =
      if (versions.isEmpty) None
      else
        Try {
          val head = DeltaTableVersion.requireSnapshot(spark, meta.location)
          val log  = head.deltaLog
          if (head.metadata.id != proof.id) None
          else
            DeltaCommitClassifier.stateAt(log, proof.version, head).flatMap { target =>
              versions.find { version =>
                DeltaCommitClassifier.unchangedSuffixStart(log, version, proof.version).isDefined &&
                DeltaCommitClassifier.stateAt(log, version, head).exists(_.schema == target.schema)
              }
            }
        }.getOrElse(None)
  }
}
