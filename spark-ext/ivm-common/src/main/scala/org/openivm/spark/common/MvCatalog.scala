package org.openivm.spark.common

import org.apache.spark.sql.{AnalysisException, Row, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.UnresolvedRelation
import org.apache.spark.sql.catalyst.catalog.CatalogTableType
import org.apache.spark.sql.catalyst.parser.CatalystSqlParser
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, SubqueryAlias, View}
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.execution.datasources.v2.DataSourceV2Relation
import org.apache.spark.sql.types._
import org.apache.spark.unsafe.types.UTF8String
import org.openivm.spark.common.rocksdb.{
  OpenIvmRocksDB,
  OpenIvmRocksDBBatchOps,
  OpenIvmRocksDBConf,
  OpenIvmRocksDBRegistry,
  OpenIvmStateBarrier,
  OpenIvmStateSync,
  RocksDBCodec
}
import org.slf4j.LoggerFactory

import java.io.File
import java.nio.file.attribute.BasicFileAttributes
import java.nio.file.{FileVisitResult, Files, LinkOption, Path, Paths, SimpleFileVisitor}
import java.security.MessageDigest
import java.sql.Timestamp
import java.util.concurrent.TimeUnit
import scala.util.{Success, Try}
import scala.util.control.NonFatal

/**
 * Metadata record for a single materialized view tracked by openivm-spark.
 *
 * @param name                    fully-qualified table identifier (e.g. db.v)
 * @param querySql                original CREATE MATERIALIZED VIEW body
 * @param refreshType             RefreshType enum ordinal (0..9)
 * @param refreshTypeName         human-readable form of the refresh type
 * @param lastVersion             Delta version of the MV table at last successful refresh
 * @param sourceTables            list of base tables the MV depends on
 * @param sourceSchemaFingerprint SHA-256 hex of the sorted (table → StructType.toDDL) encoding of the source columns
 *                                the view reads, without column comments or defaults
 * @param location                HDFS / object-store path of the MV Delta table
 * @param createdAt               creation timestamp
 * @param properties              free-form key/value properties
 */
final case class MvMetadata(
    name: TableIdentifier,
    querySql: String,
    refreshType: Int,
    refreshTypeName: String,
    lastVersion: Long,
    sourceTables: Seq[String],
    sourceSchemaFingerprint: String,
    location: String,
    createdAt: Timestamp,
    properties: Map[String, String]
) {

  def refreshPolicy: RefreshPolicy =
    properties.get(MvMetadata.RefreshPolicyKey).map(RefreshPolicy.fromSql).getOrElse(RefreshPolicy.Auto)

  /** This metadata as it was before an in-flight full recompute or source-version advance journaled how to undo it. */
  private[common] def withoutWriteJournal: MvMetadata =
    copy(properties =
      properties -- Seq(MvMetadata.SourceVersionAdvancePreMvVersionKey, MvMetadata.SourceVersionAdvanceCascadePathKey)
    )

  // Both catalog backends key rows and state shards by db.table. The approved target also includes its catalog.
  private[common] def restoreInputCatalog: MvMetadata =
    properties.get(MvMetadata.InputCatalogKey) match {
      case Some(catalog) if properties.contains(DeltaSourcePolicy.Property) =>
        require(catalog.nonEmpty && name.database.nonEmpty, "Invalid Delta subscription target catalog")
        copy(name = name.copy(catalog = Some(catalog)))
      case _ => this
    }

  /** Decode `_ivm_watermark:<src>=<ts>` properties into a per-source low
    * water-mark map. Used by `StagingCatalog.collectFor` at REFRESH time to
    * skip staging rows that pre-date this MV's CREATE (otherwise a newly
    * created downstream MV would double-apply upstream view-deltas it has
    * already absorbed via its initial CTAS).
    *
    * Only exact `t:` cuts appear here. A legacy local-time cut names no instant until
    * `StagingCatalog.collectForView` proves one from the staging records, so it is skipped
    * like the CDF-mode `DeltaVersion` values nothing inside the intercept path consumes.
    * Use [[changeWatermarks]] for the mode-agnostic form.
    */
  def sourceWatermarks: Map[String, Timestamp] =
    changeWatermarks.collect { case (source, ChangeWatermark.TxnTs(timestamp)) => source -> timestamp }

  // Previous versions allowed arbitrary t: text in TBLPROPERTIES. Only the publishing engine knows the new Delta id.
  private def transactionTime(raw: String): Option[ChangeWatermark.TransactionTime] =
    if (!raw.startsWith("t:")) ChangeWatermark.decodeTxnTs(raw)
    else
      properties
        .get(MvMetadata.TargetDeltaTableIdKey)
        .filter(id => id.nonEmpty && raw.endsWith("@" + id))
        .flatMap(id => ChangeWatermark.decodeTxnTs(raw.stripSuffix("@" + id)))

  /** Decode `_ivm_watermark:<src>=<value>` properties into a mode-agnostic
    * per-source watermark map.  Each value is dispatched to
    * [[ChangeWatermark.decodeDeltaVersion]] first (recognises the `v:` prefix
    * emitted by `CdfChangePropagation`) and then falls back to
    * [[ChangeWatermark.decodeTxnTs]] (explicit epoch-millisecond values and
    * the historical `Timestamp.toString` shape). Values that decode to neither are
    * dropped — that is the safe default because the consumer
    * (`ChangePropagation`) handles a missing watermark by treating the source
    * as fully unconsumed.
    */
  def changeWatermarks: Map[String, ChangeWatermark] =
    properties.iterator
      .filter(_._1.startsWith(MvMetadata.WatermarkKeyPrefix))
      .flatMap { case (k, v) =>
        val src = k.stripPrefix(MvMetadata.WatermarkKeyPrefix)
        ChangeWatermark
          .decodeDeltaVersion(v)
          .orElse(transactionTime(v))
          .map(src -> _)
      }
      .toMap

  /** Whether this persisted MV instance writes a downstream-consumable
    * `openivm_delta_<view>` on REFRESH. The property is the per-MV verdict
    * recorded at CREATE (compiled program verified by
    * `SparkRefreshRewriter.hasRealDelta`). Missing property means legacy
    * metadata written before `_ivm_emits_cascade_view_delta` existed, which
    * falls back — fail-closed for FULL_REFRESH — to the coarse refresh-type
    * capability.
    */
  def emitsCascadeViewDelta: Boolean =
    properties
      .get(MvMetadata.EmitsCascadeViewDeltaKey)
      .map(_.trim.toLowerCase(java.util.Locale.ROOT))
      .collect {
        case "true"  => true
        case "false" => false
      }
      .getOrElse(RefreshTypeCode.emitsCascadeViewDelta(refreshType))

  /** User-supplied `CLUSTER BY` columns (declaration order), or empty when the
    * MV was created without an explicit `CLUSTER BY` clause.
    */
  def clusterColumns: Seq[String] =
    properties
      .get(MvMetadata.ClusterColumnsKey)
      .map(_.split(",").iterator.map(_.trim).filter(_.nonEmpty).toSeq)
      .getOrElse(Seq.empty)

  /** Whether the analyzed CREATE query contains a logical join. Missing or
    * malformed metadata is treated conservatively as joined so legacy views
    * cannot opt into insert-only aggregate shortcuts accidentally.
    */
  def queryHasJoin: Boolean =
    properties
      .get(MvMetadata.QueryHasJoinKey)
      .map(_.trim.toLowerCase(java.util.Locale.ROOT))
      .collect {
        case "true"  => true
        case "false" => false
      }
      .getOrElse(true)

  /** SQL suffix applied by the user-facing Spark VIEW when the physical Delta
    * table stores a larger incremental state (currently Top-K). Empty for a
    * materialized view whose user-facing object is the Delta table itself.
    */
  def backingViewSuffix: Option[String] =
    properties.get(MvMetadata.BackingViewSuffixKey).map(_.trim).filter(_.nonEmpty)

  /** Whether writes must target the sibling `<mv>__ivm_data` Delta table. */
  def usesBackingDataTable: Boolean =
    refreshType == RefreshTypeCode.AggregateHaving ||
      backingViewSuffix.nonEmpty ||
      properties.get(MvMetadata.BackingDataTableKey).contains("true")

  /** CREATE-time [[TimeTravelPinStatus]] of this view's user-authored snapshot
    * pins, or `None` for a view created before the status was persisted (the
    * refresh path re-derives it from [[querySql]] in that case).
    *
    * Fail-closed: a property that is present but not a contract value reads as
    * [[TimeTravelPinStatus.CompileFailed]], never as "absent" — otherwise a
    * corrupt property would silently fall back to re-derivation and hide the
    * corruption.
    */
  def timeTravelPinStatus: Option[String] =
    properties.get(MvMetadata.TimeTravelPinStatusKey).flatMap(TimeTravelPinStatus.normalizeOrRefuse)

  /** The persisted status exactly as stored, for error messages that must show
    * what was actually on disk rather than its fail-closed interpretation.
    */
  def timeTravelPinStatusRaw: Option[String] =
    properties.get(MvMetadata.TimeTravelPinStatusKey).map(_.trim).filter(_.nonEmpty)

  /** CREATE-time [[TimeTravelPinReason]] explaining the persisted status. */
  def timeTravelPinReason: Option[String] =
    properties.get(MvMetadata.TimeTravelPinReasonKey).flatMap(TimeTravelPinReason.normalize)

  /** CREATE-time identity of every resolved pin, `<qualified source>=<clause>`,
    * sorted by source. Empty when the view has no resolved pin.
    */
  def timeTravelPins: Seq[String] =
    properties
      .get(MvMetadata.TimeTravelPinsKey)
      .map(_.split(MvMetadata.TimeTravelPinSeparator).iterator.map(_.trim).filter(_.nonEmpty).toVector)
      .getOrElse(Vector.empty)
}

object MvMetadata {
  val RefreshPolicyKey: String = "_ivm_refresh_policy"

  def refreshPolicyProperties(policy: RefreshPolicy): Map[String, String] = Map(RefreshPolicyKey -> policy.sql)

  /** Per-source Delta version, target-bound intercept cut, or legacy local time. */
  val WatermarkKeyPrefix: String = "_ivm_watermark:"

  /** Property key recording whether this concrete MV emits a persisted
    * cascade-usable view-delta at REFRESH time.
    */
  val EmitsCascadeViewDeltaKey: String = "_ivm_emits_cascade_view_delta"

  /** SQL suffix (for example `ORDER BY ... LIMIT ...`) evaluated by the
    * user-facing VIEW over an unlimited incremental backing table.
    */
  val BackingViewSuffixKey: String = "_ivm_backing_view_suffix"

  /** Property recording a user-facing view over the physical state table. */
  val BackingDataTableKey: String = "_ivm_uses_backing_data_table"

  /** Property recording whether Spark's analyzed CREATE plan contains a join. */
  val QueryHasJoinKey: String = "_ivm_query_has_join"

  /** Compiled initial-load SQL persisted at CREATE.  The FULL_REFRESH path
    * reads it to reproduce the hidden bookkeeping columns (e.g.
    * `openivm_count_star`) that the raw user query omits, independent of the
    * opt-in compile-classification cache below.
    */
  val CompiledInitialLoadSqlKey: String = "_ivm_compiled_initial_load_sql"

  /** Property key recording the user-supplied `CLUSTER BY` columns from
    * `CREATE MATERIALIZED VIEW ... CLUSTER BY (...)`. Comma-separated, in
    * declaration order. Empty/absent when the MV has no explicit clustering.
    */
  val ClusterColumnsKey: String = "_ivm_cluster_cols"

  /** Last observable compile-time cost-model hint captured during REFRESH. */
  val LastCostModelHintKey: String = "_ivm_last_cost_model_hint"

  def queryShapeProperties(hasJoin: Boolean): Map[String, String] =
    Map(QueryHasJoinKey -> hasJoin.toString)

  /** CREATE-time compiled refresh type captured for refresh-span correlation. */
  val CompileRefreshTypeKey: String = "_ivm_compile_refresh_type"

  /** CREATE-time refresh classification reason captured for refresh-span correlation. */
  val RefreshReasonKey: String = "_ivm_refresh_reason"

  /** CREATE-time [[TimeTravelPinStatus]] of the view's user-authored snapshot
    * pins. Persisted so a REFRESH still reports `APPLIED` even though the
    * generated delta statements carry no temporal clause of their own.
    */
  val TimeTravelPinStatusKey: String = "_ivm_time_travel_pin_status"

  /** CREATE-time pin identity, `<qualified source>=<clause>` entries joined by
    * [[TimeTravelPinSeparator]] and sorted by source. Lets REFRESH prove the
    * persisted status still describes the same frozen relations.
    */
  val TimeTravelPinsKey: String = "_ivm_time_travel_pins"

  val TimeTravelPinSeparator: String = ";"

  /** CREATE-time [[TimeTravelPinReason]] for the persisted status. */
  val TimeTravelPinReasonKey: String = "_ivm_time_travel_pin_reason"

  /** Stable identity used by downstream schema fingerprints. Source-version
    * advancement seeds this with the pre-advance identity so changing only an
    * immutable VERSION pin does not masquerade as a DROP/CREATE definition
    * change to downstream materialized views.
    */
  val DefinitionIdentityKey: String   = "_ivm_definition_identity"
  val TargetDeltaTableIdKey: String   = "_ivm_target_delta_table_id"
  private[common] val InputCatalogKey = "_ivm_delta_input_target_catalog"
  val CreationCatalogKey: String      = "_ivm_creation_catalog"
  val CreationNamespaceKey: String    = "_ivm_creation_namespace"

  /** Refresh-profile id of the CREATE that published this incarnation of the view. */
  val CreateRefreshIdKey: String = "_ivm_create_refresh_id"

  /** Crash-recovery journal for an in-flight source-version advancement. The
    * user query/pin/watermark fields remain unchanged while these keys exist.
    */
  val SourceVersionAdvancePreMvVersionKey: String = "_ivm_source_version_advance_pre_mv_version"
  val SourceVersionAdvanceCascadePathKey: String  = "_ivm_source_version_advance_cascade_path"

  private[spark] val CompileCachePrefix: String         = "_ivm_compile_cache"
  private val CompileCacheGenerationKey: String         = "_ivm_compile_cache_generation"
  private val CompileCacheSqlSuffix: String             = "sql"
  private val CompileCacheInitialLoadSuffix: String     = "initial_load_sql"
  private val CompileCacheRefreshTypeSuffix: String     = "refresh_type"
  private val CompileCacheRefreshTypeNameSuffix: String = "refresh_type_name"

  /** Encode the captured cut for the initial load, before Delta assigns its target id. */
  def changeWatermarkProperties(watermarks: Map[String, ChangeWatermark]): Map[String, String] =
    watermarks.map { case (src, wm) => s"$WatermarkKeyPrefix$src" -> wm.encode }

  /** Bind only the cuts captured by this operation, never the existing user property map. */
  private[spark] def committedWatermarks(
      captured: Map[String, String],
      targetId: String
  ): Map[String, String] = {
    val bound = captured.collect {
      case (key, value) if key.startsWith(WatermarkKeyPrefix) && value.startsWith("t:") => key -> s"$value@$targetId"
    }
    if (bound.isEmpty) captured
    else captured ++ bound + (TargetDeltaTableIdKey -> targetId)
  }

  /** Build the property entry capturing this MV instance's cascade-delta capability. */
  def cascadeViewDeltaProperties(enabled: Boolean): Map[String, String] =
    Map(EmitsCascadeViewDeltaKey -> enabled.toString)

  /** Build the property entry recording the user-supplied `CLUSTER BY` columns.
    * Returns an empty map when there are no clustering columns.
    */
  def clusterColumnsProperties(cols: Seq[String]): Map[String, String] =
    if (cols.isEmpty) Map.empty
    else Map(ClusterColumnsKey -> cols.mkString(","))

  /** Build the property entries recording the CREATE-time classification
    * metadata that REFRESH spans can reconstruct later without recompiling.
    */
  def refreshClassificationProperties(
      compileRefreshTypeName: String,
      refreshReason: String
  ): Map[String, String] = {
    val compile = Option(compileRefreshTypeName).map(_.trim).filter(_.nonEmpty).map(CompileRefreshTypeKey -> _).toMap
    val reason  = Option(refreshReason).map(_.trim).filter(_.nonEmpty).map(RefreshReasonKey -> _).toMap
    compile ++ reason
  }

  /** Build the property entries recording the CREATE-time snapshot-pin
    * telemetry contract. `pins` are `<qualified source>=<clause>` entries; they
    * are stored sorted so the property is byte-stable, and omitted entirely
    * when the view has no resolved pin. The clause is stored VERBATIM (never
    * log-sanitized) so REFRESH can compare it byte for byte.
    */
  def timeTravelPinProperties(status: String, pins: Seq[String], reason: String): Map[String, String] = {
    val statusProp = TimeTravelPinStatus.normalize(status).map(TimeTravelPinStatusKey -> _).toMap
    val reasonProp = TimeTravelPinReason.normalize(reason).map(TimeTravelPinReasonKey -> _).toMap
    val pinList    = Option(pins).getOrElse(Seq.empty).map(_.trim).filter(_.nonEmpty).distinct.sorted
    val pinsProp =
      if (pinList.isEmpty) Map.empty[String, String]
      else Map(TimeTravelPinsKey -> pinList.mkString(TimeTravelPinSeparator))
    statusProp ++ reasonProp ++ pinsProp
  }

  /** Tier component for the compile cache key.  It includes only facts
    * that may change the emitted SQL shape/classification, not quantitative
    * stats that should be handled by Spark-side rewrites after cache lookup.
    */
  def compileCacheTier(facts: WorkloadFacts): String = {
    val structural = facts.copy(
      fkRelations = facts.fkRelations.sortBy(fk =>
        (fk.childTable, fk.childColumns.mkString(","), fk.parentTable, fk.parentColumns.mkString(","), fk.rely)
      ),
      uniqueKeys = facts.uniqueKeys.sortBy(key => (key.table, key.columns.mkString(","), key.rely)),
      tableStats = Map.empty,
      columnStats = Map.empty,
      deltaStats = Map.empty
    )
    // The native Spark compiler ignores quantitative statistics. Keep all structural wire
    // fields in the identity.
    val digest = MessageDigest.getInstance("SHA-256").digest(structural.toJson.getBytes("UTF-8"))
    digest.map("%02x".format(_)).mkString
  }

  def compileCacheSqlKey(sourceSchemaFingerprint: String, tier: String): String =
    compileCacheKey(sourceSchemaFingerprint, tier, CompileCacheSqlSuffix)

  def compileCacheInitialLoadSqlKey(sourceSchemaFingerprint: String, tier: String): String =
    compileCacheKey(sourceSchemaFingerprint, tier, CompileCacheInitialLoadSuffix)

  def compileCacheRefreshTypeKey(sourceSchemaFingerprint: String, tier: String): String =
    compileCacheKey(sourceSchemaFingerprint, tier, CompileCacheRefreshTypeSuffix)

  def compileCacheRefreshTypeNameKey(sourceSchemaFingerprint: String, tier: String): String =
    compileCacheKey(sourceSchemaFingerprint, tier, CompileCacheRefreshTypeNameSuffix)

  def cachedCompiledSql(
      properties: Map[String, String],
      sourceSchemaFingerprint: String,
      tier: String
  ): Option[String] =
    properties.get(compileCacheSqlKey(sourceSchemaFingerprint, tier)).filter(_.nonEmpty)

  def cachedInitialLoadSql(
      properties: Map[String, String],
      sourceSchemaFingerprint: String,
      tier: String
  ): Option[String] =
    properties.get(compileCacheInitialLoadSqlKey(sourceSchemaFingerprint, tier)).filter(_.nonEmpty)

  def cachedCompiledClassification(
      properties: Map[String, String],
      sourceSchemaFingerprint: String,
      tier: String
  ): Option[(Int, String)] =
    for {
      code <- properties
        .get(compileCacheRefreshTypeKey(sourceSchemaFingerprint, tier))
        .flatMap(value => Try(value.toInt).toOption)
      name <- properties.get(compileCacheRefreshTypeNameKey(sourceSchemaFingerprint, tier)).filter(_.nonEmpty)
    } yield code -> name

  def anyCachedInitialLoadSql(properties: Map[String, String], sourceSchemaFingerprint: String): Option[String] = {
    val prefix = s"$CompileCachePrefix:$sourceSchemaFingerprint:"
    properties.collectFirst {
      case (key, value)
          if key.startsWith(prefix) && key.endsWith(s":$CompileCacheInitialLoadSuffix") && value.nonEmpty =>
        value
    }
  }

  /** Build schema/tier-scoped cache entries for the shape-stable openivm compile
    * result.  The cached SQL is still passed through SparkRefreshRewriter on
    * every REFRESH, which recreates per-refresh `openivm_old_*` / `*_merge`
    * temp views and substitutes fresh scratch paths.
    */
  def compiledProperties(
      sourceSchemaFingerprint: String,
      tier: String,
      compiledSql: String,
      initialLoadSql: String,
      refreshType: Int,
      refreshTypeName: String
  ): Map[String, String] = {
    val sql: Map[String, String] =
      if (compiledSql.nonEmpty) Map(compileCacheSqlKey(sourceSchemaFingerprint, tier) -> compiledSql) else Map.empty
    val init: Map[String, String] = if (initialLoadSql.nonEmpty) {
      Map(compileCacheInitialLoadSqlKey(sourceSchemaFingerprint, tier) -> initialLoadSql)
    } else Map.empty
    sql ++ init ++ Map(
      compileCacheRefreshTypeKey(sourceSchemaFingerprint, tier)     -> refreshType.toString,
      compileCacheRefreshTypeNameKey(sourceSchemaFingerprint, tier) -> refreshTypeName
    )
  }

  /** SQL is reusable only within the verified compiler instance that produced
    * it. Retire old generations together so application restarts do not keep
    * appending complete SQL programs to the durable MV property map.
    */
  def withCompileCacheGeneration(properties: Map[String, String], generation: String): Map[String, String] =
    if (properties.get(CompileCacheGenerationKey).contains(generation)) properties
    else
      properties.filterNot { case (key, _) =>
        key.startsWith(CompileCachePrefix)
      } +
        (CompileCacheGenerationKey -> generation)

  /** The compile cache filed under fingerprint `to` instead of `from`. An entry already filed under `to` wins. */
  private[spark] def withCompileCacheFingerprint(
      properties: Map[String, String],
      from: String,
      to: String
  ): Map[String, String] =
    if (from == to) properties
    else {
      val prefix = s"$CompileCachePrefix:$from:"
      val moved = properties.collect {
        case (key, value) if key.startsWith(prefix) => s"$CompileCachePrefix:$to:${key.stripPrefix(prefix)}" -> value
      }
      properties.filterNot(_._1.startsWith(prefix)) ++ moved.filterNot { case (key, _) => properties.contains(key) }
    }

  private def compileCacheKey(sourceSchemaFingerprint: String, tier: String, suffix: String): String =
    s"$CompileCachePrefix:$sourceSchemaFingerprint:$tier:$suffix"
}

/** Reverse-edge value of an intercept CREATE that protects its initial load before reading its sources. */
private[spark] object InterceptLoadEdge {
  val RecoveryMarkerKey: String = "_ivm_create_watermarks_v1"
  val LoadKey: String           = "_ivm_create_intercept_load_v1"
  private val Version           = "intercept-load:v2"

  /** @param adoptable whether a CREATE retry may adopt the load; never for a replacement's unique path */
  final case class Load(proof: String, loadId: String, sources: Seq[String], adoptable: Boolean, location: String)

  def encode(proof: String, loadId: String, location: String, sources: Seq[String], adoptable: Boolean): String = {
    val names = sources.distinct.sorted.map(source =>
      java.util.Base64.getUrlEncoder.withoutPadding.encodeToString(RocksDBCodec.utf8(source))
    )
    Seq(Version, if (adoptable) "create" else "replace", proof, loadId, names.mkString(","), location).mkString("\n")
  }

  def decode(value: String): Option[Load] =
    value.split("\n", 6) match {
      case Array(Version, kind @ ("create" | "replace"), proof, loadId, names, location)
          if proof.nonEmpty && loadId.nonEmpty && location.nonEmpty =>
        Try(
          names
            .split(',')
            .filter(_.nonEmpty)
            .map(name => RocksDBCodec.fromUtf8(java.util.Base64.getUrlDecoder.decode(name)))
        ).toOption.map(sources => Load(proof, loadId, sources.toSeq, kind == "create", location))
      case _ => None
    }

  /** Whether a committed Delta table at the load's location carries its id. Unreadable state counts as committed. */
  def committed(spark: SparkSession, load: Load): Boolean =
    try {
      val path = new org.apache.hadoop.fs.Path(load.location)
      val fs   = path.getFileSystem(spark.sessionState.newHadoopConf())
      fs.exists(new org.apache.hadoop.fs.Path(path, "_delta_log")) && {
        val configuration = DeltaLog.forTable(spark, path).update().metadata.configuration
        configuration.get(RecoveryMarkerKey).exists(_.equalsIgnoreCase("true")) &&
        configuration.get(LoadKey).contains(load.loadId)
      }
    } catch { case scala.util.control.NonFatal(_) => true }
}

/** Test hook run while a prune holds a load edge's lease, just before it retires the edge. */
private[spark] object LoadEdgeRetirementInjection {
  @volatile private var hook: String => Unit = null

  def withBeforeRetire[A](run: String => Unit)(body: => A): A = synchronized {
    val previous = hook
    hook = run
    try body
    finally hook = previous
  }

  private[common] def beforeRetire(reader: String): Unit = {
    val run = hook
    if (run != null) run(reader)
  }
}

/** Test hook run before a reverse-index write decides what to write to a source shard. */
private[spark] object ReverseIndexWriteInjection {
  @volatile private var hook: () => Unit = null

  def withBeforeWrite[A](run: () => Unit)(body: => A): A = synchronized {
    val previous = hook
    hook = run
    try body
    finally hook = previous
  }

  private[common] def beforeWrite(): Unit = {
    val run = hook
    if (run != null) run()
  }
}

/** RocksDB-backed catalog for materialized-view metadata. */
private[common] object RocksDbMvCatalogBackend extends MvCatalogBackend {

  private val log = LoggerFactory.getLogger(getClass)

  private val PerMvColumnFamilies            = OpenIvmStatePaths.PerMvColumnFamilies
  private val SourceDependencyColumnFamilies = OpenIvmStatePaths.SourceDependencyColumnFamilies

  private val DependentMvsCf = "dependent_mvs"
  private val MetaCf         = "meta"
  private val PropertiesCf   = "properties"

  private val EmptyBytes = Array.emptyByteArray

  private val PendingCreateKey               = RocksDBCodec.utf8("pending_create_v1")
  private val NameMetaKey                    = RocksDBCodec.utf8("name")
  private val QuerySqlMetaKey                = RocksDBCodec.utf8("query_sql")
  private val RefreshTypeMetaKey             = RocksDBCodec.utf8("refresh_type")
  private val RefreshTypeNameMetaKey         = RocksDBCodec.utf8("refresh_type_name")
  private val LastVersionMetaKey             = RocksDBCodec.utf8("last_version")
  private val SourceTablesMetaKey            = RocksDBCodec.utf8("source_tables")
  private val SourceSchemaFingerprintMetaKey = RocksDBCodec.utf8("source_schema_fingerprint")
  private val LocationMetaKey                = RocksDBCodec.utf8("location")
  private val CreatedAtMetaKey               = RocksDBCodec.utf8("created_at")

  private def canonicalLocalPath(path: String): String =
    new File(RocksDBCodec.requireLocalPath(path)).getCanonicalPath

  private def perMvDbPath(spark: SparkSession, serializedName: String): String =
    OpenIvmStatePaths.perMvDbPath(spark, serializedName)

  private def openPerMvDb(spark: SparkSession, serializedName: String): OpenIvmRocksDB =
    OpenIvmRocksDBRegistry.getOrOpen(spark, perMvDbPath(spark, serializedName), PerMvColumnFamilies)

  private def withSourceDependencyDb[A](spark: SparkSession, sourceTable: String)(
      body: OpenIvmRocksDB => A
  ): A =
    OpenIvmRocksDBRegistry.withTransient(
      spark,
      OpenIvmStatePaths.sourceDependencyDbPath(spark, sourceTable),
      SourceDependencyColumnFamilies,
      bounded = true
    )(body)

  private def openExistingPerMvDbAt(spark: SparkSession, path: String): Option[OpenIvmRocksDB] = {
    val canonicalPath = canonicalLocalPath(path)
    val dbPath        = Paths.get(canonicalPath)
    if (Files.exists(dbPath.resolve("CURRENT"))) {
      Some(OpenIvmRocksDBRegistry.getOrOpen(spark, canonicalPath, PerMvColumnFamilies))
    } else {
      None
    }
  }

  private[common] def serializeName(id: TableIdentifier): String =
    id.database.fold(id.identifier)(db => s"$db.${id.identifier}")

  private def deserializeName(s: String): TableIdentifier =
    CatalystSqlParser.parseTableIdentifier(s)

  private def copyBytes(bytes: Array[Byte]): Array[Byte] =
    java.util.Arrays.copyOf(bytes, bytes.length)

  private def closeQuietly(resource: AnyRef): Unit =
    resource match {
      case closeable: AutoCloseable =>
        try closeable.close()
        catch {
          case _: Throwable => ()
        }
      case _ => ()
    }

  private def collectPrefix(
      db: OpenIvmRocksDB,
      columnFamily: String,
      prefix: Array[Byte]
  ): Seq[(Array[Byte], Array[Byte])] = {
    val iterator = db.prefixScan(columnFamily, prefix)
    try {
      iterator.map { case (key, value) => copyBytes(key) -> copyBytes(value) }.toVector
    } finally {
      closeQuietly(iterator.asInstanceOf[AnyRef])
    }
  }

  private def getUtf8(db: OpenIvmRocksDB, columnFamily: String, key: Array[Byte]): Option[String] =
    db.get(columnFamily, key).map(RocksDBCodec.fromUtf8)

  private def getLong(db: OpenIvmRocksDB, columnFamily: String, key: Array[Byte]): Option[Long] =
    getUtf8(db, columnFamily, key).flatMap(value => Try(value.toLong).toOption)

  private def getInt(db: OpenIvmRocksDB, columnFamily: String, key: Array[Byte]): Option[Int] =
    getUtf8(db, columnFamily, key).flatMap(value => Try(value.toInt).toOption)

  private def encodeSourceTables(sourceTables: Seq[String]): Array[Byte] =
    RocksDBCodec.compositeKey(sourceTables.map(RocksDBCodec.utf8))

  private def decodeSourceTables(encoded: Array[Byte]): Seq[String] =
    if (encoded.isEmpty) Seq.empty
    else RocksDBCodec.splitComposite(encoded).map(RocksDBCodec.fromUtf8)

  private def dependentMvKey(serializedName: String): Array[Byte] = RocksDBCodec.utf8(serializedName)

  // Startup runs before the registry can open stores. Read only the keys that define the reverse index.
  def registration(read: OpenIvmRocksDB.ReadKey): Option[(String, Seq[String])] =
    (read(MetaCf, NameMetaKey), read(MetaCf, SourceTablesMetaKey)) match {
      case (Some(name), Some(sources)) => Some(RocksDBCodec.fromUtf8(name) -> decodeSourceTables(sources))
      case (None, None)                => None
      case _ => throw new java.io.IOException("openivm state-sync: incomplete local state for an MV registration")
    }

  def hasDependent(read: OpenIvmRocksDB.ReadKey, name: String): Boolean =
    read(DependentMvsCf, dependentMvKey(name)).nonEmpty

  private def readProperties(db: OpenIvmRocksDB): Map[String, String] =
    collectPrefix(db, PropertiesCf, EmptyBytes).map { case (key, value) =>
      RocksDBCodec.fromUtf8(key) -> RocksDBCodec.fromUtf8(value)
    }.toMap

  private def readMetadata(db: OpenIvmRocksDB): Option[MvMetadata] =
    db.withSession(readMetadataFrom(db.reader))

  private[common] val MetadataFamilies = Set(MetaCf, PropertiesCf)

  private val decodePublished: OpenIvmRocksDB.StateReader => Option[MvMetadata] = readMetadataFrom

  private[common] def readMetadataFrom(reader: OpenIvmRocksDB.StateReader): Option[MvMetadata] = {
    val keys = Seq(
      NameMetaKey,
      QuerySqlMetaKey,
      RefreshTypeMetaKey,
      RefreshTypeNameMetaKey,
      LastVersionMetaKey,
      SourceTablesMetaKey,
      SourceSchemaFingerprintMetaKey,
      LocationMetaKey,
      CreatedAtMetaKey
    )
    val values                           = reader.multiGet(MetaCf, keys)
    def utf8(index: Int): Option[String] = values(index).map(RocksDBCodec.fromUtf8)

    for {
      serializedName          <- utf8(0)
      querySql                <- utf8(1)
      refreshType             <- utf8(2).flatMap(value => Try(value.toInt).toOption)
      refreshTypeName         <- utf8(3)
      lastVersion             <- utf8(4).flatMap(value => Try(value.toLong).toOption)
      sourceTablesEncoded     <- values(5)
      sourceSchemaFingerprint <- utf8(6)
      location                <- utf8(7)
      createdAtMillis         <- utf8(8).flatMap(value => Try(value.toLong).toOption)
    } yield MvMetadata(
      name = deserializeName(serializedName),
      querySql = querySql,
      refreshType = refreshType,
      refreshTypeName = refreshTypeName,
      lastVersion = lastVersion,
      sourceTables = decodeSourceTables(sourceTablesEncoded),
      sourceSchemaFingerprint = sourceSchemaFingerprint,
      location = location,
      createdAt = new Timestamp(createdAtMillis),
      properties = reader
        .scan(PropertiesCf, EmptyBytes)
        .map { case (key, value) =>
          RocksDBCodec.fromUtf8(key) -> RocksDBCodec.fromUtf8(value)
        }
        .toMap
    ).restoreInputCatalog
  }

  /** The metadata last committed to the view store at `path`, read without taking or keeping the store, so reading
    * another view never blocks or pins it. A command reads and writes its own view through [[readMetadataAtPath]].
    */
  private def readPublishedMetadataAtPath(
      spark: SparkSession,
      path: String,
      patienceMs: Option[Long] = None
  ): Option[MvMetadata] = OpenIvmStateBarrier.withMetadataRead(path) {
    OpenIvmRocksDBRegistry
      .read(spark, path, MetadataFamilies, Some("mv-metadata"), patienceMs)(_.decoded(decodePublished))
      .flatten
      // Timestamp is the only mutable field. Neither the live nor the read-only cache may expose its copy.
      .map(m => m.copy(createdAt = new Timestamp(m.createdAt.getTime)))
  }

  private def readMetadataAtPath(spark: SparkSession, path: String): Option[MvMetadata] = {
    def read(attemptsRemaining: Int): Option[MvMetadata] =
      try openExistingPerMvDbAt(spark, path).flatMap(readMetadata)
      catch {
        case error: IllegalStateException
            if attemptsRemaining > 1 && Option(error.getMessage).exists(_.contains("already closed")) =>
          read(attemptsRemaining - 1)
      }

    read(attemptsRemaining = 3)
  }

  private def dependencyEntries(spark: SparkSession, sourceTable: String) =
    OpenIvmRocksDBRegistry
      .read(
        spark,
        OpenIvmStatePaths.sourceDependencyDbPath(spark, sourceTable),
        Set(DependentMvsCf),
        Some("dependent-mvs")
      )(_.scan(DependentMvsCf, EmptyBytes))
      .getOrElse(Vector.empty)

  /** Includes reverse edges prepared by CREATE before its metadata is visible to viewsForSource. */
  private[common] def indexedDependents(spark: SparkSession, sourceTable: String): Seq[String] =
    dependencyEntries(spark, sourceTable).map { case (key, _) => RocksDBCodec.fromUtf8(key) }

  /** Exact intercept cuts that the published readers indexed under `sourceTable` hold on it. Reads only. */
  private[common] def exactCuts(spark: SparkSession, sourceTable: String): Seq[Long] =
    indexedDependents(spark, sourceTable).flatMap { reader =>
      readPublishedMetadataAtPath(spark, perMvDbPath(spark, reader)).toSeq.flatMap(
        _.changeWatermarks.get(sourceTable).collect { case ChangeWatermark.TxnTs(cut) => cut.getTime }
      )
    }

  private def dependentViewNames(spark: SparkSession, sourceTable: String): Seq[String] = {
    val path = OpenIvmStatePaths.sourceDependencyDbPath(spark, sourceTable)
    if (OpenIvmStatePaths.isExistingDb(path)) {
      indexedDependents(spark, sourceTable).sorted
    } else {
      val names = list(spark)
        .filter(_.sourceTables.contains(sourceTable))
        .map(meta => serializeName(meta.name))
        .distinct
        .sorted
      // Another command can create the shard and write its load edge after the check above.
      if (names.nonEmpty) {
        ReverseIndexWriteInjection.beforeWrite()
        withSourceDependencyDb(spark, sourceTable)(db => putDependents(db, names))
      }
      names
    }
  }

  private def rewriteProperties(
      db: OpenIvmRocksDB,
      batch: org.rocksdb.WriteBatch,
      properties: Map[String, String]
  ): Unit = {
    collectPrefix(db, PropertiesCf, EmptyBytes).foreach { case (key, _) =>
      OpenIvmRocksDBBatchOps.delete(db, batch, PropertiesCf, key)
    }
    properties.toSeq.sortBy(_._1).foreach { case (key, value) =>
      OpenIvmRocksDBBatchOps.put(db, batch, PropertiesCf, RocksDBCodec.utf8(key), RocksDBCodec.utf8(value))
    }
  }

  private def writeMetadata(
      db: OpenIvmRocksDB,
      batch: org.rocksdb.WriteBatch,
      meta: MvMetadata
  ): Unit = {
    OpenIvmRocksDBBatchOps.put(db, batch, MetaCf, NameMetaKey, RocksDBCodec.utf8(serializeName(meta.name)))
    OpenIvmRocksDBBatchOps.put(db, batch, MetaCf, QuerySqlMetaKey, RocksDBCodec.utf8(meta.querySql))
    OpenIvmRocksDBBatchOps.put(db, batch, MetaCf, RefreshTypeMetaKey, RocksDBCodec.utf8(meta.refreshType.toString))
    OpenIvmRocksDBBatchOps.put(db, batch, MetaCf, RefreshTypeNameMetaKey, RocksDBCodec.utf8(meta.refreshTypeName))
    OpenIvmRocksDBBatchOps.put(db, batch, MetaCf, LastVersionMetaKey, RocksDBCodec.utf8(meta.lastVersion.toString))
    OpenIvmRocksDBBatchOps.put(db, batch, MetaCf, SourceTablesMetaKey, encodeSourceTables(meta.sourceTables))
    OpenIvmRocksDBBatchOps.put(
      db,
      batch,
      MetaCf,
      SourceSchemaFingerprintMetaKey,
      RocksDBCodec.utf8(meta.sourceSchemaFingerprint)
    )
    OpenIvmRocksDBBatchOps.put(db, batch, MetaCf, LocationMetaKey, RocksDBCodec.utf8(meta.location))
    OpenIvmRocksDBBatchOps.put(db, batch, MetaCf, CreatedAtMetaKey, RocksDBCodec.utf8(meta.createdAt.getTime.toString))
  }

  private def deleteRecursively(path: Path): Unit =
    if (Files.exists(path)) {
      Files.walkFileTree(
        path,
        new SimpleFileVisitor[Path] {
          override def visitFile(file: Path, attrs: BasicFileAttributes): FileVisitResult = {
            Files.deleteIfExists(file)
            FileVisitResult.CONTINUE
          }

          override def postVisitDirectory(dir: Path, exc: java.io.IOException): FileVisitResult = {
            if (exc != null) throw exc
            Files.deleteIfExists(dir)
            FileVisitResult.CONTINUE
          }
        }
      )
      ()
    }

  def ensureTables(spark: SparkSession): Unit = {
    OpenIvmStateSync.maybeRestore(spark)
    Files.createDirectories(OpenIvmStatePaths.mvsRoot(spark))
    Files.createDirectories(OpenIvmStatePaths.sourcesRoot(spark))
    ()
  }

  // The ledger is in another store. Only this shard can attest that publication has not
  // completed: the batch installing the registration consumes the intent, even on a crash.
  def preparePublication(spark: SparkSession, name: TableIdentifier, intent: Array[Byte]): Unit = {
    val db = openPerMvDb(spark, serializeName(name))
    db.withSession {
      require(registration(db.reader.get).isEmpty, s"CREATE already registered: $name")
      db.withBatch(batch => OpenIvmRocksDBBatchOps.put(db, batch, MetaCf, PendingCreateKey, intent))
      ()
    }
  }

  def pendingPublication(spark: SparkSession, name: TableIdentifier, intent: Array[Byte]): Boolean =
    openExistingPerMvDbAt(spark, perMvDbPath(spark, serializeName(name))).exists { db =>
      db.withSession {
        val reader  = db.reader
        val entries = reader.scan(MetaCf, EmptyBytes)
        entries.size == 1 && entries.head._1.sameElements(PendingCreateKey) &&
        entries.head._2.sameElements(intent) && reader.scan(PropertiesCf, EmptyBytes).isEmpty
      }
    }

  def withdrawPublication(spark: SparkSession, name: TableIdentifier, intent: Array[Byte]): Unit =
    openExistingPerMvDbAt(spark, perMvDbPath(spark, serializeName(name))).foreach { db =>
      db.withSession {
        if (db.get(MetaCf, PendingCreateKey).exists(_.sameElements(intent)))
          db.withBatch(batch => OpenIvmRocksDBBatchOps.delete(db, batch, MetaCf, PendingCreateKey))
        ()
      }
    }

  override def prepareCreate(spark: SparkSession, name: TableIdentifier): Unit = {
    openPerMvDb(spark, serializeName(name))
    ()
  }

  /** Called under the name's lifecycle lease. Never interpret a partial catalog row, refresh journal or
    * unknown family as an unpublished CREATE. Its retained blocks belong to segments staged by that CREATE.
    */
  def discardRetainedCreate(spark: SparkSession, name: TableIdentifier): Boolean = {
    val path = RetainedDeltaRows.statePath(spark, serializeName(name))
    openExistingPerMvDbAt(spark, path).exists { db =>
      if (!RetainedDeltaRows.onlyUnpublishedCreate(db, MetaCf, PendingCreateKey)) false
      else {
        OpenIvmRocksDBRegistry.closeAndDelete(path)(canonical => deleteRecursively(Paths.get(canonical)))
        true
      }
    }
  }

  /** Publishes the reverse-index entries [[upsert]] would write, ahead of the
    * view's metadata. viewsForSource validates entries against per-MV metadata,
    * so an entry whose CREATE later fails stays invisible. A source shard created
    * here first adopts every dependent the legacy scan in [[dependentViewNames]]
    * would discover, so creating it early never hides an unindexed view.
    */
  override def publishDependencies(
      spark: SparkSession,
      name: TableIdentifier,
      sources: Seq[String],
      proof: String
  ): Unit = {
    val serializedName = serializeName(name)
    sources.distinct.sorted.foreach { sourceTable =>
      val legacy =
        if (OpenIvmStatePaths.isExistingDb(OpenIvmStatePaths.sourceDependencyDbPath(spark, sourceTable))) Seq.empty
        else list(spark).filter(_.sourceTables.contains(sourceTable)).map(meta => serializeName(meta.name))
      ReverseIndexWriteInjection.beforeWrite()
      withSourceDependencyDb(spark, sourceTable) { db =>
        putDependents(db, legacy :+ serializedName, Some(serializedName -> proof))
      }
    }
  }

  private def dependency(spark: SparkSession, source: String, reader: String): Option[String] = {
    val path = OpenIvmStatePaths.sourceDependencyDbPath(spark, source)
    OpenIvmRocksDBRegistry
      .read(spark, path, Set(DependentMvsCf), Some(s"dependent-mv-edge:$reader"))(
        _.get(DependentMvsCf, dependentMvKey(reader)).map(RocksDBCodec.fromUtf8)
      )
      .flatten
  }

  def protectsLoad(spark: SparkSession, name: TableIdentifier, sources: Seq[String], proof: String): Boolean =
    proof.nonEmpty && sources.forall(source => dependency(spark, source, serializeName(name)).contains(proof))

  def discardPreparation(spark: SparkSession, name: TableIdentifier, sources: Seq[String], proof: String): Unit = {
    val reader = serializeName(name)
    val live   = lookup(spark, name).toSeq.flatMap(_.sourceTables).toSet
    sources.distinct.filterNot(live).foreach { source =>
      if (OpenIvmStatePaths.isExistingDb(OpenIvmStatePaths.sourceDependencyDbPath(spark, source))) {
        ReverseIndexWriteInjection.beforeWrite()
        withSourceDependencyDb(spark, source)(db => retire(db, reader, proof, keep = false))
      }
    }
  }

  /** Adds a plain entry for each of `serializedNames` without one, and the preparing view's own
    * edge. Each write is a synced RocksDB commit, so entries already present are not rewritten. The
    * check and the write share one session, so another command's load edge written in the meantime
    * survives. A preparation always replaces its own edge: an older proof protects no load this
    * CREATE adopts.
    */
  private def putDependents(
      db: OpenIvmRocksDB,
      serializedNames: Seq[String],
      preparation: Option[(String, String)] = None
  ): Unit = {
    db.withSession {
      val missing = serializedNames.distinct.filter(name =>
        !preparation.exists(_._1 == name) && db.get(DependentMvsCf, dependentMvKey(name)).isEmpty
      )
      val own = preparation.filterNot { case (name, proof) =>
        getUtf8(db, DependentMvsCf, dependentMvKey(name)).contains(proof)
      }
      if (missing.nonEmpty || own.nonEmpty)
        db.withBatch { batch =>
          missing.foreach(name =>
            OpenIvmRocksDBBatchOps.put(db, batch, DependentMvsCf, dependentMvKey(name), EmptyBytes)
          )
          own.foreach { case (name, proof) =>
            OpenIvmRocksDBBatchOps.put(db, batch, DependentMvsCf, dependentMvKey(name), RocksDBCodec.utf8(proof))
          }
        }
    }
  }

  /** Readers of `source` that must still consume its stages, read from per-view metadata after a
    * prune scan, with their bound intercept cuts. `None` while a running CREATE or promotion holds an
    * edge's load, while an unregistered view's complete committed load could still be adopted, when a
    * reader cannot be read, or when a load edge changed while it was examined. Any other load edge is
    * retired before it is ignored. The prune holds the load's lease from reading the registration
    * until the edge is gone, so no retry can check the edge and no CREATE can register over it.
    */
  private[common] def currentReaders(
      spark: SparkSession,
      source: String
  ): Option[Map[String, Option[ChangeWatermark.TxnTs]]] =
    if (!OpenIvmStatePaths.isExistingDb(OpenIvmStatePaths.sourceDependencyDbPath(spark, source))) Some(Map.empty)
    else {
      dependencyEntries(spark, source).foldLeft(
        Option(Map.empty[String, Option[ChangeWatermark.TxnTs]])
      ) { case (readers, (key, value)) =>
        val reader = RocksDBCodec.fromUtf8(key)
        val edge   = RocksDBCodec.fromUtf8(value)
        readers.flatMap { found =>
          def classify(load: Option[InterceptLoadEdge.Load]) =
            Try(
              readPublishedMetadataAtPath(
                spark,
                perMvDbPath(spark, reader),
                Some(OpenIvmRocksDBRegistry.HousekeepingPatienceMs)
              )
            ).toOption
              .flatMap { registration =>
                registration.filter(meta =>
                  meta.sourceTables.contains(source) && meta.refreshPolicy != RefreshPolicy.Full &&
                    !meta.properties.contains(DeltaSourcePolicy.Property)
                ) match {
                  case Some(meta) =>
                    Some(
                      found + (reader -> meta.changeWatermarks.get(source).collect { case cut: ChangeWatermark.TxnTs =>
                        cut
                      })
                    )
                  case None =>
                    load match {
                      case Some(lost)
                          if registration.isEmpty && lost.adoptable && recoverable(spark, reader, lost, edge) =>
                        None
                      case Some(_) =>
                        LoadEdgeRetirementInjection.beforeRetire(reader)
                        val keep = registration.exists(_.sourceTables.contains(source))
                        if (withSourceDependencyDb(spark, source)(retire(_, reader, edge, keep)))
                          Some(found)
                        else None
                      case None => Some(found)
                    }
                }
              }
          InterceptLoadEdge.decode(edge) match {
            // A command registers before it releases its load, so a held lease means a running load.
            case Some(load) =>
              CreateLoadLease.tryHold(spark, load.loadId).flatMap { hold =>
                try classify(Some(load))
                finally hold.release()
              }
            case None => classify(None)
          }
        }
      }
    }

  /** Whether a retry could adopt `load`: every source still carries `edge` and its Delta table committed. */
  private def recoverable(spark: SparkSession, reader: String, load: InterceptLoadEdge.Load, edge: String): Boolean =
    load.sources.forall(source => Try(dependency(spark, source, reader)).toOption.forall(_.contains(edge))) &&
      InterceptLoadEdge.committed(spark, load)

  /** After registration the view's bound cut replaces its load proof, so a later DROP leaves nothing to adopt. */
  def expirePreparation(spark: SparkSession, name: TableIdentifier, sources: Seq[String], proof: String): Unit = {
    val reader = serializeName(name)
    sources.distinct.sorted.foreach { source =>
      if (OpenIvmStatePaths.isExistingDb(OpenIvmStatePaths.sourceDependencyDbPath(spark, source)))
        withSourceDependencyDb(spark, source)(db => retire(db, reader, proof, keep = true))
    }
  }

  /** Reduce `reader`'s edge to a plain entry, or delete it, only while it still holds `edge`, and
    * report whether it did. The comparison and the write share one session, so another driver's
    * newer preparation survives.
    */
  private def retire(db: OpenIvmRocksDB, reader: String, edge: String, keep: Boolean): Boolean =
    db.withSession {
      val unchanged = getUtf8(db, DependentMvsCf, dependentMvKey(reader)).contains(edge)
      if (unchanged)
        db.withBatch { batch =>
          if (keep) OpenIvmRocksDBBatchOps.put(db, batch, DependentMvsCf, dependentMvKey(reader), EmptyBytes)
          else OpenIvmRocksDBBatchOps.delete(db, batch, DependentMvsCf, dependentMvKey(reader))
        }
      unchanged
    }

  def upsert(spark: SparkSession, meta: MvMetadata): Unit =
    upsertWithConsumed(spark, meta, Nil)

  def upsertWithConsumed(spark: SparkSession, meta: MvMetadata, paths: Seq[String]): Unit = {
    val serializedName = serializeName(meta.name)
    val perMvDb        = openPerMvDb(spark, serializedName)
    val oldSources = perMvDb.withSession {
      readMetadata(perMvDb).map(_.sourceTables.toSet).getOrElse(Set.empty[String])
    }
    val newSources = meta.sourceTables.toSet

    // Reverse-index entries are published first. viewsForSource validates
    // them against authoritative per-MV metadata, so an interrupted update
    // can leave a harmless extra entry but cannot hide a real dependency.
    newSources.toSeq.sorted.foreach { sourceTable =>
      if (dependency(spark, sourceTable, serializedName).isEmpty) {
        ReverseIndexWriteInjection.beforeWrite()
        withSourceDependencyDb(spark, sourceTable)(db => putDependents(db, Seq(serializedName)))
      }
    }

    perMvDb.withSession {
      perMvDb.withBatch { batch =>
        OpenIvmRocksDBBatchOps.delete(perMvDb, batch, MetaCf, PendingCreateKey)
        writeMetadata(perMvDb, batch, meta)
        rewriteProperties(perMvDb, batch, meta.properties)
        StagingCatalog.markConsumedInBatch(perMvDb, batch, paths)
        if (meta.properties.contains(DeltaSourcePolicy.Property)) {
          val versions = meta.changeWatermarks.collect { case (name, ChangeWatermark.DeltaVersion(v)) => name -> v }
          RocksDbCdfWatermarkBackend.putAllInBatch(perMvDb, batch, versions)
          RetainedDeltaRows.committed(perMvDb, batch)
        }
      }
    }

    val removed = (oldSources -- newSources).toSeq.sorted
    if (removed.nonEmpty) ReverseIndexWriteInjection.beforeWrite()
    removed.foreach { sourceTable =>
      val path = OpenIvmStatePaths.sourceDependencyDbPath(spark, sourceTable)
      if (OpenIvmStatePaths.isExistingDb(path)) {
        withSourceDependencyDb(spark, sourceTable) { db =>
          db.withBatch { batch =>
            OpenIvmRocksDBBatchOps.delete(db, batch, DependentMvsCf, dependentMvKey(serializedName))
          }
        }
      }
    }
  }

  def lookup(spark: SparkSession, name: TableIdentifier): Option[MvMetadata] = {
    OpenIvmStateSync.maybeRestore(spark)
    val serializedName = serializeName(name)
    readMetadataAtPath(spark, perMvDbPath(spark, serializedName))
  }

  override def lookupReadOnly(spark: SparkSession, name: TableIdentifier): Option[MvMetadata] = {
    OpenIvmStateSync.maybeRestore(spark)
    val path = perMvDbPath(spark, serializeName(name))
    val exists =
      try {
        Files.readAttributes(Paths.get(path), classOf[BasicFileAttributes])
        true
      } catch {
        case _: java.nio.file.NoSuchFileException => false
      }
    if (!exists) None
    else
      Some(readMetadataAtPath(spark, path).getOrElse {
        throw new IllegalStateException(s"Incomplete MV registration for ${serializeName(name)}")
      })
  }

  override def lookupPublished(spark: SparkSession, name: TableIdentifier): Option[MvMetadata] = {
    OpenIvmStateSync.maybeRestore(spark)
    readPublishedMetadataAtPath(spark, perMvDbPath(spark, serializeName(name)))
  }

  def list(spark: SparkSession): Seq[MvMetadata] = {
    OpenIvmStateSync.maybeRestore(spark)
    OpenIvmStatePaths
      .existingMvDbPaths(spark)
      .flatMap(readPublishedMetadataAtPath(spark, _))
      .sortBy(m => serializeName(m.name))
  }

  def noneRegistered(spark: SparkSession, matches: MvMetadata => Boolean): Boolean = {
    OpenIvmStateSync.maybeRestore(spark)
    val waitNanos = TimeUnit.MILLISECONDS.toNanos(OpenIvmRocksDBConf.fromSpark(spark).lockTimeoutMs)
    OpenIvmStatePaths.mvDbPathsForOwnershipProof(spark).forall { path =>
      val stored = OpenIvmStateBarrier.withMetadataRead(path) {
        val started = System.nanoTime()
        var result  = Option.empty[Option[MvMetadata]]
        while (result.isEmpty) {
          if (OpenIvmRocksDBRegistry.isInitializingNewDb(path)) result = Some(None)
          else
            result = OpenIvmRocksDBRegistry
              .read(spark, path, MetadataFamilies, None, waitForFirstOpen = true) { reader =>
                val stored = readMetadataFrom(reader)
                require(stored.nonEmpty || registration(reader.get).isEmpty, s"Incomplete MV registration at $path")
                stored
              }
              .orElse(if (Files.notExists(Paths.get(path), LinkOption.NOFOLLOW_LINKS)) Some(None) else None)
          // A DROP deletes the folder last, and a first open in multi-process mode creates it first.
          if (result.isEmpty) {
            if (System.nanoTime() - started > waitNanos)
              throw new java.io.IOException(s"Cannot read MV registration at $path")
            Thread.sleep(25L)
          }
        }
        result.flatten
      }
      !stored.exists(matches)
    }
  }

  def viewsForSource(spark: SparkSession, table: String): Seq[MvMetadata] = {
    OpenIvmStateSync.maybeRestore(spark)
    dependentViewNames(spark, table)
      .flatMap { serializedName =>
        readPublishedMetadataAtPath(spark, perMvDbPath(spark, serializedName))
      }
      .filter(_.sourceTables.contains(table))
  }

  def advance(spark: SparkSession, name: TableIdentifier, newVersion: Long): Unit = {
    val serializedName = serializeName(name)

    openExistingPerMvDbAt(spark, perMvDbPath(spark, serializedName))
      .foreach { perMvDb =>
        val current = getLong(perMvDb, MetaCf, LastVersionMetaKey).getOrElse(-1L)
        if (newVersion > current) {
          perMvDb.withBatch { batch =>
            val latest = getLong(perMvDb, MetaCf, LastVersionMetaKey).getOrElse(-1L)
            if (newVersion > latest) {
              OpenIvmRocksDBBatchOps.put(
                perMvDb,
                batch,
                MetaCf,
                LastVersionMetaKey,
                RocksDBCodec.utf8(newVersion.toString)
              )
            }
          }
        }
      }
  }

  def advanceWithConsumed(
      spark: SparkSession,
      name: TableIdentifier,
      newVersion: Long,
      paths: Seq[String]
  ): Unit = {
    val key = serializeName(name)
    val db = openExistingPerMvDbAt(spark, perMvDbPath(spark, key)).getOrElse {
      throw new IllegalStateException(s"Missing catalog shard for $key")
    }
    db.withBatch { batch =>
      require(getUtf8(db, MetaCf, NameMetaKey).contains(key), s"Catalog identity mismatch for $key")
      stageAdvance(db, batch, newVersion, Map.empty)
      StagingCatalog.markConsumedInBatch(db, batch, paths)
    }
  }

  def advanceWithCdfWatermarks(
      spark: SparkSession,
      name: TableIdentifier,
      newVersion: Long,
      watermarks: Map[String, Long],
      properties: Map[String, String]
  ): Unit = {
    val serializedName = serializeName(name)
    openExistingPerMvDbAt(spark, perMvDbPath(spark, serializedName)).foreach { perMvDb =>
      perMvDb.withBatch(batch => stageAdvance(perMvDb, batch, newVersion, watermarks, properties))
    }
  }

  /** [[advanceWithCdfWatermarks]] plus [[RocksDbCdfWatermarkBackend.putAll]] for
    * `consumedViewName` as one commit, when both address this view's existing
    * shard. Returns false, having written nothing, otherwise.
    */
  def advanceWithCdfWatermarksAndConsumed(
      spark: SparkSession,
      name: TableIdentifier,
      consumedViewName: String,
      newVersion: Long,
      watermarks: Map[String, Long],
      consumed: Map[String, Long],
      properties: Map[String, String]
  ): Boolean = {
    val path = perMvDbPath(spark, serializeName(name))
    if (canonicalLocalPath(path) != canonicalLocalPath(perMvDbPath(spark, consumedViewName))) false
    else
      openExistingPerMvDbAt(spark, path).exists { perMvDb =>
        perMvDb.withBatch { batch =>
          stageAdvance(perMvDb, batch, newVersion, watermarks, properties)
          RocksDbCdfWatermarkBackend.putAllInBatch(perMvDb, batch, consumed)
        }
        true
      }
  }

  // `properties` are written whether or not the version advances: they belong to the cursors this commit moves.
  private def stageAdvance(
      perMvDb: OpenIvmRocksDB,
      batch: org.rocksdb.WriteBatch,
      newVersion: Long,
      watermarks: Map[String, Long],
      properties: Map[String, String] = Map.empty
  ): Unit = {
    properties.foreach { case (key, value) =>
      OpenIvmRocksDBBatchOps.put(perMvDb, batch, PropertiesCf, RocksDBCodec.utf8(key), RocksDBCodec.utf8(value))
    }
    val latest = getLong(perMvDb, MetaCf, LastVersionMetaKey).getOrElse(-1L)
    if (newVersion > latest) {
      OpenIvmRocksDBBatchOps.put(perMvDb, batch, MetaCf, LastVersionMetaKey, RocksDBCodec.utf8(newVersion.toString))
      watermarks.foreach { case (source, version) =>
        val key = RocksDBCodec.utf8(s"${MvMetadata.WatermarkKeyPrefix}$source")
        val previous = getUtf8(perMvDb, PropertiesCf, key)
          .flatMap(ChangeWatermark.decodeDeltaVersion)
          .map(_.version)
        val value = ChangeWatermark.DeltaVersion(previous.fold(version)(math.max(_, version))).encode
        OpenIvmRocksDBBatchOps.put(perMvDb, batch, PropertiesCf, key, RocksDBCodec.utf8(value))
      }
    }
  }

  def updateProperties(
      spark: SparkSession,
      name: TableIdentifier,
      properties: Map[String, String]
  ): Unit = {
    val serializedName = serializeName(name)

    openExistingPerMvDbAt(spark, perMvDbPath(spark, serializedName))
      .foreach { perMvDb =>
        if (readProperties(perMvDb) != properties) {
          perMvDb.withBatch { batch =>
            rewriteProperties(perMvDb, batch, properties)
          }
        }
      }
  }

  def replaceSchemaFingerprint(
      spark: SparkSession,
      name: TableIdentifier,
      from: String,
      to: String,
      properties: Map[String, String]
  ): Unit =
    openExistingPerMvDbAt(spark, perMvDbPath(spark, serializeName(name))).foreach { perMvDb =>
      perMvDb.withBatch { batch =>
        if (getUtf8(perMvDb, MetaCf, SourceSchemaFingerprintMetaKey).contains(from)) {
          OpenIvmRocksDBBatchOps.put(perMvDb, batch, MetaCf, SourceSchemaFingerprintMetaKey, RocksDBCodec.utf8(to))
          rewriteProperties(
            perMvDb,
            batch,
            MvMetadata.withCompileCacheFingerprint(readProperties(perMvDb), from, to) ++ properties
          )
        }
      }
    }

  def remove(spark: SparkSession, name: TableIdentifier): Unit = {
    val serializedName = serializeName(name)
    val candidatePath  = perMvDbPath(spark, serializedName)
    val sourceTables   = readMetadataAtPath(spark, candidatePath).map(_.sourceTables.toSet).getOrElse(Set.empty[String])
    // A CREATE of the same name can prepare once the registration is gone, so delete only the entries read here.
    val entries =
      sourceTables.toSeq.sorted.flatMap(source => dependency(spark, source, serializedName).map(source -> _))

    // Close and delete as one atomic lifecycle step. Separating Registry.close
    // from deleteRecursively left a window where a concurrent getOrOpen (e.g.
    // from removeForBaseTable) could reopen the DB against a being-deleted
    // directory. closeAndDelete holds the per-path slot lock across both the
    // close and the filesystem removal, so a racing open blocks and then retries
    // into a fresh DB instead of a "lock held by current process" / "already
    // closed" failure.
    OpenIvmRocksDBRegistry.closeAndDelete(candidatePath)(canonical => deleteRecursively(Paths.get(canonical)))

    ReverseIndexWriteInjection.beforeWrite()
    entries.foreach { case (source, entry) =>
      withSourceDependencyDb(spark, source)(db => retire(db, serializedName, entry, keep = false))
    }
  }

  /**
   * SHA-256 hex fingerprint of the source-table schemas, optionally extended
   * with per-source MV identity hashes.
   *
   * Deterministic: input sorted by source name, encoded as `name=DDL` lines.
   * When `mvIdentityBySource` is non-empty, each entry contributes an
   * additional line `name#mv-identity=<hex>` so that a DROP + recreate of an
   * upstream MV with the same user schema but different body produces a
   * different fingerprint — `RefreshMaterializedViewCommand.run`'s
   * `INCOMPATIBLE_VIEW_SCHEMA_CHANGE` guard then catches the mismatch.
   *
   * Changes whenever the name, type, nullability or position of a column a
   * view reads changes, or any tracked upstream MV's identity changes. A source
   * in `readColumns` contributes only the columns named there; any other
   * contributes all of its columns. Column comments and defaults are left out:
   * no row depends on them, and dbt's persist_docs rewrites the comments after
   * every build.
   */
  def schemaFingerprint(
      sources: Map[String, StructType],
      mvIdentityBySource: Map[String, String] = Map.empty,
      readColumns: Map[String, Set[String]] = Map.empty
  ): String = fingerprint(
    sources.map { case (name, schema) =>
      name -> schemaStructure(SourceColumns.readOnly(schema, readColumns.get(name)))
    },
    mvIdentityBySource
  )

  /** The DDL [[schemaFingerprint]] hashes for one source: names, types and nullability. */
  def schemaStructure(schema: StructType): String = withoutFieldMetadata(schema).toDDL

  /**
   * Whether `stored` is the [[schemaFingerprint]] of `sources`, or one recorded before it covered only the columns
   * a view reads. Such a fingerprint hashed every column of each source, with or without comments and defaults, as
   * the source was when it was recorded: as it is now, without comments, or as one of its `earlier` schemas, read
   * only when the others do not match. A fingerprint recorded over the wider `recordedRead` columns of each source
   * (#319) also counts. A schema counts only when the columns in `readColumns` have the structure they have now.
   */
  def schemaFingerprintMatches(
      stored: String,
      sources: Map[String, StructType],
      mvIdentityBySource: Map[String, String] = Map.empty,
      readColumns: Map[String, Set[String]] = Map.empty,
      earlier: => Map[String, Seq[StructType]] = Map.empty,
      recordedRead: Map[String, Set[String]] = Map.empty
  ): Boolean = {
    def recordedWith(schemas: Map[String, Seq[StructType]]): Boolean = {
      val choices = sources.toSeq.map { case (name, schema) =>
        def read(candidate: StructType) = schemaStructure(SourceColumns.readOnly(candidate, readColumns.get(name)))
        val structure                   = read(schema)
        val candidates = schema +: SourceColumns.withoutComments(schema) +: schemas.getOrElse(name, Nil)
        name -> candidates
          .filter(candidate => read(candidate) == structure)
          .flatMap(candidate =>
            Seq(candidate.toDDL, schemaStructure(candidate)) ++
              recordedRead.get(name).map(columns => schemaStructure(SourceColumns.readOnly(candidate, Some(columns))))
          )
          .distinct
      }
      choices.map(_._2.size.toLong).product <= MaxLegacyFingerprints &&
      choices
        .foldLeft(Iterator(Map.empty[String, String])) { case (combinations, (name, ddls)) =>
          combinations.flatMap(chosen => ddls.iterator.map(ddl => chosen + (name -> ddl)))
        }
        .exists(ddlBySource => fingerprint(ddlBySource, mvIdentityBySource) == stored)
    }
    stored == schemaFingerprint(sources, mvIdentityBySource, readColumns) || recordedWith(Map.empty) ||
    recordedWith(earlier)
  }

  private final val MaxLegacyFingerprints = 65536L

  private def fingerprint(ddlBySource: Map[String, String], mvIdentityBySource: Map[String, String]): String = {
    val schemaLines = ddlBySource.toSeq
      .sortBy(_._1)
      .map { case (name, ddl) => s"$name=$ddl" }
    val mvIdLines = mvIdentityBySource.toSeq
      .sortBy(_._1)
      .map { case (name, ident) => s"$name#mv-identity=$ident" }
    val content = (schemaLines ++ mvIdLines).mkString("\n")
    val digest  = MessageDigest.getInstance("SHA-256").digest(content.getBytes("UTF-8"))
    digest.map("%02x".format(_)).mkString
  }

  private def withoutFieldMetadata(schema: StructType): StructType = metadataFree(schema).asInstanceOf[StructType]

  private def metadataFree(dataType: DataType): DataType = dataType match {
    case struct: StructType =>
      StructType(
        struct.fields.map(field => field.copy(dataType = metadataFree(field.dataType), metadata = Metadata.empty))
      )
    case array: ArrayType => array.copy(elementType = metadataFree(array.elementType))
    case map: MapType     => map.copy(keyType = metadataFree(map.keyType), valueType = metadataFree(map.valueType))
    case other            => other
  }

  /**
   * Identity hash for an upstream MV: SHA-256 over
   * `<metaName(name)>|<location>|<querySql>`. Used by
   * [[schemaFingerprint]]'s `mvIdentityBySource` argument so a DROP + recreate
   * of the same MV name with a different body is detected as drift.
   */
  def mvIdentity(meta: MvMetadata): String = {
    if (
      meta.properties.contains(MvMetadata.SourceVersionAdvancePreMvVersionKey) ||
      meta.properties.contains(MvMetadata.SourceVersionAdvanceCascadePathKey)
    )
      throw new IllegalStateException(
        s"Materialized view '${serializeName(meta.name)}' has an in-flight source-version advancement; " +
          "refresh or retry that view before refreshing a dependent materialized view"
      )
    meta.properties.get(MvMetadata.DefinitionIdentityKey).filter(_.nonEmpty).getOrElse {
      legacyMvIdentity(meta)
    }
  }

  private def legacyMvIdentity(meta: MvMetadata): String = {
    val serialized = serializeName(meta.name)
    val content    = s"$serialized|${meta.location}|${meta.querySql}"
    val digest     = MessageDigest.getInstance("SHA-256").digest(content.getBytes("UTF-8"))
    digest.map("%02x".format(_)).mkString
  }
}

/** Session-selected facade over the local RocksDB and shared Delta catalog backends. */
object MvCatalog {
  private def backend(spark: SparkSession): MvCatalogBackend = MvCatalogBackend.forSession(spark)

  def qualifiedName(spark: SparkSession, name: TableIdentifier): TableIdentifier =
    if (name.database.isDefined) name
    else TableIdentifier(name.table, Some(spark.catalog.currentDatabase), name.catalog)

  /** The catalog entry `sqlName` resolves to now, as the catalog reports it: its catalog, namespace and table. A
    * managed lakehouse (Fabric) reports every entry under an internal database, an encoding of workspace, lakehouse
    * and schema. A view records its sources under that database and a statement may name a view by it, while the
    * catalog row of a materialized view keeps the schema it was published in, such as `dbo`. All of them resolve to
    * the same entry. A persistent view that no longer analyzes, as one pinned to a Delta version log cleanup removed
    * (#344), is the entry the session catalog reports for it. None when `sqlName` resolves to no entry.
    */
  private[spark] def catalogEntry(spark: SparkSession, sqlName: String): Option[Seq[String]] = {
    def parts(id: TableIdentifier): Seq[String] = {
      val qualified = qualifiedName(spark, id)
      qualified.catalog.toSeq ++ qualified.database.toSeq :+ qualified.table
    }
    def entry(plan: LogicalPlan): Option[Seq[String]] = plan match {
      case alias: SubqueryAlias           => entry(alias.child)
      case view: View if !view.isTempView => Some(parts(view.desc.identifier))
      case relation: LogicalRelation      => relation.catalogTable.map(table => parts(table.identifier))
      case relation: DataSourceV2Relation =>
        for (catalog <- relation.catalog; id <- relation.identifier)
          yield (catalog.name +: id.namespace.toSeq) :+ id.name
      case _ => None
    }
    def unresolvedView: Option[Seq[String]] = {
      val catalog = spark.sessionState.catalog
      def session = spark.catalog.currentCatalog() == "spark_catalog"
      Try(spark.sessionState.sqlParser.parseMultipartIdentifier(sqlName)).toOption
        .collect {
          case Seq(name, database, table) if name.equalsIgnoreCase("spark_catalog") =>
            TableIdentifier(table, Some(database))
          case Seq(database, table) if session && !spark.sessionState.catalogManager.isCatalogRegistered(database) =>
            TableIdentifier(table, Some(database))
          case Seq(table) if session && catalog.getTempView(table).isEmpty => TableIdentifier(table)
        }
        .flatMap(id => Try(SessionCatalogLookup.tableMetadata(spark, id)).toOption.flatten)
        .filter(_.tableType == CatalogTableType.VIEW)
        .map(view => parts(view.identifier))
    }
    val caseSensitive = spark.sessionState.conf.caseSensitiveAnalysis
    (try entry(StatementRelations.analysis(spark, sqlName))
    catch { case NonFatal(_) => unresolvedView })
      .map(_.map(part => if (caseSensitive) part else part.toLowerCase(java.util.Locale.ROOT)))
  }

  /** The name a command addresses `name` by: `name` itself when a row is stored under it, else the name of the one
    * row published under another name for the [[catalogEntry]] `name` resolves to, or, when no relation is left at
    * either name, in the [[catalogDatabase]] `name` names. A statement may spell a view's database the way a managed
    * lakehouse reports it, or qualify a bare name with that current database.
    */
  private[spark] def publishedName(spark: SparkSession, name: TableIdentifier): TableIdentifier =
    // Before the first commit of a Delta catalog no row is stored under any name, and reading one creates the catalog,
    // which a CREATE that refuses its sources must leave uninitialized.
    Try(mayInitializeDeltaCatalog(spark) || lookup(spark, name).nonEmpty) match {
      case Success(false) =>
        val qualified = qualifiedName(spark, name)
        val resolver  = spark.sessionState.conf.resolver
        val others = Try(list(spark)).getOrElse(Nil).filter { meta =>
          meta.name.database.nonEmpty && resolver(meta.name.table, qualified.table) &&
          !meta.name.database.zip(qualified.database).exists { case (a, b) => resolver(a, b) }
        }
        lazy val entry = catalogEntry(spark, tableSql(qualified))
        val matching =
          if (others.isEmpty) Nil
          else if (entry.nonEmpty) others.filter(meta => catalogEntry(spark, tableSql(meta.name)) == entry)
          else
            // A view whose relations were dropped outside OpenIVM, as a wedged one's can be (#344), keeps its row.
            catalogDatabase(spark, qualified).toSeq.flatMap { database =>
              others.filter { meta =>
                catalogDatabase(spark, qualifiedName(spark, meta.name)).exists(resolver(_, database)) &&
                catalogEntry(spark, tableSql(meta.name)).isEmpty
              }
            }
        matching match {
          case Seq(only) => only.name
          case _         => name
        }
      case _ => name
    }

  /** The session-catalog database `name` names, as the catalog reports it. A managed lakehouse reports a schema's
    * internal database for the schema's own name too. None for another catalog or a database that does not exist.
    */
  private def catalogDatabase(spark: SparkSession, name: TableIdentifier): Option[String] =
    if (!name.catalog.fold(spark.catalog.currentCatalog() == "spark_catalog")(_.equalsIgnoreCase("spark_catalog"))) None
    else name.database.flatMap(db => Try(SessionCatalogLookup.databaseName(spark, db)).toOption.flatten)

  /** Whether `one` and `other`, each with its database, name one table of one session-catalog database, told from the
    * name the catalog keeps each database under. A managed lakehouse reports a schema's internal database for the
    * schema's own name too, so this takes no analysis of either name. False also when the catalog can't tell, as for a
    * name in another catalog, which only [[catalogEntry]] resolves. A statement asks for each database once.
    */
  private[spark] def sameTable(spark: SparkSession, one: TableIdentifier, other: TableIdentifier): Boolean = {
    def database(id: TableIdentifier): Option[String] =
      StatementSnapshots.once((spark, "catalogDatabase", id.catalog, id.database))(catalogDatabase(spark, id))
    spark.sessionState.conf.resolver(one.table, other.table) && database(one).exists(database(other).contains)
  }

  private def tableSql(name: TableIdentifier): String =
    (name.catalog.toSeq ++ name.database.toSeq :+ name.table)
      .map(part => s"`${part.replace("`", "``")}`")
      .mkString(".")

  private[spark] def sameBackingPath(spark: SparkSession, meta: MvMetadata, deltaLog: DeltaLog): Boolean = {
    val hconf = spark.sessionState.newHadoopConf()
    def qualified(path: org.apache.hadoop.fs.Path): java.net.URI =
      path.getFileSystem(hconf).makeQualified(path).toUri.normalize()
    qualified(deltaLog.dataPath) == qualified(new org.apache.hadoop.fs.Path(meta.location))
  }

  /** True when no data remains at the view's location while the session catalog still registers `relation` there,
    * as a DROP leaves it when it stops after deleting the owned storage and before removing the registration.
    */
  private[spark] def registeredOverDeletedStorage(
      spark: SparkSession,
      relation: TableIdentifier,
      meta: MvMetadata
  ): Boolean = {
    val location = new org.apache.hadoop.fs.Path(meta.location)
    !location.getFileSystem(spark.sessionState.newHadoopConf()).exists(location) &&
    registeredAt(spark, relation, location)
  }

  /** True when no data remains at the location of the view `meta` registers as `name`, while the relation at `name` is
    * still its own: its table registered there, or its public view over its backing table, which is registered there or
    * gone. DDL outside OpenIVM can delete the storage and keep both, and a lakehouse's DROP TABLE of the managed backing
    * table takes the storage with it and keeps the public view (#438).
    */
  private[spark] def keptOverDeletedStorage(spark: SparkSession, name: TableIdentifier, meta: MvMetadata): Boolean =
    if (!meta.usesBackingDataTable) registeredOverDeletedStorage(spark, name, meta)
    else {
      val backing  = TableIdentifier(s"${name.table}__ivm_data", name.database, name.catalog)
      val location = new org.apache.hadoop.fs.Path(meta.location)
      def gone: Boolean = !location.getFileSystem(spark.sessionState.newHadoopConf()).exists(location) &&
        !relationExists(spark, tableSql(backing))
      (registeredOverDeletedStorage(spark, backing, meta) || gone) && wraps(spark, name, backing)
    }

  /** Whether the relation at `name` is still the public view OpenIVM's CREATE wrote over the view's backing table. */
  private[spark] def wrapsBackingTable(spark: SparkSession, name: TableIdentifier): Boolean =
    wraps(spark, name, TableIdentifier(s"${name.table}__ivm_data", name.database, name.catalog))

  /** Whether `name` registers a view that reads nothing but `backing`, in the view's own database, as the public view
    * OpenIVM's CREATE writes over its backing table does. Its text is parsed, not analyzed: `backing` can be gone.
    */
  private def wraps(spark: SparkSession, name: TableIdentifier, backing: TableIdentifier): Boolean =
    name.catalog.forall(_.equalsIgnoreCase("spark_catalog")) && Try {
      val resolver = spark.sessionState.conf.resolver
      SessionCatalogLookup.tableMetadata(spark, TableIdentifier(name.table, name.database)).exists { view =>
        def database(qualifier: Seq[String]): Option[String] = {
          // A name without a database resolves in the namespace the view's CREATE recorded.
          val namespace = qualifier match {
            case Seq()   => view.viewCatalogAndNamespace
            case Seq(db) => Seq("spark_catalog", db)
            case parts   => parts
          }
          namespace match {
            case Seq(catalog, db) => catalogDatabase(spark, TableIdentifier(backing.table, Some(db), Some(catalog)))
            case _                => None
          }
        }
        view.tableType == CatalogTableType.VIEW && view.viewText.exists { text =>
          val reads =
            spark.sessionState.sqlParser.parsePlan(text).collectWithSubqueries { case relation: UnresolvedRelation =>
              relation.multipartIdentifier
            }
          reads.nonEmpty && reads.forall { parts =>
            resolver(parts.last, backing.table) &&
            database(parts.init).exists(db => view.identifier.database.exists(resolver(_, db)))
          }
        }
      }
    }.getOrElse(false)

  /** [[registeredOverDeletedStorage]], also when the delete stopped partway and left files without a Delta table. */
  private[spark] def registeredWithoutDeltaTable(
      spark: SparkSession,
      relation: TableIdentifier,
      meta: MvMetadata
  ): Boolean = {
    val location = new org.apache.hadoop.fs.Path(meta.location)
    holdsNoDeltaTable(spark, location) && registeredAt(spark, relation, location)
  }

  /** True when no Delta table is at `location`: it is absent, or it has no `_delta_log` directory or no committed
    * version in it. A `_delta_log` that cannot be read fails instead.
    */
  private[spark] def holdsNoDeltaTable(spark: SparkSession, location: org.apache.hadoop.fs.Path): Boolean = {
    val fs = location.getFileSystem(spark.sessionState.newHadoopConf())
    !fs.exists(location) || !fs.exists(new org.apache.hadoop.fs.Path(location, "_delta_log")) ||
    DeltaLog.forTable(spark, location).update().version < 0L
  }

  private def registeredAt(
      spark: SparkSession,
      relation: TableIdentifier,
      location: org.apache.hadoop.fs.Path
  ): Boolean = {
    val hconf = spark.sessionState.newHadoopConf()
    def qualified(path: org.apache.hadoop.fs.Path): java.net.URI =
      path.getFileSystem(hconf).makeQualified(path).toUri.normalize()
    relation.catalog.forall(_.equalsIgnoreCase("spark_catalog")) &&
    Try {
      SessionCatalogLookup
        .tableMetadata(spark, TableIdentifier(relation.table, relation.database))
        .exists(registered => qualified(new org.apache.hadoop.fs.Path(registered.location)) == qualified(location))
    }.getOrElse(false)
  }

  /** `spark.catalog.tableExists`, except that a relation the session catalog still registers exists even when
    * analyzing it fails. Spark 4.1 answers by analyzing the relation, and Delta refuses a registration whose storage
    * is gone, as a DROP that stopped after deleting it leaves one; Spark 3.5 reports the registration. A name in the
    * session catalog is read through [[SessionCatalogLookup]]: Spark 3.5 looks a one- or two-part name up there
    * directly, which a managed lakehouse refuses for a schema's own name (#430).
    */
  private[spark] def relationExists(spark: SparkSession, sqlName: String): Boolean =
    Try(spark.sessionState.sqlParser.parseMultipartIdentifier(sqlName)).toOption
      .flatMap(SessionCatalogLookup.sessionIdentifier(spark, _)) match {
      case Some(id) => spark.sessionState.catalog.isTempView(id) || SessionCatalogLookup.tableExists(spark, id)
      case None if StatementRelations.registered(spark, Seq(sqlName)).nonEmpty => true
      case None =>
        try resolves(spark, sqlName) || spark.catalog.tableExists(sqlName)
        catch { case _: AnalysisException if sessionRegistered(spark, sqlName) => true }
    }

  // `spark.catalog.tableExists` starts a query for a name it has to analyze. A statement that uses the lookup cache
  // takes the analysis it keeps or makes, and leaves any other answer than "it exists" to Spark.
  private def resolves(spark: SparkSession, sqlName: String): Boolean =
    StatementSnapshots.remembers && Try(StatementRelations.analysis(spark, sqlName)).isSuccess

  private def sessionRegistered(spark: SparkSession, sqlName: String): Boolean =
    Try {
      spark.sessionState.sqlParser.parseMultipartIdentifier(sqlName) match {
        case Seq(catalog, database, table) if catalog.equalsIgnoreCase("spark_catalog") =>
          spark.sessionState.catalog.tableExists(TableIdentifier(table, Some(database)))
        case Seq(database, table) => spark.sessionState.catalog.tableExists(TableIdentifier(table, Some(database)))
        case Seq(table)           => spark.sessionState.catalog.tableExists(TableIdentifier(table))
        case _                    => false
      }
    }.getOrElse(false)

  private[spark] def legacyMatches(spark: SparkSession, name: TableIdentifier, meta: MvMetadata): Option[Boolean] = {
    val target    = tableSql(name)
    val backingId = TableIdentifier(s"${name.table}__ivm_data", name.database, name.catalog)
    val backing   = tableSql(backingId)
    // A relation that analyzes exists, and its plan names the Delta log. Any other answer is found as before.
    val analyzed     = Try(StatementRelations.analysis(spark, target)).toOption
    val publicExists = analyzed.isDefined || relationExists(spark, target)
    if (!publicExists && !(meta.usesBackingDataTable && relationExists(spark, backing))) return None
    // A stopped DROP's registration has nothing to analyze, but it still names this view's location.
    val relation = if (meta.usesBackingDataTable) backingId else name
    if (registeredOverDeletedStorage(spark, relation, meta)) return Some(true)
    val log =
      try
        if (publicExists)
          analyzed.fold(DeltaTableVersion.analyzedDeltaLogOption(spark, target))(DeltaTableVersion.deltaLogFromPlan)
        else DeltaTableVersion.registeredDeltaLogOption(spark, backing)
      catch {
        // So does one whose DROP stopped partway through deleting the storage and left no Delta table there.
        case _: AnalysisException if registeredWithoutDeltaTable(spark, relation, meta) => return Some(true)
        // And a public view whose backing table went with the storage (#438).
        case _: AnalysisException if publicExists && keptOverDeletedStorage(spark, name, meta) => return Some(true)
        // A public view that reads a backing version log cleanup removed resolves nothing; its backing table does.
        case _: AnalysisException if publicExists && meta.usesBackingDataTable =>
          DeltaTableVersion.registeredDeltaLogOption(spark, backing)
      }
    // A table replaced at the registered location still holds this view's name. Each statement then refuses or releases
    // the view by its identity, as for a qualified name; DROP must find it to release it (#547).
    Some(log.exists(deltaLog => sameBackingPath(spark, meta, deltaLog)))
  }

  /** A relation [[legacyMatches]] found to be the Delta table a legacy row names. */
  private final case class LegacyRegistration(
      catalog: String,
      relation: String,
      location: String,
      backingTable: Boolean,
      tableId: Option[String]
  )

  private val heldLegacyRegistrations = new ThreadLocal[scala.collection.mutable.Set[LegacyRegistration]]

  /** Runs `body`, in which [[legacyMatchesHeld]] verifies the relation of each legacy row once.
    *
    * A refresh looks up each upstream view several times while it holds that view's refresh lock: to verify its
    * identity, to check its publication and to bind it to a source. A row stored under a bare name passes
    * [[legacyMatches]] on each of them, which costs a session-catalog lookup and an analysis of the relation, and
    * every metastore read they make is serialized through Spark's Hive client across all concurrent refreshes. A
    * CREATE that is not a replacement does the same for each upstream it reads: to admit it and to record it as a
    * dependency.
    *
    * The caller holds the refresh locks of the views `body` looks up, so no CREATE, DROP or replacement registers
    * another table under their names before `body` returns. Only a match is remembered, for the relation, location
    * and Delta table ID it was found with; the row itself is read again on every lookup. A nested call remembers
    * nothing after it returns, since its locks are released then.
    */
  private[spark] def verifyingLegacyRegistrationsOnce[A](body: => A): A = new LegacyDiscovery().verifyingOnce(body)

  /** The matches a statement's lookups find before it takes its locks, shared by the blocks that make them.
    *
    * A refresh looks its view up before it holds a lock: for lost state, the published name, and the
    * locks to take. Nothing keeps the relation in place between these lookups, or after them; the refresh reads the row
    * and verifies its relation again under its locks and stops when either changed. One verification before the
    * locks therefore tells it as much as two. The blocks run [[legacyMatchesHeld]] as
    * [[verifyingLegacyRegistrationsOnce]] does, and remember nothing for a lookup made outside of them.
    */
  private[spark] final class LegacyDiscovery {
    private val found = scala.collection.mutable.Set.empty[LegacyRegistration]

    def verifyingOnce[A](body: => A): A = {
      val outer = heldLegacyRegistrations.get()
      heldLegacyRegistrations.set(found)
      try body
      finally if (outer == null) heldLegacyRegistrations.remove() else heldLegacyRegistrations.set(outer)
    }
  }

  /** [[legacyMatches]], answered from the match this thread already found inside
    * [[verifyingLegacyRegistrationsOnce]]. Outside of it, and on any other thread, every call verifies the relation.
    */
  private[spark] def legacyMatchesHeld(spark: SparkSession, name: TableIdentifier, meta: MvMetadata): Option[Boolean] =
    Option(heldLegacyRegistrations.get()).fold(legacyMatches(spark, name, meta)) { held =>
      val registration = legacyRegistration(spark, name, meta)
      if (held(registration)) Some(true)
      else {
        val matches = legacyMatches(spark, name, meta)
        if (matches.contains(true)) held += registration
        matches
      }
    }

  // A plan names a relation with its catalog and a statement mostly without: both are one registration.
  private def legacyRegistration(spark: SparkSession, name: TableIdentifier, meta: MvMetadata): LegacyRegistration =
    LegacyRegistration(
      name.catalog.getOrElse(spark.catalog.currentCatalog()),
      tableSql(name.copy(catalog = None)),
      meta.location,
      meta.usesBackingDataTable,
      meta.properties.get(MvMetadata.TargetDeltaTableIdKey)
    )

  /** Those of `names` that the session catalog registers, over one reading of their entries.
    *
    * Inside [[verifyingLegacyRegistrationsOnce]] the reading also verifies each legacy row whose view is stored as a
    * table: an entry that is a Delta table at the row's location, with the Delta table ID the row records, is what
    * [[legacyMatches]] would find by analyzing the name. A public view over a backing table, and a name that does not
    * match, are left to that lookup, which reports what is wrong. A name this does not return may still be registered,
    * as one a managed lakehouse refuses in a direct lookup is.
    */
  private[spark] def registeredTogether(spark: SparkSession, names: Seq[TableIdentifier]): Set[TableIdentifier] = {
    val local = names.distinct.map(name => name -> qualifiedName(spark, name)).filter { case (_, qualified) =>
      qualified.catalog.fold(spark.catalog.currentCatalog() == "spark_catalog")(_.equalsIgnoreCase("spark_catalog"))
    }
    val entries   = DeltaTableVersion.catalogTables(spark, local.map(name => tableSql(name._2.copy(catalog = None))))
    lazy val read = storedReader(spark)
    local.flatMap { case (name, qualified) =>
      entries.get(tableSql(qualified.copy(catalog = None))).map { entry =>
        for {
          held <- Option(heldLegacyRegistrations.get())
          if entry.tableType != CatalogTableType.VIEW && read(qualified).isEmpty
          meta <- read(TableIdentifier(name.table))
          if !meta.usesBackingDataTable
          log <- DeltaTableVersion.registeredLog(spark, entry)
          if sameBackingPath(spark, meta, log)
          id = StatementSnapshots.latest(log).metadata.id
          if meta.properties.get(MvMetadata.TargetDeltaTableIdKey).forall(_ == id)
        } held += legacyRegistration(spark, qualified, meta)
        name
      }
    }.toSet
  }

  // A key proof already has the exact Delta leaf the query reads. For a direct session-catalog table,
  // its qualified entry, backing path and generation establish the legacy registration without reanalyzing its name.
  private def matchesAnalyzedTable(
      spark: SparkSession,
      name: TableIdentifier,
      meta: MvMetadata,
      relation: LogicalRelation
  ): Boolean =
    !meta.usesBackingDataTable && name.catalog
      .getOrElse(spark.catalog.currentCatalog())
      .equalsIgnoreCase("spark_catalog") &&
      relation.catalogTable.exists(t => t.identifier == name && t.tableType != CatalogTableType.VIEW) &&
      StatementRelations.fileIndex(relation).exists { index =>
        meta.properties.get(MvMetadata.TargetDeltaTableIdKey).contains(index.snapshotAtAnalysis.metadata.id) &&
        sameBackingPath(spark, meta, index.deltaLog)
      }

  private def resolveLookup(
      spark: SparkSession,
      name: TableIdentifier,
      read: TableIdentifier => Option[MvMetadata],
      allowUnresolvedLegacy: Boolean,
      analyzed: Option[LogicalRelation] = None
  ): Option[MvMetadata] = {
    val qualified = qualifiedName(spark, name)
    val found = read(qualified).orElse {
      val legacy = TableIdentifier(name.table)
      read(legacy).filter { meta =>
        analyzed.exists(matchesAnalyzedTable(spark, qualified, meta, _)) ||
        legacyMatchesHeld(spark, qualified, meta).getOrElse(allowUnresolvedLegacy && name.database.isEmpty)
      }
    }
    for (meta <- found; registered <- meta.name.catalog; requested <- name.catalog)
      require(spark.sessionState.conf.resolver(registered, requested), "Delta subscription target catalog changed")
    found
  }

  /** The rows of one committed Delta catalog version. A Delta version is immutable, so the rows stay exact for the
    * (table id, version) they were read at; callers revalidate that key against `DeltaLog.update()` on every read.
    */
  private final class CatalogVersion(val tableId: String, val version: Long, rows: Array[Row]) {
    private val byName = rows.reverseIterator.map(row => row.getAs[String]("name") -> row).toMap

    def lookup(name: TableIdentifier): Option[MvMetadata] =
      byName.get(name.database.fold(name.identifier)(db => s"$db.${name.identifier}")).map(decodeCatalogRow)

    def views: Seq[MvMetadata] =
      rows.toSeq
        .sortWith((a, b) =>
          UTF8String.fromString(a.getAs[String]("name")).compareTo(UTF8String.fromString(b.getAs[String]("name"))) < 0
        )
        .map(decodeCatalogRow)
  }

  private val catalogVersions = new java.util.concurrent.ConcurrentHashMap[String, CatalogVersion]()
  private val catalogLoads    = new java.util.concurrent.ConcurrentHashMap[String, Object]()

  private def decodeCatalogRow(row: Row): MvMetadata = {
    import scala.jdk.CollectionConverters._
    MvMetadata(
      name = CatalystSqlParser.parseTableIdentifier(row.getAs[String]("name")),
      querySql = row.getAs[String]("query_sql"),
      refreshType = row.getAs[Int]("refresh_type"),
      refreshTypeName = row.getAs[String]("refresh_type_name"),
      lastVersion = row.getAs[Long]("last_version"),
      sourceTables = row.getSeq[String](row.fieldIndex("source_tables")).toSeq,
      sourceSchemaFingerprint = row.getAs[String]("source_schema_fingerprint"),
      location = row.getAs[String]("location"),
      createdAt = row.getAs[Timestamp]("created_at"),
      properties = row.getJavaMap[String, String](row.fieldIndex("properties")).asScala.toMap
    ).restoreInputCatalog
  }

  private[spark] def mayInitializeDeltaCatalog(spark: SparkSession): Boolean =
    FeatureGate.deltaCatalogEnabled(spark) && committedCatalog(spark).isEmpty

  /** The shared Delta catalog at its latest committed version. Every call lists the Delta log, so a commit by any
    * driver is visible to the next read; only a strict row scan is shared by reads of the same (table id, version).
    * Each scan reads that version's files, never rows another query cached. `None` sends the caller down the backend
    * path, which also creates a missing catalog table.
    */
  private def committedCatalog(spark: SparkSession): Option[CatalogVersion] =
    if (!FeatureGate.deltaCatalogEnabled(spark)) None
    else
      try {
        val path = FeatureGate.catalogPath(spark).stripSuffix("/") + "/mv_metadata"
        val log  = DeltaLog.forTable(spark, new org.apache.hadoop.fs.Path(path))
        def latest(): Option[(String, Long)] = {
          val snapshot = log.update()
          if (snapshot.version < 0L) None else Some(snapshot.metadata.id -> snapshot.version)
        }
        def cached(key: (String, Long)): Option[CatalogVersion] =
          Option(catalogVersions.get(path)).filter(entry => entry.tableId == key._1 && entry.version == key._2)
        latest().flatMap { key =>
          cached(key).orElse {
            catalogLoads.computeIfAbsent(path, _ => new Object).synchronized {
              latest().map { current =>
                cached(current).getOrElse {
                  // A lenient scan can silently omit a view. Never let a later strict reader reuse it.
                  val conf   = spark.sessionState.conf
                  val strict = !conf.ignoreMissingFiles && !conf.ignoreCorruptFiles
                  val rows   = DeltaMvCatalogBackend.committedRows(spark).collect()
                  val entry  = new CatalogVersion(current._1, current._2, rows)
                  if (strict && latest().contains(current)) catalogVersions.put(path, entry)
                  entry
                }
              }
            }
          }
        }
      } catch {
        case scala.util.control.NonFatal(_) => None
      }

  private def storedReader(spark: SparkSession): TableIdentifier => Option[MvMetadata] =
    committedCatalog(spark) match {
      case Some(catalog) => catalog.lookup
      case None =>
        val selected = backend(spark)
        selected.lookup(spark, _)
    }

  def ensureTables(spark: SparkSession): Unit = backend(spark).ensureTables(spark)

  def prepareCreate(spark: SparkSession, name: TableIdentifier): Unit = {
    val viewName = name.database.fold(name.table)(db => s"$db.${name.table}")
    if (FeatureGate.deltaCatalogEnabled(spark))
      OpenIvmStateBarrier.withMutation(spark) {
        StagingCatalog.consumptionLifecycleLock(spark, viewName).synchronized {
          if (backend(spark).lookup(spark, name).isEmpty)
            StagingCatalog.removeConsumedForView(spark, viewName)
          backend(spark).prepareCreate(spark, name)
        }
      }
    else backend(spark).prepareCreate(spark, name)
  }

  /** A CREATE's metadata-shard preparation and reverse-edge publication. */
  final class PreparedCreate private[MvCatalog] (task: java.util.concurrent.Future[Long]) {

    /** Waits for the preparation and returns how long it ran, in milliseconds.
      * The wait ignores interrupts: the work is a bounded local RocksDB open, and
      * returning early would let it recreate state that failure cleanup deletes.
      */
    def await(): Long = {
      var interrupted = false
      try {
        while (true) {
          try return task.get()
          catch {
            case _: InterruptedException                          => interrupted = true
            case failure: java.util.concurrent.ExecutionException => throw failure.getCause
          }
        }
        throw new IllegalStateException("unreachable")
      } finally if (interrupted) Thread.currentThread().interrupt()
    }

    /** Waits after the CREATE already failed, so cleanup never races the preparation. */
    def awaitAfter(failure: Throwable): Unit =
      try await()
      catch { case error: Throwable => if (error ne failure) failure.addSuppressed(error) }
  }

  private lazy val createPreparationPool = java.util.concurrent.Executors.newCachedThreadPool { runnable =>
    val thread = new Thread(runnable, "openivm-create-metadata")
    thread.setDaemon(true)
    thread
  }

  private[spark] def protectsLoad(
      spark: SparkSession,
      name: TableIdentifier,
      sources: Seq[String],
      proof: String
  ): Boolean =
    !FeatureGate.deltaCatalogEnabled(spark) &&
      RocksDbMvCatalogBackend.protectsLoad(spark, name, sources, proof)

  private[spark] def discardPreparation(
      spark: SparkSession,
      name: TableIdentifier,
      sources: Seq[String],
      proof: String
  ): Unit =
    if (!FeatureGate.deltaCatalogEnabled(spark))
      OpenIvmStateBarrier.withMutation(spark) {
        RocksDbMvCatalogBackend.discardPreparation(spark, name, sources, proof)
      }

  /** After publication, the registration's bound cut replaces the load proof `proof` in its edges. */
  private[spark] def expirePreparation(
      spark: SparkSession,
      name: TableIdentifier,
      sources: Seq[String],
      proof: String
  ): Unit =
    if (!FeatureGate.deltaCatalogEnabled(spark))
      OpenIvmStateBarrier.withStoreMutation(spark) {
        RocksDbMvCatalogBackend.expirePreparation(spark, name, sources, proof)
      }

  /** Hold `name`'s lifecycle against a CREATE, replacement, promotion or DROP of that name on another
    * driver that shares the state root, see [[CreateLoadLease.acquireView]]. The Delta catalog keeps no
    * reverse index.
    */
  private[spark] def holdLifecycle(spark: SparkSession, name: TableIdentifier): Option[CreateLoadLease.Lease] =
    if (FeatureGate.deltaCatalogEnabled(spark)) None else Some(CreateLoadLease.acquireView(spark, name.table))

  private[spark] def withLifecycle[A](spark: SparkSession, name: TableIdentifier)(body: => A): A = {
    val lease = holdLifecycle(spark, name)
    try body
    finally lease.foreach(_.release())
  }

  private[spark] def discardRetainedCreate(spark: SparkSession, name: TableIdentifier): Boolean =
    RocksDbMvCatalogBackend.discardRetainedCreate(spark, name)

  /** Publish load edge `edge` for the registered view `name` on `sources`, as a CREATE's preparation does. */
  private[spark] def protectLoad(spark: SparkSession, name: TableIdentifier, sources: Seq[String], edge: String): Unit =
    if (!FeatureGate.deltaCatalogEnabled(spark))
      OpenIvmStateBarrier.withMutation(spark) {
        RocksDbMvCatalogBackend.publishDependencies(spark, name, sources, edge)
      }

  /** Starts [[prepareCreate]] plus early publication of the reverse-dependency
    * entries. Intercept readers need their edges before CTAS so pruning protects
    * a running or interrupted initial load. Other loads can overlap the shard fsyncs with
    * CTAS. Callers must [[PreparedCreate.await]] before publication or
    * cleanup, and must not hold the state barrier while waiting.
    */
  def prepareCreateAsync(spark: SparkSession, name: TableIdentifier, sources: Seq[String]): PreparedCreate =
    prepareCreateAsync(spark, name, sources, "")

  private[spark] def prepareCreateAsync(
      spark: SparkSession,
      name: TableIdentifier,
      sources: Seq[String],
      proof: String
  ): PreparedCreate = {
    def prepare(): Long = {
      val started = System.nanoTime()
      OpenIvmStateBarrier.withStoreMutation(spark) {
        prepareCreate(spark, name)
        backend(spark).publishDependencies(spark, name, sources, proof)
      }
      (System.nanoTime() - started) / 1000000L
    }
    // The Delta catalog prepares under a consumption lock the CREATE may hold.
    if (FeatureGate.deltaCatalogEnabled(spark)) {
      val task = new java.util.concurrent.FutureTask[Long](() => prepare())
      task.run()
      new PreparedCreate(task)
    } else {
      val task = new java.util.concurrent.FutureTask[Long](() => {
        val active = SparkSession.getActiveSession
        SparkSession.setActiveSession(spark)
        try prepare()
        finally active.fold(SparkSession.clearActiveSession())(SparkSession.setActiveSession)
      })
      createPreparationPool.execute(task)
      new PreparedCreate(task)
    }
  }

  def upsert(spark: SparkSession, meta: MvMetadata): Unit = {
    def update(): Unit = {
      val stored =
        if (!meta.properties.contains(DeltaSourcePolicy.Property)) meta
        else {
          val key = MvMetadata.InputCatalogKey
          meta.copy(properties = (meta.properties - key) ++ meta.name.catalog.map(key -> _))
        }
      backend(spark).upsert(spark, stored)
    }
    if (FeatureGate.deltaCatalogEnabled(spark)) OpenIvmStateBarrier.withMutation(spark)(update())
    else OpenIvmStateBarrier.withStoreMutation(spark)(update())
  }

  def lookup(spark: SparkSession, name: TableIdentifier): Option[MvMetadata] =
    resolveLookup(spark, name, storedReader(spark), allowUnresolvedLegacy = true)

  private[spark] def lookupForRelation(spark: SparkSession, name: TableIdentifier): Option[MvMetadata] =
    resolveLookup(spark, name, storedReader(spark), allowUnresolvedLegacy = false)

  private[spark] def lookupStored(spark: SparkSession, name: TableIdentifier): Option[MvMetadata] =
    storedReader(spark)(name)

  /** Another view's metadata, read without taking or keeping its state store (see [[MvCatalogBackend]]). */
  private[spark] def lookupPublished(
      spark: SparkSession,
      name: TableIdentifier,
      analyzed: Option[LogicalRelation] = None
  ): Option[MvMetadata] = {
    val selected = backend(spark)
    resolveLookup(spark, name, selected.lookupPublished(spark, _), allowUnresolvedLegacy = false, analyzed = analyzed)
  }

  /** [[lookupPublished]] by the name a reader's plan gives a view (see [[lookupRelation]]). Nothing here takes or keeps
    * a view's state.
    */
  private[spark] def lookupPublishedRelation(
      spark: SparkSession,
      name: TableIdentifier,
      published: => Seq[MvMetadata],
      analyzed: Option[LogicalRelation] = None
  ): Option[MvMetadata] =
    lookupRelation(spark, name, id => lookupPublished(spark, id, analyzed), published)

  /** [[lookup]] by the name a reader's plan or recorded lineage gives a view (see [[lookupRelation]]). */
  private[spark] def lookupRelation(spark: SparkSession, name: TableIdentifier): Option[MvMetadata] =
    lookupRelation(spark, name, lookup(spark, _), listReadOnly(spark))

  /** `read` by the name a reader's plan, or the lineage recorded from one, gives a view. A managed lakehouse reports a
    * view's relation under its internal database while the view's row keeps the schema it was published in (see
    * [[catalogEntry]]), so on a miss this reads the one view of that name published under another database whose
    * relation is the same entry. `published` lists the published rows.
    */
  private[spark] def lookupRelation(
      spark: SparkSession,
      name: TableIdentifier,
      read: TableIdentifier => Option[MvMetadata],
      published: => Seq[MvMetadata]
  ): Option[MvMetadata] =
    read(name).orElse {
      val qualified = qualifiedName(spark, name)
      val resolver  = spark.sessionState.conf.resolver
      val others = published.filter { meta =>
        meta.name.database.nonEmpty && resolver(meta.name.table, qualified.table) &&
        !meta.name.database.zip(qualified.database).exists { case (a, b) => resolver(a, b) }
      }
      others.filter(meta => sameTable(spark, qualifiedName(spark, meta.name), qualified)) match {
        case Seq(only)           => read(only.name)
        case _ if others.isEmpty => None
        case _ =>
          catalogEntry(spark, tableSql(qualified)).flatMap { entry =>
            others.filter(meta => catalogEntry(spark, tableSql(meta.name)).contains(entry)) match {
              case Seq(only) => read(only.name)
              case _         => None
            }
          }
      }
    }

  def lookupReadOnly(spark: SparkSession, name: TableIdentifier): Option[MvMetadata] = {
    val selected = backend(spark)
    resolveLookup(spark, name, selected.lookupReadOnly(spark, _), allowUnresolvedLegacy = false)
  }

  /** The row stored under exactly `name`, read as [[lookupPublished]] reads it, whatever relation the name is now. */
  private[spark] def lookupStoredPublished(spark: SparkSession, name: TableIdentifier): Option[MvMetadata] =
    backend(spark).lookupPublished(spark, name)

  def list(spark: SparkSession): Seq[MvMetadata] =
    committedCatalog(spark).fold(backend(spark).list(spark))(_.views)

  /** [[list]] that creates nothing, so a statement can read it before it refuses without initializing the catalog. */
  def listReadOnly(spark: SparkSession): Seq[MvMetadata] =
    committedCatalog(spark).fold(backend(spark).listReadOnly(spark))(_.views)

  /** Whether no registration matches, proven from every one of them: an unreadable registration fails. */
  private[spark] def noneRegistered(spark: SparkSession)(matches: MvMetadata => Boolean): Boolean =
    if (FeatureGate.deltaCatalogEnabled(spark)) DeltaMvCatalogBackend.noneRegistered(spark, matches)
    else RocksDbMvCatalogBackend.noneRegistered(spark, matches)

  def viewsForSource(spark: SparkSession, table: String): Seq[MvMetadata] =
    OpenIvmStateBarrier.withMutation(spark, writer = false) { backend(spark).viewsForSource(spark, table) }

  def advance(spark: SparkSession, name: TableIdentifier, newVersion: Long): Unit =
    backend(spark).advance(spark, lookup(spark, name).map(_.name).getOrElse(name), newVersion)

  /** The persisted identity owns both the target version and the intercept receipts, even on a policy change. */
  private[spark] def finalizeIntercept(
      spark: SparkSession,
      storedName: TableIdentifier,
      newVersion: Long,
      replacement: Option[MvMetadata],
      batches: Seq[ChangeBatch]
  ): Unit = OpenIvmStateBarrier.withStoreMutation(spark) {
    require(backend(spark) == RocksDbMvCatalogBackend, "Intercept receipt batching requires the RocksDB catalog")
    val paths = InterceptChangePropagation.consumedPaths(batches)
    replacement match {
      case Some(updated) =>
        require(updated.name == storedName, "Cannot move intercept receipts to another materialized view")
        RocksDbMvCatalogBackend.upsertWithConsumed(spark, updated.copy(lastVersion = newVersion), paths)
      case None => RocksDbMvCatalogBackend.advanceWithConsumed(spark, storedName, newVersion, paths)
    }
  }

  private[spark] def advanceWithInterceptWitness(
      spark: SparkSession,
      name: TableIdentifier,
      newVersion: Long,
      token: String
  ): Unit =
    DeltaMvCatalogBackend.advanceWithInterceptWitness(spark, name, newVersion, token)

  def advanceWithCdfWatermarks(
      spark: SparkSession,
      name: TableIdentifier,
      newVersion: Long,
      watermarks: Map[String, Long]
  ): Unit =
    backend(spark).advanceWithCdfWatermarks(
      spark,
      lookup(spark, name).map(_.name).getOrElse(name),
      newVersion,
      watermarks,
      Map.empty
    )

  /** Advances the catalog row stored under `storedName`, which must come from a catalog read. `properties` are set in
    * the same commit, whether or not the version advances.
    */
  private[spark] def advanceStoredWithCdfWatermarks(
      spark: SparkSession,
      storedName: TableIdentifier,
      newVersion: Long,
      watermarks: Map[String, Long],
      properties: Map[String, String] = Map.empty
  ): Unit = backend(spark).advanceWithCdfWatermarks(spark, storedName, newVersion, watermarks, properties)

  /** One RocksDB commit for a CDF refresh's finalize: [[advanceStoredWithCdfWatermarks]]
    * plus `CdfWatermarkCatalog.putAll(spark, consumedViewName, consumed)`, when both
    * live in the view's existing shard. Each separate commit pays a WAL fsync, and
    * one batch is also atomic. Returns false, having written nothing, when the
    * stores differ; the caller then performs the two writes separately.
    */
  private[spark] def advanceStoredWithCdfWatermarksAndConsumed(
      spark: SparkSession,
      storedName: TableIdentifier,
      consumedViewName: String,
      newVersion: Long,
      watermarks: Map[String, Long],
      consumed: Map[String, Long],
      properties: Map[String, String] = Map.empty
  ): Boolean =
    backend(spark) match {
      case RocksDbMvCatalogBackend if CdfWatermarkBackend.forSession(spark) == RocksDbCdfWatermarkBackend =>
        RocksDbMvCatalogBackend.advanceWithCdfWatermarksAndConsumed(
          spark,
          storedName,
          consumedViewName,
          newVersion,
          watermarks,
          consumed,
          properties
        )
      case _ => false
    }

  def updateProperties(
      spark: SparkSession,
      name: TableIdentifier,
      properties: Map[String, String]
  ): Unit = backend(spark).updateProperties(spark, lookup(spark, name).map(_.name).getOrElse(name), properties)

  def remove(spark: SparkSession, name: TableIdentifier): Unit =
    OpenIvmStateBarrier.withMutation(spark) {
      removeUnderBarrier(spark, lookup(spark, name).map(_.name).getOrElse(name))
    }

  private[spark] def removeStored(spark: SparkSession, name: TableIdentifier): Unit =
    OpenIvmStateBarrier.withMutation(spark) { removeUnderBarrier(spark, name) }

  private def removeUnderBarrier(spark: SparkSession, name: TableIdentifier): Unit = {
    if (FeatureGate.deltaCatalogEnabled(spark)) {
      val viewName = name.database.fold(name.table)(db => s"$db.${name.table}")
      StagingCatalog.consumptionLifecycleLock(spark, viewName).synchronized {
        backend(spark).remove(spark, name)
        StagingCatalog.removeConsumedForView(spark, viewName)
      }
    } else backend(spark).remove(spark, name)
  }

  def schemaFingerprint(
      sources: Map[String, StructType],
      mvIdentityBySource: Map[String, String] = Map.empty,
      readColumns: Map[String, Set[String]] = Map.empty
  ): String = RocksDbMvCatalogBackend.schemaFingerprint(sources, mvIdentityBySource, readColumns)

  def schemaFingerprintMatches(
      stored: String,
      sources: Map[String, StructType],
      mvIdentityBySource: Map[String, String] = Map.empty,
      readColumns: Map[String, Set[String]] = Map.empty,
      earlier: => Map[String, Seq[StructType]] = Map.empty,
      recordedRead: Map[String, Set[String]] = Map.empty
  ): Boolean =
    RocksDbMvCatalogBackend.schemaFingerprintMatches(
      stored,
      sources,
      mvIdentityBySource,
      readColumns,
      earlier,
      recordedRead
    )

  /** Whether two schemas of a source fingerprint alike: they differ at most in comments and defaults. */
  def sameSchemaStructure(left: StructType, right: StructType): Boolean =
    RocksDbMvCatalogBackend.schemaStructure(left) == RocksDbMvCatalogBackend.schemaStructure(right)

  /** [[sameSchemaStructure]] of only the columns named in `read`, or of all of them when it is unknown. */
  def sameReadStructure(left: StructType, right: StructType, read: Option[Set[String]]): Boolean =
    sameSchemaStructure(SourceColumns.readOnly(left, read), SourceColumns.readOnly(right, read))

  /** Records `to` as `name`'s fingerprint, with `properties`, if it still is `from`. The compile cache moves with it. */
  private[spark] def replaceSchemaFingerprint(
      spark: SparkSession,
      name: TableIdentifier,
      from: String,
      to: String,
      properties: Map[String, String] = Map.empty
  ): Unit =
    if (from != to || properties.nonEmpty)
      OpenIvmStateBarrier.withMutation(spark)(
        backend(spark).replaceSchemaFingerprint(spark, name, from, to, properties)
      )

  def mvIdentity(meta: MvMetadata): String = RocksDbMvCatalogBackend.mvIdentity(meta)
}
