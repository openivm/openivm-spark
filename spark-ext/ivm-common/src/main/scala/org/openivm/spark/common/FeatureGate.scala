package org.openivm.spark.common

import org.apache.spark.SparkConf
import org.apache.spark.network.util.JavaUtils
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.openivm.SparkSessionAccess

/**
 * Master feature gate for the openivm-spark extension.
 *
 * All extension behaviour (the new `CREATE / REFRESH / DROP MATERIALIZED VIEW`
 * statements, DML interception, MV catalog, refresh assemblers) is conditional
 * on this flag. Default: `false` — the jar is opt-in even when installed.
 *
 * Activated by setting `spark.openivm.enabled=true` in the SparkConf before
 * the session is created, or via `--conf spark.openivm.enabled=true` on
 * spark-shell / spark-submit.
 */
object FeatureGate {

  val EnabledKey: String = "spark.openivm.enabled"

  /** Optional override for the base directory under which openivm places its
    * local RocksDB stores (``<base>/_openivm/…/rocksdb`` — the index, per-MV,
    * per-table, refresh-profile, refresh-sql-log and CDF-watermark DBs).
    *
    * Defaults (unset) to `spark.sql.warehouse.dir`, preserving the historical
    * layout for local / HDFS deployments where the warehouse is already a local
    * or file: path. Only RocksDB paths honor this; the Delta state (MV tables,
    * DML staging, view-deltas) always uses `spark.sql.warehouse.dir` so it lands
    * in durable object storage.
    *
    * Managed cloud Spark (e.g. Microsoft Fabric) sets `spark.sql.warehouse.dir`
    * to a remote object-store URI (`abfss://…`), which RocksDB cannot use —
    * `RocksDBCodec.requireLocalPath` rejects any non-`file:` scheme. Unset there,
    * it defaults to `/tmp/openivm-state` (see [[LakehouseRoots.localStatePath]]);
    * pair it with [[StateSyncUriKey]] to mirror that local state into OneLake for
    * durability across the ephemeral Fabric Spark session.
    */
  val StatePathKey: String = "spark.openivm.statePath"

  /** Optional OneLake (or any Hadoop FS) URI that the local RocksDB state tree
    * under ``<statePath>/_openivm`` is mirrored to for durability.
    *
    * Fabric Livy sessions have NO ``/lakehouse/default`` FUSE mount and ephemeral
    * local disk, but the default Hadoop FS IS OneLake (``abfss://…``). When set,
    * openivm restores the local RocksDB tree from this URI on first open and
    * publishes snapshots after MV CREATE, REFRESH and DROP commands,
    * so IVM state survives Fabric session recycling. Unset, an application whose
    * first view or streaming table is in a lakehouse mirrors to that lakehouse's
    * `Files/_openivm-state-sync` (see [[LakehouseRoots]]); otherwise there is no
    * sync and the local-only behavior is unchanged.
    */
  val StateSyncUriKey: String        = "spark.openivm.stateSync.uri"
  val GuardedStateSyncUriKey: String = "spark.openivm.stateSync.guarded.uri"

  /** Use V3 from the first publication. Roots that outgrow V2 always use V3. A root that already uses V3 keeps it,
    * unless an application starts with this set to `false`: it then publishes V2 again while the root holds no
    * V3-only state (see [[StateSyncIncrementalOneWayKey]]) and fits V2, so a build without V3 can read it.
    */
  val StateSyncIncrementalEnabledKey: String = "spark.openivm.stateSync.incremental.enabled"

  /** The operator's commitment to V3 (default `false`). Once a V3 generation is committed, new retained-input
    * segments use the `retained_blocks` column family, which only V3 publishes and only a build with V3 reads. Until
    * then they keep the layout every build reads, so the root can go back to V2. An application that starts with
    * [[StateSyncIncrementalEnabledKey]] set to `false` keeps that layout even when this is set.
    */
  val StateSyncIncrementalOneWayKey: String = "spark.openivm.stateSync.incremental.oneWay.enabled"

  /** Reuse what the V3 generation a root descends from holds (default `true`): carry stores unchanged since, keep
    * table files that are the same files on disk, and keep that generation's objects without a status call or a
    * read-back. Store reuse needs single-process RocksDB. With `false`, every store is captured and every object is
    * checked.
    */
  val StateSyncConfirmedReuseEnabledKey: String = "spark.openivm.stateSync.confirmedReuse.enabled"

  /** Delete the V3 objects that no retained generation references. Each publication writes new objects into a
    * namespace of its own and reuses only objects of the generation it descends from, so a delete that lands late, as
    * from a writer that stalled after it confirmed its lease, never removes an object that a later generation
    * references. Unset, deletion follows the writer lease: on while it fences the root's writers, off without one
    * ([[StateSyncWriterLeaseEnabledKey]] `false`), since nothing then fences a delete. `true` deletes without a lease
    * too, which is safe only while one application at a time writes the root. With `false`, objects stay, and only
    * stale staged uploads, which no generation references, are deleted.
    */
  val StateSyncObjectDeletionEnabledKey: String = "spark.openivm.stateSync.incremental.objectDeletion.enabled"

  /** Mutation-covered acknowledgment for synchronous state snapshots (default `true`). A request that a committed
    * generation of this application already covers is acknowledged with it, without a new capture or upload. Set
    * `false` to publish a fresh generation for every synchronous request batch.
    */
  val StateSyncCheckpointEnabledKey: String = "spark.openivm.stateSync.checkpoint.enabled"

  /** Return from MV commands before remote backup completes (default true).
    * Local commits remain synchronous; driver loss can restore an older remote generation.
    */
  val StateSyncAsyncEnabledKey: String           = "spark.openivm.stateSync.async.enabled"
  val StateSyncCheckpointReuseEnabledKey: String = "spark.openivm.stateSync.checkpointReuse.enabled"

  /** Publish a closed store's last capture again, without opening the store, while its files stay exactly as that
    * capture left them (default true). See STATE_SYNCHRONIZATION.md.
    */
  val StateSyncClosedStoreCopyEnabledKey: String = "spark.openivm.stateSync.closedStoreCopy.enabled"

  /** Consecutive failed asynchronous backup passes before the retry loop parks. Parked requests
    * stay pending: the next asynchronous request or the session-end drain publishes them.
    */
  val StateSyncAsyncRetryMaxAttemptsKey: String  = "spark.openivm.stateSync.async.retry.maxAttempts"
  val StateSyncAsyncRetryMaxAttemptsDefault: Int = 8

  /** Delay before the first retry of a failed asynchronous pass; it doubles up to the maximum. */
  val StateSyncAsyncRetryBackoffKey: String        = "spark.openivm.stateSync.async.retry.backoff"
  val StateSyncAsyncRetryBackoffDefault: String    = "1s"
  val StateSyncAsyncRetryMaxBackoffKey: String     = "spark.openivm.stateSync.async.retry.maxBackoff"
  val StateSyncAsyncRetryMaxBackoffDefault: String = "30s"

  /** How long application end and JVM shutdown wait for pending asynchronous publications,
    * retrying failed passes, before RocksDB closes.
    */
  val StateSyncDrainTimeoutKey: String     = "spark.openivm.stateSync.drainTimeout"
  val StateSyncDrainTimeoutDefault: String = "120s"

  /** How long a local root must go without a command before a publication captures the refresh evidence that covered
    * synchronous commands left unpublished; a negative value leaves it to the next publication or the application's end.
    */
  val StateSyncEvidenceTailDelayKey: String     = "spark.openivm.stateSync.evidenceTailDelay"
  val StateSyncEvidenceTailDelayDefault: String = "5s"

  /** Number of newest published state-sync snapshot generations kept under [[StateSyncUriKey]];
    * older generations are deleted after each publish. Restore only reads the newest one. Minimum 2.
    */
  val StateSyncRetainGenerationsKey: String  = "spark.openivm.stateSync.retainGenerations"
  val StateSyncRetainGenerationsDefault: Int = 10

  /** Whether an application must hold the writer lease of its [[StateSyncUriKey]] root before it changes or
    * publishes OpenIVM state (default `true`), so two applications never overwrite each other's views. Turn it off
    * only where nothing can take the lease atomically and one application at most ever writes the root.
    */
  val StateSyncWriterLeaseEnabledKey: String = "spark.openivm.stateSync.writerLease.enabled"

  /** How long a writer lease stays valid without renewal (default `120s`, at least `1s`, read at startup). The
    * holder renews it every quarter of this; another application takes over a lost driver's lease a quarter after
    * it expires.
    */
  val StateSyncWriterLeaseTtlKey: String     = "spark.openivm.stateSync.writerLease.ttl"
  val StateSyncWriterLeaseTtlDefault: String = "120s"

  /** How long a command waits for the writer lease of another application that stopped renewing it, as a lost
    * driver's does, before it is refused (default one and a half times this application's TTL; `0` refuses at once).
    * Such a lease expires a TTL and a quarter after its last renewal, and the command then takes it over. A holder that
    * renews its lease while the command waits is running, and the command is refused then. Read per session.
    */
  val StateSyncWriterLeaseWaitKey: String = "spark.openivm.stateSync.writerLease.wait"

  /** Whether OpenIVM deletes staging, view-delta and trigger locations that no durable state
    * references any more (default `true`).
    */
  val GcEnabledKey: String = "spark.openivm.gc.enabled"

  /** Minimum age of an unreferenced staging, view-delta or trigger location before the orphan
    * sweep deletes it; it must exceed the longest write that stages data before recording it.
    */
  val GcOrphanGracePeriodKey: String     = "spark.openivm.gc.orphanGracePeriod"
  val GcOrphanGracePeriodDefault: String = "24h"

  /** Minimum interval between orphan sweeps of one driver. */
  val GcOrphanSweepIntervalKey: String     = "spark.openivm.gc.orphanSweepInterval"
  val GcOrphanSweepIntervalDefault: String = "6h"

  /** Age after which mirrored span objects under [[OneLakeTelemetryDirKey]] are deleted. */
  val TelemetryOneLakeRetentionKey: String     = "spark.openivm.telemetry.oneLakeDir.retention"
  val TelemetryOneLakeRetentionDefault: String = "7d"

  /** Hadoop filesystem root for archived native streaming checkpoints.
    *
    * Managed Spark environments should point this at durable file storage outside
    * the managed table namespace, for example a OneLake
    * ``Files/_openivm-archive`` directory. Unset, an application with a home
    * lakehouse (see [[LakehouseRoots]]) uses that lakehouse's ``Files/_openivm-archive``.
    */
  val StreamingCheckpointArchiveUriKey: String =
    "spark.openivm.streaming.checkpointArchive.uri"

  val StreamingLifecycleAdmissionTimeoutKey: String =
    "spark.openivm.streaming.lifecycleAdmissionTimeout"
  val StreamingStatePartitionsKey: String =
    "spark.openivm.streaming.statePartitions"
  val StreamingRepairExpiredCommittedBatchReplayKey: String =
    "spark.openivm.streaming.repairExpiredCommittedBatchReplay"

  /** Operator attestation, default `false`: each streaming table that a release before range proofs or dependency
    * witnesses wrote comes from one copy, and its readers register again. Resume then adopts its latest sink epoch
    * once, after checking everything it can, and records a sink receipt so later resumes prove it without this
    * setting. Registration adopts a missing dependency witness the same way.
    */
  val StreamingAdoptLegacyCheckpointsKey: String =
    "spark.openivm.streaming.resume.adoptLegacyCheckpoints"
  val StreamingStopTimeoutKey: String                   = "spark.openivm.streaming.stopTimeout"
  val StreamingFirstProgressTimeoutKey: String          = "spark.openivm.streaming.firstProgressTimeout"
  val StreamingCatalogRetryTimeoutKey: String           = "spark.openivm.streaming.catalogRetryTimeout"
  val StreamingLifecycleAdmissionTimeoutDefault: String = "60s"
  val StreamingStopTimeoutDefault: String               = "60s"
  val StreamingFirstProgressTimeoutDefault: String      = "5m"
  val StreamingCatalogRetryTimeoutDefault: String       = "5m"

  /** Optional campaign-scoped Hadoop filesystem URI for completed execution
    * span objects. Unset preserves the historical log-only behavior.
    */
  val TelemetryUriKey: String = "spark.openivm.telemetry.uri"

  /** Optional Hadoop-filesystem directory into which each completed
    * `OPENIVM_EXECUTION_SPAN` line is also mirrored, one object per span. It
    * exists for managed Fabric Spark, whose driver log4j is only reachable
    * through a browser-authenticated Spark UI: the benchmark harness cannot
    * scrape the driver log there, so without this mirror the classification
    * spans never reach dbt-server. Unset, an application with a home lakehouse
    * (see [[LakehouseRoots]]) mirrors to its ``Files/_openivm-telemetry``; otherwise
    * the historical log-only behavior is preserved. When a directory applies, a
    * failed write is fatal (never a silent gap).
    */
  val OneLakeTelemetryDirKey: String = "spark.openivm.telemetry.oneLakeDir"

  /** Nonsecret campaign identity required when [[TelemetryUriKey]] is set. */
  val TelemetryCampaignIdKey: String = "spark.openivm.telemetry.campaignId"

  /** Nonsecret request correlation identity used when no request-scoped local
    * property is present.
    */
  val TelemetryCorrelationIdKey: String = "spark.openivm.telemetry.correlationId"

  /** Campaign phase required when [[TelemetryUriKey]] is set. */
  val TelemetryPhaseKey: String = "spark.openivm.telemetry.phase"

  /** Authoritative MV catalog backend. `rocksdb` preserves the local
    * compatibility layout; `delta` stores shared metadata in a Delta table and
    * is the production setting for multi-driver/object-store deployments.
    */
  val CatalogBackendKey: String = "spark.openivm.catalog.backend"

  /** Root URI for Delta-backed OpenIVM catalog tables. */
  val CatalogPathKey: String = "spark.openivm.catalog.path"

  /** Delta table performance knobs for MV backing data tables.
    *
    * `DeltaEnableDeletionVectorsKey` enables Delta deletion vectors so MERGE
    * `WHEN MATCHED DELETE` can mark removed rows in a soft-delete bitmap instead
    * of rewriting whole Parquet files. `DeltaOptimizeWriteKey` enables optimized
    * writes to reduce small-file fragmentation during refresh appends and MERGEs.
    * `DeltaAutoCompactKey` enables Delta's post-write auto-compaction.
    *
    * `DeletionVectors` and `AutoCompact` default ON. `OptimizeWrite` defaults
    * OFF because the AQE shuffle it introduces before every Delta write is a
    * net-negative for the small per-refresh INSERTs an incremental MV emits
    * (avg 1.4 s per stmt on TPC-DI SF3, with batch sizes of tens to thousands
    * of rows). The shuffle helps when batch sizes are large enough to benefit
    * from file-coalescing — flip it ON via `spark.openivm.delta.optimizeWrite=true`
    * for workloads with large per-refresh row counts.
    *
    * The test build (`spark-ext/project/Settings.scala`) overrides selected
    * knobs OFF where the extra per-fork IO is not needed.
    */
  val DeltaEnableDeletionVectorsKey: String = "spark.openivm.delta.enableDeletionVectors"
  val DeltaOptimizeWriteKey: String         = "spark.openivm.delta.optimizeWrite"
  val DeltaAutoCompactKey: String           = "spark.openivm.delta.autoCompact"

  /** Turns Fabric's extended statistics off on each new view's table, where Delta accepts the properties (see
    * [[extendedStatsStampable]]): Fabric collects them with extra jobs on every write and, while
    * [[StatsInjectProperty]] is true, gives them to the optimizer, where the deletion vectors most refreshes write
    * leave them stale, so Spark can broadcast a large view. A table's properties override Fabric's session settings,
    * so the view's own properties decide. On by default; false leaves both properties to Fabric. Read per statement.
    */
  val DeltaExtendedStatsKey: String = "spark.openivm.delta.disableExtendedStats"

  /** Also turns them off, once, on each view created before [[DeltaExtendedStatsKey]], after its next REFRESH or
    * CREATE IF NOT EXISTS. Off by default: a release that does not count the properties as read-neutral refuses that
    * commit on a refresh of a STRICT view, so turn it on once no deployment rolls back to such a release. Read per
    * statement.
    */
  val DeltaExtendedStatsExistingKey: String = "spark.openivm.delta.disableExtendedStats.existingViews"

  /** Fabric's table property that gives the optimizer the extended statistics collected as the table is written. */
  val StatsInjectProperty: String = "delta.stats.extended.inject"

  /** Fabric's table property that collects extended statistics as the table is written. */
  val StatsCollectProperty: String = "delta.stats.extended.collect"

  /** The properties [[DeltaExtendedStatsKey]] sets to false. */
  val ExtendedStatsProperties: Seq[String] = Seq(StatsCollectProperty, StatsInjectProperty)

  /** Fuse `view_delta_ctas` + `insert_into` for SIMPLE_PROJECTION MVs.
    *
    * The per-refresh scratch Delta table that openivm emits as stmt[0] is
    * consumed by stmt[1] (the INSERT INTO mv_data) and, optionally, stmt[2]
    * (the value-equality delete MERGE).
    *
    * Writing the scratch to a Delta path then re-reading it costs ~2.8 s on
    * average for the TPC-DI gold layer; fusing — running stmt[0]'s SELECT
    * as a cached global-temp view and rewriting subsequent path refs to read
    * from the cache — saves most of that wall-clock per refresh. If an
    * intercept-mode downstream MV exists, the same cached view is recorded as
    * the cascade input and pruned after downstream consumption.
    *
    * CDF mode always uses this path because downstream MVs consume the backing
    * table's change feed rather than the scratch artifact. Intercept mode keeps
    * it opt-in because cached cascade state cannot cross Spark sessions.
    */
  val FuseScratchEnabledKey: String             = "spark.openivm.fuseScratch.enabled"
  val FuseScratchCascadeCacheEnabledKey: String = "spark.openivm.fuseScratch.cascadeCache.enabled"

  /** Capture per-step refresh + create profile rows into the RocksDB
    * `refresh_profile` column family ([[RefreshProfileCatalog]]).
    *
    * Default OFF — production paths pay zero overhead. The ivm-bench
    * spark-openivm container flips this ON via `spark-defaults.conf.tmpl`
    * parameterized off `OPENIVM_PROFILE_REFRESH=1` so benchmark runs always
    * collect telemetry while normal users get the silent-fast-path default.
    *
    * Read via `SHOW OPENIVM REFRESH PROFILE` (mirrors DuckDB-OpenIVM's
    * `SELECT * FROM openivm_refresh_profile`). Its `refresh_evidence` rows are
    * also recorded under [[QueryLogEnabledKey]] alone.
    */
  val ProfileRefreshKey: String = "spark.openivm.profile.refresh"

  /** Cache raw openivm compile/classification results per verified compiler
    * generation, complete request identity, MV schema and structural facts.
    * Default OFF while the compile cache is validated; when enabled, REFRESH still rewrites
    * the cached shape-stable SQL every time so per-refresh snapshot temp views
    * are recreated on each execution.
    */
  val CompileClassificationCacheEnabledKey: String = "spark.openivm.compile.classificationCache.enabled"

  /** Capture the existing CREATE / REFRESH MATERIALIZED VIEW SQL logger's
    * statements and related diagnostics in [[RefreshSqlLogCatalog]]. This is
    * not universal interception of Spark SQL or DataFrame operations.
    *
    * Default OFF — production paths pay only a microsecond-per-statement
    * inline cost when the gate is OFF (a NoOp recorder is returned).
    *
    * The ivm-bench spark-openivm container flips this ON via
    * `spark-defaults.conf.tmpl` parameterised off `OPENIVM_QUERY_LOG=1` so
    * benchmark runs always collect the full per-MV SQL trace while normal
    * users get the silent-fast-path default.
    *
    * Read via `SHOW OPENIVM QUERY LOG`, or use [[QueryLogExport]] for bounded,
    * request-scoped export without a global flush barrier. Neither requires
    * refresh profiling. The catalog row's `refresh_id`
    * matches the corresponding `RefreshProfileCatalog` row so the two are
    * joinable. Each CREATE and REFRESH also records its `refresh_evidence`
    * row in `RefreshProfileCatalog`, as profiling does, and no other profile step.
    */
  val QueryLogEnabledKey: String = "spark.openivm.queryLog.enabled"

  /** How long the query log keeps a statement. It lives in the synchronized state root, so every publication and
    * restore carries it: rows older than this go at most hourly, on a later write. Zero or negative disables age expiry.
    */
  val QueryLogRetentionKey: String     = "spark.openivm.queryLog.retention"
  val QueryLogRetentionDefault: String = "7d"

  /** How long the refresh profile keeps a row, including the `refresh_evidence` rows that [[QueryLogEnabledKey]] also
    * records. It lives in the synchronized state root, so every publication and restore carries it: rows older than
    * this go at most hourly, on a later write, except each view's newest refresh evidence. Zero or negative disables
    * age expiry.
    */
  val ProfileRetentionKey: String     = "spark.openivm.profile.retention"
  val ProfileRetentionDefault: String = "7d"

  /** Optional per-catalog budget for durable diagnostic history, checked alongside age retention. */
  val DiagnosticHistoryMaxBytesKey: String = "spark.openivm.diagnostics.historyMaxBytes"

  /** Register and update Spark-native OpenIVM Dropwizard metrics.
    * Default ON so benchmark containers only need to add the SparkPlugin and
    * Prometheus sink wiring; flip OFF to remove hot-path metric updates.
    */
  val MetricsEnabledKey: String = "spark.openivm.metrics.enabled"

  /** Optional bound for the named external-catalog registration that follows
    * an MV's path-based Delta CTAS. The default preserves 32-way request
    * capacity; operators can reduce it explicitly, and execution spans expose
    * both the configured width and any resulting wait.
    */
  val CreateCatalogPublicationMaxConcurrentKey: String =
    "spark.openivm.create.maxConcurrentCatalogPublications"
  val CreateCatalogPublicationDefaultMaxConcurrent: Int = 32
  val CreateCatalogPublicationMaximum: Int              = 32

  /** Session refresh policy of a `CREATE [OR REPLACE] MATERIALIZED VIEW` without a `REFRESH POLICY` clause:
    * `AUTO` (when unset), `FULL`, `INCREMENTAL` or `INCREMENTAL STRICT`. An explicit clause wins, and CREATE records the
    * resolved policy on the view, so changing the setting never changes an existing view.
    */
  val CreateDefaultRefreshPolicyKey: String = "spark.openivm.create.defaultRefreshPolicy"
  val DropDefaultBehaviorKey: String        = "spark.openivm.dropMaterializedView.defaultBehavior"

  /** Session default for the raw Delta inputs a `CREATE MATERIALIZED VIEW` does not annotate: a comma-separated list
    * of databases, such as `lakehouse.schema` or `schema`, whose inputs skip change commits. Each entry resolves
    * through the session catalog and matches an input by location, after views are expanded. An entry that names the
    * view's own database fails CREATE. An input's `openivm.skipChangeCommits` table property overrides the list, and
    * every other input stays exact. CREATE records each input's choice, so changing the setting never changes an
    * existing view. Read per statement, so `SET` can change it. Unset by default.
    */
  val FreshSnapshotOnExpiredSkipKey: String            = "spark.openivm.deltaInputs.freshSnapshotOnExpiredSkip.enabled"
  val DeltaInputsSkipChangeCommitsDatabasesKey: String = "spark.openivm.deltaInputs.skipChangeCommits.databases"
  val SkipOnResetKey: String                           = "spark.openivm.deltaInputs.skipChangeCommits.onReset"
  val SkipAcceptSchemaChangeKey: String = "spark.openivm.deltaInputs.skipChangeCommits.acceptSchemaChange"
  val SkipAcceptResetKey: String        = "spark.openivm.deltaInputs.skipChangeCommits.acceptReset"

  /** Capture a Spark `EXPLAIN FORMATTED` physical plan per executed refresh
    * statement, recorded alongside the SQL in the query log. Default OFF so it
    * never adds planning/formatting overhead to a benchmark run — enable it
    * (together with the query log) only for a diagnostic refresh when you need
    * to see broadcast-vs-sort-merge join choices and scan sizes.
    */
  val ExplainCaptureKey: String = "spark.openivm.explain.capture"

  /** Change-propagation mode for tracking what changed on base tables since
    * the last refresh.
    *
    *  - `intercept` (default) — install the Catalyst resolution rule
    *    [[org.openivm.spark.analyzer.IvmDmlInterceptorRule]] so every
    *    INSERT / DELETE / UPDATE / MERGE / OVERWRITE on a tracked base table
    *    tees its change rows to a per-DML staging Delta directory and a
    *    RocksDB row in [[StagingCatalog]].
    *  - `cdf` — do not intercept; read Delta Change Data Feed
    *    (`readChangeFeed = true`) on every tracked source at refresh time.
    *    Requires `delta.enableChangeDataFeed = true` on every base table the
    *    user creates an MV over, except under `REFRESH POLICY FULL` (enforced
    *    at CREATE time with a clear error). Backing Delta tables of MVs are auto-created with the same
    *    table property so MV-over-MV cascade continues to work end-to-end.
    *
    * Mutually exclusive at session scope. Unset, the mode is `cdf` when the
    * application's default filesystem is on OneLake, where writers outside the
    * session bypass interception, and `intercept` everywhere else, which keeps
    * every existing intercept deployment unchanged.
    */
  val ChangeFeedModeKey: String = "spark.openivm.changeFeed.mode"

  /** Let Adaptive Query Execution broadcast the small side of the SCD2
    * view-delta joins at RUNTIME, even while plan-time broadcast stays disabled.
    *
    * The refresh statements that wrap the full MV body — the view-delta CTAS
    * (refresh stmt[0]) and the recompute INSERT MERGEs — disable PLAN-TIME
    * broadcast (`spark.sql.autoBroadcastJoinThreshold=-1`) because Catalyst
    * under-estimates the SCD2 multiplicity: it would auto-broadcast a relation
    * it thinks is tiny but that explodes past Spark's hard 8 GiB build cap at
    * execution. That blanket disable, however, is inherited by AQE's adaptive
    * threshold, so every equi+range SCD2 dimension join falls back to a
    * sort-merge join that needlessly shuffles the full dimension against the
    * (always-small) incremental delta — the dominant cost of the heavy
    * `gold.fact_*` MVs.
    *
    * When this gate is ON (default) the disable scope instead raises
    * `spark.sql.adaptive.autoBroadcastJoinThreshold` to a runtime-safe budget
    * (see [[AdaptiveBroadcastThresholdKey]]). AQE then converts the small-side
    * sort-merge joins to broadcast-hash joins using the **actual** materialized
    * shuffle size — which can never broadcast the genuinely-large exploding
    * intermediate (it measures it large and keeps the sort-merge join). The
    * join result is identical, so this is a pure execution speed-up guarded by
    * the parity suite. Flip OFF via
    * `spark.openivm.refresh.adaptiveBroadcast.enabled=false` to fall back to the
    * fully-disabled, sort-merge-only behaviour. Requires AQE
    * (`spark.sql.adaptive.enabled=true`, the Spark 3.5 default).
    */
  val AdaptiveBroadcastEnabledKey: String = "spark.openivm.refresh.adaptiveBroadcast.enabled"

  /** Explicit byte budget for the AQE runtime broadcast described at
    * [[AdaptiveBroadcastEnabledKey]]. `-1` (default) means "inherit the
    * session's configured `spark.sql.autoBroadcastJoinThreshold` when positive,
    * else fall back to 100 MiB" — keeping the operator's stated broadcast
    * appetite but routing it through the runtime-safe AQE path.
    */
  val AdaptiveBroadcastThresholdKey: String = "spark.openivm.refresh.adaptiveBroadcast.thresholdBytes"

  /** Fallback AQE broadcast budget (100 MiB) — 80x under Spark's 8 GiB cap. */
  val AdaptiveBroadcastDefaultBytes: Long = 104857600L

  /** Add explicit Spark SQL `BROADCAST` hints for refresh join sides whose
    * backing Delta table size is known to be small. Default OFF: the refresh
    * executor still disables plan-time auto-broadcast as the safe baseline, and
    * this gate only opts proven-small relations back into broadcast by hint.
    */
  val SelectiveBroadcastEnabledKey: String = "spark.openivm.refresh.selectiveBroadcast.enabled"

  /** Inject exact semi-join prefilters into JOIN_DELTA `full_source` CTEs.
    *
    * OpenIVM's range-join delta programs can materialise a full base-table CTE
    * and only later join it to a tiny changed-source delta. When this gate is
    * enabled, the Spark rewriter wraps that `full_source` CTE with a
    * result-invariant `WHERE <fk> IN (SELECT <key> FROM Δsrc)` prefilter derived
    * from the existing join predicate. Default ON; flip OFF via
    * `spark.openivm.refresh.semiJoinPrune.enabled=false`.
    */
  val SemiJoinPruneEnabledKey: String = "spark.openivm.refresh.semiJoinPrune.enabled"

  /** Collect bounded equality-key sets from regular N-term delta leaves and
    * inject them as literal predicates on the directly joined base side. This
    * enables native Delta data skipping without persistent helper state.
    * Default ON; unsupported or oversized key domains fail closed.
    */
  val RegularNtermLiteralPruneEnabledKey: String = "spark.openivm.refresh.regularNtermLiteralPrune.enabled"

  /** Drop FK-redundant inclusion-exclusion JOIN_DELTA terms in the Spark
    * rewriter, after Delta batch-shape classification has proven the referenced
    * tables are insert-only/unchanged. This composes with
    * [[SemiJoinPruneEnabledKey]] because it operates on the same openivm-emitted
    * SQL shape instead of changing the compiler output. Default OFF until the
    * SF10 benchmark validates the combined win.
    */
  val FkTermPruneEnabledKey: String = "spark.openivm.refresh.fkTermPrune.enabled"

  /** Enable runtime-filter (bloom / semi-join) pushdown for the SCD2 view-delta
    * joins. Every IVM view-delta is a union of delta-rule terms, and the
    * `FULL_SOURCE ⋈ Δdimension` term scans the entire source table against the
    * handful of changed dimension rows — the dominant SF10 cost (e.g.
    * `gold.fact_market_history` scanning all of `daily_market`). A runtime
    * filter built from the tiny Δ side prunes that scan to the affected keys.
    * Result-invariant (an exact/superset filter never drops matching rows).
    * Spark's runtime filters are OFF by default; this turns them on (and lowers
    * the application-side scan-size threshold so they fire on SF10-scale source
    * tables) only for the wrapped refresh statements. Flip OFF via
    * `spark.openivm.refresh.runtimeFilter.enabled=false`.
    */
  val RuntimeFilterEnabledKey: String = "spark.openivm.refresh.runtimeFilter.enabled"

  /** Enable Spark-side SCD-2 range-join acceleration for refresh statements.
    * Default ON: the refresh SQL rewriter adds result-invariant overlap
    * predicates for `ts BETWEEN effective_timestamp AND end_timestamp` joins
    * whose probe side is a source delta, and broadcasts the SCD alias by hint.
    */
  val Scd2RangeAccelEnabledKey: String = "spark.openivm.refresh.scd2RangeAccel.enabled"

  /** Enable bounded recompute for top-K ROW_NUMBER/RANK WINDOW_PARTITION MVs.
    *
    * Default OFF: when opted in, eligible top-K ranking refreshes replace the
    * openivm whole-partition recompute INSERT with a Spark-side equivalent that
    * ranks only the affected partition's bounded candidate set. This is a
    * result-invariant execution rewrite; ineligible shapes keep the existing
    * incremental WINDOW_PARTITION program rather than demoting to FULL_REFRESH.
    */
  val BoundedRankEnabledKey: String = "spark.openivm.refresh.boundedRank.enabled"

  /** Enable append-only strict-suffix INSERT rewrite for WINDOW_PARTITION MVs.
    * Default ON to preserve the existing terminal-MV fast path; in cascade
    * cases, refresh still materializes the MV view-delta before inserting.
    */
  val WindowSuffixSkipEnabledKey: String = "spark.openivm.refresh.windowSuffixSkip.enabled"

  /** Liquid-cluster eligible WINDOW_PARTITION MV data tables by their resolved
    * window PARTITION BY columns at CREATE time. Default OFF so the storage
    * layout change is opt-in and reversible.
    */
  val WindowClusterPruneEnabledKey: String = "spark.openivm.refresh.windowClusterPrune.enabled"

  /** Replace WINDOW_PARTITION delete+insert recompute pairs with one Delta
    * `INSERT ... REPLACE WHERE` when the affected partition literal list is
    * small enough to collect safely. Default ON; flip OFF to disable only the
    * literal-key `REPLACE WHERE` path. The separately gated materialized-key
    * cascade path may still optimize the compiler's DELETE+INSERT program.
    */
  val WindowSinglePassReplaceEnabledKey: String = "spark.openivm.refresh.windowSinglePassReplace.enabled"

  /** Replace only the changed partition tuples when the compiled program scopes a window by one key set per PARTITION
    * BY column and every window of the view is partitioned by all of those columns. Default ON; flip OFF to replace
    * every partition that shares any one column value with a change.
    */
  val WindowTupleSliceEnabledKey: String = "spark.openivm.refresh.windowTupleSlice.enabled"

  val GuardResolutionReuseEnabledKey: String = "spark.openivm.refresh.guardResolutionReuse.enabled"

  /** Reuse a materialized affected-partition key set plus the persisted signed
    * WINDOW_PARTITION cascade for target DELETE+INSERT when the literal-key
    * `REPLACE WHERE` path is unavailable. Default ON; flip OFF to disable key
    * materialization/cascade reuse. The independently gated small literal-key
    * `REPLACE WHERE` path may remain active.
    */
  val WindowCascadeMergeEnabledKey: String = "spark.openivm.refresh.windowCascadeMerge.enabled"

  /** Reuse stored winners for insert-only terminal rank-one refreshes. */
  val WindowTopOneAppendEnabledKey: String = "spark.openivm.refresh.windowTopOneAppend.enabled"

  /** Cache a WINDOW_PARTITION snapshot when both target writes read the
    * result-diff key set or a single-pass `REPLACE WHERE` program reads the
    * new rows twice. Default ON.
    */
  val WindowSnapshotCacheEnabledKey: String = "spark.openivm.refresh.windowSnapshotCache.enabled"

  /** The shortest time in milliseconds, of a view's load, repair or computation, that lets a refresh choose between
    * repairing the view's keys and computing the view. Below it both are mostly driver work. Read from the session
    * conf. Default 3000; the largest long turns the choice off.
    */
  val RepairLimitMinMsKey: String = "spark.openivm.refresh.repairLimit.minMs"

  /** Emit the running-window suffix-extend refresh for cumulative
    * `SUM/MIN/MAX/COUNT/AVG OVER (PARTITION BY k ORDER BY d)` WINDOW MVs on a
    * proven insert-only batch: affected partitions whose new rows sort strictly
    * after the existing partition max are extended from the persisted running
    * value instead of recomputed from base; backdated partitions fall back to
    * the full window recompute. Default OFF (opt-in, append-only-shape only).
    */
  val WindowRunningIncrementalEnabledKey: String = "spark.openivm.refresh.windowRunningIncremental.enabled"

  /** Opt-in exact grouped-state cache before rank/window evaluation. Unsupported
    * shapes retain the native incremental program; CDF mode only.
    */
  val GroupedWindowStateEnabledKey: String = "spark.openivm.refresh.groupedWindowState.enabled"

  /** Cap [[ProjectionCandidateLimitSparkKey]] to 1 on the isolated REFRESH session only, so the
    * optimizer stops searching expression-projection candidates while planning long openivm
    * recompute programs. Default OFF: the inherited Spark value is used unchanged. CREATE, the
    * caller session, sibling refreshes and ordinary SQL are never affected.
    */
  val ProjectionCandidateLimitEnabledKey: String = "spark.openivm.refresh.projectionCandidateLimit.enabled"

  /** Spark optimizer setting capped by [[ProjectionCandidateLimitEnabledKey]]. It tunes planning
    * cost only and cannot change a query's rows.
    */
  val ProjectionCandidateLimitSparkKey: String = "spark.sql.optimizer.expressionProjectionCandidateLimit"

  /** Set only on a REFRESH clone whose cap is applied: the value [[ProjectionCandidateLimitSparkKey]]
    * had before the cap. Persisted-state digests read it so the cap never changes their input.
    */
  val ProjectionCandidateLimitInheritedKey: String = "spark.openivm.internal.projectionCandidateLimit.inherited"

  /** Fast-exit a CDF refresh when every source-table Delta commit since the
    * last consumed version is metadata-only / dataChange=false NOOP. Default
    * ON: the heavier per-MV refresh phases are skipped only when
    * [[DeltaCommitClassifier]] proves that the advanced Delta versions contain
    * no row changes. Flip OFF to keep only the legacy empty-batch guard.
    */
  val NoopFastExitEnabledKey: String = "spark.openivm.refresh.noopFastExit.enabled"

  /** Let an INCREMENTAL STRICT refresh recompute its view from one captured snapshot of every source when
    * the change rows of a source cannot be applied: its consumed version is missing, Delta no longer holds
    * the range, a commit replaced its rows, a column the view reads changed physical identity (dropped and
    * added again), or it is now a different physical Delta table. The view keeps
    * its STRICT policy and the refresh reports `correctness_repair_executed`. Default OFF: such a refresh
    * fails. Every other reason for a recompute still fails a STRICT refresh.
    */
  val StrictRepairEnabledKey: String = "spark.openivm.refresh.strictRepair.enabled"

  /** Let CREATE freeze a skipping Delta input's lower clock bound, such as
    * `ymd >= date_format(date_sub(current_date(), 7), 'yyyyMMdd')`, so its retained-row capture reads only rows a
    * later evaluation can select. Default ON. Off, a new view retains its whole input as before. Views keep what
    * they recorded at CREATE either way.
    */
  val RetainedClockFloorEnabledKey: String = "spark.openivm.deltaInputs.retainedClockFloor.enabled"

  /** Let a refresh raise a skipping Delta input's clock floor as the clock advances and drop the retained rows below
    * it, which no later evaluation can select. Default ON. Off, a view keeps the floor it last recorded and every row
    * it retained, as before.
    */
  val RetainedFloorPruningEnabledKey: String = "spark.openivm.deltaInputs.retainedFloorPruning.enabled"

  /** Let a refresh read a Delta input that `CREATE OR REPLACE TABLE` or `REPLACE TABLE` replaced in place as the exact
    * difference between the rows its view last read and the rows it reads now, and maintain the view incrementally.
    * Default ON. Off, such a replacement resets the input and the refresh rebuilds the view, as before.
    */
  val ReplacementDiffEnabledKey: String = "spark.openivm.deltaInputs.replacementDiff.enabled"

  /** Let CREATE keep a copy of each skipping Delta input's projected rows in the view's RocksDB shard, as before
    * #510. Default OFF: a skipping input is read from its snapshot at the view's cut, corrected by the net of the
    * change commits it skipped, which is kept as a Delta table in the lakehouse work root, and the first refresh of a
    * view created with a copy replaces that copy the same way. On, a new view keeps a copy and an existing copy stays.
    */
  val RetainedCopyEnabledKey: String = "spark.openivm.deltaInputs.retainedCopy.enabled"

  /** How long a skipping input's compensation table stays after its view's cut stops naming it, so that OpenIVM
    * state restored from before the cut that superseded it, as after a lost state publication, still reads the rows
    * it names. It also stays until a state publication of the view succeeds after that. Default 168 hours, Delta's
    * default file retention. 0 removes it at the first refresh after such a publication.
    */
  val CompensationRetentionKey: String = "spark.openivm.deltaInputs.compensationRetention"
  val CompensationRetentionDefault     = "168h"

  /** How many generations a skipping input's compensation keeps (#510). A refresh whose skipped commits change it
    * writes only their rows, as a new generation; past this many, the two adjacent generations with the fewest rows
    * merge. So a row is rewritten about log2(rows / generations) times, instead of at each such refresh, and a read
    * opens at most this many tables. Default 16. 1 rewrites the whole compensation at each such refresh, as before.
    */
  val CompensationGenerationsKey: String = "spark.openivm.deltaInputs.compensationGenerations"
  val CompensationGenerationsDefault     = 16

  /** Let one look at a Delta table version settle Delta's deletion-vector check for every scan of that version in a
    * query, instead of a listing of the table's files per scan
    * ([[org.openivm.spark.optimizer.DeletionVectorScans]]). Default ON. Off, Delta's planner lists the files again
    * for each scan, as before.
    */
  val DeletionVectorScansEnabledKey: String = "spark.openivm.optimizer.deletionVectorScans.enabled"

  /** Let OpenIVM's own plans compare text with a column on its bytes wherever a Parquet pushdown or Delta's file
    * statistics could narrow the scan inexactly ([[org.openivm.spark.optimizer.TextScanGuard]], #562). Default ON.
    * Off, those comparisons are pushed into the scan as before.
    */
  val TextScanGuardEnabledKey: String = "spark.openivm.optimizer.textScanGuard.enabled"

  /** Set only on the session clones OpenIVM runs its own work on, so the text scan guard never rewrites a user's
    * query.
    */
  val TextScanGuardScopeKey: String = "spark.openivm.internal.textScanGuard"

  /** Let a ROW_NUMBER over no PARTITION BY whose ORDER BY ties only rows identical in every column number the rows in
    * every partition of a range-partitioned sort, each from the count of rows before it, instead of sorting all rows
    * in one task ([[org.openivm.spark.optimizer.DistributedRowNumber]]). Default ON. Off, Spark's window operator
    * numbers them in one partition, as before.
    */
  val DistributedRowNumberEnabledKey: String = "spark.openivm.optimizer.distributedRowNumber.enabled"
  val RedundantWindowOrderEnabledKey: String = "spark.openivm.optimizer.redundantWindowOrder.enabled"

  /** Let CREATE MATERIALIZED VIEW accept an incrementally maintained query that contains a random or
    * time-dependent expression (`rand()`, `uuid()`, `current_date()`, …). Default OFF: incremental
    * maintenance evaluates such an expression only for changed rows, so the view diverges from a
    * recompute of its query and CREATE rejects it. Views recomputed on every refresh (FULL_REFRESH) are
    * always accepted. Read from the session conf, so one CREATE can opt in with `SET`.
    */
  val AllowNonDeterministicKey: String = "spark.openivm.create.allowNonDeterministic"

  /** Let `EXPLAIN CREATE MATERIALIZED VIEW` and `SHOW REFRESH SQL FOR CREATE MATERIALIZED VIEW` register an
    * in-memory schema-only stand-in so later dry runs can resolve an upstream view in a dbt DAG. The stand-in is
    * visible only to dry-run analysis and writes no table, state, or file. Default OFF. Read from the session conf.
    */
  val ExplainStandInsKey: String = "spark.openivm.explain.standIns"
  val ValidateOnlyKey: String    = "spark.openivm.validateOnly"

  /** Whether CREATE may maintain a view that reads the clock as CLOCK_WINDOW_RECOMPUTE when no exact clocked strategy
    * accepts it. When false, such a view gets the verdict it had without that strategy; views already created with it
    * keep refreshing. Read from the session conf. Default true.
    */
  val ClockWindowEnabledKey: String = "spark.openivm.clockWindow.enabled"

  /** Largest input, in bytes of its current Delta snapshot, that a CLOCK_WINDOW_RECOMPUTE view reads whole at each
    * refresh because no lower-bound clock window bounds it (a lookup such as a small dimension). CREATE refuses a
    * larger one. A refresh always runs and records an input that has since outgrown it in its refresh evidence.
    * Accepts byte strings such as `16m`. Default 16 MiB. A view's TBLPROPERTIES
    * ('openivm.clockWindow.maxLookupBytes' = ...) set its own limit instead.
    */
  val ClockWindowMaxLookupBytesKey: String = "spark.openivm.clockWindow.maxLookupBytes"

  val ClockWindowMaxLookupBytesDefault: Long = 16L * 1024L * 1024L

  /** Largest probe, in bytes of its current Delta snapshot, that a CLOCK_WINDOW_RECOMPUTE view reads at each refresh.
    * A probe is an input no clock window bounds whose rows reach the result only by matching keys: equi-joined to a
    * side whose every read is bounded, or filtered to constant keys. Its scan reads the columns the view uses. CREATE
    * refuses a larger one; a refresh stops with CLOCK_WINDOW_PROBE_TOO_LARGE before it scans one that has since
    * outgrown it, and the view keeps its rows. Accepts byte strings such as `8g`. Default 8 GiB. A view's TBLPROPERTIES
    * ('openivm.clockWindow.maxProbeBytes' = ...) set its own limit. A larger lookup limit admits a probe too.
    */
  val ClockWindowMaxProbeBytesKey: String = "spark.openivm.clockWindow.maxProbeBytes"

  val ClockWindowMaxProbeBytesDefault: Long = 8L * 1024L * 1024L * 1024L

  /** Whether a CLOCK_WINDOW_RECOMPUTE view in CDF or Delta-input mode keeps an input it reads whole only to summarize
    * it, such as a global MAX or the latest row per key, as state next to the view, maintained from the input's changes,
    * instead of reading the input whole at each refresh. Such an input is not a lookup, so no lookup limit applies to it.
    * Read from the session conf. Default true.
    */
  val ClockWindowMaintainedReadsEnabledKey: String = "spark.openivm.clockWindow.maintainedReads.enabled"

  /** Whether a CLOCK_WINDOW_RECOMPUTE refresh in CDF or Delta-input mode rewrites only the region of the view that the
    * clock's move and the input changes can reach, such as the rows a rising window floor drops and those a rising
    * ceiling admits, instead of recomputing the whole view and comparing it with the stored rows. A refresh whose
    * region it cannot prove recomputes the whole view. Read from the session conf. Default true.
    */
  val ClockWindowClockDeltaEnabledKey: String = "spark.openivm.clockWindow.clockDelta.enabled"

  /** Whether such a refresh rewrites a region only while the view's table holds rows its CREATE loaded or a refresh of
    * this build wrote, and otherwise compares every stored row with the recompute and rewrites those that differ
    * (#597). Off, refreshes compare the whole view instead. Default true.
    */
  val ClockWindowRegionProofEnabledKey: String = "spark.openivm.clockWindow.regionProof.enabled"

  /** Compile-time cost model observability. Default OFF: when opted in, REFRESH
    * records the deterministic WorkloadFacts-derived cost hint in MV metadata.
    */
  val CostModelEnabledKey: String = "spark.openivm.refresh.costModel.enabled"

  /** Runtime delta-size aware refresh skip. Default OFF: when opted in, REFRESH
    * probes the already-registered `openivm_delta_<source>` temp views and
    * consumes the batch without executing the recompute program only when every
    * materialized source delta is empty.
    */
  val RuntimeEmptyDeltaSkipEnabledKey: String = "spark.openivm.refresh.runtimeEmptyDeltaSkip.enabled"

  /** Consume, without writing the view, a refresh whose inputs only deleted rows and appended them again, as an
    * in-place reload of a seed does, when their change rows cancel exactly, row for row (#459). The view's rows can't
    * change, so it commits nothing and its cursors still advance. Default ON; an input that UPDATE
    * or MERGE changed is probed only under [[RuntimeEmptyDeltaSkipEnabledKey]].
    */
  val NetZeroReloadSkipEnabledKey: String = "spark.openivm.refresh.netZeroReloadSkip.enabled"

  /** Refresh a view whose every input skips change commits from the view's own rows when the refresh only appends:
    * the keys the appends reach take their rows from the stored rows of those keys and the appended rows, never from
    * the inputs' accepted history (#522). Read from the session conf. Default true.
    */
  val AppendStateEnabledKey: String = "spark.openivm.refresh.appendState.enabled"
  val HistoryInViewKey: String      = "spark.openivm.refresh.appendState.historyInView.enabled"

  /** Also keep per-key aggregates a view's rows don't hold, such as MAX_BY of each key, as maintained summaries
    * under [[AppendStateEnabledKey]]. The first refresh builds them from the inputs' whole accepted history, and each
    * refresh that changes them writes them whole or as changed-group generations under [[MaintainedDeltasEnabledKey]].
    * Read from the session conf, then SparkConf. Default true.
    */
  val AppendStateSummariesEnabledKey: String = "spark.openivm.refresh.appendState.summaries.enabled"

  /** Write the groups a refresh changes in a grouped maintained summary, of a clock window or of [[AppendState]], as a
    * delta on top of the summary's earlier generations, instead of writing every group again (#529). A read takes each
    * group's newest row, and a refresh writes every group once its deltas grow past their bounds. An engine without
    * this feature reads only the generations that hold every group. Read from the session conf, then SparkConf.
    * When unset, the engine admits large summaries using measured Delta metadata; explicit true/false overrides it.
    */
  val MaintainedDeltasEnabledKey: String = "spark.openivm.refresh.maintainedDeltas.enabled"

  /** A clock-window view whose load took CREATE less than this many milliseconds reads its inputs instead of the state
    * it could keep of them: bringing the state to a refresh's input versions takes longer. It also recomputes the view
    * without first reading the changes of an input that allows no narrower refresh. Read from the session conf.
    * Default 30000; 0 always keeps the state.
    */
  val MaintainedReadsMinLoadMsKey: String = "spark.openivm.clockWindow.maintainedReads.minLoadMs"

  /** Optional process-wide admission for driver-heavy CREATE/REFRESH work.
    * Default OFF: normal dbt concurrency should scale like vanilla Spark CTAS.
    * Operators may opt in only for pathological data-volume runs where driver
    * heap headroom needs a pressure gate.
    */
  val DriverAdmissionEnabledKey: String = "spark.openivm.driverAdmission.enabled"
  val DriverAdmissionMaxConcurrentKey: String =
    "spark.openivm.driverAdmission.maxConcurrentHeavyStatements"
  val DriverAdmissionMinHeapHeadroomKey: String =
    "spark.openivm.driverAdmission.minHeapHeadroom"

  def enabled(conf: SparkConf): Boolean =
    conf.getBoolean(EnabledKey, defaultValue = false)

  def enabled(spark: SparkSession): Boolean =
    enabled(SparkSessionAccess.contextConf(spark))

  def statePath(conf: SparkConf): Option[String] =
    conf.getOption(StatePathKey).map(_.trim).filter(_.nonEmpty)

  /** The [[StatePathKey]] setting, else a local directory when the warehouse is not on the local filesystem (see
    * [[LakehouseRoots.localStatePath]]).
    */
  def statePath(spark: SparkSession): Option[String] =
    SparkSessionAccess
      .contextConfOption(spark, StatePathKey)
      .map(_.trim)
      .filter(_.nonEmpty)
      .orElse(LakehouseRoots.localStatePath(spark))

  /** Base directory for all openivm state paths: [[statePath]] when it has one, otherwise `spark.sql.warehouse.dir`. */
  def stateWarehouse(spark: SparkSession): String =
    statePath(spark).getOrElse(spark.conf.get("spark.sql.warehouse.dir"))

  def stateSyncUri(conf: SparkConf): Option[String] =
    conf.getOption(StateSyncUriKey).map(_.trim).filter(_.nonEmpty)

  /** The [[StateSyncUriKey]] setting, else the state-sync folder of the application's home lakehouse (see
    * [[LakehouseRoots.home]]).
    */
  def stateSyncUri(spark: SparkSession): Option[String] =
    SparkSessionAccess
      .contextConfOption(spark, StateSyncUriKey)
      .map(_.trim)
      .filter(_.nonEmpty)
      .orElse(LakehouseRoots.stateSyncUri(spark))

  def stateSyncIncrementalEnabled(spark: SparkSession): Boolean =
    SparkSessionAccess.contextConfBoolean(spark, StateSyncIncrementalEnabledKey, default = false)

  /** Whether the application started with [[StateSyncIncrementalEnabledKey]] set to `false`, not merely unset. */
  def stateSyncIncrementalDisabled(spark: SparkSession): Boolean =
    SparkSessionAccess.contextConfOption(spark, StateSyncIncrementalEnabledKey).exists(_.trim.equalsIgnoreCase("false"))

  def stateSyncIncrementalOneWay(spark: SparkSession): Boolean =
    SparkSessionAccess.contextConfBoolean(spark, StateSyncIncrementalOneWayKey, default = false)

  def stateSyncConfirmedReuseEnabled(spark: SparkSession): Boolean =
    sessionConf(spark, StateSyncConfirmedReuseEnabledKey).forall(_.toBoolean)

  /** [[StateSyncObjectDeletionEnabledKey]] as set at startup; None when unset. */
  def stateSyncObjectDeletionSetting(spark: SparkSession): Option[Boolean] =
    SparkSessionAccess.contextConfOption(spark, StateSyncObjectDeletionEnabledKey).map(_.toBoolean)

  def stateSyncCheckpointEnabled(spark: SparkSession): Boolean =
    SparkSessionAccess.contextConfBoolean(spark, StateSyncCheckpointEnabledKey, default = true)

  def stateSyncAsyncEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(StateSyncAsyncEnabledKey)
      .map(_.toBoolean)
      .getOrElse(boolConf(SparkSessionAccess.contextConf(spark), StateSyncAsyncEnabledKey, default = true))

  def stateSyncAsyncRetryMaxAttempts(spark: SparkSession): Int =
    math.max(
      1,
      sessionConf(spark, StateSyncAsyncRetryMaxAttemptsKey).fold(StateSyncAsyncRetryMaxAttemptsDefault)(_.toInt)
    )

  def stateSyncAsyncRetryBackoffMs(spark: SparkSession): Long =
    JavaUtils.timeStringAsMs(
      sessionConf(spark, StateSyncAsyncRetryBackoffKey).getOrElse(StateSyncAsyncRetryBackoffDefault)
    )

  def stateSyncAsyncRetryMaxBackoffMs(spark: SparkSession): Long =
    JavaUtils.timeStringAsMs(
      sessionConf(spark, StateSyncAsyncRetryMaxBackoffKey).getOrElse(StateSyncAsyncRetryMaxBackoffDefault)
    )

  def stateSyncDrainTimeoutMs(spark: SparkSession): Long =
    JavaUtils.timeStringAsMs(
      SparkSessionAccess.contextConf(spark).get(StateSyncDrainTimeoutKey, StateSyncDrainTimeoutDefault)
    )

  /** The idle time before covered evidence is published, or -1 when that is turned off. */
  def stateSyncEvidenceTailDelayMs(spark: SparkSession): Long = {
    val value = sessionConf(spark, StateSyncEvidenceTailDelayKey).getOrElse(StateSyncEvidenceTailDelayDefault)
    if (value.startsWith("-")) -1L else JavaUtils.timeStringAsMs(value)
  }

  private def sessionConf(spark: SparkSession, key: String): Option[String] =
    spark.conf
      .getOption(key)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(key))
      .map(_.trim)
      .filter(_.nonEmpty)

  def stateSyncCheckpointReuseEnabled(spark: SparkSession): Boolean =
    boolConf(SparkSessionAccess.contextConf(spark), StateSyncCheckpointReuseEnabledKey, default = false)

  def stateSyncClosedStoreCopyEnabled(spark: SparkSession): Boolean =
    boolConf(SparkSessionAccess.contextConf(spark), StateSyncClosedStoreCopyEnabledKey, default = true)

  def stateSyncRetainGenerations(spark: SparkSession): Int =
    math.max(
      2,
      SparkSessionAccess.contextConf(spark).getInt(StateSyncRetainGenerationsKey, StateSyncRetainGenerationsDefault)
    )

  def stateSyncWriterLeaseEnabled(spark: SparkSession): Boolean =
    SparkSessionAccess.contextConfBoolean(spark, StateSyncWriterLeaseEnabledKey, default = true)

  def stateSyncWriterLeaseTtlMs(spark: SparkSession): Long =
    math.max(
      1000L,
      JavaUtils.timeStringAsMs(
        SparkSessionAccess
          .contextConfOption(spark, StateSyncWriterLeaseTtlKey)
          .getOrElse(StateSyncWriterLeaseTtlDefault)
      )
    )

  def stateSyncWriterLeaseWaitMs(spark: SparkSession): Long =
    sessionConf(spark, StateSyncWriterLeaseWaitKey)
      .map(value => math.max(0L, JavaUtils.timeStringAsMs(value)))
      .getOrElse(stateSyncWriterLeaseTtlMs(spark) * 3L / 2L)

  def gcEnabled(spark: SparkSession): Boolean =
    boolConf(SparkSessionAccess.contextConf(spark), GcEnabledKey, default = true)

  def gcOrphanGracePeriodMs(spark: SparkSession): Long =
    JavaUtils.timeStringAsMs(
      SparkSessionAccess.contextConf(spark).get(GcOrphanGracePeriodKey, GcOrphanGracePeriodDefault)
    )

  def gcOrphanSweepIntervalMs(spark: SparkSession): Long =
    JavaUtils.timeStringAsMs(
      SparkSessionAccess.contextConf(spark).get(GcOrphanSweepIntervalKey, GcOrphanSweepIntervalDefault)
    )

  def telemetryOneLakeRetentionMs(spark: SparkSession): Long =
    JavaUtils.timeStringAsMs(
      SparkSessionAccess.contextConf(spark).get(TelemetryOneLakeRetentionKey, TelemetryOneLakeRetentionDefault)
    )

  def streamingCheckpointArchiveUri(conf: SparkConf): Option[String] =
    conf
      .getOption(StreamingCheckpointArchiveUriKey)
      .map(_.trim)
      .filter(_.nonEmpty)
      .map(_.stripSuffix("/"))

  /** The [[StreamingCheckpointArchiveUriKey]] setting, else the archive folder of the application's home lakehouse. */
  def streamingCheckpointArchiveUri(spark: SparkSession): Option[String] =
    spark.conf
      .getOption(StreamingCheckpointArchiveUriKey)
      .map(_.trim)
      .filter(_.nonEmpty)
      .orElse(LakehouseRoots.checkpointArchive(spark))
      .map(_.stripSuffix("/"))

  def telemetryUri(spark: SparkSession): Option[String] =
    spark.conf
      .getOption(TelemetryUriKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(TelemetryUriKey))
      .map(_.trim)
      .filter(_.nonEmpty)

  /** The [[OneLakeTelemetryDirKey]] setting, else the telemetry folder of the application's home lakehouse. */
  def oneLakeTelemetryDir(spark: SparkSession): Option[String] =
    spark.conf
      .getOption(OneLakeTelemetryDirKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(OneLakeTelemetryDirKey))
      .map(_.trim)
      .filter(_.nonEmpty)
      .orElse(LakehouseRoots.telemetryDir(spark))

  def catalogBackend(spark: SparkSession): String = {
    val backend = spark.conf.getOption(CatalogBackendKey).getOrElse("rocksdb").trim.toLowerCase(java.util.Locale.ROOT)
    require(
      backend == "rocksdb" || backend == "delta",
      s"$CatalogBackendKey must be 'rocksdb' or 'delta', found '$backend'."
    )
    backend
  }

  def deltaCatalogEnabled(spark: SparkSession): Boolean = catalogBackend(spark) == "delta"

  def catalogPath(spark: SparkSession): String =
    spark.conf
      .getOption(CatalogPathKey)
      .map(_.trim)
      .filter(_.nonEmpty)
      .getOrElse(LakehouseRoots.workRoot(spark).stripSuffix("/") + "/_openivm_catalog")

  private def boolConf(conf: SparkConf, key: String, default: Boolean): Boolean =
    conf.getBoolean(key, default)

  def deletionVectorsEnabled(spark: SparkSession): Boolean =
    boolConf(SparkSessionAccess.contextConf(spark), DeltaEnableDeletionVectorsKey, default = true)

  def optimizeWriteEnabled(spark: SparkSession): Boolean =
    boolConf(SparkSessionAccess.contextConf(spark), DeltaOptimizeWriteKey, default = false)

  def autoCompactEnabled(spark: SparkSession): Boolean =
    boolConf(SparkSessionAccess.contextConf(spark), DeltaAutoCompactKey, default = true)

  def extendedStatsDisabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(DeltaExtendedStatsKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(DeltaExtendedStatsKey))
      .forall(!_.trim.equalsIgnoreCase("false"))

  def extendedStatsDisabledOnExistingViews(spark: SparkSession): Boolean =
    extendedStatsDisabled(spark) && spark.conf
      .getOption(DeltaExtendedStatsExistingKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(DeltaExtendedStatsExistingKey))
      .exists(_.trim.equalsIgnoreCase("true"))

  /** Whether this Delta build accepts [[ExtendedStatsProperties]] on a table. Fabric's does; open-source Delta rejects
    * an unknown `delta.` property unless `spark.databricks.delta.allowArbitraryProperties.enabled` is true.
    */
  def extendedStatsStampable(spark: SparkSession): Boolean = {
    val previous = SparkSession.getActiveSession
    try {
      // Delta reads the arbitrary-property switch from the active session.
      SparkSession.setActiveSession(spark)
      org.apache.spark.sql.delta.DeltaConfigs.validateConfigurations(ExtendedStatsProperties.map(_ -> "false").toMap)
      true
    } catch {
      case scala.util.control.NonFatal(_) | _: LinkageError => false
    } finally previous.fold(SparkSession.clearActiveSession())(SparkSession.setActiveSession)
  }

  /** The properties a new view's table gets while [[DeltaExtendedStatsKey]] is on: each of [[ExtendedStatsProperties]]
    * false, where Delta accepts them. A property the view names itself wins.
    */
  def mvStatsTblProperties(spark: SparkSession): Map[String, String] =
    if (extendedStatsDisabled(spark) && extendedStatsStampable(spark)) ExtendedStatsProperties.map(_ -> "false").toMap
    else Map.empty

  def fuseScratchEnabled(spark: SparkSession): Boolean =
    boolConf(SparkSessionAccess.contextConf(spark), FuseScratchEnabledKey, default = false)

  def fuseScratchCascadeCacheEnabled(spark: SparkSession): Boolean =
    boolConf(SparkSessionAccess.contextConf(spark), FuseScratchCascadeCacheEnabledKey, default = false)

  def profileRefreshEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(ProfileRefreshKey)
      .fold(profileRefreshEnabled(SparkSessionAccess.contextConf(spark)))(_.trim.toBoolean)

  def profileRefreshEnabled(conf: SparkConf): Boolean =
    boolConf(conf, ProfileRefreshKey, default = false)

  def compileClassificationCacheEnabled(spark: SparkSession): Boolean =
    boolConf(SparkSessionAccess.contextConf(spark), CompileClassificationCacheEnabledKey, default = false)

  def compileClassificationCacheEnabled(conf: SparkConf): Boolean =
    boolConf(conf, CompileClassificationCacheEnabledKey, default = false)

  def queryLogEnabled(spark: SparkSession): Boolean =
    boolConf(SparkSessionAccess.contextConf(spark), QueryLogEnabledKey, default = false)

  def queryLogEnabled(conf: SparkConf): Boolean =
    boolConf(conf, QueryLogEnabledKey, default = false)

  def queryLogRetentionMs(spark: SparkSession): Long = {
    val value = spark.conf.getOption(QueryLogRetentionKey).map(_.trim).getOrElse(QueryLogRetentionDefault)
    if (value.startsWith("-")) 0L else JavaUtils.timeStringAsMs(value)
  }

  def profileRetentionMs(spark: SparkSession): Long = {
    val value = spark.conf.getOption(ProfileRetentionKey).map(_.trim).getOrElse(ProfileRetentionDefault)
    if (value.startsWith("-")) 0L else JavaUtils.timeStringAsMs(value)
  }

  def diagnosticHistoryMaxBytes(spark: SparkSession): Long =
    spark.conf.getOption(DiagnosticHistoryMaxBytesKey).fold(0L)(v => JavaUtils.byteStringAsBytes(v.trim))

  def metricsEnabled(conf: SparkConf): Boolean =
    boolConf(conf, MetricsEnabledKey, default = true)

  def metricsEnabled(spark: SparkSession): Boolean =
    metricsEnabled(SparkSessionAccess.contextConf(spark))

  def createCatalogPublicationMaxConcurrent(conf: SparkConf): Int =
    math.max(
      2,
      math.min(
        CreateCatalogPublicationMaximum,
        conf.getInt(
          CreateCatalogPublicationMaxConcurrentKey,
          CreateCatalogPublicationDefaultMaxConcurrent
        )
      )
    )

  def createCatalogPublicationMaxConcurrent(spark: SparkSession): Int =
    createCatalogPublicationMaxConcurrent(SparkSessionAccess.contextConf(spark))

  /** The refresh policy that [[CreateDefaultRefreshPolicyKey]] gives a CREATE without a `REFRESH POLICY` clause. */
  def createDefaultRefreshPolicy(spark: SparkSession): RefreshPolicy =
    spark.conf.getOption(CreateDefaultRefreshPolicyKey).map(_.trim).filter(_.nonEmpty) match {
      case None => RefreshPolicy.Auto
      case Some(value) =>
        try RefreshPolicy.fromSql(value.split("\\s+").mkString(" "))
        catch {
          case _: IllegalArgumentException =>
            throw new IllegalArgumentException(
              s"$CreateDefaultRefreshPolicyKey must be AUTO, FULL, INCREMENTAL or INCREMENTAL STRICT, found '$value'"
            )
        }
    }

  /** Keep the content of finished Delta commits that a driver already read, look several things up at a time and let a
    * refresh share its looks while it plans (default `false`). See [[LookupCache]] and [[StatementSnapshots]].
    */
  val LookupCacheEnabledKey: String = "spark.openivm.lookupCache.enabled"

  /** Reads a driver makes at the same time for [[LookupCache]]. */
  private[spark] val LookupCacheThreads: Int = 16

  def lookupCacheEnabled(spark: SparkSession): Boolean =
    sessionConf(spark, LookupCacheEnabledKey).exists(_.trim.equalsIgnoreCase("true"))

  /** Plan the next refresh of a view while the views it reads still refresh, and discard the plan, so that the
    * [[LookupCache]] and Delta already hold what the refresh will read (default `false`). Needs
    * [[LookupCacheEnabledKey]].
    */
  val LookAheadEnabledKey: String = "spark.openivm.lookAhead.enabled"

  def lookAheadEnabled(spark: SparkSession): Boolean =
    lookupCacheEnabled(spark) && sessionConf(spark, LookAheadEnabledKey).exists(_.trim.equalsIgnoreCase("true"))

  /** The entries of [[DeltaInputsSkipChangeCommitsDatabasesKey]], in order and without blanks or repeats. */
  def deltaInputsSkipChangeCommitsDatabases(spark: SparkSession): Seq[String] =
    spark.conf
      .getOption(DeltaInputsSkipChangeCommitsDatabasesKey)
      .toSeq
      .flatMap(_.split(','))
      .map(_.trim)
      .filter(_.nonEmpty)
      .distinct

  def explainCaptureEnabled(spark: SparkSession): Boolean =
    boolConf(SparkSessionAccess.contextConf(spark), ExplainCaptureKey, default = false)

  def adaptiveBroadcastEnabled(conf: SparkConf): Boolean =
    boolConf(conf, AdaptiveBroadcastEnabledKey, default = true)

  def adaptiveBroadcastEnabled(spark: SparkSession): Boolean =
    adaptiveBroadcastEnabled(SparkSessionAccess.contextConf(spark))

  def selectiveBroadcastEnabled(conf: SparkConf): Boolean =
    boolConf(conf, SelectiveBroadcastEnabledKey, default = false)

  def selectiveBroadcastEnabled(spark: SparkSession): Boolean =
    selectiveBroadcastEnabled(SparkSessionAccess.contextConf(spark))

  def semiJoinPruneEnabled(conf: SparkConf): Boolean =
    boolConf(conf, SemiJoinPruneEnabledKey, default = true)

  def semiJoinPruneEnabled(spark: SparkSession): Boolean =
    semiJoinPruneEnabled(SparkSessionAccess.contextConf(spark))

  def regularNtermLiteralPruneEnabled(conf: SparkConf): Boolean =
    boolConf(conf, RegularNtermLiteralPruneEnabledKey, default = true)

  def regularNtermLiteralPruneEnabled(spark: SparkSession): Boolean =
    regularNtermLiteralPruneEnabled(SparkSessionAccess.contextConf(spark))

  def fkTermPruneEnabled(conf: SparkConf): Boolean =
    boolConf(conf, FkTermPruneEnabledKey, default = false)

  def fkTermPruneEnabled(spark: SparkSession): Boolean =
    fkTermPruneEnabled(SparkSessionAccess.contextConf(spark))

  /** Resolve the AQE runtime-broadcast byte budget. An explicit
    * [[AdaptiveBroadcastThresholdKey]] > 0 wins; otherwise inherit the supplied
    * session static broadcast threshold when positive; otherwise fall back to
    * [[AdaptiveBroadcastDefaultBytes]].
    */
  def adaptiveBroadcastThresholdBytes(conf: SparkConf, sessionStaticBytes: Option[Long]): Long = {
    val explicit = scala.util.Try(conf.getLong(AdaptiveBroadcastThresholdKey, -1L)).getOrElse(-1L)
    if (explicit > 0) explicit
    else sessionStaticBytes.filter(_ > 0).getOrElse(AdaptiveBroadcastDefaultBytes)
  }

  def runtimeFilterEnabled(conf: SparkConf): Boolean =
    boolConf(conf, RuntimeFilterEnabledKey, default = true)

  def runtimeFilterEnabled(spark: SparkSession): Boolean =
    runtimeFilterEnabled(SparkSessionAccess.contextConf(spark))

  def scd2RangeAccelEnabled(conf: SparkConf): Boolean =
    boolConf(conf, Scd2RangeAccelEnabledKey, default = true)

  def scd2RangeAccelEnabled(spark: SparkSession): Boolean =
    scd2RangeAccelEnabled(SparkSessionAccess.contextConf(spark))

  def boundedRankEnabled(conf: SparkConf): Boolean =
    boolConf(conf, BoundedRankEnabledKey, default = false)

  def boundedRankEnabled(spark: SparkSession): Boolean =
    boundedRankEnabled(SparkSessionAccess.contextConf(spark))

  def windowSuffixSkipEnabled(conf: SparkConf): Boolean =
    boolConf(conf, WindowSuffixSkipEnabledKey, default = true)

  def windowSuffixSkipEnabled(spark: SparkSession): Boolean =
    windowSuffixSkipEnabled(SparkSessionAccess.contextConf(spark))

  def windowClusterPruneEnabled(conf: SparkConf): Boolean =
    boolConf(conf, WindowClusterPruneEnabledKey, default = false)

  def windowClusterPruneEnabled(spark: SparkSession): Boolean =
    windowClusterPruneEnabled(SparkSessionAccess.contextConf(spark))

  def windowSinglePassReplaceEnabled(conf: SparkConf): Boolean =
    boolConf(conf, WindowSinglePassReplaceEnabledKey, default = true)

  def windowSinglePassReplaceEnabled(spark: SparkSession): Boolean =
    windowSinglePassReplaceEnabled(SparkSessionAccess.contextConf(spark))

  def windowTupleSliceEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(WindowTupleSliceEnabledKey)
      .map(_.toBoolean)
      .getOrElse(boolConf(SparkSessionAccess.contextConf(spark), WindowTupleSliceEnabledKey, default = true))

  def guardResolutionReuseEnabled(spark: SparkSession): Boolean =
    spark.conf.get(GuardResolutionReuseEnabledKey, "true").toBoolean

  def windowCascadeMergeEnabled(conf: SparkConf): Boolean =
    boolConf(conf, WindowCascadeMergeEnabledKey, default = true)

  def windowCascadeMergeEnabled(spark: SparkSession): Boolean =
    windowCascadeMergeEnabled(SparkSessionAccess.contextConf(spark))

  def windowTopOneAppendEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(WindowTopOneAppendEnabledKey)
      .map(_.toBoolean)
      .getOrElse(boolConf(SparkSessionAccess.contextConf(spark), WindowTopOneAppendEnabledKey, default = true))

  def maintainedReadsMinLoadMs(spark: SparkSession): Long =
    spark.conf.getOption(MaintainedReadsMinLoadMsKey).fold(30000L)(_.trim.toLong)

  def repairLimitMinMs(spark: SparkSession): Long =
    spark.conf.getOption(RepairLimitMinMsKey).fold(3000L)(_.trim.toLong)

  def windowSnapshotCacheEnabled(conf: SparkConf): Boolean =
    boolConf(conf, WindowSnapshotCacheEnabledKey, default = true)

  def windowSnapshotCacheEnabled(spark: SparkSession): Boolean =
    windowSnapshotCacheEnabled(SparkSessionAccess.contextConf(spark))

  def windowRunningIncrementalEnabled(conf: SparkConf): Boolean =
    boolConf(conf, WindowRunningIncrementalEnabledKey, default = false)

  def windowRunningIncrementalEnabled(spark: SparkSession): Boolean =
    windowRunningIncrementalEnabled(SparkSessionAccess.contextConf(spark))

  def groupedWindowStateEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(GroupedWindowStateEnabledKey)
      .map(_.toBoolean)
      .getOrElse(boolConf(SparkSessionAccess.contextConf(spark), GroupedWindowStateEnabledKey, default = false))

  def projectionCandidateLimitEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(ProjectionCandidateLimitEnabledKey)
      .map(_.toBoolean)
      .getOrElse(boolConf(SparkSessionAccess.contextConf(spark), ProjectionCandidateLimitEnabledKey, default = false))

  def noopFastExitEnabled(conf: SparkConf): Boolean =
    boolConf(conf, NoopFastExitEnabledKey, default = true)

  def noopFastExitEnabled(spark: SparkSession): Boolean =
    noopFastExitEnabled(SparkSessionAccess.contextConf(spark))

  def strictRepairEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(StrictRepairEnabledKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(StrictRepairEnabledKey))
      .exists(_.trim.equalsIgnoreCase("true"))

  def retainedClockFloorEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(RetainedClockFloorEnabledKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(RetainedClockFloorEnabledKey))
      .forall(!_.trim.equalsIgnoreCase("false"))

  def retainedFloorPruningEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(RetainedFloorPruningEnabledKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(RetainedFloorPruningEnabledKey))
      .forall(!_.trim.equalsIgnoreCase("false"))

  def deletionVectorScansEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(DeletionVectorScansEnabledKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(DeletionVectorScansEnabledKey))
      .forall(!_.trim.equalsIgnoreCase("false"))

  def textScanGuardEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(TextScanGuardEnabledKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(TextScanGuardEnabledKey))
      .forall(!_.trim.equalsIgnoreCase("false"))

  def redundantWindowOrderEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(RedundantWindowOrderEnabledKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(RedundantWindowOrderEnabledKey))
      .forall(!_.trim.equalsIgnoreCase("false"))

  def distributedRowNumberEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(DistributedRowNumberEnabledKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(DistributedRowNumberEnabledKey))
      .forall(!_.trim.equalsIgnoreCase("false"))

  def replacementDiffEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(ReplacementDiffEnabledKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(ReplacementDiffEnabledKey))
      .forall(!_.trim.equalsIgnoreCase("false"))

  def retainedCopyEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(RetainedCopyEnabledKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(RetainedCopyEnabledKey))
      .exists(_.trim.equalsIgnoreCase("true"))

  def compensationRetentionMs(spark: SparkSession): Long =
    math.max(
      0L,
      JavaUtils.timeStringAsMs(
        spark.conf
          .getOption(CompensationRetentionKey)
          .orElse(SparkSessionAccess.contextConf(spark).getOption(CompensationRetentionKey))
          .getOrElse(CompensationRetentionDefault)
          .trim
      )
    )

  def compensationGenerations(spark: SparkSession): Int =
    math.max(1, sessionConf(spark, CompensationGenerationsKey).fold(CompensationGenerationsDefault)(_.toInt))

  def allowNonDeterministic(spark: SparkSession): Boolean =
    spark.conf
      .getOption(AllowNonDeterministicKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(AllowNonDeterministicKey))
      .exists(_.trim.equalsIgnoreCase("true"))

  def validateOnly(spark: SparkSession): Boolean =
    spark.conf
      .getOption(ValidateOnlyKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(ValidateOnlyKey))
      .exists(_.trim.equalsIgnoreCase("true"))

  def explainStandIns(spark: SparkSession): Boolean =
    validateOnly(spark) ||
      spark.conf
        .getOption(ExplainStandInsKey)
        .orElse(SparkSessionAccess.contextConf(spark).getOption(ExplainStandInsKey))
        .exists(_.trim.equalsIgnoreCase("true"))

  def clockWindowEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(ClockWindowEnabledKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(ClockWindowEnabledKey))
      .forall(!_.trim.equalsIgnoreCase("false"))

  def clockWindowMaxLookupBytes(spark: SparkSession): Long =
    spark.conf
      .getOption(ClockWindowMaxLookupBytesKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(ClockWindowMaxLookupBytesKey))
      .flatMap(value => scala.util.Try(org.apache.spark.network.util.JavaUtils.byteStringAsBytes(value.trim)).toOption)
      .filter(_ >= 0L)
      .getOrElse(ClockWindowMaxLookupBytesDefault)

  def clockWindowMaintainedReadsEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(ClockWindowMaintainedReadsEnabledKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(ClockWindowMaintainedReadsEnabledKey))
      .forall(!_.trim.equalsIgnoreCase("false"))

  def clockWindowClockDeltaEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(ClockWindowClockDeltaEnabledKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(ClockWindowClockDeltaEnabledKey))
      .forall(!_.trim.equalsIgnoreCase("false"))

  def clockWindowRegionProofEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(ClockWindowRegionProofEnabledKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(ClockWindowRegionProofEnabledKey))
      .forall(!_.trim.equalsIgnoreCase("false"))

  def clockWindowMaxProbeBytes(spark: SparkSession): Long =
    spark.conf
      .getOption(ClockWindowMaxProbeBytesKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(ClockWindowMaxProbeBytesKey))
      .flatMap(value => scala.util.Try(org.apache.spark.network.util.JavaUtils.byteStringAsBytes(value.trim)).toOption)
      .filter(_ >= 0L)
      .getOrElse(ClockWindowMaxProbeBytesDefault)

  def costModelEnabled(conf: SparkConf): Boolean =
    boolConf(conf, CostModelEnabledKey, default = false)

  def costModelEnabled(spark: SparkSession): Boolean =
    costModelEnabled(SparkSessionAccess.contextConf(spark))

  def runtimeEmptyDeltaSkipEnabled(conf: SparkConf): Boolean =
    boolConf(conf, RuntimeEmptyDeltaSkipEnabledKey, default = false)

  def runtimeEmptyDeltaSkipEnabled(spark: SparkSession): Boolean =
    runtimeEmptyDeltaSkipEnabled(SparkSessionAccess.contextConf(spark))

  def netZeroReloadSkipEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(NetZeroReloadSkipEnabledKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(NetZeroReloadSkipEnabledKey))
      .forall(!_.trim.equalsIgnoreCase("false"))

  def appendStateEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(AppendStateEnabledKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(AppendStateEnabledKey))
      .forall(!_.trim.equalsIgnoreCase("false"))

  def appendStateSummariesEnabled(spark: SparkSession): Boolean =
    spark.conf
      .getOption(AppendStateSummariesEnabledKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(AppendStateSummariesEnabledKey))
      .forall(_.trim.equalsIgnoreCase("true"))

  def maintainedDeltasEnabled(spark: SparkSession, automatic: => Boolean = false): Boolean =
    spark.conf
      .getOption(MaintainedDeltasEnabledKey)
      .orElse(SparkSessionAccess.contextConf(spark).getOption(MaintainedDeltasEnabledKey))
      .fold(automatic)(_.trim.equalsIgnoreCase("true"))

  def driverAdmissionEnabled(conf: SparkConf): Boolean =
    boolConf(conf, DriverAdmissionEnabledKey, default = false)

  def driverAdmissionEnabled(spark: SparkSession): Boolean =
    driverAdmissionEnabled(SparkSessionAccess.contextConf(spark))

  def driverAdmissionMaxConcurrent(conf: SparkConf): Int =
    scala.util
      .Try(conf.getInt(DriverAdmissionMaxConcurrentKey, Int.MaxValue))
      .getOrElse(Int.MaxValue)
      .max(1)

  def driverAdmissionMaxConcurrent(spark: SparkSession): Int =
    driverAdmissionMaxConcurrent(SparkSessionAccess.contextConf(spark))

  def driverAdmissionMinHeapHeadroomBytes(conf: SparkConf): Long =
    scala.util
      .Try(org.apache.spark.network.util.JavaUtils.byteStringAsBytes(conf.get(DriverAdmissionMinHeapHeadroomKey)))
      .getOrElse {
        val runtime = Runtime.getRuntime
        math.max(4L * 1024L * 1024L * 1024L, runtime.maxMemory() / 5L)
      }

  def driverAdmissionMinHeapHeadroomBytes(spark: SparkSession): Long =
    driverAdmissionMinHeapHeadroomBytes(SparkSessionAccess.contextConf(spark))

  /** Spark conf overrides that switch on runtime-filter pushdown for the wrapped
    * refresh statements. Empty when [[RuntimeFilterEnabledKey]] is off. The
    * application-side threshold is lowered from Spark's 10 GiB default so the
    * filter fires on SF10-scale source scans; the creation-side default
    * (10 MiB) still restricts it to joins whose build side is the tiny delta.
    */
  def runtimeFilterConfOverrides(conf: SparkConf): Map[String, String] =
    runtimeFilterConfOverrides(conf, sparkMajorVersion = 3)

  private[common] def runtimeFilterConfOverrides(conf: SparkConf, sparkMajorVersion: Int): Map[String, String] =
    if (!runtimeFilterEnabled(conf)) Map.empty
    else {
      val common = Map(
        "spark.sql.optimizer.runtime.bloomFilter.enabled"                          -> "true",
        "spark.sql.optimizer.runtime.bloomFilter.applicationSideScanSizeThreshold" -> "1MB"
      )
      if (sparkMajorVersion >= 4) common
      else common + ("spark.sql.optimizer.runtimeFilter.semiJoinReduction.enabled" -> "true")
    }

  def runtimeFilterConfOverrides(spark: SparkSession): Map[String, String] =
    runtimeFilterConfOverrides(
      SparkSessionAccess.contextConf(spark),
      spark.version.takeWhile(_ != '.').toInt
    )

  def changeFeedMode(spark: SparkSession): ChangeFeedMode =
    ChangeFeedMode.fromSession(spark)

  def changeFeedMode(conf: SparkConf): ChangeFeedMode =
    ChangeFeedMode.fromConf(conf)

  /** Whether Delta can actually service auto-compaction for a table created with
    * `clusterColumns` as its liquid-clustering key.
    *
    * Delta picks `OptimizeTableMode.CLUSTERING` for *any* clustered table with at
    * least one clustering column (`OptimizeTableStrategy.getMode`), and
    * `ClusteringStrategy.curve` is hard-coded to `"hilbert"`. Hilbert clustering
    * asserts on more than one column:
    *
    * {{{
    * // delta 3.2.0 skipping/MultiDimClustering.scala
    * assert(cols.size > 1, "Cannot do Hilbert clustering by zero or one column!")
    * }}}
    *
    * A clustered table with *exactly one* clustering column therefore throws
    * `AssertionError` on every auto-compaction that finds work to do — clustering
    * mode keeps single-file bins (`isMultiDimClustering`), so the hook fires on
    * the very first commit. Delta logs the post-commit hook failure and keeps the
    * commit, so the table is never compacted either way; the property only buys a
    * wasted snapshot/bin-packing pass plus an ERROR per commit.
    *
    * Zero clustering columns falls to `CompactionStrategy` and two or more to a
    * valid hilbert curve, so both remain eligible.
    */
  def autoCompactSupported(clusterColumns: Seq[String]): Boolean =
    clusterColumns.size != 1

  /** Build the properties required on an MV data table.
    *
    * `clusterColumns` is the liquid-clustering key the same DDL will emit as
    * `CLUSTER BY (...)`; it gates `delta.autoOptimize.autoCompact` (see
    * [[autoCompactSupported]]).
    */
  def mvDataTblProperties(spark: SparkSession, clusterColumns: Seq[String]): Map[String, String] = {
    val props = scala.collection.mutable.LinkedHashMap.empty[String, String]
    if (deletionVectorsEnabled(spark)) props += "delta.enableDeletionVectors"    -> "true"
    if (optimizeWriteEnabled(spark)) props += "delta.autoOptimize.optimizeWrite" -> "true"
    if (autoCompactEnabled(spark) && autoCompactSupported(clusterColumns))
      props += "delta.autoOptimize.autoCompact" -> "true"
    if (ChangePropagationFactory.forSession(spark).requiresMvCdf)
      props += "delta.enableChangeDataFeed" -> "true"
    props.toMap
  }

  /** Build the SQL TBLPROPERTIES entries for an MV data table. Empty Seq means none enabled. */
  def buildMvDataTblProperties(spark: SparkSession, clusterColumns: Seq[String]): Seq[String] =
    mvDataTblProperties(spark, clusterColumns).toSeq.sortBy(_._1).map { case (key, value) =>
      s"'${key.replace("'", "''")}' = '${value.replace("'", "''")}'"
    }

  def buildMvDataTblProperties(spark: SparkSession): Seq[String] =
    buildMvDataTblProperties(spark, Nil)
}
