# Standalone streaming tables

With the feature gate enabled, the extension adds a declarative SQL surface for
native Structured Streaming queries in the caller's existing `SparkSession`:

```sql
CREATE STREAMING TABLE IF NOT EXISTS monitoring.cleaned_events
USING DELTA
LOCATION '/tables/cleaned_events'
PARTITIONED BY (event_date)
OPTIONS (
  'displayName' = 'model.analytics.cleaned_events',
  'outputMode' = 'append',
  'trigger' = 'processingTime',
  'triggerInterval' = '10 seconds'
)
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')
AS
SELECT e.id, e.event_time, e.event_date, e.payload
FROM STREAM monitoring.raw_events
WITH (
  'skipChangeCommits' = 'true',
  'maxFilesPerTrigger' = '1000'
) AS e;
```

`STREAM table` and `STREAM(table)` mark only that relation occurrence as
streaming. An ordinary occurrence of the same table remains static. Each
streaming source can carry its own case-insensitive `WITH (...)` reader options;
duplicate keys and simultaneous `startingVersion` / `startingTimestamp` are
rejected before Spark receives the native options.

For Delta sources, `startingVersion='latestInclusive'` includes the current final
commit; native `latest` starts **after** it. `earliest` selects the first retained
JSON commit, whereas `earliestAvailable` selects the earliest version whose
snapshot Delta can reconstruct (which may be later after log cleanup).
OpenIVM records each symbolic start as a numeric version in the new checkpoint.
Resumes keep their offsets. Rebuilds resolve the strategy again. Changing the
strategy or switching to a numeric version changes the semantic definition.

For a new or rebuilt `availableNow` table with no explicit
`spark.databricks.delta.snapshotPartitions`, OpenIVM sizes the initial Delta
snapshot in the microbatch session: one partition per 5,000 files in the
largest source, rounded up, with a minimum of one and a maximum of 50.
This avoids scheduling many single-task iterator jobs for small snapshots.
It does not change the caller's session, source offsets, or trigger limits.
Resuming a checkpoint and `processingTime` queries retain their existing settings.

For new stateful streaming checkpoints, OpenIVM scopes the state-store partition
count to `max(4, min(16, spark.sparkContext.defaultParallelism))`. Set
`spark.openivm.streaming.statePartitions` to a positive integer to choose a count
for new checkpoints, or `inherit` to keep Spark's configured value. The setting
is applied only to the streaming query's configuration; it does not change the
shared session. Spark restores the selected count from the checkpoint offset log
on restart, and a rebuild with a new checkpoint selects it again.

## Raw Delta input policies

```sql
CREATE STREAMING TABLE enriched_events AS
SELECT e.id, d.label
FROM STREAM(events) WITH ('changeFeedMode'='log', 'maxFilesPerTrigger'='50') AS e
JOIN labels WITH ('changeFeedMode'='cdf', 'skipChangeCommits'='true') AS d
ON e.id = d.id;
```

`log` reads Delta log changes without enabling CDF. `cdf` requires CDF on
the source. Both expose only the table columns, including through `SELECT *`
and catalog views. A policy applies to each raw Delta leaf of that occurrence,
not to other references. Managed streaming tables, MVs and their physical
aliases cannot take these policies. Only streaming inputs accept starting
offsets (`startingVersion` or `startingTimestamp`) and rate limits.

With no starting offset the stream starts from Delta's current snapshot.
`skipChangeCommits` defaults to `false`: stream corrections fail instead of
silently changing prior append output. With `true`, the entire mutating commit is omitted, including
inserts in a mixed MERGE. Insert-only MERGEs and business tombstone rows
written as appends still flow. A scoped or dynamic partition overwrite with only
plain file additions also flows; one that replaces rows is skipped as a whole.
Mode and skip are semantic checkpoint settings. Without `changeFeedMode`,
legacy `STREAM` options, including native `skipChangeCommits`, are unchanged.
Even with an annotated static lookup, changing only a native driver's
`skipChangeCommits` reuses its checkpoint. The approval report still shows
the actual setting for each dispatch.

Attach reader options to physical inputs or stored views, not to CTE
references. For a lookup CTE, put the options inside its definition.

Static lookups default to the current snapshot for new events. They resolve
top-level columns by name and reject incompatible nested changes, including
reordered struct fields, before emitting rows. With skipping enabled,
OpenIVM retains only the required lookup columns and safely filtered
rows from the creation snapshot and accepted appends in RocksDB. Spark
encodes only requested columns within that scope. Unused `NOT NULL` fields
need not be retained, and selected fields keep their declared nullability.
The checkpoint pins the approved scope and the selected history for each
native batch.
Skipped updates and maintenance advance the checkpoint's consumed Delta
version without adding an empty RocksDB segment. Older checkpoints use
the retained head's version as the cursor. A proved whole-source overwrite
starts a new chain even if the replacement is empty.
On retry, OpenIVM uses that checkpoint to reclaim unpublished segments
without removing the lookup's published history or other subscriptions.
After an interrupted lookup reset, the checkpoint determines which chain
to keep, even when restoring a backup taken before the checkpoint changed.
Vacuuming already retained files cannot bring back a skipped update. Retain
the RocksDB state, the checkpoint and any not-yet-consumed Delta history.

The checkpoint pins that scope wherever the driver keeps its OpenIVM state, so
a driver with another `spark.openivm.statePath` or state-sync destination
resumes the stream from the state it restored. A stream an earlier build
created pinned where its driver kept that state: the first driver to resume it
from there records the scope's location-free digest in the checkpoint, after
which any driver resumes it. Until then, another driver refuses its CREATE with
`STREAMING_TABLE_SUBSCRIPTION_CHANGE_REFUSED` and changes nothing. Without
`spark.openivm.stateSync.uri`, the retained rows live only on the driver that
kept them, so another driver refuses with `STREAMING_TABLE_STATE_LOST`: set the
URI and resume the stream from the driver that kept them, or drop and create
the stream again, which replays its sources.

[Read-neutral table properties](MATERIALIZED_VIEWS.md#relation-local-delta-inputs),
such as `delta.deletedFileRetentionDuration`, `delta.autoOptimize.optimizeWrite`,
`delta.targetFileSize` and Fabric's `delta.targetFileSize.adaptive`, do not stop
a raw Delta input, whether they change alone or in a `dataChange=false`
`OPTIMIZE`. Each row is still emitted once. Any other `delta.*` change, or a
schema, partitioning or protocol change, fails the stream before it emits rows
past that commit. The error names the version and each change; recreate the
streaming table to read the new contract. A stream that reads a managed
streaming table uses Delta's own source, which skips such an `OPTIMIZE` too.

Set `spark.openivm.retention.requireScope=true` to require a single-use
`DeltaInputPlan` approval before writing a declaration that reads a Delta
source, raw or not. `explain` describes
the sources, retained columns, filters, state location and checkpoint without
writing the target. Approve the exact SQL and release its ticket after dispatch.
Admission rechecks the target generation (including absence) under the
lifecycle locks. Intervening source commits must be appends or maintenance;
an overwrite or correction during the wait requires fresh inspection.
A declaration without raw Delta settings reports each Delta source in the mode
the stream reads it natively. Its approval binds only the dispatch: the stream
reads and records its definition as it does without the setting.
An approved raw scope binds the definition and the whole source schemas. A stream
also records a read scope over only the source columns it reads, without
comments. When a fresh approval differs from the recorded scope only in what
the stream does not read, and OpenIVM resumes the definition change (see the
read signature below), admission adopts it instead of refusing the changed
scope. A stream recorded before read scopes gains one on its next unchanged
run.

A proven whole-source overwrite replaces a stateless, single-driver
`AvailableNow` result in one native Delta transaction. It uses the reset
snapshot and subsequent accepted rows, keeping the table, children, query ID
and checkpoint. The replacement verifies ownership against the transaction's
snapshot and requires Serializable isolation. An unrelated output write
before or during that transaction fails the reset without advancing the
committed checkpoint. Replaying an already committed batch does not write
its output twice. A lookup-only reset replaces that lookup's retained history
for new events, not prior output. A predicate-scoped overwrite is not a reset.
A skipping input also resets at a commit of an operation it cannot classify.
For [partitioned Delta inputs](MATERIALIZED_VIEWS.md#relation-local-delta-inputs), an unscoped replacement
of every old file suffices for exact replay. Skipping inputs require proof of
a static reset; an ambiguous reload stops before checkpoint advancement.
Continuous, stateful and multi-driver outputs reject driver resets.

Each batch of such a stream records a verified ownership cut in its commit's
`userMetadata` tag. The cut says that every target version up to it carries
only this query's data changes. A later reset checks only the commits after
the latest cut, so it still works after Delta log cleanup removes the early
history. An unowned write is reported even after its commit is cleaned up.
If cleanup removed the history before any cut was recorded, for example on a
target written before cuts existed, the reset is refused with an error that
names the table. Run `DROP STREAMING TABLE` and then `CREATE` it again to
rebuild it from the source.

## Native change data feed inputs

A `STREAM` input can read Delta's change data feed natively: `readChangeFeed`
or `readChangeData` set to `'true'`, without `changeFeedMode`. The stream then
gets every change row with `_change_type`, `_commit_version` and
`_commit_timestamp`, as Delta's streaming source gives them.

From Delta 3.3, that source fails on a commit without change files that
changes one file's stored deletion vector by more rows than it can pass inline
(delta-io/delta#5662), and on every restart after. A streaming table reads such
a commit from its files instead, under the rule batch reads use (see
[Deletion-vector changes that Delta's change feed cannot pass](MATERIALIZED_VIEWS.md#deletion-vector-changes-that-deltas-change-feed-cannot-pass)):

- For a file the commit removed and added back, the rows only the new vector
  hides are deletes, and the rows only the old one hides are inserts.
- The rows of any other file it removed or added are deletes or inserts.
- Every row carries the commit's `_commit_version` and the `_commit_timestamp`
  Delta's reader gives it.

The commit is emitted once, in the micro-batch that admits its first file.
Delta still reads every other commit and keeps the offsets, admission limits
and checkpoint. This covers raw tables and tables OpenIVM maintains, such as
views' tables and streaming tables, alike.

Only the files the stream admits count: a file its `excludeRegex` excludes is
neither checked nor replayed, as Delta's source reads none of its rows. Delta
3.2 passes such vectors itself, so a stream there replays nothing.

It has limits:

- A table with a `MAP` or `VARIANT` column fails such a commit with a
  streaming-table error that names the version, because Spark cannot compare
  its rows. Its commits are checked exactly, as batch reads check them, so only
  a commit whose inline vector exceeds 65,535 bytes fails.
- An input with `schemaTrackingLocation` keeps Delta's own reader.

## TEXT file sources

For a catalog-free TEXT file source, use `STREAM(text.` followed by a
backtick-quoted absolute Hadoop path or URI:

```sql
CREATE STREAMING TABLE monitoring.raw_events
TBLPROPERTIES (
  'trigger' = 'availableNow',
  'outputMode' = 'append',
  'onQueryChange' = 'fail'
)
AS SELECT value AS request_body, input_file_name() AS source_file
FROM STREAM(text.`abfss://container@account.dfs.core.windows.net/inbox`)
WITH (
  'pathGlobFilter' = '*.json',
  'cleanSource' = 'archive',
  'sourceArchiveDir' = 'abfss://container@account.dfs.core.windows.net/archive'
);
```

This boundary uses Spark's native TEXT streaming reader on both supported Spark
lines; it needs neither a catalog TEXT table nor a session view. Native TEXT
schema, `input_file_name()`, reader-option validation and post-commit file
cleanup are preserved. Other table/view boundaries retain catalog resolution.
The source path, schema and semantic reader options remain checkpoint
fingerprint inputs. Reissuing the same declaration resumes its checkpoint;
incompatible source/options changes fail under `onQueryChange='fail'` without
resetting the checkpoint.

A single native TEXT reader previously exposed through a DataFrame temporary
view can adopt the direct-path representation without the old session view.
OpenIVM requires the same physical source identity, occurrence, provider and
schema, and identical semantic reader options except equivalent Hadoop
qualification of `path` and `sourceArchiveDir`. It reconstructs the legacy
representation only as an in-memory logical plan and requires its **entire**
semantic definition to match the saved definition, including projection,
time zone, output/target schemas, sink settings, partitioning and watermarks.
Only a proven representation change is atomically recorded under the existing
lifecycle locks; the target generation, query ID and native checkpoint remain
unchanged. Other view/catalog rewrites or actual query/options drift are not
adopted. This does not enable the analyzer-drift bypass or rebuild the target.

Native asynchronous archive cleanup is not a durable cleanup queue and is not
guaranteed to finish before the driver exits.

`displayName` controls the friendly Structured Streaming query label shown in
the Spark UI and micro-batch job descriptions. OpenIVM sanitizes the label and
appends a stable target-identity suffix so independently active tables cannot
collide. When omitted, the target table name is used. Changing only
`displayName` restarts the native writer on its existing checkpoint without
rebuilding the target or replaying committed input.

For Spark hosts whose SQL parser rejects `OPTIONS` on this statement, the five
OpenIVM writer controls (`outputMode`, `trigger`, `triggerInterval`,
`onQueryChange`, and `displayName`) may instead be supplied in `TBLPROPERTIES`.
OpenIVM consumes these keys as runtime controls rather than persisting them as
Delta table properties; unrelated `TBLPROPERTIES` continue to be applied
normally. A runtime key may appear in only one of `OPTIONS` or `TBLPROPERTIES`;
declaring it in both is an error. Runtime values receive the same validation
regardless of clause.

## Destination layouts

Hive-style partitioning and Delta liquid clustering are separate, mutually
exclusive destination layouts. Layout columns reference the `SELECT` output
names, including aliases:

```sql
-- Hive-partitioned destination
CREATE STREAMING TABLE monitoring.events_by_day
PARTITIONED BY (event_date)
OPTIONS ('trigger' = 'availableNow')
AS
SELECT id, source_date AS event_date, region, payload
FROM STREAM monitoring.raw_events;

-- Liquid-clustered destination
CREATE STREAMING TABLE monitoring.events_clustered
CLUSTER BY (region, event_date)
OPTIONS ('trigger' = 'availableNow')
AS
SELECT id, region_code AS region, source_date AS event_date, payload
FROM STREAM monitoring.raw_events;
```

`PARTITIONED BY` produces native Delta partition columns and directories.
`CLUSTER BY` records native Delta clustering-domain and protocol metadata
without Hive partition columns. Streaming appends preserve the declaration but
do not automatically recluster existing data. Run native `OPTIMIZE` explicitly
when physical clustering maintenance is required; Delta 3.2 supports declaring
a single clustering key, but its Hilbert `OPTIMIZE` path requires multiple keys.

`WATERMARK <named-expression> DELAY OF INTERVAL ...` is optional. When present,
it appears before the relation alias and accepts a named input column or an
explicitly aliased derived timestamp expression:

```sql
FROM STREAM raw_events
WATERMARK timestamp_seconds(epoch_seconds) AS event_time
  DELAY OF INTERVAL 5 MINUTES AS events
```

The complete `SELECT` is parsed and checked by Spark 3.5. CTEs, nested
subqueries, stream-static joins, stream-stream joins, functions, and unsupported
streaming operations retain native Spark semantics. Streaming source providers
and reader options retain native Spark behavior where supported. The managed
target sink remains Delta-only: omitting `USING` selects Delta, and an explicit
non-Delta target provider is rejected.

Lifecycle commands use the same caller session.

When invoked from a worker thread, CREATE, SHOW, STOP, and DROP temporarily
bind that caller session as the thread-active session for Delta metadata work.
`DeltaInputPlan.explain` also binds it before parsing, so casts and arithmetic
use the same SQL settings during inspection and execution.
The previous thread binding is restored on success or failure; the process-wide
default session is not changed and no session is cloned.

```sql
SHOW STREAMING TABLES;
SHOW STREAMING TABLES IN monitoring;
ALTER STREAMING TABLE monitoring.cleaned_events STOP;
DROP STREAMING TABLE IF EXISTS monitoring.cleaned_events;
```

`CREATE` starts asynchronously and the query remains visible through
`spark.streams`. `STOP` retains the target and checkpoint for a matching
declaration to resume. `DROP STREAMING TABLE` stops the owned query and removes
its owned registration and target data after moving its checkpoint to the
configured archive.

### Bounded admission, stop, and startup health

Lifecycle admission and native stream cancellation use independent finite
budgets. Admission begins immediately before canonical target and managed-parent
guards are acquired, so definition/query analysis does not consume lock-wait
time. A semantic rebuild also discovers its downstream cascade before admission.
The complete target, parent, and descendant guard set is acquired in canonical
order under one shared deadline, rather than acquiring new descendant guards
after potentially slow manifest reconciliation. The cascade is revalidated
under those guards before any writer is stopped; if it changed during admission,
CREATE fails without authorizing cleanup and must be resubmitted.
One admission deadline covers every guard in the command. A stream takes the
guard of each managed upstream it reads shared, so streams that read the same
upstream admit each other while each waits for its own state-sync publication;
the upstream's own CREATE, rebuild or DROP still takes it exclusively.
A separate stop
deadline begins with the first native cancellation and covers every writer in a
cascade:

```sql
SET spark.openivm.streaming.lifecycleAdmissionTimeout = '60s';
SET spark.openivm.streaming.stopTimeout = '60s';
SET spark.openivm.streaming.firstProgressTimeout = '5m';
SET spark.openivm.streaming.catalogRetryTimeout = '5m';
```

`catalogRetryTimeout` bounds how long `SHOW STREAMING TABLES` catalog reads retry
transient failures, including catalog Future and connection timeouts. If a known
target still cannot be resolved, SHOW reports its live run when available, or
`metadata_unavailable` if the lookup timed out. A non-transient lookup failure
still reports `metadata_error`.

For a registered target, SHOW also retries the Delta lookup on an Azure Blob
503 `ServerBusy` response. Exhaustion reports `metadata_error` even for a live
run. The retry never starts a stream or replays a write.

These are the defaults. All settings require positive finite durations;
invalid, infinite, or overflowing values fail before lifecycle mutation.
Cancellation is limited to the native run-ID job group; unrelated jobs and
Spark's own stop setting are not changed. Admission timeouts report the phase,
waiter operation, observed owner thread when available, and phase-specific
wait duration while preserving fail-closed no-cleanup behavior.

A `StreamingQueryStopTimeoutException` means termination is unconfirmed.
SHOW retains query/run IDs and reports `stop_timed_out`; rejection, native
failure, and interruption have distinct stop statuses. Spark can report
`is_active=false` before its stop call actually finishes, so inactivity alone
never authorizes deletion or a replacement writer. A successful stop or the
matching termination listener event resolves the entry. Late old-run events
cannot clear a replacement run.

Before destructive DROP/rebuild/cascade work, every required writer must be
quiescent and target generations must be revalidated. A stop failure preserves
targets, checkpoints, manifests, and dependency/reset-completion metadata.
Already stopped writers may remain stopped. Resolve the stuck writer or let
the outer orchestrator recycle the Spark session before retrying.

Stops run on a bounded pool of at most 32 daemon workers per SparkContext.
Repeated stops of the same stuck run reuse its invocation; saturation fails
explicitly. Application shutdown interrupts workers without joining them.
An uncooperative native call may survive until driver-process termination;
daemonization is not proof of query termination.

The diagnostic-only startup watchdog reports `unhealthy` when a run exceeds
its first-progress deadline without progress/idle completion or reliably
observed stream-scoped Spark work. Checks poll at one-second intervals after
the deadline; active or unknown work delays diagnosis. Completed empty batches
and native idle events count as startup progress. New progress clears a
startup-only unhealthy state. The watchdog never stops queries, deletes
storage, or terminates the session; SHOW exposes its bounded failure details.

OpenIVM requires positive native progress retention:
`spark.sql.streaming.numRecentProgressUpdates` must be at least `2` when
explicitly configured. On the supported Spark versions, `1` leaves the native
progress buffer empty. Remove the override to retain Spark's default of `100`.
An incompatible value is rejected before CREATE starts, resumes, or rebuilds
a writer; OpenIVM never changes this application-wide setting. Native progress
is reconciled before the same SHOW response is built, so a recovered startup
diagnostic does not linger for an extra poll. Real query and stop failures remain visible.

`spark.sql.streaming.maxBatchesToRetainInMemory` controls batch caching, not
progress history. Setting it to `0` remains supported and does not disable
native progress reporting.

Checkpoint archival requires a durable Hadoop-filesystem root outside managed
table storage:

```sql
SET spark.openivm.streaming.checkpointArchive.uri =
  'abfss://<workspace>@<onelake-endpoint>/<lakehouse>/Files/_openivm-archive';
```

Without this setting, an application whose streaming tables live in a lakehouse
uses that lakehouse's `Files/_openivm-archive`; see
[Lakehouse defaults](LAKEHOUSE_DEFAULTS.md).

Each archived checkpoint is written under
`<archive-root>/<catalog>/<namespace>/<table>/_openivm-checkpoint-<utc-epoch-ms>`.
Its `_openivm-archive-event.json` records the lifecycle action, operation ID,
root target, old target identity, and—when a semantic change caused a rebuild—a
redacted field-level definition diff. OpenIVM fails closed before deleting a
checkpoint when the archive setting is absent or the move cannot complete.

Once the move is verified, OpenIVM deletes Spark's checkpoint data from the
archive: its offsets, commits, state store and metadata. It keeps its own
records, which later operations read: the archive event, the `_openivm`
definition and a DROP's retirement proof. No operation starts or resumes a
writer from an archived checkpoint, so a rebuild of a stateful stream no longer
keeps a full copy of its state store. Each pass records the entries it deleted,
with their file counts and bytes, in the archive's
`_openivm-archive-pruned-v1.json`. Archives that an earlier build kept whole are
eligible at the table's next DROP or rebuild only when their readable definition
agrees with the archive event's complete target binding. Both records must
contain exactly one complete JSON value, with no trailing non-whitespace data.
An unreadable record or disagreeing definition logs a warning and leaves that
archive's payload and pruning receipt untouched, without preventing other verified archives from
being reclaimed. Unknown entries and the live checkpoint are left alone.
A pass that fails leaves what remains for the next one.
An interrupted DROP retries pruning after verifying its existing archive,
before retiring the DROP receipt; it does not need another checkpoint move.
Before stopping writers, it checks the normalized archive root against the
root table and every streaming and materialized target in the cascade. Keep
the archive and managed data directories disjoint and on the same filesystem
as the streaming checkpoints so the move can use a directory rename. Cascade
preflight also resolves each complete per-target archive destination, including
qualified namespace segments and filesystem symlinks, and checks it against all
paths that the operation can delete before stopping writers. For DROP this
includes each stream's private retirement directory, even when the archive
belongs to a different stream or materialized view. The destination checks
also cover fresh rebuilds and retries using a saved reset plan. Archive writes
repeat the destination check. Only a cascade that includes a streaming table
requires a streaming archive. A materialized view can be dropped along with
its materialized dependents without setting this property.

If a DROP is interrupted, keep the same warehouse and archive root and retry
the original DROP. `DROP STREAMING TABLE IF EXISTS` also finishes a pending
removal after catalog unlink. Do not move checkpoints back, delete residual
files, or recreate the table first. A receipt under the warehouse's
`_openivm-streaming-drops-v1` directory preserves the generation and parent
edges while cleanup is in flight. A moved checkpoint is evidence for cleanup,
not a checkpoint from which to start a writer. Its archive event and definition
must match the qualified identity, path, Delta ID, streaming-table ID and
definition fingerprint. For an external `LOCATION`,
DROP first renames the verified data into a private sibling directory before
recursive deletion. A retry never treats a replacement at the old location as
leftover data. An absent table alone is not evidence of a completed DROP.
When only marker retirement remains, so the binding, checkpoint and data are
already gone, `CREATE` of the same name finishes that DROP through the same
retry first. Otherwise `CREATE` refuses until the DROP is retried.

If a rebuild fails while moving a checkpoint, retry the exact replacement
`CREATE` with `onQueryChange='rebuild'`. DROP checks live archive events across
the plan before issuing a receipt, so a rebuild event cannot trap the stream
between the two operations. Conversely, a rebuild cannot resume cleanup of an
unfinished child with a pending DROP or delete a different generation that
has taken over its location.

For a SQL client or dbt integration, successful `CREATE` statement completion
means that the declaration was accepted, not that the query finished. Capture
the returned `table_name`, `query_id`, and `run_id`, then poll `SHOW STREAMING
TABLES IN <namespace>` on the same owning `SparkContext`/driver until the row
with that identity is inactive, has status `stopped`, and has an empty
`last_failure`. Treat failed, missing, disconnected, and timeout states as
errors.

Release downstream table references and run post-hooks only after that terminal
check. Repeating an identical `CREATE STREAMING TABLE` resumes its checkpoint;
there is no separate `REFRESH ST` syntax. Once rows are persisted in Delta,
ordinary Spark or SQL clients that share the metastore and storage can query
them.

`AvailableNow` executions terminate naturally after consuming all data currently
available:

```sql
CREATE STREAMING TABLE monitoring.snapshot
OPTIONS ('trigger' = 'availableNow')
AS SELECT id, value FROM STREAM monitoring.raw_events;
```

Reissuing the identical declaration after completion resumes the same checkpoint
and persistent query ID with a new run ID. With no new source commit, the new run
does no source-row or target-data work. New inserts are consumed exactly once on
the next run; already committed input is not replayed.

Restore the checkpoint and its Delta target together, from one storage-level
copy of the whole target directory: the checkpoint lives inside it, under
`_openivm-checkpoint`. Before resuming, OpenIVM
checks the checkpoint's query ID, offset and commit logs against that writer's
Delta transaction epoch, not the Delta table version. One pending batch can
resume on either side of the sink commit because its end offset is already
durable. An [empty replay repair](#expired-committed-batch-replay) can advance
both Spark logs without a sink write. If the writer identity or progress cannot
be reconciled, restore a matching pair before retrying. OpenIVM does not reset
the stream or reconstruct a lost offset.

When `delta.setTransactionRetentionDuration` drops an idle writer's transaction,
OpenIVM uses the epoch of that writer's latest retained commit, but only if the
retention window explains the missing transaction. A batch that was written but
not committed in the checkpoint is refused, because the native sink would write
it again. The retention can come from the target's table property or from the
session default `spark.databricks.delta.properties.defaults.setTransactionRetentionDuration`
in effect when the target was created. A Delta checkpoint written after the
transaction expired, for example with `checkpointInterval = 1`, does not change
this. On a fresh driver, resubmit the **same declaration**. You do not need to
set the session default again. Do not `UNSET` the property on the target:
that cannot supply a missing range proof and can invalidate the stored
definition if the declaration specified the property.

A matching query ID and epoch do not prove that a target and checkpoint come
from the same recovery point. Every batch commit records a digest of the
checkpoint's end offsets for that batch in Delta `userMetadata`, as
`openivm.stream.v1;...`. If you set a non-empty `userMetadata` as a sink option
or through `spark.databricks.delta.commitInfo.userMetadata`, the commit keeps
your value verbatim after a final `;user=` field. After each commit the sink
also stores a receipt under `_openivm-checkpoint/openivm-sink/<epoch>` that
binds the range to that exact Delta commit: its version, the writer
transaction's `lastUpdated` time, and the path and size of every data file it
added. Resume refuses a target whose epoch wrote a different range than the
checkpoint records, or whose epoch commit is not the commit the receipt
recorded. While Delta retains the commit, the receipt must match its version,
time and added files. After Delta log cleanup removes it, the target's
retained transaction must still carry the recorded time, and the target must
still hold every recorded file with its recorded size.

Every resume must prove the range of the epoch it reconciles. Only the
operator's attestation, described below, certifies an epoch that predates
these proofs. Resume refuses, and leaves the checkpoint and target unchanged,
when:

- the epoch's commit predates these proofs and the checkpoint has no receipt;
- Delta log cleanup removed the commit before the checkpoint held its receipt;
- Delta log cleanup removed the commit and the files it added are gone, for
  example after `OPTIMIZE` compacted them, or the commit added no files.

Delta `RESTORE` can roll back the target's rows without rolling back the
writer epoch. Before resuming, OpenIVM checks every Delta commit after the
proven writer version through the target snapshot it inspected. Row-neutral
maintenance such as `OPTIMIZE` with `dataChange=false`, ordinary `VACUUM`
and empty transactions can pass. A missing intervening commit, an external
data change or a restore back to the writer version breaks continuity.
A retained sink receipt does not bridge a gap after the writer. A running
stream applies the same check around each batch it writes. If resume or a
running stream reports `cannot prove target continuity`, recover as described in
[Restoring a streaming table's target](#restoring-a-streaming-tables-target).

On upgrade, even a matching pair cannot resume on its own if the latest sink
epoch predates range proofs and has no receipt: nothing in the pair proves
that the target and checkpoint come from one recovery point. If they do, as
when a stream has only ever run in place and you are upgrading from a release
before range proofs, attest it by setting
`spark.openivm.streaming.resume.adoptLegacyCheckpoints=true` for the first
run after the upgrade. The refusal names this setting. Resume then adopts the
epoch once, only if every other check passes:

- the target's writer transaction is that epoch, and the checkpoint has
  committed that batch, or planned it and has yet to commit it after the
  sink wrote it;
- Spark planned that batch no later than the Delta commit that wrote it, and
  planned any later batch no earlier;
- every state store in the checkpoint holds the version the next batch loads;
- the writer commit, if Delta still retains it, carries no OpenIVM tag;
- every commit after the writer commit is row-neutral. Once Delta log
  cleanup has removed the writer commit, every retained commit must be.

Adoption records an adopted receipt under
`_openivm-checkpoint/openivm-sink/<epoch>` with the writer transaction's time,
the range and the target version it checked, and logs a WARN. Later resumes
prove the epoch from that receipt and need no setting, and the next batch is
proved normally. The setting changes nothing for an epoch that is already
proved, so you can remove it once every stream has run, or keep it. If Delta
log cleanup later removes the history after an adopted receipt's version
before the stream writes again, resume refuses and names the setting. Set it
again to adopt the epoch from the retained history.

The same setting adopts a streaming table that has no dependency witness
(`_openivm-streaming-children-v1` in its directory), because a release before
witnesses created it or state synchronization was off at the time. A child
registering with such a source refuses with `missing generation witness` and
names the setting. Under it, the table adopts its own generation when it
registers again, and so does a child's source that has not run yet. Its
witness then starts empty, and each child records itself as it registers
again. Run every stream once with the setting, sources before their readers,
before you drop or rebuild a source: until then, its witness does not list the
readers that have not run.

Attestation is a promise the checks cannot replace. A pair whose checkpoint
is older than its target, with the same epoch, can pass every check. Never set
the setting after restoring a target or checkpoint separately. Without
attestation, if the sources still contain **all** required input and the
target is still owned and intact, you can rebuild under a new retention
policy without an explicit `DROP`. For example, if `t` previously inherited a
short session default, make the new retention explicit in its declaration:

```sql
CREATE STREAMING TABLE t
TBLPROPERTIES ('delta.setTransactionRetentionDuration' = 'interval 30 days')
OPTIONS ('trigger' = 'availableNow', 'onQueryChange' = 'rebuild')
AS SELECT id FROM STREAM src;
```

This is a **destructive replacement**, not a resume. The changed table
property triggers the normal rebuild and downstream cascade described below.
It creates a new writer and checkpoint and replays the source. Recreate
affected descendants afterwards. `onQueryChange='rebuild'` alone does not
force a rebuild of an unchanged definition. If you want to keep the original
definition, the alternative is `DROP STREAMING TABLE` followed by `CREATE`
from retained input. Without a proven pair or replayable sources, stop rather
than resetting the checkpoint.

A first `CREATE`, or its pending first batch before any sink commit, needs no
proof because the target has no writer transaction or data files yet.
If the first offset write failed before publication, rerun the same `CREATE`.
For an owned checkpoint with a query ID, no state or commits, and no target
transactions or data files, OpenIVM removes unpublished `offsets/.0.<uuid>.tmp`
files, empty or partially written, only when they are the sole entries in `offsets`. A published `offsets/0`
instead follows Spark's normal replay path.

A retained epoch from an older query is not enough if the target also records
another streaming writer. OpenIVM refuses conflicting writer IDs and missing
source positions before persisting a changed definition on restart. For multiple
streaming inputs, OpenIVM keeps one rolling receipt under
`_openivm/idle-sources-v1` in the checkpoint. Before Delta writes, it binds the
start and end positions to the query, ordered inputs and target generation.
The receipt stops advancing once all inputs have reported an offset. It lets
an idle branch start after Spark purges older offsets. Contradictory retained
positions still prevent a restart. Without a receipt, a write that depends
on an absent start needs complete native offset history. A source-local file
number is not proof.

An older stateless stream can resume after cleanup if every streaming input
now has an end offset and Delta has already committed that exact writer epoch.
The number of offset slots must match the analyzed streaming inputs before
OpenIVM records either receipt or hands a multi-input batch to Delta.
Static lookups and repeated references to a CTE do not add offset slots.
A lookup can aggregate static rows, but a streaming aggregate or a join
between two streams needs state and cannot use this exception.
Spark discards the replay or Delta skips the duplicate epoch. This exception
does not reconstruct the missing start or write an idle receipt. An unwritten
batch, missing end position or stateful replay still requires the original proof.
Neither receipt replaces the range proof or target continuity check above: an
epoch whose commit has no range proof is still refused unless it is adopted.

A source edit that cannot change what the stream writes does not change the
definition. OpenIVM records a read signature beside the definition: a digest of
the analyzed plan, output schema, watermarks and the source columns the query
reads, ignoring the columns it does not read and every column comment. When the
stored and submitted signatures match and every other semantic field is
unchanged, OpenIVM re-records the definition and resumes the same checkpoint
instead of rebuilding and replaying the sources. A stream and the views that
read it therefore keep running across a comment on any source column, such as
one written by dbt `persist_docs`, and across a column the stream does not read
being added, renamed or dropped. The signature covers the expanded plan, so this
includes declarations that read catalog views or take raw Delta policies.
Changing a column the stream reads, for example dropping and adding it again,
still needs `onQueryChange=rebuild`, which also drops the managed objects
downstream of the stream (see below). A static lookup must keep every column
apart from comments. A stream with a retained (skipping) lookup still needs the
rebuild for any source schema edit, comments included, because its retained
rows are bound to the exact approved scope.

A raw Delta reader (`changeFeedMode`) restarts across such an edit and reads
only the columns the query selects. A running query still stops when a column
is added, renamed or dropped; resubmitting the declaration resumes it. A stream
Delta reads natively follows Delta's restart rule: it resumes across an added
column and comments, but Delta cannot restart across a renamed or dropped
column, so OpenIVM refuses that resume and leaves the rebuild available.

The earlier rule still applies, and is the only one for a definition persisted
before read signatures; such a definition records one on its next unchanged
run. When every previously recorded source column is unchanged, the output
schema is unchanged, and the analyzed plan matches apart from relation output
lists, OpenIVM resumes the same checkpoint. Declarations that expand views or
bind raw Delta sources stay strict under this rule, because a redefined view
leaves the declaration unchanged. Setting
`spark.openivm.streaming.definition.ignoreAnalyzedPlanDrift=true` also resumes
an unchanged, view-free declaration whose analyzed plan is encoded differently,
for example after a Spark runtime patch. It is off by default because session
settings such as ANSI mode or the time zone surface only in the analyzed plan.

The checkpoint is bound to the persisted semantic definition. A changed query,
source identity, source semantic option, watermark, output mode, partitioning,
or target property fails without stopping or mutating the existing table by
default. Explicit `OPTIONS ('onQueryChange' = 'rebuild')` opts into destructive
replacement of the extension-owned target. The previous checkpoint's OpenIVM
records remain in the archive for diagnosis and audit; its Spark data is
deleted once the move is verified.

Operational source options are not part of the semantic definition: the rate
limits `maxFilesPerTrigger` / `maxBytesPerTrigger` and, **without an explicit
`changeFeedMode`**, the native Delta change-commit
tolerances `ignoreDeletes`, `ignoreChanges` and `skipChangeCommits` (keys are
case-insensitive). Reissuing a declaration that changes only these options
restarts the same checkpoint and table with the new values and records them in
the persisted definition; it never rebuilds. This is the documented Delta
remedy when a source starts committing retention deletes and the query fails
with `DELTA_SOURCE_IGNORE_DELETE`: add `'ignoreDeletes' = 'true'` and reissue.
`startingVersion` and `startingTimestamp` stay semantic. Definitions persisted
by earlier versions, which counted the tolerances as semantic, are accepted as
the same definition and re-persisted in the current form, including a pending
rebuild's reset journal, so upgrading the extension never rebuilds a stream.

Before rebuilding or dropping a managed target, OpenIVM resolves one dependency
graph spanning both streaming tables and materialized views, then drops every
transitively downstream managed object in reverse topological order (leaves
first). This applies to `onQueryChange=rebuild`, `DROP STREAMING TABLE`, and
`DROP MATERIALIZED VIEW`, including mixed chains such as streaming table →
materialized view → streaming table. All required native queries, including
the root writer, are stopped before any target or checkpoint is removed.
Fan-out and diamond
dependencies are deduplicated. Missing, corrupt, or generation-mismatched
dependency metadata aborts the operation before the requested upstream target
is mutated.

Concurrent rebuilds and drops may retire shared readers while admission waits.
OpenIVM continues with the fresh subset when every remaining reader has the
same generation. A failed optimistic inventory is retried once after active
cascades finish. New or changed reader generations still refuse admission
before any writer is stopped.

Materialized children are identified by the resolved Delta path and table ID,
not by a shared table name. A registered alias can use a different name or
schema. OpenIVM checks the live binding against stored source snapshots, pins,
the direct materialized-view dependency map or the intercept source ledger.
If a replacement or ambiguous alias makes the original binding uncertain,
verify the source registrations before retrying the cascade.

With [state synchronization](STATE_SYNCHRONIZATION.md), new streaming and
materialized parents keep a generation marker and one marker per managed
streaming-table or materialized-view child under
`_openivm-streaming-children-v1` in the parent's Delta directory. Child markers
bind the child's catalog identity, table identity and Delta generation. Keep
these files with the table, outside the local state tree. Before a destructive
cascade, OpenIVM checks each visited parent's markers against the recovered
graph. A valid but older snapshot can omit a child entirely, even when the
parent record is intact. Reset journals retain exact parent-generation bindings
for materialized descendants so recovery can retire only the completed child
generation; a missing or mismatched catalog entry fails closed rather than
being inferred from a reused name.

MV creation records the analyzed parents by qualified Delta path, Delta ID
and managed generation, including aliases, even without state synchronization.
For older local records, an existing qualified source takes precedence over
a same-named object in the current database. If an unowned Delta table has
replaced a local MV, cleanup follows the original MV's dependents without
removing the replacement or its data.

With synchronization, an interrupted initial load can initialize its owner
marker only when the nonce committed by that load matches its pending CREATE
receipt. Before registration, OpenIVM seals the receipt to the Delta ID,
declaration, effective MV identity and parent generations. After a lost
catalog publication, retry the exact declaration. A sealed receipt cannot
recreate a missing owner.
Another declaration, including `CREATE OR REPLACE` of a missing MV, cannot
reuse an interrupted initial load. If the load never reached its owner marker
and no catalog row, registration or relation claims its path, the CREATE
removes the load and its receipt and builds fresh; otherwise it fails and
leaves the load unchanged. `DROP MATERIALIZED VIEW IF EXISTS` of the missing MV
removes such a load the same way. Intercept loads are kept for their
original declaration.
Redefining an MV from or to a query with managed parents requires explicit
DROP and CREATE; a policy-only change does not replace the generation.

First CREATE publishes the checkpoint manifest before starting Spark. If
native offsets exist without `definition-v1.json`, restore the original
manifest before retrying. A new declaration cannot claim those offsets,
even when the original stream produced no rows.

For a synchronized streaming table, first CREATE stages its definition as
`_openivm-pending-definition-v1.json` in the new target before binding the
Delta ID. A retry must match the declaration, source identities, lookup set and
physical generation. If a static lookup advances after the failed attempt, the
retry preserves the original staged lookup version instead of silently
changing the initial snapshot. The owner marker precedes binding; a bound retry
requires the original marker. Publishing the checkpoint manifest consumes the
pending file. If creation stops before staging, or the evidence is missing or
inconsistent, verify the original target and recover manually. An empty table
is not proof of ownership.

Before a streaming DROP or a materialized DROP with streaming dependents,
OpenIVM synchronously publishes the dependency graph. It removes each
child's exact parent markers before retiring the local edges. A retry can
reconcile a restored edge after its marker was removed only with proof
of the child's exact generation.

An MV-only cascade writes its generation proofs before removing any view.
With no checkpoint archive configured, the proofs live under
`_openivm-materialized-drops-v1` in the warehouse, outside the data and local
state directories. OpenIVM removes these temporary proofs when the cascade
finishes locally or, with state synchronization, when a snapshot containing
the root removal commits. Queueing an asynchronous backup does not remove
them. An interrupted cascade or failed publication keeps the proofs for
retry. A configured checkpoint archive retains its events as before.
Keep the same warehouse and archive setting on retry. Neither a missing
table nor a proof for a different generation authorizes cleanup. State
synchronization captures the cascade as a unit, not after each dependent.

Materialized DROP cascades archive a generation-bound witness
for the root before retiring any descendant. That witness records intent, not
removal: a still-live root must include its current readers on retry. After
restore, an unqualified root whose registration is gone requires that exact
witness in the requested catalog and namespace, with both binding and data
absent. For qualified sources sharing a short name, a snapshot or version pin
with one consistent path and Delta ID can rule out an unrelated parent. Neither
replaces the actual edge's archive proof. An MV's recorded managed-parent
generation proves its edge only when its path, Delta ID and streaming-table ID
all match. An MV dependency bound to a different generation rules that source
out. An MV created before those records may follow its qualified source only
when that live registration and table predate it and no replacement is pending.
Children of a local replacement at a materialized parent's location still bind
the managed generation, and the replacement table is kept. A shared descendant needs one
archive proving every planned parent generation. If an earlier DROP recorded
only part of a diamond, finish that narrower DROP first.
A receipt-less v1 event in a live checkpoint must match the target generation,
action and root. Nested v1 cascades may name that same root instead of the
immediate parent as the cause. Unexplained markers still prevent the cascade.

If the graph is incomplete, restore a current snapshot or resubmit the
missing declarations in source order before retrying. A failed child-marker
retirement keeps its dependency record. OpenIVM records the last authorized
deletion for each target in `_openivm-streaming-reset-index` under the
warehouse. Keep this directory with the warehouse. Retry DROP (use `IF
EXISTS` for a streaming table) or resubmit the exact interrupted rebuild.
Recovery requires the matching generation and parent bindings, absent data
and no replacement registration. A missing registration alone never
authorizes deletion. A replacement that completes a reset publishes its
catalog synchronously before clearing the journal, even with asynchronous
backups enabled. Reusing a dropped streaming name also publishes the
retirement synchronously before staging the new generation. A restored
subtree with missing data needs separate retirement proof for every node.
Once a shared child is retired, replay no longer requires its surviving
co-parent to retain the old generation's witness.

An unchanged legacy streaming declaration can resume with its original
registered edges. This does not certify new edges or prove that all its
children are known. Without a generation marker,
synchronized deployments refuse automatic destructive cleanup. The
[offline MV upgrade](#offline-upgrade-for-legacy-cdf-materialized-views)
below does not certify streaming tables.

The cascade does not recreate descendants. After an upstream streaming rebuild,
an orchestrator must resubmit all dropped streaming-table and materialized-view
declarations in topological order so new checkpoints and definitions bind to
the replacement source generation.

Retry an interrupted rebuild with the exact replacement declaration, including
`onQueryChange=rebuild` and the **new** `LOCATION` if the table is moving. The
reset journal binds the old generation and reserves a separate streaming table
ID for the replacement. Its sibling file stays beside the old path; the
warehouse index points back to it. A surviving copy can resume the same
operation. Conflicting copies, an unverified path or a changed dependency
generation stop recovery rather than authorizing cleanup. Before stopping
writers or advancing the journal, the retry checks the root and every
unfinished descendant under the admission locks. A new reader, a changed
generation or a repointed Delta alias prevents replay, even when state
synchronization is off. A materialized-view `CREATE` takes a read lock on the
managed generation behind each Delta path it reads, including one reached
through a differently named alias, and revalidates its sources under those
locks. Rebuilds and streaming or materialized `DROP` cascades hold write locks
on every planned generation from their final check until retirement ends. A
reader admitted first is caught by that check. A later one waits and is
refused once its source is gone. These locks serialize commands within one
Spark driver only.

Before stopping any writer, a rebuild checks its physical inputs against the
entire deletion plan. A replacement cannot read a descendant it would remove,
even through a static join or a Delta alias. Each table's archive directory
must also be disjoint from the plan and replacement location. This applies
on retry as well.

If checkpoint archival stops just before or after the directory rename, retry
the rebuild or drop the still-owned table. The original operation, decision,
generation and position in the cascade must match the journal. Older reset
journals without reserved IDs accept the event's own nonblank operation ID
instead, because a pre-upgrade retry stamped its events with its own
operation. Recovery uses the same archive destination; it does not treat an
unrelated rebuild event as proof of a DROP. For those older same-path
journals, a replacement requires the retired generation's unique archived
checkpoint and definition, whichever attempt archived it. A failed rename
could leave the event's original timestamp in a later archive directory.
Only a verified legacy event can explain that difference. An ordinary DROP
could also retire the original without clearing a same-path reset. In that
case the exact replacement requires a complete descendant plan, the original
archived definition and a matching DROP receipt, including any managed parent
generations. An empty directory at an unregistered destination is not proof
of ownership. An older CREATE
retry could also register a replacement before recording the original's
retirement. Recovery checks both generations and the completed descendant
plan before treating the old path as occupied by the replacement. A replacement with
an owned manifest at the destination must match it. Its dependency record may
still be missing or name the retired generation; CREATE publishes the
replacement's record before clearing the journal. Any other record is refused.
A retry that creates the replacement derives a stable ID from the immutable
journal fields, so it can resume even before the dependency record is
published. A pre-upgrade retry could instead register a random-ID replacement
before its manifest. Before repairing the journal or binding that table,
CREATE checks its Delta schema, partitioning, clustering and declared properties
against the replacement. It must still be the pristine unbound (version 0)
or bound (version 1) generation, with no conflicting registrations. A retry
does not bind version 1 again. With state synchronization the staged
first-CREATE definition must also match; disabling synchronization cannot
bypass an existing pending definition or dependency witness. Otherwise CREATE
refuses it without changes. DROP cannot finish such a manifest-less
replacement; complete it with CREATE first.

With state synchronization, a replacement stages its definition separately,
bound to this reset. The journal alone cannot authorize binding a copied
Delta table. A staged replacement is not evidence of a first CREATE, and a
first-CREATE definition cannot stand in for a reserved replacement. A
retained static lookup keeps its staged baseline when new rows arrive before
retry. Changing the lookup identity or rewinding below that baseline is not an
append.

While the journal is pending, do not create new dependents. CREATE checks
resolved streaming sources under the lifecycle locks, including Delta aliases
and path reads. A retry can finish a journaled materialized child whose
registration, relations and stored data are already gone, or whose storage
delete stopped partway and left no Delta table at its location (see DROP in
[Materialized views](MATERIALIZED_VIEWS.md#refresh-timing)). To abandon a rebuild
of a still-owned table, use `DROP STREAMING TABLE`. If cleanup is interrupted,
retry DROP before reusing the name; its receipt remains until the matching
reset journal has been cleared. A pre-upgrade DROP receipt did not include
a reset binding. For a matching legacy generation, retry pins the journal
separately so the original archive receipt and parked path remain valid.
DROP rechecks the journal before clearing it, including after a partial clear.
For a journal or rebuild handoff it also saves a retirement proof alongside
the archived checkpoint before removing the ticket. If the prior dependency
snapshot is restored, DROP can retire its exact surviving edges against that
archive without reusing an occupied path or archiving the checkpoint again.
Keep the proof with the original event and definition; a rebuild event by
itself is not evidence of a completed DROP.

An unreadable live manifest is not treated as an absent manifest during raw
Delta input-scope preparation: read and parse errors propagate before lifecycle
writes. A genuinely absent manifest still follows first-creation recovery.

When locating one known streaming generation's archive, a malformed historical
event can be excluded only if its intact definition proves a different Delta
and streaming-table generation at the same owned path. The historical archive
is retained with a warning. Missing or corrupt definitions, corruption of the
required event, and multiple matching archives still refuse recovery. This
exclusion does not authorize pruning or apply to unbound archive searches.

Recreate previously analyzed source DataFrames/Datasets after a destructive
same-path rebuild. OpenIVM rejects a resolved Delta reader whose bound table
identity differs from the current source generation before creating its target.
This includes snapshot-pinned batch inputs (for example, time-travel dimensions
in a stream-static join), which otherwise may access a deleted checkpoint.
Version changes within the same Delta table identity remain valid; the guard
does not refresh a time-travel query to a different version or clear global caches.

State-store selection remains ordinary Spark configuration; the extension does
not clone the session or mutate `SparkConf` / `SQLConf`:

```sql
SET spark.sql.streaming.stateStore.providerClass =
  org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider;
```

The implementation uses native append/complete output modes and native
processing-time or `AvailableNow` triggers. It does not provide continuous
processing, an update-mode MERGE sink, arbitrary Scala state callbacks, or a
pipeline scheduler.

### Offline upgrade for legacy CDF materialized views

Use `LegacyMvMigration` **once per warehouse**, before admitting new
declarations, for completed MVs created before dependency witnesses or
before enabling sync. REFRESH success, a readable checkpoint and an empty
list of children cannot prove there are no other dependents.

1. Stop all drivers, writers, DDL and maintenance. Preserve the metastore,
   Delta data and logs, warehouse metadata and state snapshots together.
   Independently audit the complete set of generations and all direct MV
   parents against deployment records, including late and shared children.
   Do **not** generate the inventory from the restored RocksDB listing alone.
2. Use a single enabled OpenIVM driver with the original warehouse and
   metastore. If [startup verification](STATE_SYNCHRONIZATION.md) rejects
   an old local RocksDB store without native transaction proof, preserve it.
   Only if the latest committed snapshot covers the audited deployment,
   move the old local root aside and restart with the same
   `spark.openivm.statePath` to restore it.
   Do not overwrite the old root or bypass startup verification.
   Set `spark.openivm.stateSync.uri`
   to the intended destination and `spark.openivm.stateSync.async.enabled=false`
   at startup. Configure `spark.openivm.streaming.checkpointArchive.uri` for
   subsequent cascades. Use the Scala API with the audited values:

   ```scala
   import org.openivm.spark.commands.LegacyMvMigration
   import LegacyMvMigration.View

   LegacyMvMigration.migrate(spark, Set(
     View("totals", totalsPath, totalsDeltaId, totalsDefinitionId, Set.empty, Some(totalsViewSql)),
     View("summary", summaryPath, summaryDeltaId, summaryDefinitionId, Set("totals"))
   ))
   ```

   Use the exact backing location and Delta metadata ID (including
   `__ivm_data` for a wrapper), `MvCatalog.mvIdentity` of the audited
   `MvMetadata`, and the names of **all** direct MV parents, not base tables.
   Supply the metastore's exact `viewText` for a public Spark VIEW, otherwise
   leave `publicViewSql` at `None`.
3. The call verifies the registrations, Delta version-zero CREATE vectors,
   resolved source generations and parent maps. It stages owner and child
   proofs, publishes the bound state checkpoint, rechecks the entire graph,
   then activates it with one warehouse receipt rename. Keep both
   `_openivm-streaming-children-v1` and `_openivm-streaming-reset-index`.
   After an interruption, keep writers stopped, restore the original evidence
   and retry the **same** inventory and destination. An active warehouse
   rejects another migration; never delete receipts to retry. Verify the
   graph from a fresh restore before resuming writers. A witnessed child
   still requires explicit DROP followed by CREATE to change its definition.

This deliberately narrow route requires atomic rename (`file` or HDFS), a
dedicated `spark_catalog.default` warehouse with only unqualified legacy MVs
and their local Delta sources, simple lowercase names, standard paths, and
retained CREATE history and dependency maps. It excludes guarded sync,
streaming catalogs, partial or stream-only dependency markers,
mixed/new synchronized generations, aliases, pins,
custom identities, subscriptions and unresolved replacements. If a generation,
wrapper, edge or independent inventory cannot be proved, recover the original
evidence instead. Never manufacture markers or use this procedure to repair
a lost witness or an interrupted synchronized CREATE.

### Changing a streaming table's target columns

A column added to a streaming table's target outside its stream, for example
with `ALTER TABLE ... ADD COLUMNS`, or one whose type changed, stops it.
Declaring it again reports that the target's schema drifted from its stored
definition, names those columns and the recovery: `DROP STREAMING TABLE` and
`CREATE` it again, which rebuilds it from its sources.

### Restoring a streaming table's target

Do not use `RESTORE TABLE` on a streaming table, by name or by Delta path, to
a version or a timestamp. Delta restores the target's files but keeps each
writer's transaction epoch, and it restores neither the checkpoint nor the
source positions. Delta accepts the `RESTORE`, and queries of the table
return the restored rows. OpenIVM refuses everything that would build on
them, and leaves the target, its checkpoint and its readers unchanged:

- The stream stops. Declaring it again reports `cannot prove target
  continuity`, and a running stream fails with the same reason at its next
  batch, before it writes.
- Its readers wait, under every refresh policy. `REFRESH` and
  `ALTER ... SET REFRESH POLICY` of a materialized view that reads the table,
  `CREATE MATERIALIZED VIEW` over it, and creating or resuming a streaming
  table that reads it report the same reason before they write or advance
  anything. They do not recompute from the restored rows either: a recovered
  copy would then be older than what they consumed.

Recover in one of two ways:

1. `DROP STREAMING TABLE` and `CREATE` it again. The stream rebuilds the
   table from its retained sources. The drop also drops every managed
   materialized view and streaming table that reads it; create them again
   afterwards.
2. Restore the whole target directory, including `_openivm-checkpoint`, from
   one storage-level copy taken after a completed run of the stopped stream,
   then declare the stream again. It resumes from the copy, and its readers
   continue from where they stopped. The copy must not be older than the
   versions those readers already consumed; otherwise drop and create them
   again.

There is no SQL-level recovery. A checkpoint copy combined with
`RESTORE TABLE`, a checkpoint-only restore and a `RESTORE` back to the
writer's version are refused as well.

A running stream checks its target before and after each batch it writes,
under every trigger, including between the batches of one `availableNow` run.
Every commit since the stream's last batch, other than the batch's own, must
change no rows, and none may be a `RESTORE` back to that batch. A `RESTORE` or
another writer's change made while the stream is running therefore stops the
query before its next batch writes. A change that lands while a batch is being
written stops the query right after that batch, whose rows stay on the target.
The batch is not recorded in the checkpoint, so a restart refuses it again
before writing, and the table's readers wait for its recovery as above.
Row-neutral maintenance between or during batches, such as `OPTIMIZE` without
data changes and `VACUUM`, does not stop the stream.

### Expired committed-batch replay

`spark.openivm.streaming.repairExpiredCommittedBatchReplay` defaults to `true`.
Before restarting an exclusively owned, stateless Delta streaming table, OpenIVM
checks the last fully committed batch. If only its discarded restart replay start
has expired from the source Delta log, it appends an identical offset and commit
pair using Spark's checkpoint logs. A first batch has no start offset: Spark
replays it from the source version just before its end offset, so that version
is its replay start. Spark then replays an empty range; target rows and source
positions are unchanged. Normal incremental ingestion resumes.
This does not extend source retention or recover unread data. A successful repair
logs a WARN and emits the `streaming_committed_replay_repaired` insight event
with the committed/replay batch IDs and per-source version ranges.

Before the next batch can purge the original records, OpenIVM saves a single
receipt under `_openivm/committed-replay-v1` in the checkpoint. It binds the
verified copy to the target generation, writer, epoch, offsets and commit.
OpenIVM can create or replace this receipt only while the copy is the latest
batch and both original records match it. Once a later batch is pending,
a retry requires a matching receipt even if Spark retained both originals.
Contradictory surviving records stop the retry. The copy's ordered offsets
must also match the range that the original writer epoch recorded in its
Delta commit or sink receipt; the copy alone never proves that write.

The repair checks each checkpoint position against the corresponding Delta
source in analyzed plan order, before CTE inlining. A `UNION ALL` that reads
the same streaming DataFrame twice keeps both positions, and references to
one CTE share the positions of its definition. The repair requires the
previous batch's offset record unless the batch is the first,
a matching latest commit, no initial-snapshot offsets, an explicitly
stateless plan, and no `state/` checkpoint directory. CTEs are inlined for the
eligibility check so filtered/projection `UNION ALL` branches are recognized;
aggregates and other unsupported operators inside CTEs remain ineligible.
Other checkpoints are left to Spark. An expired committed **end** offset fails
closed before the query starts, with a full-refresh rebuild message, because the
next batch would need source versions that cleanup removed. This includes a
first batch, where Spark itself would fail replaying the expired snapshot. To
rebuild an unchanged definition, run `DROP STREAMING TABLE` and then `CREATE` it
again. The lifecycle lock serializes repairs
with OpenIVM starts/stops; external
writers must never share the checkpoint. Setting the flag to `false` skips only
the repair, not the checkpoint and Delta transaction check.
Interrupted repairs leave at most an uncommitted
empty batch, which Spark can execute safely on the next restart.

## STREAM over catalog views

`STREAM(view_name)` resolves the stored view through Catalyst under its recorded
catalog/namespace, then reads each physical Delta leaf as a stream. Nested and
qualified views preserve output casts, column aliases, projections, branch-local
filters, and `UNION ALL` multiplicity; repeated leaves remain separate source
occurrences in their original order. Relation-local `WITH` reader options apply
to every leaf within that STREAM boundary. Other relations remain batch reads.

Non-Delta/constant leaves, subquery expressions, and reader options that change
the stored input schema (for example enabling CDF on an ordinary Delta view) fail
explicitly. Spark's normal streaming operator/output-mode checks still apply:
wrapping a view does not make arbitrary batch SQL streamable.

Expanded plans, Delta table identities, schemas, and reader options participate
in the normal definition fingerprint. Recreating a base table or changing view
semantics/leaf ordering requires the normal rejection or `onQueryChange=rebuild`
policy. Restarts reuse the managed target checkpoint; no view-specific checkpoint
or offset rewrite is introduced.

## Targeted streaming status polling

For frequent Py4J reads, call the driver directly instead of issuing SQL:

```python
status = spark._jvm.org.openivm.spark.common.FabricStatusBridge
result = status.showStreamingTables(spark._jsparkSession, "catalog.schema", "table_name")
```

`getSchemaJson()` and `getRows()` return the same schema and rows as targeted
SHOW, without SQL execution events. Pass a SQL namespace (including backticks
where needed) or `None` for the current namespace. The table must be a simple
literal (`[A-Za-z0-9_]+`); use SQL for other names or patterns. Allow at least
one second between SQL polls. Direct reads still validate ownership and read
metadata; avoid a busy loop.

`SHOW STREAMING TABLES [IN namespace] [LIKE 'pattern']` returns the existing nine status fields.
LIKE uses Spark SHOW patterns (case-insensitive, `*` wildcard and `|` alternatives) on the unqualified table name, not the backtick-qualified `table_name` result. For a result identity `` `catalog`.`schema`.`table_name` ``, use `IN catalog.schema LIKE 'table_name'`; retain the fully qualified identity when validating the returned row.
Simple literal LIKE names (`[A-Za-z0-9_]+`) resolve the one qualified target
directly without `SHOW TABLES`/namespace enumeration. Wildcard/regex patterns
and unfiltered SHOW retain catalog enumeration. Selected targets still undergo
Delta resolution, manifest reads and ownership validation; registered missing
targets still report metadata errors.
Poll a specific table with `SHOW STREAMING TABLES IN catalog.schema LIKE 'table_name'`; keep checking identity fields, failures, and `is_active` until the query has actually stopped.
Each row describes one run. If the stream restarts while the row is built, OpenIVM rereads it; `last_progress`, `last_failure` and diagnostic status are never reported for a different run than `run_id`.
Omitting LIKE retains namespace enumeration and validation. Filtering does not cache ownership metadata or bypass completion waiting.

## Native streaming status lookup diagnostics

Targeted SHOW analyzes the exact target without suppressing native catalog/storage
exceptions. A known-owned target whose lookup fails remains a failure row:
`last_failure` includes the bounded, redacted exception/cause chain. Ownership is
not assumed from registry state; no path fallback, retry or successful-completion
substitution is performed.
