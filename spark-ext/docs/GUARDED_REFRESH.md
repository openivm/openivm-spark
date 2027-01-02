# Guarded refresh

When the extension and feature gate are enabled, `SET spark.openivm.capabilities`
advertises `ensure_refresh_v2`. Clients can opt in using

```sql
REFRESH MATERIALIZED VIEW db.view EXPECT QUERY HASH '0123456789abcdef0123456789abcdef' IF EXISTS
```

The 32-character MD5 is the existing
`dbt.fabricspark.materialized_view.query_hash` property, calculated by the client
from its exact UTF-8 compiled SQL. Under the refresh locks, OpenIVM checks the
stored and live properties and validates the live target ownership before
running the ordinary refresh. A mismatch or invalid target fails; only a name
with neither a registered MV nor a live relation can return `absent`.
A dependent removed by a managed cascade instead raises `OPENIVM_CASCADE_DROPPED`
with the root and operation ID, even after the root is recreated. Recreate the
missing models root first. The receipt lives under `_openivm-cascade-drops-v1` in the OpenIVM work root, outside the dropped data. A live registration takes precedence; directly dropping the rebuilt model clears its old receipt. Ordinary unguarded refresh still fails with
`TABLE_OR_VIEW_NOT_FOUND` (42P01). Treat `absent` as a request to create, never
as a successful refresh: older engines did not record cascade removals.
Guarded refresh also requires the physical Delta table ID recorded by CREATE;
legacy MVs without this identity fail closed and remain usable through the
ordinary refresh path. An ordinary refresh of an MV that records this ID fails
before any write when the Delta table at its location has a different ID.
Guarded refresh rejects [session-scoped Delta write transactions](MATERIALIZED_VIEWS.md#ivm-ddl)
before checking whether the view is absent.

The single result row contains `status`, `query_hash`, `target`,
`target_table_id`, `refresh_id`, `outcome`, and `reason`. An intentional full
refresh reports `outcome=full_refresh_executed` and `reason=policy_full`. A `FULL`-policy refresh that skips
the recompute because its sources and SQL session settings are unchanged reports `outcome=no_pending_deltas` and `reason=policy_full`.
`target` is the input identifier
rendered with each component backtick-quoted and escaped; it is not resolved to
a default namespace. One to three identifier components are supported; four or
more are rejected. The final four fields are null for `absent`. A guarded
refresh of a registered MV requires `spark.openivm.stateSync.async.enabled=false`
and fails before writing otherwise. When a state-sync URI is configured, a
`refreshed` result follows synchronous publication; ordinary asynchronous
refreshes do not imply remote publication has completed. Older JARs do not advertise
the capability and clients must retain their normal fallback.

When an incremental refresh has no pending deltas, the catalog and new
`mv_version` evidence can still advance past target-only maintenance. The
same Delta table must have a continuous log of row-preserving `OPTIMIZE`
or `REORG ... APPLY (PURGE)` rewrites (`dataChange=false`, with as many live
rows added as removed wherever every file records its row count), file-free
`VACUUM START` / `VACUUM END` entries, or file-free commits of metadata and
protocol alone, such as `SET` / `UNSET TBLPROPERTIES`, `ALTER TABLE ... ADD
CONSTRAINT` and `DROP CONSTRAINT`. Fabric's `OPTIMIZE_*` commits, such as the
`OPTIMIZE_VORDER_FAST_REWRITE` its V-Order compaction and auto-compaction write,
count as `OPTIMIZE`. Ordinary labels, the
[read-neutral](MATERIALIZED_VIEWS.md#relation-local-delta-inputs) retention,
checkpoint, statistics, auto-optimization, file-size, V-Order and deletion
vector settings, `CHECK` constraints, which bind only the rows later writes
add, and support for
the writer-only `allowColumnDefaults` and `checkConstraints` features are
permitted. Each commit must preserve schema, partitioning, column
mapping, change feed and OpenIVM bindings, even when a later commit reverses
the change. The only permitted new reader feature is `v2Checkpoint`, with all
existing features retained and no other additions except the writer-only
features above. A refresh that finds any other commit after its
last refresh, which it cannot prove keeps that refresh's rows, fails with a typed
error that names the commit and how to recover: `ALTER MATERIALIZED VIEW ...
SET REFRESH POLICY FULL` lets the next refresh rewrite the view's rows, and a
`RESTORE` back to the recorded version or `DROP` and `CREATE` also recover it.
That error, like the `target_contract_changed` refusal below, starts with the
error class `MATERIALIZED_VIEW_TARGET_UNPROVEN`.
This consumes no new input and does not advance the
evaluation clock. Only after source and target verification can a lagging
secondary cursor catch up to an already committed input version. Older
receipts keep their original versions and require those files.

A refresh whose pending input commits change no rows, which reports
`noop_fast_exit` or `cdf_net_zero_skip`, also advances the catalog and
`mv_version` past such maintenance, so a view whose inputs stay quiet for
longer than its table's `delta.logRetentionDuration` keeps every commit after
the version it records (#593). Where it cannot prove that maintenance, or the
cut of an input without pending commits, it keeps the recorded version rather
than refusing.

Automatic and manual `OPTIMIZE` may record a new or repeated
`delta.targetFileSize.adaptive`, or change another read-neutral property,
alongside the rewritten files. On a source or
a target, the proof compares the metadata with the immediately preceding
version. No other metadata difference, protocol action or data-changing file
is allowed in that compaction. A separate foreign target write still
invalidates the proof.

After such maintenance, an incremental refresh reads the view's prior rows
at the proven head instead of at its last refresh's version. Delta 4.2
refuses time travel to a version older than `delta.deletedFileRetentionDuration`
once newer commits exist, so the old version would stop a view that
maintenance touched and that then went unrefreshed past that retention. A CDF
projection with pending retractions counts duplicate rows in the compacted
target the same way, with no intervening no-op refresh. The read pin does not
advance the catalog or consume any input ahead of the write.

A view that goes longer than its table's `delta.logRetentionDuration` (30 days
by default) without a refresh, while maintenance commits to that table, can
lose its last refresh's commit to Delta's log cleanup. While every commit
after that version remains, the proof above starts from the newest readable
snapshot before the first of them that changes metadata, protocol or domain
metadata, whose state the recorded version shared, so the refresh stays
incremental. When log cleanup also removed a commit after that version, or
every such snapshot, nothing proves the table still holds the last refresh's
rows: `AUTO` and `INCREMENTAL` recompute the view with reason
`target_history_unavailable` and record the recompute as the new baseline.
`INCREMENTAL STRICT` refuses with that reason, without writing, and names the
in-place recovery: `ALTER MATERIALIZED VIEW ... SET REFRESH POLICY FULL`, then
`ALTER MATERIALIZED VIEW ... SET REFRESH POLICY INCREMENTAL STRICT`. A remaining
commit that changes the table's rows is still `state_lag`. That includes the
commits of the view's own refresh that stopped before publishing them, once log
cleanup removed the recorded version (a checkpoint of one of those commits can
run it) or `VACUUM` deleted files it holds: no `RESTORE` can return to that
version, so `AUTO` recomputes the view and `INCREMENTAL STRICT` refuses and
names the same recovery, unless that refresh marked its final commit: then the
next refresh publishes its commits as they are, which in Delta CDF mode needs no
file of the recorded version (see [Materialized views](MATERIALIZED_VIEWS.md)). A
later commit of one metadata action that changes only read-neutral properties, as
Fabric's separate V-Order setting does, keeps those commits publishable (#726). A refresh
that can restore that version restores it
in one commit directly after the stopped refresh's commits, not through time
travel, which Delta 4.2 refuses once the version is older than
`delta.deletedFileRetentionDuration`. It checks the restore from that commit on,
since the commit's own checkpoint can let log cleanup remove the history before
it, and then replays the change incrementally.

A refresh also reads the view's rows from when it started after it writes newer
versions: the old side of the signed change set a downstream view consumes, and
the pre-refresh pins in its own program. A version the refresh recorded as the
latest of the view's table is read from that snapshot directly, not through
time travel, so these reads keep working once the view's last commit is older
than that retention, with or without maintenance. When the log files of that
snapshot are older than the table's `delta.logRetentionDuration`, a checkpoint
of the refresh's own commit lets log cleanup delete them, so the refresh lists
the snapshot's files before it writes. The refresh also checks that
every file later commits retired from that version still exists. If VACUUM
removed one, the refresh fails with `RefreshStartUnavailableException`.
Refreshing again under `REFRESH POLICY AUTO` rebuilds the view if the failed
refresh already wrote it; `INCREMENTAL STRICT` refuses that rebuild. Any other
version keeps Delta's time travel and its checks.

A `RESTORE` to the exact recorded version permits a quiet refresh or a
projection read if the target still has the same identity and compatible
metadata and every later commit is proven maintenance. It keeps the original
read and receipt version, not the `RESTORE` version. A restore to a different
version or a later foreign write does not qualify. An ordinary refresh
without a stored target ID also keeps its original pin. Both cases require
the original files to remain readable.

For these projection writes and direct CDF appends (including joins and
`UNION ALL`), each target statement must prove its own Delta transaction.
A data-only automatic `OPTIMIZE` with `dataChange=false` may precede or
follow that transaction. On a row-tracked target, each write and
row-preserving rewrite must advance the `delta.rowTracking` high-water mark
by exactly the number of physical rows allocated new IDs in that commit.
The next commit starts from that verified mark. Only row-preserving
maintenance may separate the verified writes and publication. A foreign
write or `RESTORE` after apply fails the refresh without advancing the input
cursor or publishing a receipt. If the target was restored to the recorded
version, retrying `REFRESH` applies the still-pending input.

Every other incremental refresh checks its target the same way before it
publishes. From the version its lag check read up to the version it
publishes, each commit must be one the refresh made or maintenance that
preserves the rows and the table's contract. A foreign append, a `RESTORE`,
a change-feed or protocol change, or any other unproven commit makes the
refresh withdraw the downstream changes it recorded and fail without
advancing the input cursors or publishing a receipt. Its input stays
pending: after a `RESTORE` to the recorded version the next refresh applies
it again, and any other change is state lag, which `INCREMENTAL STRICT`
refuses and `AUTO` recomputes.

A refresh also classifies the view's own table before it reads its inputs. A
`RESTORE` to another version is state lag, and so is a change feed that
`ALTER TABLE ... SET TBLPROPERTIES` turned off on that table, even if it is
turned on again, unless a `RESTORE` back to the recorded version and only
proven maintenance follow it. `AUTO` recomputes the view once and later
refreshes stay incremental. `INCREMENTAL STRICT` refuses with `state_lag`,
names the first unproven version and its change, and names the in-place
rebuild: `ALTER MATERIALIZED VIEW ... SET REFRESH POLICY FULL`, then
`SET REFRESH POLICY INCREMENTAL STRICT`. A change of the table's columns, such
as one that `ALTER TABLE ... ADD COLUMNS` added, fails under every policy
before the refresh writes, with `target_contract_changed`: a refresh writes
only the columns its definition produces. The error names the version and its
change, and the recovery: `RESTORE TABLE` back to the version the view
recorded, which keeps it incremental, or `DROP MATERIALIZED VIEW` and
`CREATE`. It names `RESTORE` only while Delta still holds that version with
every file it re-adds, the table's column-mapping mode and a protocol the view
accepts, and no other view or streaming table reads the view: `VACUUM` deletes
the files a later `OPTIMIZE` retired, `RESTORE` never downgrades a protocol,
cannot undo column mapping such as `delta.columnMapping.mode` set to `name`,
and leaves readers unable to read the view's change feed across the change.
For a view with readers it names `DROP MATERIALIZED VIEW ... CASCADE`, which also drops
them, and `CREATE`. A `CREATE OR REPLACE` that restates the definition also
rebuilds a view without readers; one with readers refuses before it writes and
names the same recovery. For a view without a backing table,
`SET REFRESH POLICY FULL`
refuses the same way before it changes anything; a view with one rebuilds its
backing table. A refresh also compares the table's columns with the ones it
writes, by name as Spark resolves them, so a view whose recorded version
already includes such a change refuses too and names `DROP MATERIALIZED VIEW`
and `CREATE`. Other changes to the table's contract still fail before the
refresh writes.

An ahead cursor alone cannot certify a newer input version. A quiet
promotion must prove that the intervening source history preserved the
rows. After a batch commits, repairing a lagging cursor on another input
is optional. If the history of a quiet input cannot be verified, the
refresh keeps its success receipt and leaves the lagging cursor alone.
A later append with the same schema stays pending. A schema change after
the bounded feed or an ordinary view substituted over the same Delta log
cannot prove the earlier input version. This also applies when a stored
view can no longer resolve its columns, even if no cursor is ahead.
A replaced peer does not inherit the old input's cursor. A quiet public MV
input must still be the projection CREATE generates for its locked upstream:
the stored catalog row, its public output names and its analyzed query fix the
columns, and each one copies a backing column or casts it once, directly, to
its public type. The locked upstream row is read by its stored key, not through
the live view, and it is bound to the peer by its recorded backing Delta path
and table ID before any name: a peer whose stored key has no database, or that
is read under another database, is still the same peer, a table over the same
backing log is refused, and an ambiguous binding is unproved. A peer whose
backing log no longer matches is found by name only, and is then refused. The
query is analyzed where CREATE analyzed it: in the database that owns the MV
or, for an unqualified source CREATE read from the caller's current database,
in a database of one of its stored sources. An analysis counts only when it
binds exactly the stored source tables and reproduces the source schema
fingerprint stored at CREATE,
and the caller's temporary views are set aside, so a same-named table or view
cannot stand in for the source. When no namespace binds them, when the stored
public name cannot be tied to the view's database, or when namespaces that
bind give different public outputs, the peer is unproved and the refresh
returns its ordinary no-op. Nested nullability, which Delta does not
keep, is not compared. Public names
follow the session resolver, so a case-only difference is refused when
`spark.sql.caseSensitive` is `true`. The view must read the whole backing table
at its latest version, so a time-travel, partition-restricted or partial scan
is refused. A body that
pins another input has no earlier lookup to compare with, so this proof alone
admits the peer. A filter, computed column, extra type conversion, renamed or
missing column, unmarked view, or table over the same backing log is refused
before any advancement, including one that existed before the refresh began.
A view that Spark can no longer analyze is refused the same way, never raised
after the success receipt. The catalog row cannot prove the HAVING or Top-K
view of an upstream whose policy was switched. A refresh with such a peer
returns its ordinary no-op and credits no target maintenance and repairs no
cursor, so the earlier version stays until the peer is read again.
Ordinary
`REFRESH` can retain its existing version without repairing cursors when
legacy identity records are absent or a clocked no-op verified a benign
target property update. Guarded refresh still requires the physical ID.

For a scoped `INCREMENTAL STRICT` CDF window refresh, `incremental_executed`
with reason `window_partition_keys` means the engine applied affected input
domains below the windows. The `window_execution_scope` profile step reports
`scope=affected_partitions;changed_keys=N;selected_rows=M`. `M` counts the
recomputed result rows before comparison; `N` counts output keys whose bags
changed. Zero changed keys means no target write. A `compiled_scope` alone
describes the compiler program, not the work executed.

For a scoped joined `GROUP_RECOMPUTE` refresh, the same seven columns report
`incremental_executed` with reason `group_recompute_keys`. The
`group_execution_scope` step reports `scope=affected_groups;changed_keys=N;selected_rows=M`.
A lookup remap can remove one group key and add another for the same fact.
A query that keeps a subquery predicate, which that scope can't replay row by
row, refreshes through its compiled program instead.

A `CLOCK_WINDOW_RECOMPUTE` refresh that found and rewrote stored rows outside
the region it could rewrite reports `outcome=correctness_repair_executed` with
`reason=stored_rows_repaired` (#597).

For a [relation-local Delta input](MATERIALIZED_VIEWS.md#relation-local-delta-inputs),
the seven columns stay unchanged. A whole-source reset has exactly
`outcome=correctness_repair_executed` and `reason=whole_source_overwrite`,
not a `strict_repair:*` reason. A whole-table replacement such as
`REPLACE TABLE` whose earlier rows are still readable is read as its exact
difference instead and reports an incremental outcome, or `noop_fast_exit`
with reason `input_replaced` when nothing changed. A skip-only cut reports `noop_fast_exit`
and `skip_change_commits`; an unchanged cut reports `no_pending_deltas`.
Signed changes can cancel (`cdf_net_zero_skip`) without a target write.
When a proven reset replaces a partitioned MV, the replacement removes
absent partitions too, even if the session uses dynamic partition overwrite.

When Delta automatically compacts an MV after its write, `mv_version`
includes the compaction. Both normal completion and interrupted publication
require a contiguous target log with exactly one transaction for the staged
refresh. Only proven `OPTIMIZE` or `REORG ... APPLY (PURGE)` commits, file-free
`VACUUM` entries and commits of one metadata action that change only read-neutral
properties, such as the separate `AUTOSET VORDER TBLPROPERTY` commit in which
Fabric records V-Order, can accompany it, before or after its write (#726). A
refresh stopped before its write then collects its inputs again from the
committed cursors, and one stopped after its write publishes that write once.
The refresh's own write, like
`OPTIMIZE`, may also record a read-neutral property, as Fabric's adaptive
file sizing records `delta.targetFileSize.adaptive` in a write to a table that
has none. Each of these metadata changes is compared with the version just
before it. A missing or duplicate transaction, another logical write, a
protocol action or any other metadata change fails the refresh without
advancing the input cursors. When a projection's own write or a commit after
it fails that proof, the error starts with
`MATERIALIZED_VIEW_TARGET_UNPROVEN`, its decision reason is
`projection_output_unproven`, and it names the commit, what it changed and how
to recover. The write stays committed, and the view keeps the version its last
refresh recorded.

Delta keeps each transaction's app ID for the life of the table. Projection
writes and relation-local inputs therefore reuse one app ID per view,
`openivm.projection.<table id>` or `openivm.inputs.<table id>`, and give
each write a larger version: the next target version in the high 32 bits and
a random value in the low 32 bits. An input intent records that version, so
only that exact transaction can finish an interrupted publication. If the app
ID already holds a version at or beyond the next target version, refresh
fails before it stages or writes anything. Views written by earlier releases
keep their per-write `openivm.projection.<uuid>` and
`openivm.inputs.<sha256>` entries, and an intent staged by such a release is
still finished by its original transaction. Refresh adds no further per-write
entries unless the target passes 2^31 - 1 versions. Only a
`delta.setTransactionRetentionDuration` table property can expire the old
entries, and OpenIVM never sets it.

With the Delta catalog, the MV metadata commits the source vector before
the separate CDF watermark table. A retry can restore a lagging watermark
from that verified cut, never advance the cut from an ahead watermark.
An intercept-mode child receives only the signed changes not already staged,
even when compaction advances the parent between attempts.

With session-level `spark.openivm.profile.refresh=true` or startup `spark.openivm.queryLog.enabled=true`,
`RefreshEvidence.evidence` records
the previous clock in `previous_clock_micros` when applicable, the evaluated
clock, and a `snapshot_bound` source vector. For each source the inclusive
`accepted_ranges`, `skipped_ranges`, `maintenance_ranges` and individual
`overwrites[].version` values cover `(start_version, version]`. Each reset
records its operation, scope, previous active files, removals and additions.
When a skipping input ignored data-changing commits in that interval, its
entry also gives their count in `skipped_commits` and the version and
operation of the first one in `first_skipped`.
`baseline_version` identifies the initial or most recent reset snapshot.
Use `RefreshEvidence.expected` for comparison: a `logical` input reads the rows
it accepted as recorded, its snapshot at the recorded version corrected by its
recorded compensation or the history its copy retained, **not** the raw
snapshot at the end version. A snapshot input's replay needs its files at that
version and the compensation generation the refresh named, which a later
refresh removes once the view's cut names another; once either is gone, that
refresh's replay is unavailable.
`tie_dependent` is `true` when the view's result depends on how rows that tie
on a window, aggregate or limit ordering are ordered (see
[deterministic definitions](MATERIALIZED_VIEWS.md#deterministic-definitions-under-incremental-strict)).
CREATE checks the definition once and each refresh reports that result. It is
`null` when it couldn't be determined, including for a view created before
CREATE recorded it. Two correct evaluations of such a
view can return different rows, so a row-for-row comparison with a recompute
can fail without a defect. `nondeterministic` doesn't cover ties.
`RefreshEvidence.verifyRetainedInput(spark, view, refreshId, source, rdd)`
checks a replay scan of an input's retained copy against its evidence. A plan
that only names an RDD like the recorded `retained_scan` does not pass this
check. Each of these
refuses a session whose Spark version or SQL settings differ from the
refresh's. A fresh session or JVM can replay evidence before running any
query, including evidence recorded before Spark registered a lazily declared
default (see [Materialized views](MATERIALIZED_VIEWS.md)).
[`VERIFY MATERIALIZED VIEW`](VERIFY_MATERIALIZED_VIEW.md) runs this replay
from SQL and reports why a refresh cannot be replayed as a typed reason.

A latest-distinct subscription that uses text in a maximum, filter or
projection reads CDF bytes before evaluating expressions or retaining
appends. Its source entry binds `latest_distinct_cdf_decoder` to that cut.
Log inputs already read file bytes directly. An older unmarked CDF cut
can continue from a snapshot seed (including a retained seed with only
skipped changes), but not from an unverified decoded history. An unmarked
exact cut that an older engine moved past its seed, for example across
source maintenance or a whole-source reset, continues only after the stored
target matches the query at that cut under strict file reads. A refresh with
nothing to collect keeps it as recorded. Direct string projections and group
keys use a [separate proof](MATERIALIZED_VIEWS.md#relation-local-delta-inputs).

If an incremental child exists, a
latest-distinct parent with a text result refuses a change when its prior or
proposed result contains a string that cannot round-trip through UTF-8. Only a
strict catalog listing proves that no such child exists. A strict refresh
never reuses a listing scanned with lenient file reads, and a Delta catalog
read scans the catalog's committed files, never rows another query cached. The
check follows the result, not the reader, so it covers ordinary CDF refreshes
and subscription resets and runs before the target, retained rows or cursors
change. This protects both inserted and retracted rows; projecting
`hex(note)` instead exposes the original bytes as valid text.

The loaded engine also advertises `ensure_refresh_eligibility_v1`. Before a
strict guard, clients may run:

```sql
SHOW OPENIVM REFRESH ELIGIBILITY db.view EXPECT QUERY HASH '0123456789abcdef0123456789abcdef'
```

The single row contains `status`, `query_hash`, `target`, `target_table_id`,
`reason`, and `refresh_policy`. The last field is the registered policy (including
`AUTO` for older registrations), or null when no registration exists. This is
not the strategy that a future refresh is guaranteed to execute. `eligible` has a verified physical ID and null reason;
`lifecycle_required` has a null ID and one of `registration_missing`,
`state_lost`, `legacy_identity_missing`, `query_hash_policy`, `public_relation_missing`,
`async_unsupported`, `projection_changed`, for a view whose rows follow a
projection an earlier build recorded and that every refresh refuses (#451),
`sql_settings_missing`, for an `INCREMENTAL STRICT` view that an older build
created without recording its SQL settings, which the restating CREATE rebuilds
once (#834), or
`input_view_changed:` and the names of the catalog views that were redefined
since the view was created or last refreshed, when every refresh refuses the
new definition: a view with a Delta input subscription binds the definitions it
reads, and no refresh adds an input table. DROP and CREATE the view to follow it. `state_lost` means OpenIVM created and refreshed the view, but this application cannot find its state.
`projection_changed` comes before `async_unsupported`: it holds in every
session, while asynchronous state synchronization only keeps this session's
guard from running.
A client handles every `lifecycle_required` reason the same way; the reason
only explains it.
The command does not refresh or publish state. Unsafe
ownership, mismatched physical identity, and validation failures are errors.
Eligibility is not a refresh result: a later strict guard revalidates and any
subsequent failure must not trigger fallback.
The strict v2 command does not accept the probed table ID as an input: a
managed drop/recreate can validate a new identity, and a drop can yield
`absent`. Comparing the strict result's identity to the probe after return
detects replacement but cannot prevent writing to the replacement.

When the loaded engine advertises `ensure_refresh_table_id_v1`, callers can
pin the eligible physical ID before refresh writes:

```sql
REFRESH MATERIALIZED VIEW `lakehouse`.`schema`.`view`
EXPECT QUERY HASH '0123456789abcdef0123456789abcdef'
EXPECT TABLE ID '01234567-89ab-cdef-0123-456789abcdef' IF EXISTS
```

The pinned form fails if the target is absent or its validated live and
persisted ID differs from the pin. It does not fall back or recreate the view.
Failure telemetry may be recorded, but the rejected refresh does not advance
the target or source state or publish a checkpoint. The unpinned v2 form
retains its original behavior. The pin check is protected against concurrent
managed operations sharing the same resolved metadata lock key in one driver;
it is not an alias-based or distributed lock.

`spark.openivm.refresh.guardResolutionReuse.enabled` is a session setting
(default `true`). When enabled, eligibility and guarded REFRESH each resolve an
owned direct Delta table once under their own locks and reuse that relation for
presence, path and the redacted live query hash. Each command still checks a
fresh Delta snapshot at the registered location for ownership and physical
identity. For a permanent view over a backing table, the guard reads the
public view's redacted hash from the same analyzed plan it uses to check the
backing path. Unrecognized plans and views without a hash still use
`SHOW TBLPROPERTIES`. Nothing is cached between commands. Unset the flag
or set it to `false` to restore the catalog path. The guarded REFRESH profile
step `guard_query_hash` records `resolution=direct_delta`, `resolution=public_view`
or `resolution=catalog`. Eligibility does not write profile rows.

See [materialized views](MATERIALIZED_VIEWS.md) for ordinary DDL and
[state synchronization](STATE_SYNCHRONIZATION.md) for publication and restore semantics.

## Pre-write approval of Delta input state

Set `spark.openivm.retention.requireScope=true` to require approval of every
MV CREATE (including `IF NOT EXISTS` and `OR REPLACE`), REFRESH (including
`REFRESH ... FULL` and the one `ALTER MATERIALIZED VIEW ... SET REFRESH POLICY`
or `... ADVANCE SOURCE VERSIONS` runs), or streaming table declaration that
reads a Delta input: with or without relation-local options, by a two- or
three-part name, through a shortcut schema or a view, or by path. An unchanged
`CREATE OR REPLACE` approves the policy switch it runs, and an `IF NOT EXISTS`
that declares or removes a unique key approves the recovery refresh it may run.
A `REFRESH ... FULL` needs an approval of its own SQL: an approved `REFRESH` of
the same view doesn't authorize it. A blank value
leaves the setting unset; any value other than `true` or `false` fails the
statements it governs. Use the **same SparkSession and exact SQL**, including
comments, that the SQL client will dispatch. For example, in a Python client:

```python
import json

api = spark._jvm.org.openivm.spark.commands.DeltaInputPlan
session = spark._jsparkSession
plan = json.loads(api.explain(session, sql))
ticket = None
if plan["requires_scope"]:
    authorize_against_independent_policy(plan)  # client check; raise on mismatch
    ticket = api.approve(session, sql, plan["approval_sha256"])
try:
    result = spark.sql(sql).collect()
finally:
    if ticket is not None:
        api.release(session, ticket)
```

In an observer, approve before dispatch and release in the completion or
failure callback, **not** by issuing SQL a second time. Keep the same ticket
across the client's internal retries. Parallel dispatches to a reserved target,
different statement bytes, stale plans, and reuse after success are rejected.
Concurrent approvals for distinct targets need no session warm-up. Each
inspection and execution reads the session's current SQL settings, including
defaults. Changing a setting covered by the scope invalidates the approval.
An MV approval also binds `spark.sql.files.ignoreMissingFiles` and
`spark.sql.files.ignoreCorruptFiles` separately: changing either before
dispatch invalidates it, even when the stored registration accepts the new
value. A fresh approval under strict reads can still recover the view.
A proposal or inactive ticket expires after 15 minutes. A statement that reads
no Delta input, or any statement while the setting is unset, reports only `v`
and `requires_scope=false`.

An input without relation-local options is reported as the view reads it: in
`cdf` mode, with no change commits skipped and no retained rows. Some reads have
no scope to approve. With the setting, `explain` and the statement itself
refuse them with a `DeltaInputScopeRequiredException` that names each input,
the reason and the remedy: a view kept by write interception or by
`REFRESH POLICY FULL`, and one that reads an input at a pinned version, through
a view without replayable SQL text, or by a path no table name resolves to. A
statement that needs an approval and runs without one fails with the same
exception.

Check the target, physical table IDs, paths, schema, modes, `retained_columns`,
`static_filter_sql`, checkpoint and state roots before approving. Column
selection includes filter and join dependencies. Source-local predicates are
derived before clock folding; repeated occurrences share their union. A null
predicate on a retained input means **unfiltered**. A stream driving the native
checkpoint does not retain rows in input state. Only a skipping MV input or
static lookup has a non-null per-input RocksDB `state_path`. The local
`state_root` is the canonical `_openivm` tree; the active sync destination is
`state_sync_uri` or `guarded_state_sync_uri` when configured. Checkpoint archive
storage is not the live stream `checkpoint_root`. A `scope_sha256` holds a
view's or stream's state paths only relative to `state_root`, and not its sync
destination, so it keeps one digest on a driver with another
`spark.openivm.statePath` or destination. A digest an earlier build recorded
held those paths and the destination. It stays the identity: the first driver
that reproduces it records its location-free equivalent beside it, on the view
or in the stream's checkpoint, after which any driver keeps it.

For a three-part MV, the approved target retains its explicit catalog.
The `db.table` owner still addresses the same state shard and can be used
for `RefreshEvidence` without changing the session catalog. Naming a
different catalog explicitly is not a way to reuse the approval.

The binding includes the exact owner, input identities, schema and projected
scope. At execution a fresh version is allowed only after proving every commit
since inspection was an append or maintenance. The digest persisted at CREATE
is checked on refresh, checkpoint reuse and evidence replay. The plan's
predicate text may contain SQL literals; do not publish it or treat a plan as
its own authorization.
