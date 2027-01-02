# Materialized views

The bridge classifies materialized-view queries (via openivm's `PRAGMA
compile_refresh`) and dispatches to one of several Spark-side rewrite paths:

On Spark 3.5, generated source-change consolidation leaves signed rows
separate when its keys read a MAP, including one nested in a STRUCT or ARRAY.
The downstream scalar projection or grouping still consumes every change
with its original weight; this does not switch the view to full refresh.
Spark 4.1 keeps its native consolidation. Existing output-key and row-bag
comparison type restrictions are unchanged.

A qualified source can share the MV's unqualified name when it lives in a
different schema. OpenIVM keeps the input and MV separate without changing the
view definition or its Spark table names.

In CDF mode, the native incremental plan uses the unqualified table name for
each source's change feed. For example, `east.orders` and `west.orders` would
both use `openivm_delta_orders`. `CREATE` rejects the conflicting sources
before writing the view. Rename one table, for example to `west.west_orders`;
SQL aliases do not change the feed names. A self-join of a single source
does not conflict. `EXPLAIN CREATE` and `SHOW REFRESH SQL` check the same
rule. An explicit `REFRESH POLICY FULL` uses the defining query, but switching
to a policy that needs the native plan requires distinct source names.

A CDF refresh reads each source through a relation bound to the version it
collected. A source the definition names without an alias keeps its own name
as that relation's alias, so a column qualified by its table name, as in
`FROM s WHERE s.k IN (SELECT k FROM a)`, resolves as it does in the defining
query ([#409](https://github.com/openivm/openivm-spark/issues/409)). CREATE
and every refresh read a `VERSION AS OF` or `TIMESTAMP AS OF` source at its
verified Delta path, and it keeps its own name there the same way
([#421](https://github.com/openivm/openivm-spark/issues/421)).

A projection refresh reads a collected CDF range only through a whole Delta
table or an OpenIVM public projection of its backing columns. Replacing a
source table with a filtered view over the same log is not equivalent, even
if its schema and table ID match. Refresh refuses before writing or consuming
the range, including when the changes cancel. Restore the original binding
and retry, or recreate the materialized view for the new definition.

Refresh reads a collected range from the change files of the snapshot that
set it, with that snapshot's log, versions and schema. It does not depend on
how the engine plans a `readChangeFeed` read with a starting and ending
version; Microsoft Fabric's native execution engine, for example, plans such
reads with its own reader. If the table was replaced, or its schema changed,
after collection, refresh refuses before writing.

Delta can reject a whole column-mapped change feed because an unread column
was renamed or dropped. For an otherwise eligible range, OpenIVM checks the
columns the program reads at every schema boundary. Their mapping IDs,
physical names and types must stay unchanged. It reads each segment using
that segment's ending schema, projects the required columns and combines
the changes in version order. This does not relax the view's schema check,
the source-history checks or the guards on relation-local subscriptions.

An unchanged `CREATE MATERIALIZED VIEW IF NOT EXISTS` can skip source
discovery and refresh locks when the same registration is still attached,
its statement, key, policy, recorded SQL settings and resolved input and
output contracts match, and no replacement or publication retry is pending.
Older registrations without recorded settings take the full path. Delta input
subscriptions and scope approvals still take the full validation path.
For an exact restatement, a matching live source fingerprint also rules out a
source-type rebuild. An outer SELECT with explicit non-CDF aliases does not
need a separate query analysis to identify its output names. A caller's query
hash alone never establishes that a declaration matches.

With synchronous state publication, a hash-bearing declaration over ordinary
CDF tables can skip history reconciliation when each live Delta identity still
matches and each input is exactly at the version the view has consumed. The
guard uses the same live ownership, table ID and query-hash checks as
`SHOW OPENIVM REFRESH ELIGIBILITY`. Managed inputs, pending input changes and
missing evidence retain normal declaration validation. REFRESH remains
responsible for input changes.

## Publishing to a plain Delta table and taking over production data

### Serve a view as a plain Delta table

On Fabric, the SQL analytics endpoint and Direct Lake can read a physical Delta
table but not a Spark view. Set `openivm.publish.table` to serve the view's public
columns under a second name in the same schema. Without this property there is
no second table and no publication work.

```sql
CREATE MATERIALIZED VIEW dbo.daily_totals_mv
TBLPROPERTIES ('openivm.publish.table' = 'daily_totals',
               'openivm.publish.replace' = 'true',
               'delta.enableChangeDataFeed' = 'true')
PARTITIONED BY (sale_day)
AS SELECT sale_day, store_id, SUM(amount) AS total
   FROM dbo.sales GROUP BY sale_day, store_id;

REFRESH MATERIALIZED VIEW dbo.daily_totals_mv;
```

CREATE publishes the initial snapshot. A new table inherits the declared
`PARTITIONED BY` or `CLUSTER BY`. To specify the public table's clustering keys,
set `'openivm.publish.clusterBy' = 'store_id,sale_day'` with comma-separated public
column names. A newly created view sorts its initial data within each writer by
those keys, without changing its own partitioning or Delta protocol.
Refreshes sort the rows written to the view within each writer and leave file
compaction to maintenance. Existing views keep their previous write policy
until recreated. An existing public table keeps its layout. Both new
and replacement tables use the declared `delta.*` options, including Fabric V-Order.
**Set `openivm.publish.replace` only to authorize replacing existing contents**;
for a parity-only takeover, supply the UUID and version as shown below.

An incremental refresh applies the changed rows and its receipt in one Delta
commit, keeping the table ID and location. Delta may rewrite affected files.
Rebuilds and unsupported change shapes can write the full result instead.

### Take over an existing table

Readers keep their **original Delta table**. A separately named MV owns the
incremental state; its public projection, not its hidden backing columns, is
published to a sibling table in one Delta commit. No rename, folder move, or
DROP/CREATE switch is involved. `DROP MATERIALIZED VIEW` retains the published
table and its last receipt. Treat that table as read-only between cutovers.

1. Fence all writers (including path writers) and freeze maintenance on the
   destination. Confirm this is the local managed table at the schema's normal
   location, **not a shortcut**, alias, stream, MV, or input to the proposed MV.
   Inventory shortcuts, SQL endpoint and Direct Lake readers, grants and the
   retention window. Record the ID and location from `DESCRIBE DETAIL dbo.sales`
   and version from `DESCRIBE HISTORY dbo.sales LIMIT 1`. Retain an independent
   recovery copy if the rollback window exceeds Delta retention. Use a single
   state-sync writer and the production source policies, including skip lists.
2. Use a new MV name, never the existing reader name. Substitute the recorded
   UUID and version. Without `openivm.publish.takeover` (or the opt-in below) the destination must be
   absent; omit both properties to keep ordinary MV behavior.

```sql
CREATE MATERIALIZED VIEW IF NOT EXISTS dbo.sales_mv_v1
TBLPROPERTIES ('openivm.publish.table' = 'sales',
               'openivm.publish.takeover' = '<sales-uuid>@<sales-version>')
REFRESH POLICY INCREMENTAL STRICT
AS SELECT k, SUM(v) AS total FROM dbo.sales_src GROUP BY k;
```

For moving-source cutovers, use `'openivm.publish.replace'='true'` instead of
`openivm.publish.takeover` or `openivm.publish.previous`. This permanent opt-in
atomically reconciles the destination's exact row multiset to the accepted MV
cut, without a captured UUID/version, preserving its current identity, path and
catalog registration. Subsequent REFRESH repairs foreign writes/rebuilds, including RESTORE.
An otherwise identical CREATE IF NOT EXISTS or CREATE OR REPLACE can add this
opt-in to an existing publisher without rewriting its tables; the next REFRESH
uses it. Removing the opt-in or changing another declaration property still refuses.
An identical CREATE IF NOT EXISTS on a previously published view leaves foreign
destination rows untouched until REFRESH; first CREATE and interrupted first-publication
retries still publish the new view's own snapshot.
If an interrupted first publication has no registered destination or its reserved
folder was auto-discovered before version zero, or an exact
takeover still has its original unowned destination at the authorized UUID and
version, `SHOW OPENIVM REFRESH ELIGIBILITY` returns `lifecycle_required` with
`public_relation_missing`. The probe does not publish or renew a stale guard.
Repeat the identical CREATE IF NOT EXISTS to finish publication before REFRESH.
This also applies to an unowned destination with a matching schema and
`openivm.publish.replace=true`: only CREATE can apply its declared Delta properties.
If publication stopped after the destination commit, an idle REFRESH invalidates
cached readers without creating another Delta version.
The same answer and repair apply to a view that an older build created without
publishing it, because it didn't know `openivm.publish.table`. Until then REFRESH
refuses and names that statement.
For a new destination reserved while empty, this retry can commit version zero
without reading or deleting staged Parquet files or Delta's version-zero
rename temporaries. A temporary file is never treated as a committed version.
At a managed lakehouse path, the view's constrained CREATE and the reserved
publication can retry beside OneLake's conversion records and its auto-discovered
MANAGED Delta entry for that exact path. Other registrations still refuse,
even if the intended destination name is absent and a different table claims
the staged files.
An occupied destination is still refused at the original CREATE. Once the
publisher registers, another view cannot claim its destination, even before
the first public file is staged.
For a new partitioned publication at least one visible output column must be
unpartitioned. Hidden maintenance columns do not count.
Inherited partition keys use the spelling of the new output columns. A public
write refuses empty strings, the Hive default partition marker and malformed
UTF-8 in string partition keys rather than storing a different value. Use an
unpartitioned destination for such keys.
Each takeover records `openivm.publication.originalVersion` for Delta RESTORE
(subject to retention). Only a replacement takeover with
`openivm.publish.replace=true` sets `openivm.publication.reason=replace_takeover`.
A concurrent destination change refuses the commit. Location checks
and a still-registered publisher's ownership still refuse; the default remains parity-only.
After an OpenIVM DROP, a new CREATE with `openivm.publish.replace=true` may
reclaim the retained table when its previous generation is no longer registered.
In multi-process RocksDB mode, an ownership check waits for a recent store's
first open within `spark.openivm.rocksdb.lockTimeout`. Unreadable stores and
live publisher registrations still prevent takeover.
The first replacement of an unowned table and CREATE after a drop can change
the destination schema without changing its Delta table ID or location. Additions
are nullable and count as NULL in old rows; reordering alone does not rewrite
data. Dropping, renaming, or retyping columns rewrites the data and schema in one
commit, retaining layout settings that still apply. CREATE refuses before registering
the publisher if the retained partition or clustering keys cannot describe the new
schema, or a nested addition or reorder cannot preserve the destination's exact
change feed, including a feed enabled by the takeover itself.
Use a compatible schema or publish to a new destination. Declared
statistics columns and deletion-vector settings apply to the takeover itself.
Existing STRICT readers
may need to rebuild after an incompatible schema change. A CDF reader that
binds by name can accept a proven publication reorder even when no rows change.
For example, `WITH q AS (SELECT * FROM t) SELECT k, v FROM q` can keep
refreshing after a publication inserts a column between `k` and `v`. Spark
must still bind the same inputs to the same expressions. Recreate a reader
if the binding changes or cannot be proven: positional aliases can select a
different column, and `STRUCT(*)` can change which row a window ranks first
even when the input rows have not changed.
In interception mode, an older reader without a recorded column order adopts
the current order on its first successful refresh after upgrade. It cannot
detect an earlier reorder. Recreate the reader if the published table changed
order before that refresh and the query depends on column positions.
CDF readers use the same readable baseline as the refresh. If unread commits
expired, the usual history recovery policy applies.
Do not reclaim after restoring OpenIVM state to an older point than the live
catalog and Delta tables: an out-of-date catalog can omit a live publisher.
Existing STRICT consumers, including clocked views, consume a takeover's proven
row changes; its publication reason is a receipt, not a change to the table contract.
Exact log/CDF readers also replay partial publications when joined to skip-listed
inputs, preserving those inputs' accepted rows. This requires the publication's
own commit receipt; inherited or stale receipt metadata is not proof.
When the published table itself is skip-listed, the reader accepts insert-only
publications and skips publications that change or remove existing rows. It
restarts the input, as at any replacement of the whole table, at these:

- a `REFRESH ... FULL` of the publisher, with or without `openivm.publish.replace`
- an `ALTER ... RESUME INPUTS` or `ALTER ... SET REFRESH POLICY` of the publisher
  that publishes
- a `CREATE OR REPLACE` of the publisher with another definition, and a handoff
  with `openivm.publish.previous`
- a CREATE that takes over or reclaims the table with `openivm.publish.replace`,
  including an incompatible schema rewrite, and a REFRESH that repairs what another writer changed
- every change to a table with an ARRAY, MAP or STRUCT column

With `spark.openivm.deltaInputs.skipChangeCommits.onReset=fail` the reader's
refresh refuses instead. The publication's commit says which kind it is, in front
of the session's own `spark.databricks.delta.commitInfo.userMetadata`. One from a
build that didn't say so restarts the input if it rewrote every file or repaired
another writer's change.

When publication uses deletion vectors with CDF enabled, the same commit records
the net deleted and inserted copies in the feed. Unchanged rows in a partially
retired file no longer appear as matching deletes and inserts.
Multiple CREATE OR REPLACE rebuilds in the same continuous Delta log are read as
the net change from the accepted cut, including before the publisher retakes the
table. Each intervening commit must preserve the reader's other contracts.
Read-neutral Delta settings, including Fabric V-Order and statistics settings,
do not change that proof. Missing change history or other metadata changes still require the reported
one-time `REFRESH MATERIALIZED VIEW ... FULL` recovery before incremental refresh resumes.

3. Verify the original ID, path, grants, schema and files did not change. The
   engine checks ordered names/types and `EXCEPT ALL` in both directions at the
   captured cuts; a mismatch leaves `sales` untouched. Verify the receipt in
   `DESCRIBE DETAIL dbo.sales`: `openivm.publication.originalVersion` is the
   rollback version, `generation` and `version` (same prefix) identify the MV
   backing cut, `commit` the publication version, and `refreshId` the command
   that wrote that version. An idle hash-guarded refresh returns its own
   `refresh_id` without changing the publication receipt. Keep
   `spark.sql.files.ignoreMissingFiles` and `spark.sql.files.ignoreCorruptFiles`
   false. Refresh with `REFRESH MATERIALIZED VIEW dbo.sales_mv_v1`.
   Confirm parity, endpoint/shortcut visibility and Direct Lake refresh before
   enabling the schedule. Keep external writers disabled. Use only table-scoped
   `OPTIMIZE dbo.sales` and `VACUUM dbo.sales RETAIN 168 HOURS` after the
   rollback window; increase retention to match reader and recovery SLAs.

For dbt, use `materialized='materialized_view'`, `alias='sales_mv_v1'`,
`on_query_change='fail'` and the two `tblproperties` above in the model config.
Let dbt issue the first CREATE so its compiled-query hash is present. Remove
the full-copy writer from the schedule. Do not use adapter drop/rebuild for
cutover. Existing external readers still use `sales`; `ref()` names the MV.

**Recovery.** If CREATE stops, replay the identical `IF NOT EXISTS` statement
with the original guard. After a stopped refresh, retry REFRESH. An identical
CREATE IF NOT EXISTS may precede that retry: when the backing cut is ahead of
its acknowledgement, it validates the existing declaration and destination
but leaves rows and metadata unchanged for REFRESH to recover. The MV's
committed state can be ahead of publication, never use an unacknowledged cut
as a source. A committed publication records its cursor atomically with the
rows. An ordinary idle refresh leaves the public table's version, files and
receipt unchanged when both the backing cut and destination receipt are current,
or their intervening commits contain only commit information or file actions
with `dataChange=false`. This includes VACUUM and OPTIMIZE without metadata,
protocol or transaction actions. Each interval must be complete and readable;
the shortcut never infers unchanged rows from missing history. Physical versions
can therefore be newer than the recorded publication receipts. Once a newer
Delta checkpoint overtakes either receipt, or a receipt's commit file reaches
half the table's shorter log/deleted-file retention duration, a maintenance-only
refresh advances the receipts with a metadata commit instead of leaving them
behind cleanup.
Identity, schema and catalog guards still run; other commits and unfinished
publications retain their recovery checks. Row-local changes use signed
backing images when available; deletes use deletion vectors where supported
or rewrite touched files. Signed projection replacements and publication deletes
can skip files using known partition values or supported Delta statistics.
A limit or expired backing change history can require comparing the current
backing and public snapshots, preserving row multiplicity and reconciling their
net difference. Missing history never becomes an empty change set and does
not bypass the destination's external-write guard. The first changed text
publication after upgrading a legacy publisher compares the snapshots once to
repair any normalized UTF-8 copies. For a DV-enabled publication,
an incremental feed removing more than half its logical rows can replace its
files in one transaction instead of locating every removed copy and writing
explicit change files. This requires complete row counts accounting for existing
deletion vectors; sparse changes and takeovers retain their existing paths.
With adaptive coalescing enabled, large publication reads and writes size their
shuffle partitions from their inputs. Small statements keep their existing
settings, and the caller's settings are restored after each operation.
The table identity and properties stay unchanged. Delta derives the replacement's
complete delete/insert feed from the retired and added files, including unchanged
rows, rather than storing a separate net-only feed. This does not change the MV's
refresh strategy. Use
`REFRESH MATERIALIZED VIEW dbo.sales_mv_v1 FULL` for an explicit
rebuild of the MV itself. If the identity, schema or external
write guard fails, stop and reconcile; never advance the guard blindly.

A recovered CREATE retains its original source-commit witnesses. A rewritten
source commit at the same table ID and version refuses before the saved load
is reused or published.

A downstream `INCREMENTAL STRICT` view can consume a public table's ordinary
overwrite-mode writes (including `INSERT OVERWRITE`) from a verified Delta
change feed. A receipt-only publication has no row changes. The public table
can be published again without invalidating the consumer's maintained state:
the six `openivm.publication.*` receipt fields (`generation`, `version`,
`commit`, `refreshId`, `originalVersion`, and `reason`) do not change its read
contract. This includes range aggregates and publications that arrive after a
refresh has collected its source cut; that refresh keeps the collected cut
and leaves the later rows for its next run. The public table
must keep its registered identity and compatible metadata, and its complete
feed must be readable from the consumer's acknowledged version. This does
not change `skipChangeCommits` or treat a dropped and recreated table as the
original source.
If log-only maintenance such as `VACUUM` shifts a publication past its
recorded commit version, the publisher and downstream readers use the
matching commit after that maintenance. A gap in the log or an intervening
data change is not accepted as proof of that publication.

When CREATE rewrites an `EXISTS`, `NOT EXISTS`, or `IN` predicate as a join,
it records the SQL you wrote separately from the SQL it maintains. Restating
the original CREATE therefore recognizes the view, including when publishing
it or recovering from missing change data. For older registrations that only
have the executed SQL, the rewrite must match that stored definition.

**Changed SQL.** For replaceable external MVs, keep the same properties on
`CREATE OR REPLACE MATERIALIZED VIEW`. Retry that same command if interrupted
between generation replacement and its publication. For a managed lakehouse, stop the old
publisher, record its `generation`, the reader ID and current version, and
create `sales_mv_v2` with the new query and the same `openivm.publish.table`.
Replace the takeover property with `openivm.publish.previous` set to
`<old-generation>@<sales-uuid>@<sales-version>`. This guarded handoff replaces
the rows in one commit; it requires the same public schema and fences the old
publisher. Migrate downstream MV dependencies separately before retiring v1.

**Rollback.** Stop publication, confirm no independent writes and the original
table ID, and drop only the private MV once its dependents are safe. Use
`RESTORE TABLE dbo.sales TO VERSION AS OF <original-version>` within retention
if the original rows are needed. Recheck consumers and parity before restarting
the original writer. Never delete a folder or write through a shortcut.

## Engine compatibility

New materialized views record the OpenIVM feature level they need. A JAR
that supports feature levels refuses to refresh, publish, or restate a view
created at a higher level. Use a newer JAR, or drop and recreate the view.
Views without a recorded level still work as before. JARs released before
the check was introduced cannot enforce it.

## Per-view refresh policy

A refresh policy applies to one materialized view, not to its sources or its
consumers. Put `REFRESH POLICY` after any table clauses and immediately before
`AS`. Omit it to use the session's `spark.openivm.create.defaultRefreshPolicy`
(`AUTO`, `FULL`, `INCREMENTAL` or `INCREMENTAL STRICT`), which keeps the
existing `AUTO` behavior when unset. CREATE records the policy it used, so
changing the setting never changes an existing view; `ALTER ... SET REFRESH
POLICY` always names its policy. A dbt project can set the default once in its
session settings instead of on every model.

```sql
CREATE MATERIALIZED VIEW sales_summary USING delta
  REFRESH POLICY INCREMENTAL STRICT AS
  SELECT region, SUM(amount) AS total FROM sales GROUP BY region;

ALTER MATERIALIZED VIEW sales_summary SET REFRESH POLICY FULL;
REFRESH MATERIALIZED VIEW sales_summary;
REFRESH MATERIALIZED VIEW sales_summary FULL;
```

| Policy | Behavior |
| --- | --- |
| `AUTO` | Use the engine's normal classification and fallback rules. Older registrations without a policy also use `AUTO`. |
| `FULL` | Recompute from the defining query on refresh rather than applying an incremental update. A later refresh, other than `REFRESH ... FULL`, skips the recompute and reports no pending deltas when the query is deterministic, reads no views, user-defined functions or session values (the current catalog, database or user, or a session variable), every source is a Delta table with the identity and version that the last recompute read, and the SQL session settings that can affect its rows (such as the session time zone, ANSI mode and the Spark version) match the last recompute's. In CDF mode its sources do not need `delta.enableChangeDataFeed`: the view reads source snapshots, not change rows, and its own table still records a change feed for incremental consumers. Changing the view to another policy requires the sources to enable the change feed. |
| `INCREMENTAL` | Require an incrementalizable definition on CREATE or ALTER; allow a safe runtime fallback if incremental maintenance is unavailable for a refresh. |
| `INCREMENTAL STRICT` | Require an incrementalizable, [deterministic](#deterministic-definitions-under-incremental-strict) definition and fail a refresh rather than silently switching to full recomputation. |

In CDF mode, a refresh under `FULL`, `REFRESH ... FULL` and a switch of the
policy to or from `FULL` compute the view once, compare it with the stored rows
and commit only the rows that differ, or nothing. So the views that read it
maintain only those rows. The refresh profile's `full_refresh_difference` step
counts the stored rows that lose copies and the rows added. They overwrite the
table instead if its stored columns change, if the query can return other rows
for the same input, such as a ranking with ties, if it adds floating-point
values, if a column has a type that can't be compared, such as a map, if the
table holds more than 1 TB or lost a file, or if another writer commits to it
meanwhile. A switch keeps the view's table, so views that read it stay
incremental. A view that stores hidden columns, such as a grouped view with an
average, is overwritten once by a switch; its readers then compare its rows
before and after.

Where the compiler uses group recompute, OpenIVM refuses a `WHERE` directly above
a `SELECT DISTINCT` or `UNION` (without `ALL`) subquery rather than risk dropping
the predicate. Move the filter below `DISTINCT` or into both `UNION` inputs when
that is equivalent. Recreate affected existing views with the rewritten
definition before refreshing them.

For `AUTO` views, `spark.openivm.refresh.costGuard.ratio` enables an optional
choice between incremental repair and an in-place recompute. A view must be
proven to have no downstream consumers: an overwrite would turn a small
append into a whole-table change feed. The default `0`
disables it. A positive finite value such as `1.1` chooses recompute when the
incremental estimate exceeds 110% of the full estimate. It applies to ordinary
CDF partitioned windows, changes to the nullable side of a left join, and
calendar rankings on Delta subscriptions. The latter use the accepted input cut,
including compensation for skipped commits, not the current physical rows.
A single insert-only batch across a calendar boundary stays incremental so
the ranking plan can prove a new day and expire old partitions directly.
For non-vector targets, partitioning by the visible date at creation avoids copying survivors.
The guard never overrides `INCREMENTAL` or `INCREMENTAL STRICT`.

For a skip-listed calendar ranking, `calendar_window_new_day` also supports a
binary STRING partition key projected as `CAST(day AS INT)`, with a moving
lower bound such as `date_format(date_sub(current_date(), 7), 'yyyyMMdd')`.
Each refresh checks the accepted inputs at the prior floor, including nulls.
Both bounds and all relevant day keys must contain exactly eight ASCII digits
so that the integer cast preserves ordering and cannot merge partitions.
An unproven domain, multiple incoming days or an existing winner on the new
day leaves the refresh on key repair. No source history is discarded.

For a direct STRING day partition and an insert-only log feed, the
`calendar_partition_proof` step means the captured file list proved both the
day format and that the append supplied every file for that day. The ranking
then reads those files at the captured version. A retained or compensated
input, an incomplete file list, or a day with earlier files still requires
the row checks above. The target write and its recovery marker are unchanged.

The `refresh_cost_guard` profile step records the path and byte estimates.
Changed inputs and lookup key widths approximate domains. The model prices
one target file per domain, survivor copies without deletion vectors, and each
staging job at Spark's file-open cost. It does not predict elapsed time or
guarantee CTAS cost: a refresh must also publish its change feed and state.

`INCREMENTAL STRICT` is stricter than Databricks' policy of that name, which
runs a full refresh when the view needs re-initialization, such as after a
schema change. A `REFRESH` of such a view never recomputes it: a refresh that
only a rebuild can complete fails before it writes, with a typed reason, and
names `REFRESH MATERIALIZED VIEW <name> FULL` when that rebuilds it in place.
The view recomputes only at these points of its lifecycle: its `CREATE`,
`REFRESH ... FULL`, a switch of its policy that rebuilds it, and a
`CREATE MATERIALIZED VIEW IF NOT EXISTS` that restates it with the same text,
layout, properties and policy. That statement runs the
`REFRESH ... FULL` once, under the view's locks, when each refresh would refuse
for one of these reasons, recorded as the rebuild's reason in its refresh
evidence:

| Reason | Cause |
| --- | --- |
| `projection_changed` | An earlier build recorded another projection for the view's rows (see below). |
| `sql_settings_missing` | An older build created the view without recording its SQL settings. |
| `source_schema_changed` | A column the view reads changed type or nullability while every column it read is still there, as after type widening, a source rewritten with `overwriteSchema`, or a column dropped and added back with another type. |
| `cdf_rebaseline` | In Delta CDF mode, a source lost change rows the view has not read, is no longer the table the view recorded, or was overwritten. The rebuild's refresh profile names each such source with its code in a `cdf_rebaseline` step, as a refresh that finds them does (see [Opt-in STRICT correctness repair](#opt-in-strict-correctness-repair)). |

A view with a Delta subscription is restated this way only when each refresh
would refuse until `ALTER MATERIALIZED VIEW ... RESUME INPUTS FROM CURRENT
SNAPSHOT` re-cuts its inputs: the files an input's accepted commits wrote, or a
skipped commit's files, are gone, its log was cleaned, or a skipping input's
compensation changed. A restating `CREATE MATERIALIZED VIEW IF NOT EXISTS` then
runs that statement once: it refreshes as `REFRESH` does where that refresh
can, and otherwise rebuilds with reason `inputs_resumed`. When the view has a
skipping input and only its own refreshes wrote its table after the version its
OpenIVM state records, as after a lost state publication, the restating
statement changes nothing itself. The next `REFRESH` of the view in the same
session publishes those refreshes, or restores and replays them, where it can,
and rebuilds with reason `inputs_resumed` only where it would refuse. Either
way, the `CREATE IF NOT EXISTS` and `REFRESH` of a dbt run resume it. It
rebuilds only where every input keeps the rows it accepted exactly; where only
the statement itself would go past a loss (see below), it refuses with
`[OPENIVM_INPUT_REBASELINE_REQUIRED]` instead and changes nothing. A statement with
another definition keeps the view as it is. For a view without a subscription,
`AUTO` and `INCREMENTAL` run the same rebuild in the `REFRESH` itself, with the
same reason.

Neither rebuilds a `source_schema_changed` view from a stand-in. Each source
must still be the one the view subscribed to: a Delta table its name resolves
to whole, and the table `CREATE` recorded, or that table after a
`CREATE OR REPLACE TABLE` that continued its Delta log, as dbt rebuilds a
`table` model; an upstream view with the backing table the view recorded, read
through the projection `CREATE` generates. With a decoy, a source dropped and
created again or a view of the same name in the way, the statement does what
it does without the rebuild: the refresh refuses, for example with
`Cannot verify the committed CDF source`, or completes as usual. An explicit
`REFRESH ... FULL` is not held to this.

The initial load still materializes the view. `ALTER ... SET REFRESH POLICY`
changes the policy on the existing registration; it is not a one-time override
for the next refresh. `REFRESH MATERIALIZED VIEW <name> FULL` is one: it
recomputes the view once from this build's projection, in place and under every
policy, even when none of its inputs changed, and keeps its registered policy.
It is one refresh, which holds the view's lock and publishes once: it never
registers `FULL` or drops the incremental columns of the view's table, one that
fails leaves the view as it was, and an `ALTER` of the view waits until it ends
(#451). If the driver stops during it, the view's next refresh recovers it and
the views that read it stay incremental (#485). It takes no `EXPECT` clause. To inspect the registered policy with a guarded refresh,
see [Guarded refresh](GUARDED_REFRESH.md). [`EXPLAIN CREATE MATERIALIZED VIEW`](#explain-create-materialized-view)
reports eligibility under the policy clause it is given, or without one under
the same session default that CREATE uses.
`SHOW REFRESH SQL FOR CREATE MATERIALIZED VIEW` describes the default compiler
strategy and does not accept an explicit policy clause. Neither accepts `OR REPLACE`.

CREATE, `EXPLAIN CREATE MATERIALIZED VIEW` and `ALTER ... SET REFRESH POLICY`
away from `FULL` also check that Spark can run the incremental refresh program
that the compiler emits. A program that Spark cannot run is handled like a
definition that does not compile: `AUTO` recomputes the view in full and
records the reason `refresh_sql_invalid`, while `INCREMENTAL` and
`INCREMENTAL STRICT` refuse it with `MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE`
and name the statement that Spark rejects. A refused CREATE leaves no view
behind.

A queued ordinary `REFRESH MATERIALIZED VIEW` can pick up newer changes for
the same view. If the view was recreated or its direct managed dependencies
changed while the command waited for locks, the command fails before applying
changes. Retry with a new `REFRESH` to acquire the current dependencies' locks.

In CDF mode, refresh first checks that Delta can still read each source's
pending change rows. Log cleanup or `VACUUM` can remove them, and a change
feed disabled inside the range never recorded them. If the first pending
commit is older than `delta.deletedFileRetentionDuration` (7 days by default),
the age alone does not force a rebuild. OpenIVM reads the bounded change
feed from the collected Delta snapshot and stages its rows before applying
any changes. This keeps refresh incremental while the required history is
readable, even when Delta's ordinary batch reader rejects the starting date.
A child reading a parent view's public projection can also stay incremental
when its last consumed parent version is older than retention but the
first pending change is recent. A range that crosses a parent view's switch
to or from `FULL`, when the parent has no `HAVING` filter or Top-K limit, and
any range of a parent with one while it is maintained incrementally (see
[Switching a filtered or limited view](#switching-a-filtered-or-limited-view)),
compares the parent's public rows at the range's two versions instead of
reading change rows. Age alone again keeps such a child incremental. If log
cleanup or `VACUUM` removed either version, the child is handled as below,
and an `INCREMENTAL STRICT` refusal names `policy_layout_unavailable` or
`public_view_history_unavailable`.

If required history is already missing, an `AUTO` or `INCREMENTAL` view
recomputes from pinned current source snapshots and re-baselines the source, with outcome
`full_refresh_executed` and reason `cdf_rebaseline`; later refreshes are
incremental again. `INCREMENTAL STRICT` permits the same one-time recovery
for ordinary exact CDF inputs when missing change data is the only failed
proof: target history, settings, layout and source identities must still be
intact. Comparable outputs use the existing net-difference writer, so
unchanged rows are not rewritten. Skipping subscriptions must instead prove
preservation of their accepted bag as described below. Other unproved STRICT
recovery shapes still refuse without writing (`OPENIVM_INPUT_REBASELINE_REQUIRED`,
SQLSTATE `55000`). See [Opt-in STRICT correctness repair](#opt-in-strict-correctness-repair).
Log cleanup can remove the commit of the source version a view consumed
while it keeps every later commit. A view that reads the source's rows at
that version, such as a join, a window or a child of a view with a backing
table, then reads them at the newest readable version that only commits
changing no rows, metadata or protocol separate from it, and stays
incremental. Without such a version, that missing version is required
history as above. On Delta 3.2, log cleanup can also keep commits that no
remaining checkpoint rebuilds; their change rows are then read from the
collected snapshot, as after `delta.deletedFileRetentionDuration`.
If `VACUUM` removes a required file while the aged feed is being staged,
the attempt fails without changing the view or consuming the range under
either policy. Use `REFRESH MATERIALIZED VIEW ... FULL` to recover. Once staged, the change rows
do not depend on the original files.

A view a `STRING` input feeds also proves that the rows it stores are the rows
its definition gives at the input versions its last refresh recorded. A
refresh that publishes such rows records the proof in the view's state, with
the version of the view's table it left, the input versions it consumed, the
definition, and fingerprints of the build and of the session settings that
derive rows (ANSI mode, case sensitivity, the session time zone, store
assignment and the default collation). Later refreshes reuse that proof, also
the first refresh of a new session, as each scheduled dbt run starts, so it
reads only its changes rather than the view and its definition's rows (#481).
The proof holds while every commit to the view's table since that version
keeps its rows, as maintenance such as `OPTIMIZE` and `VACUUM` or a refresh
that a repeated unique key refused and took back out does. Any other write to
the table, another build, another definition or other settings make the next
refresh prove the rows again, as one whose record was lost does. So does, once,
a view no `STRING` input feeds whose `DECIMAL` `SUM` or `AVG` keeps more than 6
fractional digits: CREATE records that its sums are exact, and its first
refresh records it once they hold (#370). Rows an
earlier build wrote differently, such as a DECIMAL `AVG` derived in DOUBLE
(#343), a DECIMAL `SUM` rounded to 6 places (#345) or DECIMAL products and
quotients typed differently from Spark (#353), fail that proof. An `AUTO` or
`INCREMENTAL` view then recomputes, with outcome `full_refresh_executed` and
reason `cdf_rebaseline`. `INCREMENTAL STRICT` refuses before writing with
`MATERIALIZED_VIEW_REQUIRES_RECOMPUTE`. Use the explicit `REFRESH ... FULL`
remedy when available, switch to `AUTO` before refreshing, or `DROP` and `CREATE`
(#363). A same-SQL `CREATE OR REPLACE` follows the current refresh policy:
under `INCREMENTAL STRICT` it reports the same refusal without applying a
requested policy change.
A refresh that already lacks a source's pending change rows recomputes without
the proof, and a proof that cannot read the recorded versions because `VACUUM`
removed their files counts as such lost history, `cdf_change_data_unavailable`:
`AUTO` and `INCREMENTAL` recompute, `INCREMENTAL STRICT` refuses and names
`REFRESH MATERIALIZED VIEW <name> FULL`, which recomputes the view in place
(#413, #419). A view an
earlier build created with
a DECIMAL `AVG` derived in DOUBLE (#343), a further `AVG` of the same
argument derived in DOUBLE (#496) or a function of a DECIMAL `AVG`, such as
`ROUND(AVG(x), 2)`, applied to its DOUBLE derivation at any type (#497),
whose backing table stores a
DECIMAL column at another type than Spark gives it, as an earlier build's
DECIMAL products, quotients and averages inside sums of aggregates (#353,
#375) and its sums and differences of different scales (#388, #427) can, or that
sums an `AVG` of integral values in their own type (#390), keeps that
projection in every refresh. `AUTO` and
`INCREMENTAL` rebuild it once with this build's projection and column types,
with reason `projection_changed`, in one commit that keeps its backing table's
partition columns, clustering, `NOT NULL` columns and `CHECK` constraints, so
dbt's `CREATE IF NOT EXISTS` and `REFRESH` recover it (#451). A switch to or
from `FULL` keeps that layout too. `INCREMENTAL STRICT` refuses with the same
error and names `REFRESH MATERIALIZED VIEW <name> FULL`, which rebuilds it in
place and keeps its policy. A same-SQL `CREATE OR REPLACE MATERIALIZED VIEW`
reports the same STRICT refusal. A `CREATE MATERIALIZED VIEW IF NOT EXISTS` that restates such an
`INCREMENTAL STRICT` view runs that refresh once under
the view's locks, so the run's `REFRESH` is incremental again and the views
that read it keep refreshing exactly. After a driver stopped such a rebuild
before it published, the next one reads the view's table at the version the
stopped rebuild journaled, which its `REFRESH` restores first, and rebuilds the
view again. It refuses a view no refresh can rebuild
in place with the same error, before anything changes, and names
`DROP MATERIALIZED VIEW`, after which the next `CREATE IF NOT EXISTS` creates
it with this build's projection. `SHOW OPENIVM REFRESH
ELIGIBILITY` reports a view that every refresh refuses this way as
`lifecycle_required` with reason `projection_changed`, also in a session that
synchronizes its state asynchronously. Any other recompute
replays the CREATE projection the view recorded, so rows an earlier build
derived with other DECIMAL arithmetic at Spark's column types (#353, #375,
#350, #364, #388, #398, #427) recompute again in each new session until
`SET REFRESH POLICY FULL` followed by an incremental policy, an explicit
rebuild, or `DROP` and `CREATE` compiles the view with this build. A Delta subscription rebuilds such rows under `AUTO` and refuses them
otherwise, as rows it cannot prove. After `SET REFRESH POLICY AUTO` and that
rebuild, `SET REFRESH POLICY` restores its earlier policy (see
[Policy switches of a subscription](#policy-switches-of-a-subscription)), and
`DROP` and `CREATE` keeps its policy.

For a grouped view that outputs every grouping key, the proof allows for
Spark adding the same values in different orders in a direct `DOUBLE`-valued
`SUM` or `AVG` (without `DISTINCT` or `FILTER`). For `n` non-null inputs
with sum of magnitudes `S`, two sums can differ by up to `2 * g(n - 1) * S`,
where `g(k) = k * u / (1 - k * u)` and `u = 2^-53`. For averages the bound
is divided by `n` and includes rounding of both divisions. A change inside
that bound is indistinguishable from rounding unless another output, such
as `COUNT`, changes. Keys, row multiplicities, other outputs and hidden
group counts still have to match exactly. When positive and negative inputs
nearly cancel, a small change to the total alone can fall inside the bound
even if it is large relative to the result.

This comparison also follows grouped values through CTEs, aliases, windows
and left-side lookup joins when the grouping keys and the aggregate values
remain visible. Window ranks and computed expressions are still compared
exactly. A clocked repair that reads prior groups checks them at the previous
evaluation instant; a subscription checks its accepted input, not the raw
Delta snapshot. If the stored groups differ, `INCREMENTAL STRICT` refuses
before advancing the view.

A view stores each numeric column that `ROW_NUMBER`, `RANK`, `DENSE_RANK` or
`NTILE` feeds at the type Spark gives the definition's expression, although
OpenIVM's compiler types those functions `BIGINT`: a cast of one to `BIGINT` as
`BIGINT`, where the compiler drops the cast (#468), and `seq - ROW_NUMBER() OVER
(...)` over an `INT` `seq` as `INT`, where the compiler computes it in `BIGINT`
(#480). A view an earlier build created that stores such a column at another type
follows a projection this build no longer records: `AUTO` and `INCREMENTAL`
rebuild it once with reason `projection_changed`, and `INCREMENTAL STRICT`
refuses and names `REFRESH MATERIALIZED VIEW <name> FULL`, which the
`CREATE IF NOT EXISTS` that restates the view then runs once.

Delta can skip unreadable files when the session enables
`spark.sql.files.ignoreCorruptFiles` or `spark.sql.files.ignoreMissingFiles`,
even if the reader sets the option to `false`. In CDF mode, refresh refuses
before applying changes, recomputing (including `FULL`, fallback, rebaseline
and policy changes that rebuild the view), or repairing a lagging catalog
cursor. `INCREMENTAL STRICT` reports `incremental_strict_rejected`; other
policies report `lenient_file_reads_rejected`. Restore the required files,
disable both settings and retry.

This guard also covers relation-local `cdf` and `log` subscriptions, even
in intercept mode. Refresh compares the versions it actually captures and
the catalog cursors with the committed source positions. Input changes,
missing or lagging subscription cursors, clock-dependent queries and target
state lag require strict reads. Recovery can publish a pending input cut
only with proof of its own target transaction. If an older engine prepared
that cut past an exact seed, the target must also match the cut under strict
reads. Maintenance alone cannot prove that write; an unwritten cut is not
reused but collected again from committed progress.

Early no-work exits still apply. With either option enabled, a quiet refresh
that needs to repair a lagging cursor refuses before recording even verified
target maintenance. Some keyed plans, including latest-distinct, store a
clock even when time alone cannot change their rows. With current cursors,
a validated empty cut and an unchanged clock plan, `no_pending_deltas` can
still record the maintained target version without advancing source positions.

After both options are off, a clocked view or subscription can match an
older registration even if it recorded mixed-case boolean strings. The
query, other signed settings, source identities and subscription scope must
still match. `CREATE IF NOT EXISTS` and interrupted CREATE recovery use the
stored subscription identity, not a new one derived from the retry session.
Recovery accepts only a stamp signed for the view being created, so another
view whose name matches its backing table is ignored.

A settings match does not prove that CREATE read every file. Before using
a lenient baseline for incremental progress or cursor repair, OpenIVM
compares the stored target with the query at the recorded versions and
clock under strict reads. Maps compare by their sorted entries and floating
point values by their bits. For a skipping subscription it also checks the
retained rows, including duplicates, against the last seed or reset plus
accepted changes. This can require historical files even after later
deletes. Incomplete rows, unavailable evidence or unverified range state
stop the retry rather than silently rebuilding from today's sources.
Fresh CREATE can still skip files under lenient settings. Ordinary intercept
staging, registration-only policy changes and the guarded `absent` result
are unchanged.

An incremental CDF join reads each input at the Delta version observed when
collecting changes, including inputs with no new rows. A later commit waits
for the next refresh. For example, if a new order is collected before its
customer arrives, the inner join first emits no match, then emits the match
once when it consumes the customer change. These per-refresh versions do
not freeze the inputs or change explicit time-travel pins. Joined window
refreshes bind the generated snapshot names to those same collected inputs
for both the single-reader replacement and the locked timestamp check.
An unrelated temporary view cannot supply a locked input.

For partitioned windows in CDF mode, `INCREMENTAL STRICT` does not treat a
whole-target replacement or a diff of the entire new and old results as an
incremental program. When the compiler selects either, Spark traces both change
images to stored keys, including owners reached through lookup joins. It reads
complete affected partitions **before** evaluating each window, then compares
only the selected output bags. Composite and large key sets stay distributed.
Replacement preserves every copy in a changed output key. Its Delta feed can
contain cancelling delete/insert pairs within that key; consumers apply the
signed change, not a distinct set of values. For a keyed `replaceWhere`
write, refresh enables Delta's `spark.databricks.delta.replaceWhere.dataColumnsWithCDF.enabled`
on the isolated writer so downstream views receive inserts as well as deletes.
The caller's setting is unchanged.

Tracing a change to its keys can cost more than computing the view. By default a
refresh repairs the view anyway, and one whose repair cannot be built refuses; give
such a view `REFRESH POLICY FULL`. Setting `spark.openivm.refresh.repairLimit.minMs`,
for example to 3000, lets the refresh choose instead. CREATE always records how long
its load took; with the setting, each refresh also records how long it repaired or
computed the view, with the cluster size. Shorter times than the setting change
nothing; longer ones bound the refresh in three ways:

- A window, joined-group or lookup view of at most 64 GB is computed once at the
  collected source versions and compared with the stored rows if its last repair
  took more than 1.25 times as long as computing it or, without a recorded repair,
  if computing it takes at most 300 seconds. The refresh writes only the rows that
  differ, with the reason `window_recompute_diff`, `group_recompute_diff` or
  `left_join_recompute_diff`. A single insert-only batch of a `ROW_NUMBER() = 1`
  view keeps its append path.
- A view that reads `CURRENT_DATE` and is repaired by its keys follows the same rule
  with the reason `calendar_recompute_diff`, and is also computed, at any size, if its
  stored rows must be proven first. Without a recorded repair, only a view with a projected
  `CURRENT_DATE` flag or boundary is computed, if that takes at most 120 seconds,
  and a history whose rows are ordered and joined to a lookup, if that takes at
  most 600 seconds.
  Comparing the rows with the stored ones replaces both the proof and the repair.
  Stored rows that did not match the definition are corrected and published as
  changes, where the proof would have refused the refresh. Views that return
  floating-point sums keep their repair.
- Any repair of these views stops once it has searched for its keys for as long as
  computing the view takes. It then computes the view once and writes the rows that
  differ.

If such a repair cannot be built, an `INCREMENTAL STRICT` refresh with the setting
that has written nothing computes the view instead, under the same conditions as
above, with the reason `window_repair_refused`, `group_repair_refused` or `left_join_repair_refused`.
The profile's `repair_limit` step names why as `repair_refused`. Later refreshes
compute the view without trying the repair until its definition, the engine or an
SQL setting changes. A view larger than 64 GB, one whose rows a tie can decide and
one that loads faster than the minimum still refuse the refresh.

A view that was computed without a recorded repair tries the repair in its next
refresh, which `decision=trial` reports with both times. From then on the cheaper of
the two runs. Each computation takes 5% off the recorded repair, so the repair is
tried again after a while: its cost depends on what changed. The times survive a
change of the engine.

For a view without a recorded computation on this cluster, its load on another one or
the size of its inputs gives the estimate, so views of older engines need no new
`CREATE`. The rows and the net change feed are those of the full repair. These choices
apply only to definitions without ties or other values a second evaluation could change,
and all only on the cluster size CREATE measured. A definition that returns floating-point
sums or averages computes first until a computation differs from the stored rows by
rounding alone; from then on it repairs. With
`spark.openivm.profile.refresh=true` the `window_repair_limit`,
`group_repair_limit` or `left_join_repair_limit` step reports the decision.

A sum of floating-point values can end in other digits whenever Spark adds the values
again, for example after it loses an executor with its shuffle files. Where a value or
the rows themselves depend on such a sum, a refresh that compares computed with stored
rows therefore keeps the rows that differ once, apart from how it computed them: its
counts, the rows it removes and appends and the change feed all read that copy. If an
executor is lost with part of it before anything was committed, the same statement
refreshes once more from the stored state (`lost_block_retry` in the refresh profile).
If that is lost too, it fails without having written the view and can run again.
Other rows Spark computes again where a block is lost, and they come out the same.

Lookup changes are traced to candidate partitions before ranking. When
reconstructing composite keys from both source cuts, Spark includes every
possible first-place tuple where additional matches cannot hide another key.
Otherwise it requires an unambiguous replay, for example on the nullable
side of a left join or when rereading a complete group whose minimum or
maximum determines its owner. The output still uses the original ranking. A tied
`ROW_NUMBER`, `MIN_BY` or `MAX_BY` can choose a different winner when evaluated again.
STRICT refuses a partial repair if a tie can move a row across the repair
boundary or give a shared lookup different values for repaired and retained
owners. Spark compares floating-point bits even inside arrays and structs.
Identical copies agree for comparable payloads; other payloads need a unique
winner. Use a stable tie-breaker to resolve ambiguity.
For a proven `ROW_NUMBER = 1`, `MIN_BY` or `MAX_BY` lookup, a unique new winner
can supersede a conflicting tie. Spark checks each window's own ordering, not
a preceding sort. Ties can change `LAG`, `LEAD` or a running `ROWS` sum. A
whole-partition or `RANGE` sum consumes complete peer groups, but an
order-dependent value such as `LAST_VALUE` can still vary within a peer group.

If projecting a composite key drops an independent owner field, the remaining
lookup can be shared. A shared grouped `SUM` or `AVG` with a floating-point
accumulator must have at most one non-null contributor per selected group:
merging partial sums in another order can change the result. This includes
`AVG` of integers. The check does not apply to exact sums or to a fact
aggregate whose entire output group is being repaired. Finding the owners a
lookup change reaches checks only the aggregate values that its keys read, so a
floating `SUM` beside the `MIN` a lookup joins on isn't checked.

Only a clock-independent, constant calendar is fixed. A single-row parameter
or calendar bound must also be stable: Spark checks nested aggregates even
when that input has no changes. For a generated calendar with changing bounds,
Spark compares the referenced endpoints or generated dates at both source
cuts. A projected global `ROW_NUMBER` above scoped groups
can also shift later rows. Spark numbers that suffix using retained rows and
the repaired groups, without reevaluating the earlier partitions.

A window can also partition by values from both sides of a cross join, or by
one value computed from both, such as a key that falls back to a default
member: `COALESCE(m.member_key, d.member_key)` over
`... CROSS JOIN (SELECT member_key FROM members WHERE code = -1) d`. An inner
join whose only condition is a range, such as the readings within 28 days of
each report date ([#406](https://github.com/openivm/openivm-spark/issues/406)),
is a filter over the cross join of its sides. Spark replays each side's changed
rows, in both images, against every row of the other side, and keeps only the
pairs the filter admits. The other side can't contain a window, so a cross
join of two ranked subqueries is refused. A `LEFT JOIN` whose condition has no
equality between its sides, such as `STARTSWITH(s.path, d.location)`, is traced
the same way: a changed row on either side reaches the rows its condition pairs
it with, and the left rows that gain or lose their last match. Neither side of
such a join can contain a window. A `UNION ALL` constant member, such as an
unknown-member row, or an arm that labels its rows with a literal, such as
`'TOTAL' AS label`, holds one constant key: a change under it reaches only that
key, which selects all of the arm's rows or none.

An unprovable scope fails before the target or its consumption cursors change.
If a snapshot-pinned lookup precludes keyed repair, the rejection does not
leave a pending pinned operation.

CREATE and each snapshot rebuild record the Apache Spark line (major.minor)
and a digest of the SQL settings that computed the rows. Patch releases and
numeric vendor builds with dot or hyphen separators within one line are equivalent
(for example, `4.1.1.101`, `4.1.2.202` and `4.1.1.5.5-20270115`);
moving between `3.5` and `4.1` still requires a new baseline.
New fingerprints use effective values of named semantic settings (time zone,
ANSI, legacy, parser, datetime, decimal, collation, timestamp write precision
and file-read policies), whether set or defaulted, plus the registrations and
options of catalogs the
query reads. The optimizer settings that can change rows, not only the plan,
count once they differ from Spark's default. Other settings, including unknown
vendor settings, do not count, whether explicit or defaulted. Execution sizing,
adaptive tuning, UI retention and V-Order settings do not change these fingerprints.
For `spark.sql.parquet.outputTimestampType`, `INT96` and `TIMESTAMP_MICROS`
are equivalent because both preserve microseconds. If the caller uses
`TIMESTAMP_MILLIS`, CREATE and REFRESH write their own tables with
`TIMESTAMP_MICROS` instead. Ordinary writes in the same session still use the
caller's setting. A STRICT calendar view created by an older engine under
`TIMESTAMP_MILLIS` has a different stored SQL fingerprint: do not reuse its
rounded timestamps as repair keys. Rebuild the view to establish a precise baseline.
Before updating the platform build, refresh existing incremental views on
their original build with the new engine. A matching legacy SQL fingerprint
is upgraded on refresh. For subscribed views, the clock and portable scope
are recorded together without changing the target's original identity or
resetting skipped input history. A legacy fingerprint that was never verified
on the original build cannot be inferred from a different build.
Ordinary incremental refreshes check
both before retaining rows, even on idle, metadata-only or net-zero cuts.
For example, the session time zone can change `CAST(ts AS DATE)`
([#651](https://github.com/openivm/openivm-spark/issues/651)). With ANSI off,
changing `spark.sql.legacy.sizeOfNull` from `true` to `false` changes
`size(split(NULL, ','))` from `-1` to `NULL` without changing the query
([#718](https://github.com/openivm/openivm-spark/issues/718)).

On mismatch, `INCREMENTAL STRICT` refuses before writing or advancing cursors
(`sql_settings_unproven`). Restore the original settings or run `REFRESH
MATERIALIZED VIEW name FULL` to record a new baseline under the same policy.
Run `FULL` in the scheduled refresh's session profile, or match its effective
SQL settings before running the command. The command records the settings of
the session that executes it, not those of the next scheduled refresh.
`AUTO` and `INCREMENTAL` recompute from captured inputs (`full_refresh_executed`,
reason `sql_settings_changed`), then can refresh incrementally again.
`ALTER MATERIALIZED VIEW ... ADVANCE SOURCE VERSIONS` cannot recompute;
use the original settings. Source-free views can prove unchanged rows directly.
`FULL` snapshots and clocks have separate freshness checks.

Explicit and database-defaulted Delta subscriptions sign the query, effective
settings and Spark version, including for untimed aggregates. `CREATE ... IF
NOT EXISTS` and `REFRESH` report `OPENIVM_INPUT_SIGNATURE_MISMATCH` (`55000`)
on drift ([#725](https://github.com/openivm/openivm-spark/issues/725)).
Retry the original query on the same root with the original runtime and
settings. If unavailable, preserve the root for migration: a new baseline
from the physical snapshot would include skipped corrections.

A clock-window refresh that finds a new Delta table at the path of a collected input
refuses before writing. Reusing the path and version numbers does not make the
replacement the source of the captured change feed.

An ordinary STRICT CDF window records consumed versions in the view metadata
even when no target write is needed. A missing or lagging secondary watermark
uses that committed cut. A quiet refresh repairs a lagging offset only after
checking source identities, since a recreated table can have the same version.
An offset ahead of it fails before even a no-change exit, since it could
skip a winning row. `AUTO`, `FULL`, and native
delta-derived window scopes are unchanged.

Spark 4.1 registers `spark.sql.collation.allowInMapKeys` on first use, for example during
`ALTER TABLE ... ADD COLUMNS` or `SHOW REFRESH SQL`, and Delta sets
`spark.sql.parquet.fieldId.read.enabled` when a session prepares its first query. OpenIVM
prepares the session before it reads settings, and every settings record treats the unset and
default `false` forms of the collation setting as equivalent: scoped refresh baselines, `FULL`
and source-free view records, calendar, clock and set proofs, refresh evidence and
grouped-window state. A fresh session or JVM therefore reproduces the settings an earlier one
recorded. Changing the setting to `true` still fails the settings check.

Keyed `GROUP_RECOMPUTE` over a join without windows or unions checks the same
SQL settings and committed cut. Instead of comparing complete results, Spark follows
signed fact and lookup changes to the old and new group keys, then restricts
the input **before** aggregating. A lookup change can move unchanged facts
between groups. This bounds aggregation by the affected keys, not the number
of rows Delta may scan or copy when it rewrites a file. A change-feed cursor
ahead of the view's committed cut is rejected even on a quiet refresh.

For a `GROUP_RECOMPUTE` view that stores `SELECT DISTINCT` over row-local
`UNION ALL` projections and filters without hidden columns, STRICT CDF uses
both change images in every occurrence of each changed source. Across multiple
commits, opposite images with identical source bytes cancel before filters or
projections run. A corrected intermediate value cannot fail an ANSI cast, but
an invalid surviving value still fails the refresh before any write. If an
upstream policy switch preserves its public projection, Spark uses the signed
difference between public snapshots instead of the backing table's change feed.
A consumer may span several switches, including a round trip through `FULL`.
Spark checks the intervening commits, not just the endpoint schemas. Hidden
columns may disappear and return, but a changed public binding, table identity
or contract-changing protocol upgrade stops the refresh.

Spark matches every lossless output field, including derived and nullable
fields, against all current arms **before** `DISTINCT`. `FLOAT` and `DOUBLE`
values remain in the result, not the key. At least one lossless field is
required. Spark compares the full slice for each key, replacing it only if
membership changes. Removing one of several identical copies alone does
not rewrite the slice.

A view that projects or filters the rows of a `UNION`, such as `SELECT
CAST(id AS STRING) AS id, qty FROM (SELECT * FROM a UNION SELECT * FROM b)`, is
repaired the same way, also where OpenIVM stores hidden key columns for it. The
values a change row shows in the view select the input rows that show them,
below the `UNION`'s `DISTINCT`, so different input rows that the view shows
alike keep their number of copies. Only tuples whose rows differ are replaced,
by position where the view has deletion vectors, partitioned or not. A view
that is the `UNION` itself, or that shows a `FLOAT` or `DOUBLE` column, still
replaces every row that shares a changed row's first column.

Such a view is often partitioned by a value computed from a time it shows, as in
`DATE_FORMAT(observed_at, 'yyyyMMdd') AS day`. Once it is larger than one split
(`spark.sql.files.maxPartitionBytes`), its refresh reads only the files of the
view and of its inputs that can hold the changed rows' times, by the minimum
and maximum that Delta keeps for each file. A view clustered by such a time is
read the same way.

For a `SIMPLE_PROJECTION` over a `LEFT JOIN`, the first right-hand match
withdraws a NULL-extended row even if the compiler's key probe contains only
inserts. Spark resolves the optional inputs from the analyzed query, including
qualified names, aliases and CTEs.

When a refresh changes only inputs that reach the view through deterministic
projections, filters, `EXPLODE`, `UNION ALL`, inner joins and the preserved side
of every `LEFT JOIN`, the compiled view delta is each changed row's old and new
image, joined to lookups that didn't change. Spark applies that delta in one
MERGE, as it does for a projection without an outer join, instead of replacing
every stored row of each changed join key. The view's change feed then carries
only the changed rows. A lookup change, or any other operator over a changed
input, keeps the keyed replacement.

In intercept mode, a joined lookup can move a row out of one key even if
its new key has no match. Spark traces both images to find the keys for
the native replacement, including when the view has no consumer. When
the staged lookup cannot supply a signed result, Spark compares the old
and new public rows for those keys. A pinned refresh uses the frozen input
and rechecks its identity before publishing the public difference. The
comparison distinguishes the two signs of floating-point zero. Spark
materializes the affected replacement rows before acquiring a pin guard
or deleting old rows. A projection error leaves the stored rows intact
and the input changes pending for retry. An unsafe lookup preimage or an
unsupported public comparison (such as a `MAP` in the unstaged result)
stops the repair before either target write.

In intercept mode, a `SIMPLE_PROJECTION` over a join collects its staged
changes and records the version of each source that they reach, together,
under the lock that orders intercepted writes. Every read of a source in the
refresh, including a lookup, uses that version, so a write that commits after
collection stays pending and the next refresh applies it once. If no staged
change describes a source's version, or another application keeps staging
changes while the refresh collects, the refresh fails before writing and asks
for a `REFRESH` retry. Before choosing a writer for an outer join, Spark
checks the SQL settings recorded at CREATE, even when only the preserved
input changed. Probes, appends and replacements read the same snapshots.
Restore incompatible settings before retrying; recreate a view that lacks the
settings record.

The default STRICT CDF repair checks the same SQL settings and committed
cut, then follows both change images to the preserved keys and replaces
only changed bags. Both modes filter joined lookup rows before evaluating
computed keys on either image. Invalid casts on qualifying rows still fail.
Across a policy transition that preserves the public
projection, Spark follows the signed public snapshot difference rather than
the backing table's change feed. For a Top-K result it updates the unlimited
backing rows; the public view still applies the order and limit.
A lookup joined only on composite keys keeps its tuple
scope even with `spark.openivm.refresh.leftJoinAffectedKeys.enabled=true`.
A later lookup can depend on several earlier `LEFT` or `INNER` joins.
When Spark cannot safely filter one input, it tests the complete key on
the joined rows at the captured versions. This preserves the original `ON`
conditions and lets `COALESCE(assignee, author, 'missing')` or a null-safe
equality (`<=>`) match a NULL-extended row without rewriting unrelated keys.
Losing the last match restores the NULL-extended copies.
An unprovable input cut is rejected, not reported as an append or a quiet exit.

This keyed repair, like the STRICT partitioned windows, joined `GROUP_RECOMPUTE`
and DISTINCT-over-UNION refreshes above, applies the change rows of every input
commit since the view's cursor. A `RESTORE` of an input, or a change to its
[read-neutral](#relation-local-delta-inputs) properties, is applied like any
other commit, as the `INNER JOIN` and `FULL OUTER JOIN` refreshes apply it, when
it keeps the input's identity, the schema of the columns the view reads, its
partitioning, how its protocol reads rows and its other `delta.*` properties
apart from `CHECK` constraints. Any other
metadata or protocol change, such as a `RESTORE` that undoes a `delta.*`
property no classifier knows, is refused before a cursor or row changes, with
`INCREMENTAL STRICT refuses a full refresh of <view>: unverified_input_history
(...)` and `incremental_strict_rejected`. `ALTER MATERIALIZED VIEW ... SET
REFRESH POLICY AUTO` lets the next refresh apply it; set `INCREMENTAL STRICT`
again afterwards.

A filter that tests a `DISTINCT` lookup a `LEFT JOIN` compares on more than one
column, as in `LEFT JOIN (SELECT DISTINCT k, k2 FROM codes) c ON f.k = c.k AND
f.k2 = c.k2 WHERE c.k IS NULL`, or on one column whose value the lookup's rows
don't keep unique, as in `ON f.k = c.k AND c.k2 = 1`
([#436](https://github.com/openivm/openivm-spark/issues/436)), needs this keyed
repair under every policy. Its compiled program applies the filter before it
finds the rows a lookup change moves
([#392](https://github.com/openivm/openivm-spark/issues/392)). In CDF
mode, `AUTO` and `INCREMENTAL` use the repair while the SQL settings recorded at
CREATE still hold. In intercept mode, Spark finds the preserved keys from both
signs of the staged lookup rows and replaces those keys' rows at the collected
cut, staging the signed difference for downstream views. A refresh finds the
filter in the stored definition, so a view created before this repair needs no
`CREATE OR REPLACE`. When settings agree but the repair can't prove a change,
`AUTO` recomputes the view with reason
`grouped_lookup_null_test` and `INCREMENTAL STRICT` refuses. The repair finds
those rows only through columns of the kept side, so CREATE, `ALTER ... SET
REFRESH POLICY INCREMENTAL STRICT` and `EXPLAIN` refuse such a filter under
`INCREMENTAL STRICT` when it compares an expression such as `upper(f.k)`, which
`NOT EXISTS` and `LEFT ANTI JOIN` over several columns become, and, in intercept
mode, when the lookup is the left side of a `RIGHT JOIN`. `AUTO` recomputes
those views after a lookup change.

For row-local `LEFT JOIN` projections, STRICT CDF uses Spark equality to
find affected `FLOAT` and `DOUBLE` keys. Both signs of zero match, NaN
matches NaN, and only `<=>` matches NULL to NULL. The row comparison
still checks the original floating-point bits, so a sign-only payload
change is not lost.

**Settings a view records.** OpenIVM reads the named settings above through
their typed getters and string converters, so internal entries and fallback
values resolve as Spark uses them. A setting outside that list does not count,
even when a Spark extension or vendor build lets it change rows: recreate or
rebuild the view after changing one. Older digests must still match their
original representation on the same runtime.

Execution tuning stays outside the list
(`spark.sql.adaptive.*`, `spark.sql.autoBroadcastJoinThreshold`,
`spark.sql.optimizer.runtime*`), `spark.sql.shuffle.partitions` and
`spark.sql.files.{openCostInBytes,maxPartitionBytes,minPartitionNum,maxPartitionNum}`.
`spark.sql.files.maxRecordsPerFile` only rotates output files;
`spark.sql.optimizer.expressionProjectionCandidateLimit` only bounds alias
candidates for output ordering and partitioning.

Both load and repair plans must justify any further exclusions. Byte operations
that never format binary data can ignore `spark.sql.binaryOutputStyle`.
Simple columns, non-timestamp literals, zone-independent casts and simple
aggregates can ignore `spark.sql.session.timeZone`. A direct column projection
also ignores `spark.sql.parser.escapedStringLiterals`,
`spark.sql.datetime.java8API.enabled` and `spark.sql.legacy.sizeOfNull`:
it parses no string value, converts no external date and evaluates no size.
Refresh rechecks the recorded exclusions. If the plan no longer justifies
them, a second digest must match even the formerly excluded values.

The shared settings input also leaves out
`spark.sql.warehouse.dir`, which only places tables a statement creates, and
the registration `spark.sql.catalog.<name>` and options of a catalog whose
tables and functions the view's query never uses. A view recorded before this
rule keeps matching while those settings keep their values; after it is
recreated or rebuilt they can change freely. The opt-in grouped window state
records the same settings; after one changes, its view refreshes through the
ordinary incremental window path.

**Upgrading incremental views.**
Views created before the SQL settings record was introduced lack that record.
A metadata-only or net-zero cut records the consumed versions without changing
the stored rows or their settings. Earlier releases let an `AUTO` or
`INCREMENTAL` write under incompatible settings, including a window refresh,
merge rows from both sessions and drop the record: retained and updated rows
may use different dates for the same timestamp. Restoring the old settings
cannot repair those rows. A missing record now requires a fresh snapshot:
`AUTO` and `INCREMENTAL` rebuild, and a policy-only promotion cannot supply
the proof.
Without a valid record, `INCREMENTAL STRICT` fails before writing the target or advancing its cursors.
This also applies to direct appends to projected DISTINCT unions. Restating the
same definition and policy with `CREATE OR REPLACE` does not rebuild it.

Older `WINDOW_PARTITION` views can have a matching settings digest even if
an `AUTO` or `INCREMENTAL` write used a different time zone. Non-clocked
windows now require a versioned settings record from a fresh CREATE or a
complete rebuild. Without it, even a quiet STRICT refresh refuses before
advancing any cursor. Changing policy, restarting, or reusing an existing
Delta path does not establish the record. Rebuild these windows explicitly,
even on the same Spark version. Existing settings records for grouped views
and outer projections remain valid under the same settings.

Under the intended settings, use `DROP MATERIALIZED VIEW` followed by
`CREATE MATERIALIZED VIEW` with the original definition. [DROP also removes
dependent views and streaming tables](#ivm-ddl); recreate them in dependency
order, starting with the upstream view. If the view supports both policy
transitions, you can instead rebuild it in place:

```sql
ALTER MATERIALIZED VIEW sales_summary SET REFRESH POLICY FULL;
ALTER MATERIALIZED VIEW sales_summary SET REFRESH POLICY INCREMENTAL STRICT;
```

These are explicit recomputations. The second captures the source versions
and SQL settings for subsequent incremental refreshes.

For clock-dependent CDF views, `OPTIMIZE`, `VACUUM` and updates to ordinary
or [read-neutral](#relation-local-delta-inputs) table properties can leave
the rows unchanged. When the Delta log proves
this for every commit up to a newer snapshot, refresh can read that
snapshot instead of files removed by maintenance. It still consumes all
signed changes and evaluates the clock. Missing history or a change to
table identity, schema, partitions, protocol, CDF or another `delta.*`
property is not a maintenance proof.

A clock-dependent refresh classifies and reads each unlocked CDF input through
the version collected for it, including quiet inputs. Later commits wait for
the next refresh, so a data-only overwrite cannot turn an already collected
append into a replacement. The refresh first verifies that those commits
preserve the table identity, schema, protocol and CDF. Otherwise it refuses
without moving the target or the cursors.

If two catalog names point to the same Delta path, a clock-dependent CDF
refresh requires the same table ID and end version for both, even if one
input had no changes. If they disagree, retry `REFRESH`: the target, clock
and source cursors have not advanced.

On an ordinary single-source CDF view, supported projections (including
`DISTINCT`), grouping expressions and grouped `MIN`/`MAX` evaluate both
change images on the original `STRING` bytes. For example, `hex(s)` can
distinguish malformed input from a valid replacement character. Before
extending an unknown historical cut, refresh also checks the stored
multiplicities for counted `DISTINCT` and the physical grouping state
for derived keys that are not visible in the result.

For ordinary, non-clocked CDF views, supported `INNER JOIN` and `LEFT JOIN`
projections, joined aggregates grouped by a direct `STRING` column, and
`UNION ALL` of direct text projections preserve the original bytes in both
change images. A text join key need not appear in the output. For example,
`CAST(X'80' AS STRING)` and `CAST(X'EFBFBD' AS STRING)` remain distinct.
Before extending an unverified historical cut, refresh compares the stored
bag with the query at **all** prior input versions, including quiet lookups.
A mismatch stops refresh before writing or advancing any cursor.

### Deterministic definitions under INCREMENTAL STRICT

Incremental maintenance only matches a recompute when the query returns the
same rows for the same input. `INCREMENTAL STRICT` therefore refuses a
definition that can return different rows for the same input. CREATE,
`ALTER ... SET REFRESH POLICY INCREMENTAL STRICT` and
`EXPLAIN CREATE MATERIALIZED VIEW ... REFRESH POLICY INCREMENTAL STRICT`
check this before writing anything. A refused CREATE leaves no view behind.
The refused definitions are:

- a random function such as `rand()` or `uuid()`;
- a clock such as `current_timestamp()` that the engine can't bind to one
  instant per refresh (clocks the engine binds stay accepted);
- `TABLESAMPLE`;
- a result that depends on how rows that tie are ordered.

The last case covers three shapes:

- A window function that numbers, offsets or picks rows: `ROW_NUMBER`,
  `NTILE`, `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE`, or an
  aggregate over a `ROWS` frame.
- An aggregate that keeps an arbitrary row or lists rows in read order:
  `first`, `last`, `any_value`, `max_by`, `min_by`, `collect_list` and
  `collect_set`.
- A `LIMIT`, `OFFSET` or `tail`.

For a new `INCREMENTAL STRICT` view, CREATE, EXPLAIN CREATE and VALIDATE ONLY
append the fields the query actually reads to an ambiguous, order-sensitive
`ROWS` window when they can prove the result deterministic. An unused cast
is not evaluated just to break ties. CREATE saves the ordered field names:
adding or reordering an unread field does not change a restated definition.
For FLOAT and DOUBLE, including fields of a struct, a final raw IEEE-bit key
distinguishes signed zero and NaN representations that SQL ordering ties. A
stored MAP with exactly sortable keys and values is ordered by its sorted
entries and then its original entry sequence; a computed or unsupported MAP
is not guessed. EXPLAIN lists the added terms in `completed_window_orders`,
and the CREATE profile lists them under `complete_window_order`.

When two readers use different columns of the same ranked CTE, they still
share one winner. The order may include a proven upstream key made of stored
columns that the query reads (including a lower window's partition keys), rather
than force a cast that one reader would not evaluate. A declared but otherwise
unread identity does not enter a new order. If the
remaining terms do not determine the result for **every** reader, STRICT refuses.

For a global `ROW_NUMBER` beside a partitioned window, a scoped refresh must
also be able to renumber its stored rows. When an unrelated measure would
require a raw-bit tie-breaker, a new view can instead complete the order with
plain columns of a proven, exactly sortable key. For a grouped join that key
can include columns from **both** sides. The authored sort terms still come
first, and a restated CREATE keeps its saved choice.

Completing the order selects one result the authored query already permits.
Rows identical in every observable field are interchangeable.
The registered query includes the tie-breaker, so refresh
and verification use the same order. Restating the authored CREATE reuses its original
choice of calls, even if a change upstream adds or invalidates a uniqueness proof.
Approval and recovery of an interrupted first load use that same choice.
Already-total orders, `RANK` and the
other peer-sensitive functions, and `RANGE` frames stay as written, even when
two functions share a named window. This does not rewrite existing views or
change `AUTO` or `FULL`.

Grouped `MAX_BY` calls can also share a winner. For example, consider
`MAX_BY(old_value, CASE WHEN changed THEN event_date END)` and
`MAX_BY(new_value, CASE WHEN changed THEN event_date END)` in one `GROUP BY`.
When the date alone does not determine the result, STRICT can order both calls by
`STRUCT(event_date, old_value, new_value)` and apply
`FILTER (WHERE changed AND event_date IS NOT NULL)` to each. A tie returns the
two values from **one** qualifying row, not the largest old and new values from
different rows. A group with no qualifying non-null date returns NULL for both.
EXPLAIN reports the shared order in `completed_grouped_orders`; the CREATE
profile records `complete_grouped_order`.

This completion requires direct, exactly orderable rank and value columns, a
common guard and rank, and compatible grouped pickers. Different guards, mixed
`MIN_BY`/`MAX_BY` directions, and lossy ordering types do not use this rule.
They still need an independent determinism proof or are refused. Windowed
`MAX_BY` is not changed by this grouped rule.

Any remaining ambiguity is refused when its partition, grouping and ordering don't
order its input rows totally. `RANK`, `DENSE_RANK`, `PERCENT_RANK`,
`CUME_DIST`, aggregates over a `RANGE` frame or the whole partition, and
sorted lists such as `sort_array(collect_set(...))` or
`array_sort(array_distinct(collect_list(...)))` give tied rows the same
result, so they are always accepted.

An ordering is total when it determines every input column that the result
depends on. For a window, that's the columns of the SELECT that computes it.
For `max_by`, `first` and the other aggregates, it's the columns that their
value reads, and for a limit, the columns it returns. Any of these makes it
total:

| Tiebreak | Example |
| --- | --- |
| `struct(*)`: all of the input's columns | `ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC, struct(*))` |
| The remaining columns, listed | `ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC, status, amount)` |
| A unique key that the engine proves | `ROW_NUMBER() OVER (PARTITION BY region ORDER BY total DESC, day)` over `GROUP BY region, day` |
| `struct` in a `max_by` or `min_by` ranking | `max_by(status, struct(updated_at, *))` |
| The value itself in the ranking | `max_by(a + b, struct(updated_at, a + b))` |
| A sorted list | `sort_array(collect_set(status))` |

The same tiebreaks work in a named window (`WINDOW w AS (...)`), and a struct
in a ranking may nest (`struct(struct(updated_at), *)`); structs compare field
by field. A refresh that follows only the old and new first rows of each
changed partition, as it does for a rank-one lookup behind a semi or anti join,
reads a `struct(...)` sort key as its fields, each ascending with NULLs first,
or descending with NULLs last when the struct sorts descending. It does so
whether Spark keeps the struct in the window or computes it below the window, so
`struct(*)` keeps that path, as listing its columns does.

A window whose SELECT computes other windows must also order their results
where they can differ between tied rows. Aggregates over the whole partition
or a `RANGE` frame, and the `RANK` family, give rows with the same partition
and order values the same value, so `MAX(t) OVER (PARTITION BY id)` beside
`ROW_NUMBER() OVER (PARTITION BY id ORDER BY t DESC, struct(*))` needs nothing
more. This also holds when Spark projects `struct(*)` below a sibling
window and a field appears in the output only through an expression such
as `COALESCE(f.x, c.x)` over a left join. A `ROW_NUMBER`, `LAG` or `LEAD` with another `OVER` clause can number or
offset identical rows either way: compute it in a subquery, then append it to
the outer window's `ORDER BY`.

Beside a partitioned window, a window over all rows (no `PARTITION BY`)
refreshes under `INCREMENTAL STRICT` only in these forms:

- a `ROW_NUMBER()` that the view outputs as is, ordered in either direction,
  with NULLs at either end, by columns that the view also outputs, of type
  `STRING`, `INT`, `BIGINT`, `DATE` or `TIMESTAMP`, such as the surrogate key
  `ROW_NUMBER() OVER (ORDER BY id, struct(*))` over the latest row per `id`.
  Sort keys after a key the engine proves unique (see below) are left out, so
  the appended `struct(*)` costs nothing there. A `struct(...)` sort key that
  isn't redundant sorts as its fields, which must then be such columns too.
  A constant member that a `UNION ALL` adds, such as an `Unknown` row, can
  lead the order and keep rank 1 through a key that is a literal in each
  branch, or that the data branch's filters fold to one later value, as
  `CASE WHEN id = -1 THEN 0 ELSE 1 END` does under `WHERE id > 0`.
- a projected `RANK()` or `DENSE_RANK()` over the repaired partitions.
  The suffix starts at a complete peer group. Its starting rank counts
  preceding rows for `RANK` and distinct preceding sort keys for `DENSE_RANK`.
  The target change feed publishes only the net copies inserted or deleted; unchanged peers emit no images.
- a projected `LAG(value)` or `LEAD(value)` over the repaired partitions,
  when the ordering is proven unique, `value` is retained in the view, and
  the offset is one with a NULL default and `RESPECT NULLS`. The refresh
  includes the adjacent owner whose neighbor may have changed; it does not
  rewrite owners whose results are unchanged.
- `MIN`, `MAX`, `COUNT` or `SUM` of a column, or `AVG` of a `DECIMAL`
  column, over all rows beside one ranking, output as is, when the result
  isn't `FLOAT` or `DOUBLE`.
- a `ROW_NUMBER()` over `DISTINCT` rows that only matches the view's own rows
  in a join and isn't output. A window partitioned by that number may also
  sort by it, for example inside `struct(*)`.

The refresh repairs the changed window partitions first, then renumbers the
surrogate key from the first changed position and relabels the totals. The
rows before that position keep their numbers. CREATE records the unique key it
proves for the refresh, so a view created before this support keeps its
earlier behavior until it is created again.

CREATE, `ALTER ... SET REFRESH POLICY INCREMENTAL STRICT` and `EXPLAIN`
refuse any other one with `OPERATOR_NOT_INCREMENTALIZABLE`, because the
refresh can't renumber it from the view's own rows. A common case is a
surrogate key ordered by columns that aren't unique, followed by
`struct(*)` over columns the view doesn't output: output a key the engine
proves, such as the `GROUP BY` columns of the numbered rows, and order by it
before `struct(*)`. Otherwise split the view: one materialized view computes
the partitioned window, such as the latest row per key, and a second computes
the window over all rows from it.

A refresh that repairs a view by its changed window partitions traces each
change on an input to the partitions it reaches. CREATE and `EXPLAIN` build
that same trace for a change to each input, over the load that refresh runs
(the backing table's load for a view that has one), without reading rows, and
refuse a view whose change the refresh couldn't trace, with
`OPERATOR_NOT_INCREMENTALIZABLE`, the input and the refresh's reason. One
example is a window partitioned by a value from each side of a cross join of
two ranked subqueries. Such a view
would otherwise be created, and its first refresh after that change would
refuse it and leave the view stale. A check that depends on the rows, such as
a tie between shared values, stays with the refresh. `ALTER MATERIALIZED VIEW
... SET REFRESH POLICY INCREMENTAL STRICT` builds the same trace and refuses
such a view with the same reason, and the view keeps its policy.

For a two-input inner or left join that keeps the first row of each exposed
window key, sparse appends can avoid tracing the old inputs. Delta file bounds
must separate the same join value on both inputs, and that column must pass
unchanged through any lower window as a partition column. The refresh ranks
only the new files and checks the **full, null-safe window key** against the
stored keys before appending. This is reported as `scope=disjoint_input_slice`.
Missing file statistics, overlapping keys, skipped change commits, or dense
changes leave the ordinary repair in place.

An uncorrelated scalar subquery, such as the latest date in
`WHERE dt = (SELECT MAX(dt) FROM s)`, reads its whole table, so the trace can't
follow a change to it row by row. Where the refresh would read such a subquery
under a window, CREATE, `EXPLAIN` and `ALTER` refuse the view and name the
spelling the refresh traces: a join to the subquery's one row, such as
`JOIN (SELECT MAX(dt) AS max_dt FROM s) m ON s.dt = m.max_dt`. Enabling
`spark.openivm.refresh.groupedWindowState.enabled` does not bypass this check
unless the view has a grouped-window program. A STRICT refresh
that refuses a change, such as one of a view an earlier release created, writes
nothing and fails with `MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE`, the input, the
reason and `ALTER MATERIALIZED VIEW ... SET REFRESH POLICY AUTO` as the remedy.

The engine proves these keys:

- the `GROUP BY` columns or `DISTINCT` output of a subquery, and fewer of
  them when the rest follow from those through a join to a side unique on
  its join key: `GROUP BY s.build_id, p.definition_id, s.test` over
  `s JOIN p ON s.build_id = p.build_id`, with `p` unique on `build_id`, is
  unique on `(build_id, test)`;
- the keys of a `DISTINCT`'s input;
- the `PARTITION BY` columns of `WHERE rn = 1` over `ROW_NUMBER`;
- the keys of both sides of an inner, cross, left or right join together,
  and one side's keys when the other side has at most one row or is unique
  on the columns that the join compares;
- a `UNION ALL` whose branches are each unique on a key and can't share its
  values: an Unknown member row `SELECT 'Unknown' AS d, ...` beside a branch
  filtered with `WHERE d <> 'Unknown'`, or a column that holds a different
  constant in each branch;
- the element of `EXPLODE(SEQUENCE(lo, hi [, step]))` over at most one row,
  such as a date spine over `MIN` and `MAX` of its source, when the step adds
  whole units of one field (an integer, `INTERVAL 1 DAY`, `INTERVAL 1 MONTH`),
  and the position of `POSEXPLODE`;
- the fewest columns of a `VALUES` list on which no two of its rows are equal,
  such as `(family, variant)` of a list of kinds where each repeats alone,
  and all of its columns when no row repeats;
- a CTE's keys at each of its references, also in a definition too large to
  inline ([#371](https://github.com/openivm/openivm-spark/issues/371));
- the same keys of an upstream materialized view's definition, through any
  chain of views, including one that `EXPLAIN` only registered;
- a unique key that a view declares and the engine verifies (see below).

CREATE records the keys it proves, and the views that read the view take
them from that record for as long as the view, and each view the keys were
proved from, is the one that was created then. The keys of a view created
before this record are proved from its definition again by each statement,
through at most four views.

It claims no key it can't prove. For example, `DATE_FORMAT(d, 'yyyyMMdd')` of
a unique `d` isn't a key, because the session's datetime parser policy can
format two dates alike. Declare such a key instead.

Grouping, joins and sorting compare `FLOAT` and `DOUBLE` values as equal when
they differ only in the sign of zero or a NaN's payload, as a collation other
than the default does for strings that differ. So the engine never leaves out
of a key a function that can tell such values apart: `GROUP BY d,
CAST(d AS STRING)` over a `DOUBLE` `d` can return `0.0` twice, as `'0.0'` and
as `'-0.0'`, so its rows are unique only on both columns, and a
`ROW_NUMBER()` ordered by `d` alone over them is refused with
`NONDETERMINISTIC_WINDOW_ORDER` ([#561](https://github.com/openivm/openivm-spark/issues/561)).
Arithmetic, rounding, numeric casts and comparisons give such values equal
results, so `GROUP BY d, ROUND(d, 2)` stays unique on `d`. The finding names
the order that fixes it, such as `ORDER BY d, s`, or
`ORDER BY d, CAST(d AS STRING)` where the window's own `SELECT` computes the
cast. An aggregate that keeps one row's value is checked the same way:
`max_by(CAST(d AS STRING), d)` is refused with
`NONDETERMINISTIC_AGGREGATE_ORDER` and told to rank by
`struct(d, CAST(d AS STRING))`.

An operator that keeps one of several such values can show which one through
a later expression. `MAX` and `MIN` keep whichever of `0.0` and `-0.0` they
read first, a rank-one window or a `LIMIT` ordered by `struct(*)` keeps either
of two rows that differ only in a zero's sign, and `ROW_NUMBER()` numbers such
rows either way, which matters wherever the numbers are read. The kept value
can feed anything that gives equal values equal results, but
`CAST(MAX(w) AS STRING)`, or `CAST(w AS STRING)` of the row a window kept, is
refused with that operator's code
([#570](https://github.com/openivm/openivm-spark/issues/570)). The finding
suggests adding 0.0 to the value first, which turns `-0.0` into `0.0`:
`CAST(MAX(w) + 0.0 AS STRING)`. A window or a `LIMIT` can also sort by the
expression; a value computed from what several operators kept needs each of
them to. A `GROUP BY` puts out one zero for its keys when it aggregates
something the view reads; a `DISTINCT`, or a `GROUP BY` that only groups,
doesn't count, because Spark drops it over an input that is already distinct.
A window refresh that replays a tie in a lookup shared by several partitions
judges the tied payloads the same way: in a view these checks accept,
tied payloads that differ only in a zero's sign, or between two NaNs, agree,
so the refresh keeps the view incremental
([#589](https://github.com/openivm/openivm-spark/issues/589)).

#### Declared unique keys

When a view's rows are unique on a key the engine can't prove, such as a
dimension that joins a seed table, declare it in its `TBLPROPERTIES`:

```sql
CREATE MATERIALIZED VIEW dim_owner
  TBLPROPERTIES ('openivm.contract.uniqueKey' = '["owner_alias"]')
  REFRESH POLICY INCREMENTAL STRICT AS ...
```

The value is a JSON array of the view's output columns, in the format of
`openivm.contract.notNullColumns`, by the names the definition gives them: a
key such as `'["k-id"]'` on ``k AS `k-id` `` names the column the backing
table stores under a generated name (see **Output names** below). CREATE
checks the key on the rows it loads, and every refresh, under every policy, on
the rows it is about to publish. NULLs compare equal. A refresh that starts
from rows a check last proved unique counts only the keys of the rows it
wrote: an earlier row can repeat a key only with one of those. Those are the
rows of the version of the view's table that the check recorded, or of a later
version that only maintenance such as `OPTIMIZE`, or a `RESTORE` back to those
rows, follows. It reads the rows that hold those keys, which Delta's file
statistics usually narrow to a few files, so its cost follows the change
rather than the view. Text keys compare as bytes, so `CAST(X'80' AS STRING)`
and the U+FFFD it decodes to are different keys. Delta's statistics and Spark's
Parquet filters decode text, so a written key that isn't valid UTF-8 doesn't
narrow the files the check reads, and no text key does while a file's lowest or
highest value of it isn't valid UTF-8.
Any other refresh, such as the first one after CREATE, checks every row with
one aggregate, as does one that rewrote more than a quarter of the table. The
refresh profile records which it ran as the step `unique_key_check`, with
`scope=written` or `scope=full`. When rows repeat the key, the statement fails
with `MATERIALIZED_VIEW_UNIQUE_KEY_VIOLATED`, names the repeated value, and
publishes nothing: CREATE creates nothing, and a refresh takes its own commits
back out with a `RESTORE` of the version it started from. Those commits leave
the view's rows as they were, so the views that read it keep refreshing
against its published rows. Each later refresh fails the same way until no
rows repeat the key. A refresh that stops before its `RESTORE` leaves rows no
check proved: the views that read the view then fail with
`MATERIALIZED_VIEW_UPSTREAM_REFRESH_REFUSED`, which names the refusal, and the
view's next refresh restores its published rows instead of publishing them.

Because the key always holds, `INCREMENTAL STRICT` relies on it as on a key it
proves: the views that read the view are unique where they join it on the
key, and the view's own surrogate key `ROW_NUMBER() OVER (ORDER BY <key>,
struct(*))` renumbers by it. `EXPLAIN` takes the property and counts the key as
CREATE would.

If a recorded upstream key is insufficient to prove a window's order, the
statement checks the upstream definitions once without using recorded keys.
It does not rewrite any upstream registration. An absent key still cannot
justify an ambiguous order. If a registration read fails but the written
order is already sufficient, CREATE proceeds without recording a key proof.
If a window needs that proof, the statement retries with fresh registration
state. A repeated read failure reports `UPSTREAM_KEY_STATE_UNAVAILABLE` with
the underlying error, not advice to add a SQL tie-breaker.

To declare a key on an existing view, restate it with the property. A CREATE
OR REPLACE, or a CREATE IF NOT EXISTS, with the same definition checks the
view's current rows and records the key without rebuilding the view, also
when other views read it. A CREATE OR REPLACE whose policy switch rebuilds the
view, such as one to or from `FULL`, checks the rows it rebuilds instead. Rows
that repeat the key fail the statement, which declares nothing. Neither
statement can change or remove a declared key that
something relies on: views that read the view, or the view's own surrogate
key, whose unique start CREATE proved by the key. It fails with
`MATERIALIZED_VIEW_UNIQUE_KEY_RELIED_ON` before it changes anything; keep the
key, or drop the view and create it again. Otherwise either statement without
the property removes the key in place, so a run that stops declaring it
retires it. `SHOW TBLPROPERTIES` lists a key declared this way when the view
reads a separate backing table; a view that is its own Delta table records it
only in OpenIVM's catalog, which would otherwise need a commit to the view's
table.

An engine without declared keys stores the property as written, without
checking it. No view relies on a key stored that way: restating the view with
the same key checks its rows and declares it, as above.

The older `spark.openivm.unique_key` and `spark.openivm.pk` table properties
are unverified join hints for the compiler, and `INCREMENTAL STRICT` doesn't
rely on them ([#354](https://github.com/openivm/openivm-spark/issues/354)).

`max_by` and `min_by` skip rows whose ranking is NULL, but a `struct` ranking is
never NULL. With `max_by(status, struct(updated_at, *))`, a group whose
`updated_at` values are all NULL returns one of its rows' `status` instead of
NULL, and `min_by` picks a row whose `updated_at` is NULL first. When the
ranking can be NULL, the suggested fix keeps those rows out with
`FILTER (WHERE updated_at IS NOT NULL)`. A ranking that is NULL outside one
branch, such as `CASE WHEN active THEN struct(updated_at, status) END`, ranks
rows by that branch.

Use the same tie-break order for sibling winners. With tied inputs `(a,b) =
(1,9), (9,1)`, ranking each `max_by` by its own return column can produce
`(9,9)`, which neither row contains. For a shared `updated_at` ranking, use
`struct(updated_at, a, b)` for both calls and keep each call's NULL guard and filter.

`struct(*)` names the columns of the query's `FROM` clause. Spark rejects it
in a query's own `ORDER BY` (list the columns instead) and, outside an
aggregate function, in a `GROUP BY` query, so the engine suggests it only
where it is valid. For a top-level `MAP` with exactly comparable, sortable keys
and values, completion orders its entries both sorted and in their original
sequence; NULL and empty maps remain distinct. If an input has no proven
sortable representation, select only the columns the view needs before the
window or provide a unique key.

Rows can also tie because a view the query joins matches a row more than once.
When the columns that would break the tie reach the output only through an
expression, such as a dimension's surrogate key in `COALESCE(d.key, -1)`, and
keys on the joined views would make the order total, the fix names each of
those materialized views with the key to declare on the columns it's joined
on, for example `'openivm.contract.uniqueKey'='["region","name"]'`.

Each refusal reports one `CODE: message` line per reason, with the shortest
fix spelled out:

```text
MATERIALIZED_VIEW_NOT_INCREMENTALIZABLE: `latest_orders` cannot use INCREMENTAL STRICT: NONDETERMINISTIC_WINDOW_ORDER
- NONDETERMINISTIC_WINDOW_ORDER: row_number() OVER (PARTITION BY id ORDER BY updated_at DESC) orders rows that tie on (id, updated_at) either way, so the same input can produce different rows. Append struct(*) to its ORDER BY: ORDER BY updated_at DESC, struct(*).
```

| Code | Reason |
| --- | --- |
| `NONDETERMINISTIC_WINDOW_ORDER` | A window's result depends on how tied rows are ordered. |
| `NONDETERMINISTIC_AGGREGATE_ORDER` | An aggregate keeps an arbitrary row's value or lists values in read order. |
| `NONDETERMINISTIC_LIMIT_ORDER` | A `LIMIT`, `OFFSET` or `tail` can cut within ties. |
| `NONDETERMINISTIC_EXPRESSION` | A random function, or a clock that the engine can't bind. |
| `NONDETERMINISTIC_SAMPLE` | `TABLESAMPLE` reads a different sample each time. |
| `OPERATOR_NOT_INCREMENTALIZABLE` | The definition compiles only to a full recompute, for example a datetime function such as `to_timestamp_ntz` that reads its format from each row into a `TIMESTAMP_NTZ` ([#361](https://github.com/openivm/openivm-spark/issues/361)), reads a source column whose type the incremental compiler can't register, such as a `VARIANT` or a `TIMESTAMP_NTZ` ([#568](https://github.com/openivm/openivm-spark/issues/568)), has a window over all rows that the refresh can't repair beside a partitioned window, or has a window whose changed partitions the refresh can't trace from a change to an input. The message names the operator or column, and its rewrite. A column of such a type that the definition leaves out doesn't stop it. |
| `INPUT_NOT_IN_DELTA` | A source isn't a Delta table, so its changes can't be read. `INCREMENTAL` also refuses it. |

`spark.openivm.create.allowNonDeterministic` doesn't apply to
`INCREMENTAL STRICT`. `AUTO` and `INCREMENTAL` keep accepting tie-dependent
definitions. CREATE records whether a definition is tie-dependent, and the
[refresh evidence](GUARDED_REFRESH.md) reports it as `tie_dependent`. REFRESH
doesn't recheck a view's definition, so existing `INCREMENTAL STRICT` views
keep refreshing.

### Bounded unordered LIMIT under INCREMENTAL STRICT

Set `spark.openivm.anyRowsLimit.enabled=true` in the Spark session that creates
the view (for example, as a Spark configuration entry in a development
profile). Without this opt-in the usual strict ordering check applies. A view
created with it keeps its semantics when refreshed from another session.

```sql
SET spark.openivm.anyRowsLimit.enabled=true;
CREATE MATERIALIZED VIEW preview REFRESH POLICY INCREMENTAL STRICT AS
  SELECT id, amount FROM delta.`/data/orders` WHERE amount > 0 LIMIT 100;
```

The backing table holds **any 100 qualifying occurrences**, or all of them if
there are fewer than 100. It does not store the unlimited query result. This
is not random sampling and promises no particular order. A delete can create
a vacancy; refresh fills it against the same pinned input version, accounting
for duplicate projected values. A full sample consumes a pure append without
reading its data rows. An input with `skipChangeCommits` represents accepted
history, not necessarily the physical rows at its current version. A recompute
may pick different rows; a dependent view sees the actual published rows.

The bounded path accepts a literal nonnegative top-level limit over one Delta
input, row-local deterministic projections and filters, and supported scalar
output columns. It does not opt nested limits, `OFFSET`, windows, or an ordered
cutoff tie out of their strict checks. `EXPLAIN CREATE` reports `any_rows_limit`
with runtime counters set to null. Refresh evidence reports `held_rows`, the
deficit before refill, and `refill_rows_read` (rows emitted by the source file
scan before the remaining query predicates; null if unavailable, not zero).

### EXPLAIN CREATE MATERIALIZED VIEW

`EXPLAIN` takes the same table clauses, `REFRESH POLICY` clause and
relation-local `WITH (...)` options as CREATE. It reports whether the view can
be refreshed incrementally under that policy, with the reasons that CREATE
gives. Without a clause, it checks the policy CREATE would get: the session's
`spark.openivm.create.defaultRefreshPolicy`, `AUTO` when unset.

```sql
EXPLAIN CREATE MATERIALIZED VIEW latest_orders REFRESH POLICY INCREMENTAL STRICT AS
WITH ranked AS (
  SELECT *, ROW_NUMBER() OVER (PARTITION BY id ORDER BY updated_at DESC) AS rn FROM orders)
SELECT id, status, updated_at FROM ranked WHERE rn = 1;
```

It returns one row with two columns. `plan` uses Databricks' format, one
line per reason:

```text
== Incremental Update Eligibility ==
The Materialized View cannot be incrementally refreshed.

== Detailed Incrementalization Info ==
- NONDETERMINISTIC_WINDOW_ORDER: row_number() OVER (PARTITION BY id ORDER BY updated_at DESC) orders rows ...
```

`explain` is a JSON object. Besides the classification (`refresh_type`,
`refresh_type_name`, `reason`, `source_tables` and the other existing
fields), it has these:

| Field | Meaning |
| --- | --- |
| `policy` | The policy that was checked. |
| `eligible` | Whether the view can be refreshed incrementally under `policy`. When it is `false`, CREATE fails under `INCREMENTAL` and `INCREMENTAL STRICT`, and `AUTO` recomputes the view in full. |
| `tie_dependent` | Whether the result depends on how tied rows are ordered. |
| `blockers` | `{code, message}` reasons that prevent incremental refresh under `policy`. |
| `warnings` | `{code, message}` reasons that only `INCREMENTAL STRICT` refuses. |

A definition that doesn't compile reports `OPERATOR_NOT_INCREMENTALIZABLE`
with reason `compile_failed` instead of failing the statement.

`CREATE` distinguishes unsupported SQL from compiler helper failures. If the
helper times out, exits unsuccessfully or leaves its output streams open,
OpenIVM retries compilation twice, after 250 ms and 500 ms. If the failure
persists, `CREATE` raises `OPENIVM_COMPILER_TRANSIENT` without registering
the view or recording a full-refresh fallback. Retry the same statement under
the original refresh policy.

`EXPLAIN` writes no data, IVM state, catalog object, or file. Set
`spark.openivm.explain.standIns=true` so that a later `EXPLAIN` can read a
view that was only explained. It registers an in-memory schema-only relation
visible only to dry-run analysis. The stand-in never replaces or shadows a
table that already has the name. A CREATE of the view forgets its stand-in.

### Validation-only CREATE

For a dbt DAG, use a dedicated SparkSession with no registered materialized
views, set `spark.openivm.validateOnly=true`, and append `VALIDATE ONLY` to each
model's `CREATE MATERIALIZED VIEW` statement, running them in dependency order.
For example: `CREATE MATERIALIZED VIEW sales_by_region VALIDATE ONLY AS
SELECT region, SUM(amount) AS total FROM sales GROUP BY region`. OpenIVM runs
the same definition preflight used by `EXPLAIN`; each result row includes the
`explain` JSON, `plan`, and a `validation_status` of
`validated only: no table created`. A WARN log is emitted for every validated
statement. The JSON reports `eligible`, the selected `refresh_type_name`, and
`blockers` with each refusal code and message. Strict determinism, source
binding, and change-feed checks are included; downstream definitions resolve
upstream schemas through in-memory stand-ins. No target data, catalog entry,
IVM state, insight event, or file is created. This validates definitions only;
it does not guarantee that an initial load will succeed on real data. The
session conf alone does not turn ordinary CREATE into validation: an unmarked
CREATE while it is enabled fails explicitly, preventing concurrent work from
being silently swallowed. With the conf unset or false, ordinary CREATE
behavior is unchanged.

### Checking definitions offline

A CI job can check every definition without data. Start a local Spark of the
target's Spark line with the Delta and OpenIVM extensions and the OpenIVM
assembly JAR. Use the production session settings, for example
`spark.openivm.enabled=true`, `spark.openivm.changeFeed.mode=cdf` and
`spark.databricks.delta.properties.defaults.enableChangeDataFeed=true`, and
set `spark.openivm.explain.standIns=true`. Then:

1. Create every raw input as an empty Delta table with its production name
   and schema.
2. Run `EXPLAIN CREATE MATERIALIZED VIEW ...` for each view in dependency
   order, with the policy clause and `WITH (...)` options it is created with.
   Create each streaming table that a view reads, or an empty Delta table
   with its schema, before that view.
3. Fail the build on any row whose `explain` JSON has `"eligible": false`,
   and print its `plan` column.

`EXPLAIN` checks the definition the way CREATE does. CREATE also checks the
live tables, for example that each source records a change feed in CDF mode,
so an accepted definition can still fail CREATE in a misconfigured
workspace.

### Relation-local Delta inputs

Attach options to a raw Delta table or stored view **before** its alias:

```sql
CREATE MATERIALIZED VIEW sales_by_region REFRESH POLICY INCREMENTAL STRICT AS
SELECT s.region_id, r.label, SUM(s.amount) AS total
FROM sales WITH ('changeFeedMode'='log', 'skipChangeCommits'='true') AS s
LEFT JOIN regions WITH ('changeFeedMode'='cdf', 'skipChangeCommits'='false') AS r
  ON s.region_id = r.id
GROUP BY s.region_id, r.label;
```

`log` reads affected Delta files, including deletion vectors. `cdf` requires
an enabled change feed and reads bounded ranges. Delta's standard CDF text
decoding can replace malformed UTF-8. Supported non-skipping projections,
DISTINCT and grouping keys preserve text in Catalyst until their expressions
have been evaluated, including map/array elements, struct fields, substring,
JSON functions, concatenation, CASE and BINARY-to-STRING casts. Supported
UNION arms use the same exact-text path even when they share one source.
The existing deterministic-expression, result-type and historical-state
proofs still apply; unsupported shapes keep their existing refusal or
recovery decisions rather than bypassing those proofs. Change images and
their intercept cascades retain the original bytes. CDF appends and history
replay read text byte for byte, including for existing retained copies.
Already stored rows are not re-decoded. New retained CDF copies containing
text record a byte-exact scan proof that older engines refuse to open.

When replay needs older Delta file metadata, changed paths travel as a
distributed key set rather than as literals in Spark's filter. The replay
still uses the file metadata from the recorded source version.

Changing the clustering keys of an already clustered input or backing table
does not interrupt incremental refresh when the Delta commit only records the
new keys. This does not cover a commit that also upgrades the Delta protocol.

For a deterministic projection over one non-skipping, unmanaged Delta input,
refresh can replace the view in one commit when changed-file actions retire
all of the previous snapshot or at least 90% by file bytes. It evaluates the
projection at the pinned new version without netting change images. The
`delta_input_projection_overwrite` step records this path under
`INCREMENTAL STRICT`; a recognized source reset keeps `whole_source_overwrite`.
DELETE-and-append reloads still go through the no-op check when enabled.
Downstream Delta CDF can contain a delete and insert for rows that did not
change. Skipping inputs keep their existing accepted-row semantics.

Single-source CDF windows partitioned by `STRING` also use the original
bytes to identify changed partitions. Clocked event windows and ranked
lookups with a projected timestamp use both raw images of non-skipping
CDF inputs, even with a `log` lookup. A malformed key and the valid text
containing its replacement characters select different partitions.
A clocked subscription publishes those bytes to intercept consumers too.

Neither mode adds feed columns to the query. When cancelling copied rows in
a file rewrite, both modes preserve floating-point signs (including `-0.0`)
before evaluating the view.
The default `skipChangeCommits=false` applies signed corrections.
With `true`, an ordinary update, delete or mutating MERGE contributes **no**
rows, including inserts in the same commit. Appended business events (even
ones called deletes) and proven insert-only MERGEs still count. Maintenance
with `dataChange=false` contributes no signed rows.

For a projection such as `SELECT id, event_date ... WHERE event_date >=
date_sub(current_date(), 90)` over one skipping input, a forward day change can
expire rows from the committed view instead of reading the source history to
find them. The `calendar_projection_expiry` step filters accepted appends at
the new date and subtracts every expired copy. It requires the unchanged DATE
column in the output (possibly renamed) and a lower bound that did not decrease. A backward clock
or an unproven predicate keeps its existing boundary read. Preparing the
accepted input for a skipped change commit can still require file reads.

A single-source, append-only rank-1 view with a rising DATE floor can also
maintain winners from the target and the new rows when every previous winner
survives. Expired losing rows cannot affect the result. If any stored winner
expires, the original key-repair path still considers older runners-up. This
optimization does not surrender input history or change skip policies.

For exact inputs, including managed lookups, refresh can read the before
image from newer files only when the Delta log proves every intervening
commit preserved the snapshot and the comparison is independent of scan
order. This includes ordinary integral `SUM` in non-ANSI mode and checked
sums of nonnegative lengths. The proof stops at the first row change.

Ranked lookups, `FIRST`, floating-point sums and `DISTINCT` on collated
strings can change after a file rewrite. If `OPTIMIZE` retires files in
that proven prefix, a clocked lookup compares the pinned query result
with the committed MV, not a reordered copy of the old lookup. This can
scan the whole result. Refresh replaces only changed keys when it can
compare rows exactly, and covers all old and new keys otherwise. A
projected clock still advances on unchanged rows. `VACUUM` of those
retired files does not prevent a later correction. The original interval
and signed feed stay intact. Missing required data, change files or
deletion vectors still stop refresh before staging when they cannot be
proved redundant; pruned files are not required.

If a required change-history file has expired, including a commit that
Delta's log cleanup removed once it was older than the input's
`delta.logRetentionDuration` (30 days by default) and the view had not read
it, `AUTO` and `INCREMENTAL STRICT` may rebaseline from the captured source snapshots only for
tracked, unmanaged inputs with no range state, winner or
exact-input proof, or unverified pending
write. A skipping input qualifies when it reads its snapshot, its compensation
is intact and the files of every change commit it skipped since its cut remain:
its compensation then carries forward, so it keeps exactly the rows it accepted.
An interrupted clocked lookup can be superseded only if the target
is still at the committed version, the intent matches that table, input
vector and clock, and the transaction has not been applied. A different
or unverifiable intent prevents recovery. OpenIVM verifies every file and
deletion vector in the snapshots before allowing the full recompute.
It records the captured versions as a
new baseline; it does not claim the missing signed interval was consumed,
and the next new change remains incremental. Ineligible recovery
cases or unreadable captured snapshots fail with an actionable view, input
and version-range error without advancing target rows or source cursors.
For an exact subscription, `OPENIVM_INPUT_REBASELINE_REQUIRED` (SQLSTATE
`55000`) names `ALTER MATERIALIZED VIEW ... RESUME INPUTS FROM CURRENT SNAPSHOT`.
This rebuilds once from current snapshots without changing the refresh policy.

For a `cdf` input, an accepted interval older than the input's
`delta.deletedFileRetentionDuration` stays incremental if its required
changes can be staged. Skipped commits are not read. If `VACUUM` races
that read, the refresh refuses before it prepares a write. An `AUTO` retry
can use the snapshot recovery above when the input is eligible. The `log`
and byte-exact text decoders are unchanged.

A clocked lookup may need an older snapshot even if its first unread
change is recent. For both `cdf` and `log`, OpenIVM binds the old image
to the recorded Delta version and verifies the required rows before
preparing a target write. A quiet week alone does not require a rebuild.

If a preview build recorded `cdf_text_decoder` on a projection, recreate
that view before refreshing. Standard CDF retractions may not match rows
written by that build. Before applying byte-exact changes to an unverified
unmarked cut past the initial snapshot, refresh checks the stored rows
against the defining query at the recorded source version, including
duplicates. For a clocked window this check uses the recorded instant and
all input versions, including retained rows rather than the live tables.
A pending write must match its own prepared cut and clock. If the check
fails, refresh refuses to advance the cut.

Options belong to this definition, not to the table, session or downstream
consumers. Every occurrence of a given input must agree. An annotation on a
stored view applies to its physical inputs. For a CTE, annotate the table
inside its definition, not the CTE reference. If any input is annotated,
all inputs must be live: `VERSION AS OF` and `TIMESTAMP AS OF` are rejected
even inside a stored view or on an unannotated branch. Never annotate managed
MVs, streaming tables or their aliases: these remain exact. See also
[streaming input options](STREAMING_TABLES.md).

#### Inputs without annotations

**The contract of `spark.openivm.deltaInputs.skipChangeCommits.databases`:** a
new view reads every unmanaged Delta input in a listed database as an
append-only log. Appends and proven insert-only MERGEs reach the view. A scoped
or dynamic partition overwrite that only adds plain files (no data removals,
change files or deletion vectors) is also an append. If it replaces an existing
partition, the entire commit is skipped, even rows in new partitions. A commit
that updates, deletes or merges rows is ignored entirely, including any rows it
also inserts, even when it empties the table. Only a single-commit overwrite or
replacement of the whole table restarts the input exactly. Every other input,
including every input in the view's own database, is read exactly. Set
`openivm.skipChangeCommits='false'` on a table to keep every view reading it
exactly. The list is empty by default.

The setting is a comma-separated list of databases, resolved by the session
catalog as `DESCRIBE SCHEMA` resolves them: `dbo` is the `dbo` schema of the
current lakehouse, and `other.dbo` the `dbo` schema of lakehouse `other`. A
Delta input, including each table under a stored view, matches when its
database or its folder has a listed location. CREATE refuses a list that names
the view's own database, whose tables a project writes and reads exactly, or an
entry the catalog cannot resolve for any reason other than that it does not
exist. A listed database that does not exist, as when one environment lacks a
database another has, holds no input: CREATE leaves it out, and EXPLAIN
CREATE's `delta_inputs` and the refresh evidence CREATE records name it in
`unresolved_listed_databases`, as the statement that decided the view's options
resolved the list. A read of a table in that database fails as Spark reports
any missing table. A lakehouse catalog can also miss a schema that exists for a
moment. So when an input could lie in a listed database the catalog reports
missing, CREATE, and OR REPLACE with another definition, looks that database up
again for about 1.3 seconds. A lakehouse catalog names each input's lakehouse
and schema, and the input could lie there when the listed name spells them;
elsewhere, when the input's database or the folder that holds its table carries
the listed name. If the database is still missing, the statement fails with
`ListedDatabaseUnresolvedException` before it records anything, rather than read
the input exactly. An unsupported definition cannot bypass that check. Run it
again, or remove the database from the list in an
environment that lacks it. Such a statement likewise reads its definition again
when the catalog misses one of its inputs, and fails if the input is still
missing. A view that IF NOT EXISTS finds, or that OR REPLACE restates with the
same definition, keeps the options it recorded and never fails for a listed
database the catalog misses. The setting
is read for each statement, so each notebook can carry its own list in `SET` or
its session configuration.
Streaming tables never read the list or the table property; their readers keep
their own options.

An input the definition does not annotate reads its change data feed when
`delta.enableChangeDataFeed` is `true`, and its Delta log otherwise. A
definition with no annotations keeps the session's usual path unless CREATE,
under any policy except `FULL`, declares the options itself. It does so for
every unmanaged input when one of them skips change commits, in CDF mode when
one has no change feed, which only its log can serve, and in intercept mode
when one is read by path (see below). An input skips
change commits when its table property `openivm.skipChangeCommits` is `'true'`,
or when it has no such property and its database is listed; otherwise it is
exact.

A definition can also pin an input exact with `WITH ('skipChangeCommits'='false')`
alone, without `changeFeedMode`. The view then reads the input's change data
feed when it is enabled, and its log otherwise. When every option a definition
writes is such a pin and relation-local inputs cannot serve the definition,
CREATE keeps the usual path, as for a definition without options, provided the
usual path reads each pinned input exactly and no other input must skip changes: in CDF mode through its change data
feed, and otherwise, read by name, through the writes it intercepts. The usual
path skips no change commits, so every input of such a view is read exactly, and
EXPLAIN CREATE reports each one as `session`. Any other written option refuses a
definition that relation-local inputs cannot serve. Refresh evidence counts the
commits each skipping input ignored (see [Guarded refresh](GUARDED_REFRESH.md)).

CREATE records the options it chose, exactly as written ones. Changing the
setting or a table property later never changes an existing view: `CREATE ...
IF NOT EXISTS` and `CREATE OR REPLACE` with the same definition keep the
options that the view recorded. `CREATE OR REPLACE` with another definition
takes the current defaults, as a new view does; when they declare options it
refuses like written options do, so DROP and CREATE the view. If a source must skip changes but its definition cannot be maintained over accepted
inputs, CREATE refuses with `OPENIVM_SKIP_PLAN_REQUIRED`, naming the affected
inputs. For an oversized clock lookup, the refusal includes `CLOCK_WINDOW_LOOKUP_TOO_LARGE`,
its size, the limit and the per-view setting. `EXPLAIN CREATE` reports the same
blocker and `clock_window.lookups[].not_maintained_because` under the actual
skip policy. It never substitutes the physical change feed. A registered skipping
view whose signed plan can no longer be constructed also refuses; this does
not retrofit skip policies onto registrations created by older versions.

In CDF mode the usual path reads an unmanaged Delta input without a change
feed from its Delta log as well, exactly and including deletion vectors, under
any policy. CREATE, and `ALTER ... SET REFRESH POLICY` from `FULL`, record it
on the view, and EXPLAIN CREATE and refresh evidence list it in `log_inputs`
with mode `log` and reason `cdf_unavailable`. Every later read of that table
by that view reads its log, even after its change feed is turned on, and so does
the check a `CREATE IF NOT EXISTS` or `CREATE OR REPLACE` that restates the view
makes for change rows it lost, also as an application's first statement on the
view: a seed reloaded in place since is no reason to rebuild it. Another view
that reads the same table keeps its own change-feed contract. An interval that
overwrites or replaces the whole table reads as the exact difference of the two
snapshots. Such an input still needs a change feed when its columns include a
`MAP` or a `VARIANT`, whose rows Spark cannot compare as bags, and CREATE
refuses it.

`EXPLAIN CREATE MATERIALIZED VIEW` reports these choices in `delta_inputs`,
under the policy its CREATE would get:
`relation_local` says whether CREATE declares options, and each entry of
`inputs` gives an input's `change_feed_mode`, `skip_change_commits` and the
`options` that chose them: `sql` (written in the definition),
`table_property`, `listed_database`, `default`, `managed`, or `session` for an
input read the usual way.

#### Views over append-only inputs

When every input of a view skips change commits, a refresh whose inputs only
appended rows takes the view's new rows from its stored rows and the appended
rows alone. It reads none of the inputs' history, so its cost follows the
appended rows and the keys they reach rather than the days since `CREATE`
(#522). This covers these views over projections, filters and `UNION ALL` of
those inputs:

- The first row of each partition of `ROW_NUMBER() OVER (PARTITION BY ...
  ORDER BY ...)`, kept by `= 1` or `<= 1`, such as the latest row per key or
  one row per content hash. Each partition key must be an output column, and
  each ordering term an output column or a `struct(...)` of them, such as
  `struct(*)` over columns the view outputs.
- A `GROUP BY` that outputs its grouping keys and `COUNT`, `COUNT_IF`, `SUM`
  of integers, `MIN`, `MAX`, `BOOL_OR` or `BOOL_AND` as is, or no aggregate,
  without `HAVING`.
- Aggregates over one key that the view's rows don't hold, such as `MAX_BY`
  or `MIN_BY` of each key, alone or joined on that key with `LEFT JOIN` or
  `JOIN`, like the latest attributes of each machine from separately filtered
  rows. This is on by default; set `spark.openivm.refresh.appendState.summaries.enabled`
  to `false` to opt out. Each aggregate takes the aggregates above, `MAX_BY`
  or `MIN_BY` over projections and filters of one input, and is kept as state
  next to the view, as [clock windows](#clock-windows-clock_window_recompute)
  keep the whole reads they aggregate (`maintained_reads` in refresh evidence).
  The first refresh builds that state from the inputs' whole accepted history.
  Later refreshes add the appended rows to it and replace the rows of the keys
  they reach, recomputed from it. Large summaries automatically write only the
  groups their appends reach, with bounded whole-summary compaction (#529);
  small summaries are written whole. Admission uses the readable whole base's
  Delta checksum (or its original write's `numOutputBytes`): its bytes must exceed
  both `spark.sql.files.maxPartitionBytes`
  and `spark.sql.files.openCostInBytes` (128 MiB with Spark's defaults).
  No eager row count or file scan is added for admission; unavailable byte metadata
  keeps whole-summary writes. The existing
  `spark.openivm.refresh.maintainedDeltas.enabled` setting explicitly forces
  this feature on or off, with session configuration taking precedence over
  SparkConf. The usual maintenance
  reads no history for a key whose appended rows
  win over its stored winner, so the state pays off only where appended rows
  often don't.

For summarized repairs, partition columns derived solely from the leftmost
aggregate can bound the target scan to the reached keys' old and new locations.
The old locations come from summary state at the view's accepted input cut,
never a newer generation left by an interrupted refresh. Missing state,
partition expressions that also depend on a joined summary, or bounds above
1,024 locations or 128 KiB per cut retain the unbounded incremental repair.
A changed winner's new date or region alone never bounds removal of its old row.

The view must not read the clock, and CREATE must have found it tie-free, as
`INCREMENTAL STRICT` requires (`tie_dependent` is `false` in refresh evidence).
Its keys must have an exact type: not `FLOAT` or `DOUBLE`, a collated string
or a nested type. For the first two kinds, one `MERGE` inserts each new key,
replaces a stored winner that an appended row ranks before, and adds the
appended counts, sums and extremes to a stored group. A key whose row the
appends don't change keeps it. When a key is `sha2(to_json(struct(...)), 256)`
and the view also outputs an integer field of that struct as is, such as the
event time, the `MERGE` reads only files whose statistics can hold the appended
rows' values of that column (#804). With deletion vectors, which views use by
default, it also keeps its file, so the view's change feed holds only rows that
changed. For a target of at most 16 MiB, a merge with a proven update uses
copy-on-write unless the session explicitly configures Delta's merge vectors. This avoids
accumulating masked rows that later merges must scan. Copy-on-write rewrites
touched files and also remains the fallback for an all-`NULL` appended key.
Small targets also use this policy for maintained summaries: the keyed
replacement already deletes each matched row and inserts its recomputed state.

A reset, a whole-table replacement and every rebuild recompute the view as
before. Any other view or refresh keeps its usual maintenance, which reads the
inputs' accepted rows. Refresh evidence records `append_state`: `applied`, with
the `shape` (`ranked`, `grouped` or `summarized`) and its `keys`, or the
`reason` the refresh kept its usual maintenance. `order_not_reconstructible`
means the comparison cannot be rebuilt from stored columns. For example,
`struct(*)` may compare an input column omitted from the winner's output.
Dropping that field can reverse a tie, so the refresh retains the original
ordering and reads accepted history instead. `summaries_disabled` means a
per-key aggregate or join qualifies for summaries but the setting above is off. Set
`spark.openivm.refresh.appendState.enabled` to `false` to keep it for every
view.

`spark.openivm.refresh.appendState.historyInView.enabled` (default `false`)
lets a ranked or grouped view keep skipped history only in its own rows.
The first eligible append records `history_in_view.since` per snapshot input.
On a later skip or when carrying compensation, the cut switches that input to
`accepted_source: view_rows` instead of retaining compensation. This does not
apply to maintained summaries. Disabling the setting cannot restore history.
An input overwrite starts a new baseline; rebuilding while another input
still needs the view's rows, resuming inputs, or falling back to a history
scan fails with `[OPENIVM_HISTORY_IN_VIEW]`. If accepted appends are lost,
`DROP` and `CREATE` restart from current snapshots **without purged rows**.

#### Inputs read by path

A definition can read a Delta table by its folder, as
``DELTA.`abfss://<workspace>@<host>/<lakehouse>/Tables/accounts` ``, wherever it
can read a catalog table. Such an input is maintained as a catalog table at
that location would be: it takes the same change-feed choice and relation-local
options, the same defaults (a listed database matches its folder), the same
identity checks by Delta table id and location, and the same EXPLAIN, refresh
evidence and `VERIFY MATERIALIZED VIEW` reports. Every spelling of one folder,
such as `file:/data/accounts` and `/data/accounts`, is one input.

OpenIVM names such an input `openivm_path.p_<location>`, the normalized
location in lower-case base32, and `delta_inputs` in `EXPLAIN CREATE` also
gives its `location`. Errors name it as ``delta.`<location>` ``. The
`openivm_path` namespace is reserved.

DML interception captures the statements a session runs on catalog tables,
never the writes to a folder. In intercept mode, CREATE therefore reads every
input of a definition that reads a path from its Delta log, declaring
relation-local options as above. A definition those options cannot serve, and
`ALTER ... SET REFRESH POLICY` from `FULL` on a view that reads a path, fail
with an error that names the input; declare `REFRESH POLICY FULL` for such a
view.

A skipping input keeps no copy of its rows in the view's state. CREATE records
only the version it read, and each refresh reads the input's snapshot at its
cut, corrected by the net of the change commits the input skipped since its
last reset: the rows those commits removed, which the view still sees, and the
rows they wrote, which it never sees. That net, the input's `compensation`, is
stored in immutable Delta generations under the work root (`_ivm/skipped_changes`), outside
the synchronized state root, named by the view's recorded cut; there is none
until a skipped commit changes rows. For a CDF input with no intervening
metadata changes, a skipped commit with explicit change images can contribute
just its preimages/deletes and postimages/inserts. Unchanged rows copied by an
UPDATE cancel in the net. This shortcut still checks the original data and
deletion-vector files; absent explicit images use the file difference instead.
Log-mode inputs continue to use that difference. For matching scalar projections,
one signed grouping computes both directions, reading each removed and added
file image once. A sparse update that rewrites an entire file still has to read
both images: the Delta log does not say which copied rows differ. Complex
projections retain the exact two-direction comparison. Refresh each view within its inputs'
`delta.deletedFileRetentionDuration` after a change commit, a compaction or a
`VACUUM`, as exact inputs already require. Otherwise it refuses with
`[OPENIVM_INPUT_REBASELINE_REQUIRED]` before anything advances, naming
`ALTER MATERIALIZED VIEW ... RESUME INPUTS FROM CURRENT SNAPSHOT`. `EXPLAIN
CREATE` reports such an input as `accepted_source: snapshot_feed` when the view
maintains it from its appends, or `snapshot` when the view recomputes from it
at each refresh. An engine without snapshot feeds reads `snapshot_feed` as a
retained copy it lacks and refuses before anything advances, so downgrading
past this change fails closed rather than dropping appends. Its cut entry
records the `compensation` it reads with its rows and bytes, and the cut's
`skipped_compensation`, which refresh evidence repeats, counts the view's
generations on disk and their bytes.

A static projection or monotone calendar `UNION ALL` can instead keep its
accepted output in the target. Before first publication CREATE records each
input's projection seed. A static view can keep its full projected bag and
readable accepted appends without a partition domain, including NULL partition
values. Reconstructing unread appends or moving calendar boundaries additionally
requires a conservative per-input partition-day proof for a single unmapped STRING
partition in `yyyyMMdd` format. Every skipped change adds all its removed and
added partition days, including mixed insert/update commits whose data files
later disappear. The proof is cumulative, not merely the last refresh's skip
count. Missing proof in an older cut does not authorize this recovery.

If accepted append files were compacted and vacuumed, refresh reconstructs
only their visible days from the **pinned** current snapshots, subtracting the
previous output for those same days. Every contributing input must prove that
none of those days ever had a skipped correction since CREATE. Newly entering
calendar days require the same proof. Readable appends outside repaired days
and all still-visible accepted target rows retain their multiplicities; expired
output is subtracted directly. Recovery reports
`retained_projection_day_recovery`; later ordinary appends stay incremental.
It never uses value equality to guess missing input identities or opts into
discarding skipped history. Overlapping corrections, unproved partition
domains, unsupported joins/raw-history consumers, unavailable required
retained copies and accepted future rows outside the exposed window refuse
before publishing rows or source cursors. Existing retained-copy readers keep
their original recovery path. Proofs and snapshot metadata scans are bounded;
exceeding those bounds refuses rather than approximating the accepted bag.

When skipped UPDATEs add negative rows, the engine nets only generations that
could contain equal rows. A generation can prove disjointness with the minimum
and maximum of its first projected integral column if no row is NULL there.
Absent or incompatible ranges fall back to exact multiset comparison. Older
engines that allow only positive rows in layered compensation refuse a mixed-sign
cut rather than replaying it incorrectly.

Compensation generation caps bound the generation count, not the number of
rows or bytes retained. Without an applicable clock predicate, compensation
can grow with skipped changes: those rows may still affect a later evaluation.
Clock-window pruning bounds retained history only where a supported clock
predicate applies; it does not impose a fixed row or byte ceiling. Merging
generations reduces their count without discarding compensation rows that
remain relevant.

A compensation table changed only by a rewrite that keeps its rows, such as
`OPTIMIZE`, is read as before; any other change to it, or its loss, refuses the
same way. A generation the cut no longer names stays for
`spark.openivm.deltaInputs.compensationRetention` (default `168h`) after the
next refresh finds it so, and until a state publication of the view requested
after that has succeeded, because OpenIVM state restored from before that cut,
as after a lost state publication that dbt retried, still reads it. Later
refreshes then remove it (with `0`, the first refresh after such a publication
does), and `DROP` removes the rest. Changing the input policy requires a new
definition, not an offset edit.

An input whose read columns hold a map or a variant, which set operations
cannot compare, or whose text a latest-distinct subscription decodes from its
CDF change data, keeps a copy of its projected rows from the initial snapshot and
accepted appends in the view's synchronized RocksDB shard, as does every new
skipping input under `spark.openivm.deltaInputs.retainedCopy.enabled=true`.
Log-mode latest-distinct inputs read the Delta files directly and need no copy solely for text decoding.
Such a copy survives a source delete and `VACUUM`; keep state sync enabled when
moving between drivers. Under the default, the first refresh of a view created
with a copy reads that input's snapshot instead: its compensation becomes the
difference between the copy and the snapshot, so the view reads exactly the
same rows, and once its cut is committed the refresh removes the copy from the
view's state.

`ALTER MATERIALIZED VIEW ... RESUME INPUTS FROM CURRENT SNAPSHOT` brings a view
of Delta inputs to their current snapshots under any refresh policy, which it
keeps. Where a refresh can, it refreshes as `REFRESH` does. Where the refresh
refuses because history it reads is gone, including with
`[OPENIVM_INPUT_REBASELINE_REQUIRED]`, or because the view's own table holds
history it cannot prove (`state_lag`), it rebuilds the view once from those
snapshots instead and reports `outcome=full_refresh_executed` and
`reason=inputs_resumed`. A skipping input keeps the rows it accepted: its
current snapshot, compensated as before and for each commit it skipped since
its cut whose files remain. Appends whose files a `VACUUM` removed after a
compaction are therefore read, exactly, from the snapshot that still holds
them. A copy of the input becomes such a compensation exactly, from its rows
and every append since it, where those appends' files remain. Like a refresh, a
re-cut, by this statement or by a rebuild under `AUTO`, refuses with
`RETAINED_FLOOR_CLOCK_REGRESSION` before anything advances when its clock is
less than a day past a floor below which an input keeps no rows: a copy's
floor, as its capture froze it or a refresh raised it, or the floor its
compensation dropped rows under. If skipped files are gone, RESUME can use a readable copy
of accepted rows, retaining its multiplicities and adding snapshot rows it lacks.
Without a readable basis for recovering accepted rows, RESUME refuses; it does
not silently accept skipped changes or discard damaged compensation. Its
`resumed` evidence names the recovered basis (`compensated_snapshot`,
`migrated_copy` or `merged_copy`) and reports unread skipped versions where
known. A view
whose inputs cannot be re-cut, such as a managed input or one that needs a
winner proof, refuses and names `DROP` and `CREATE`.

A session can opt in to discarding accepted history by setting
`spark.openivm.deltaInputs.freshSnapshotOnExpiredSkip.enabled=true` before
`REFRESH` (default `false`). This applies only to one unmanaged snapshot-backed
skipping input when its unchanged Delta table has missing files from a known
skipped commit, or the earliest remaining transaction log is newer than the
first unread commit. For an expired log range the cut records the earliest
readable commit instead of inventing a count of skipped changes. The current snapshot becomes the new baseline, like a fresh
CREATE: rows purged since the old baseline can disappear and ignored updates
can become visible. The table identity, registration and refresh policy do not
change. The cut records `resumed.accepted_rows=fresh_snapshot`; subsequent
refreshes skip change commits again. Changed compensation,
unsupported plan or unproven target is not permission to perform this reset.

When every use of a skipping input keeps only rows at or above a bound that
rises with the clock, as a top-level conjunct filtering that input before any
join, aggregate, window or union (for example
`WHERE ymd >= date_format(date_sub(current_date(), 7), 'yyyyMMdd')`), each
refresh keeps only the compensation rows that bound admits at the floor its
clock allows: 48 hours before the earlier of its clock and the actual time,
and a day before its previous clock. Refresh evidence records that floor as
`compensation_floor_micros`, and a later refresh whose clock is less than a day
past it refuses with `RETAINED_FLOOR_CLOCK_REGRESSION` before anything
advances. A re-cut of the input keeps that floor until a reset restarts its
compensation. For a copy, CREATE freezes that bound 48 hours before its clock and
retains only the rows it admits, so the capture prunes partitions below it.
The bound compares a date, timestamp or string column with the clock shifted by
constant intervals, truncated, cast between dates and timestamps, or rendered
with a zero-padded format from `yyyy` to `yyyy-MM-dd HH:mm:ss`. An evaluation
at least a day after the frozen floor never selects a row it rejects, even
across a daylight-saving change. `EXPLAIN` and refresh evidence report it as
`retained_floor`. A refresh whose clock is more than a day behind its CREATE
recaptures the copy without the floor from its last reset, reported as
`retained_floor_released`; if that history is gone, or the copy now reads its
snapshot, it fails with `RETAINED_FLOOR_CLOCK_REGRESSION` before anything
advances. One recorded without a floor never gains one.
`spark.openivm.deltaInputs.retainedClockFloor.enabled=false` makes new copies
retain their whole input and keeps every compensation row.

As the clock advances, a refresh raises a copy's floor and drops the rows below
it, which no later evaluation can select. It places that floor as it places the
compensation floor, and raises it only when it rises by at least 12 hours, the
bound's threshold moves, and at least a quarter of the copy's rows fall below
it. It then rewrites the rows above it as one segment. Each rewrite so writes at
most three rows per row it drops, and a copy holds at most a third more rows
than the raised floor would keep: under a seven-day window refreshed daily,
about every three days. A count also counts, in the same pass, the rows each of
a ladder of higher floors would drop. One that finds too few is recorded as
`retained_floor_counted`, with `due_instant`: the floor just below the lowest
of those that drops a quarter of the rows held then, allowing for the rows
appended since the previous count. The next count waits for the floor to reach
it, so a copy whose oldest rows lie far above its floor, as after a CREATE with
less history than the window, still keeps at most a third more rows. Refresh
evidence reports a raise as `retained_floor_raised` (`from_instant`,
`to_instant`, `pruned_rows`), and `retained_floor` then shows `"raised": true`.
A clock that went back raises nothing, and a refresh whose clock is more than a
day behind a raised floor fails with `RETAINED_FLOOR_CLOCK_REGRESSION` before
anything advances. `spark.openivm.deltaInputs.retainedFloorPruning.enabled=false`
keeps each copy's floor where it is.

Once a refresh's cut is committed, and before state sync publishes it, the
refresh deletes every copy that cut no longer reaches: the rows below a raised
floor, and a copy that a reset, a released floor or a move to the input's
snapshot replaced. Refresh evidence of an earlier refresh whose copy is gone no
longer replays, and reports `RETAINED_INPUT_PRUNED`.

A latest-snapshot read selects the rows of one input's newest pull (its
maximum sequence) within its newest partition (its maximum partition), both
maxima over the same unfiltered input. It refreshes incrementally in every
surface form: keeping duplicate rows, or as a set through `DISTINCT` or a
`GROUP BY` of every output column, with or without a row-local filter.

When one input feeds independently filtered groups joined by their
single shared grouping key with `LEFT JOIN`, `group_recompute_keys` uses both images of
accepted changes to select owners **before** each aggregate. All competing
rows for those owners participate, including retained rows for `MAX_BY`.
This owner probe reads original text bytes from a non-skipping CDF
input, so a binary filter can find the right keys. The published rows come
from the pinned input, not the probe.
For a non-outer `STACK`, the owner must come from the input, not a generated
column. The same restriction then applies before the rows expand.
One atomic `MERGE` replaces only groups whose output bags changed. This
bounds aggregation and join work, not the number of source files scanned.
A view that holds at most one row, such as a `COUNT(*)` or `SUM` over all of
a grouped join's groups, has no group to key that `MERGE` by. Its refresh
reads the row whole from the pinned input and replaces it in one commit when
it changed ([#498](https://github.com/openivm/openivm-spark/issues/498)).
CREATE, `EXPLAIN` and `ALTER ... SET REFRESH POLICY` refuse under
`INCREMENTAL STRICT` a grouped join this refresh can't key: one whose groups
pass through a `HAVING`, which a table behind the view stores before the
filter, or one where it can't trace a change to the groups it reaches, such as
a one-row `COUNT(*)` cross joined into every row.
Queries with a separate proof for replacing whole output groups keep that
plan when the key cannot be pushed through every lookup, the result contains
nested values that cannot be compared by the scoped writer, or early
evaluation could fail on a transient change or a row excluded by `STACK`.
This includes unsafe conversions in `HAVING` or a filter on a grouping alias.

The only full recomputation allowed for these subscriptions is a proved
whole-source reset (including an empty one). A whole-source overwrite or
`TRUNCATE` is one when its operation, scope and removed file set agree. So is a
whole-table replacement: `REPLACE TABLE`, `CREATE OR REPLACE TABLE`, with or
without `AS SELECT`, another writer's `ReplaceTable`, or any commit whose
metadata gives the table at the same location another table ID. The operation
alone proves it, whether or not the commit writes new metadata: OSS Delta gives
the table a new ID, Fabric keeps it. A replacement can add no rows and can
change the table ID, partitioning, protocol, properties and every column the
view does not read; each column the view reads must keep its name, type and
nullability. The view keeps the identity it subscribed to. A later commit that
only adds files, such as the `Update` a Data Factory copy commits after its
`ReplaceTable` (neither carries a commit timestamp), reads as an append. A
commit that changes no rows, such as Fabric's V-Order rewrite, is maintenance
under any operation name. Deletion-vector rewrites by `DELETE`, `UPDATE` and
`MERGE` stay changes. An exact input reads a commit of an operation it cannot
classify as the rows of the files it adds and removes; a skipping input
restarts at it, as at a reset. A replacement that turns the change data feed of
a `cdf` input off still resets it, but its later changes cannot be read until
the feed is on again. After validating every commit through the captured end
version, exact inputs use that pinned snapshot, not the latest table. Skipping
inputs retain their own history, restarting at their last proved reset and
adding only accepted rows through the cut. For these inputs, files superseded
by that reset may expire, but the full log interval, the replacement snapshot
and files needed for later accepted changes must remain readable. Restore
missing required files before retrying. Predicate and dynamic overwrites,
removing the last partition with DELETE, and internal MV writes are not reset
proofs. Missing history or required files, ambiguous resets, incompatible
schema changes and unsupported plans fail instead of advancing the cursor. A
replacement that drops or retypes a column the view reads fails with
`DeltaSourceChanges.IncompatibleReplacement`, which names the input, the
version, the operation and each such column. A table dropped and created again
fails with `DeltaSourceChanges.RecreatedTable`, which names the table ID the
view last read: no commit connects the two tables. This also applies when a
shortcut points to another table whose latest version is below the saved cursor.
Both leave the view and its cursors as they were; DROP and CREATE the view to
read the new table. State lag on the view's own table is described below.

A whole-table replacement does not rebuild the view while the rows the view
last read from that input are still readable. The refresh reads the
replacement as the exact difference between those rows and the rows the input
gives the view now: each row it no longer has is a delete and each new row an
insert, counting duplicates, comparing the columns the view reads and
floating-point values by their bits. It then maintains the view incrementally
from that difference, under `AUTO` and `INCREMENTAL STRICT` alike, so a
replacement that writes the same rows again changes nothing. An exact input's
earlier rows are the snapshot its view last read, which the log and its files
must still hold. A skipping input's are the rows it accepted: that snapshot
corrected by its compensation, or the rows a copy retained, which need no
source history. The difference ends at what a restart at the replacement
accepts: by default a skipping input never skips a replacement. The input's evidence
records `change_capture` `snapshot_diff`, `change_capture_reason`
`input_replaced` and a `snapshot_diff` object with the earlier rows' source
(`prior`: `snapshot`, `retained`), both versions and table IDs and the deleted
and inserted row counts. A refresh whose difference is empty
reports `noop_fast_exit` with reason `input_replaced`. `EXPLAIN CREATE` reports
each input's `on_replace`: `snapshot_diff`; `rebuild` for a skipping input of a
view that recomputes its clock window, or one whose read columns hold a map or
a variant, which set operations cannot compare; or, for an input read the usual
way, outside a subscription,
`snapshot_diff` for an unmanaged change-data-feed input in CDF mode, which a
refresh reads the same way (see below), and `rebaseline` for any other. An
earlier snapshot that is gone (VACUUM, log cleanup), an
overwrite or `TRUNCATE`, and a cut that also resets another input that way
rebuild the view as above. `spark.openivm.deltaInputs.replacementDiff.enabled`
set to `false` restores the rebuild for every replacement.

Table properties that cannot change the rows read are maintenance. These are
the retention settings (`delta.logRetentionDuration`,
`delta.deletedFileRetentionDuration`, `delta.checkpointRetentionDuration`,
`delta.setTransactionRetentionDuration`, `delta.enableExpiredLogCleanup`),
checkpoint and statistics settings (`delta.checkpointInterval`,
`delta.checkpoint.writeStatsAsJson`, `delta.checkpoint.writeStatsAsStruct`,
`delta.dataSkippingNumIndexedCols`, `delta.dataSkippingStatsColumns`,
`delta.dataSkippingStringPrefixLength`, Fabric's `delta.stats.extended.collect`
and `delta.stats.extended.inject`), `delta.autoOptimize`,
`delta.autoOptimize.autoCompact`, `delta.autoOptimize.optimizeWrite`, the
file-size and layout settings `delta.targetFileSize`,
`delta.tuneFileSizesForRewrites`, Fabric's `delta.targetFileSize.adaptive` and
`delta.parquet.vorder.enabled`, and `delta.enableDeletionVectors`, which
decides only whether later deletes and updates write deletion vectors. A
subscription stays incremental across them, whether they change alone or in a
`dataChange=false` `OPTIMIZE`. So does a `CHECK` constraint, which binds only
the rows later writes add, with the protocol upgrade that adds support for it or
for column defaults. Read-neutral checkpoint policy and V2 checkpoint,
deletion-vector, row-tracking, domain-metadata, timestamp-NTZ, type-widening,
and variant-type upgrades also keep a subscription incremental when the view's
read columns and their logical types are unchanged. Enabling name-mode column
mapping adopts its physical identities when logical names and types are unchanged.
Unread CDF commits from before activation still use their original schema;
the view maps those columns to the identities assigned at activation.
Any other `delta.*` change, any change to a column the view reads, a partitioning
change or an unknown protocol feature stops the refresh before it writes. A
whole-table replacement may change all but the columns the view reads (see
above). Column comments and columns the view does not read are not part of this
contract. The error names the view, the input, the version and each change, and
leaves the view and its cursors as they were. The approved subscription change
below can adopt certain changes without rebuilding. Otherwise, if the stored
query still analyzes, try `ALTER MATERIALIZED VIEW <view> RESUME INPUTS FROM
CURRENT SNAPSHOT` to re-baseline from the current inputs. Some changes cannot be
adopted this way, including a whole-table replacement that changes the name or
type of a column the view reads. If RESUME refuses or the query must change, back
up any retained-only rows before dropping and recreating the view. Recreating
from current snapshots cannot recover retained-only rows.

The view's own Delta target has a stricter rule: switching its checkpoint policy
to V2 is maintenance when the protocol adds no other reader feature. A different
new reader feature is not proven maintenance, even in the same commit.

For a renamed input column, `DeltaSourceChanges.ReadContractChange` reports the
first incompatible Delta version and both names by column-mapping identity, even
after later appends. When Delta history is available, `INCOMPATIBLE_VIEW_SCHEMA_CHANGE`
identifies the input, version and old and new types of changed fields, including
nested struct fields. A reset approval cannot rewrite the stored query. Preserve any
history retained only in the view before recreating it: a new subscription
starts from the current source, not from the view's retained rows.

**Adopt a compatible change without discarding retained rows (#690).** For an
unfiltered projection such as `SELECT k, v FROM events` over one skip-listed
Delta input, a schema-evolving append can widen `SMALLINT` to `INT` or `INT`
to `BIGINT` where Delta supports it, or append nullable fields to a projected
struct. A `UNION ALL` of projections and a partitioned `ROW_NUMBER` ranker
with a `STRUCT(*)` tie-breaker can also adopt one changing input. The ranker
can absorb a new nullable column at the end of the row it orders by. Every
input must be skip-listed. Static predicates and clock lookbacks can stay in
these two shapes. All refresh policies still refuse by default. Review the view, input,
field types and Delta versions in `INCOMPATIBLE_VIEW_SCHEMA_CHANGE`. Only for
the reviewed cut, use the digest in that refusal, in the same Spark session as
the refresh:

```sql
SET spark.openivm.deltaInputs.skipChangeCommits.acceptSchemaChange=<64-hex-digest>;
REFRESH MATERIALIZED VIEW events_mv;
RESET spark.openivm.deltaInputs.skipChangeCommits.acceptSchemaChange;
```

Clear the setting even on failure. Another commit to **any** input invalidates
the approval. A reset approval cannot substitute for it. The intervals must
contain only appends and compatible metadata changes. A rename, removal,
replacement, correction, narrowing, mapped column, join or aggregate is not
eligible. Use a plain, unpartitioned and unclustered target
without downstream incremental views, constraints or row tracking. The prior
source cut and complete intervening log must still be available.

The refresh migrates **accepted rows**, not the current source snapshots.
Allow space for one rewrite of the target and retained state. A direct
projection keeps those rows in its target. A union or ranker must still have
its per-input history: a retained copy or a readable prior snapshot plus its
recorded compensation. The engine checks that those bags reproduce the old
result at its recorded clock. A target-only history is insufficient here.

One Delta commit preserves the table ID and installs the new schema. New
nullable fields on old rows are `NULL`. Only net changes appear in the target
change feed: inserts for a direct append, or, for example, a delete and an
insert for a changed winner. Check
`sources[].accepted_schema_change` on the adopting refresh. After a stop
between the Delta commit and catalog publication, retry ordinary `REFRESH`:
the recorded receipt and transaction prove the cut, so the retry publishes
that cut without writing its rows twice. Do not drop the view to retry.

A view reads the source columns its result depends on, as Spark's column
pruning keeps them. A column that a `SELECT *` in a CTE or a subquery brings in
and a later projection drops, as dbt's import CTEs do, is not read: adding,
renaming or dropping it keeps the view incremental. A column that reaches the
view's output, a `DISTINCT`, `INTERSECT`, `EXCEPT` or `UNION` without `ALL`, a
filter or a join condition is read. A refresh whose query would read a column
the view did not read when it was created fails with
`INCOMPATIBLE_VIEW_SCHEMA_CHANGE`; when the stored query must be redefined,
preserve rows retained only in the view before replacing its subscription. A
read-contract refusal names `ALTER MATERIALIZED VIEW <view> RESUME INPUTS FROM
CURRENT SNAPSHOT` whenever the stored query still analyzes. Engines before this rule recorded every column a `SELECT *`
brought in. A refresh narrows such a record once it proves the columns the view
reads unchanged since the view last recorded its fingerprint. A relation-local
subscription keeps the record as its identity, so renaming or dropping one of
those columns stops it until the view is recreated.

On a column-mapped input, Delta reads a change-feed range with the schema of
its last version. Refresh reads each range that an input wrote before it gained,
renamed or dropped a column with that range's own schema. It matches a renamed
column by its column-mapping ID and reads a column added later as `NULL`, as
Delta reads it in rows written before it existed. A range it cannot read that
way stops the refresh with the error above, naming the view and the input.

Type widening (`delta.enableTypeWidening`) changes a column's type in place, by
`ALTER TABLE ... ALTER COLUMN ... TYPE` or by a `MERGE` or an append that
evolves the schema, whether or not the input maps its columns. Delta's change
feed reader refuses a range across it, so refresh reads that range the same
way, each part with its own schema, also across the commit that enables type
widening: a view that does not read the widened column stays incremental.
Outside a subscription, `AUTO` and `INCREMENTAL` rebuild a view that reads it on its next refresh, as
`REFRESH ... FULL` does below, with reason `source_schema_changed`. Under
`INCREMENTAL STRICT` such a view fails with `INCOMPATIBLE_VIEW_SCHEMA_CHANGE`
before it writes, keeps its rows, and names
`REFRESH MATERIALIZED VIEW <name> FULL`, which a `CREATE IF NOT EXISTS` that
restates the view then runs once (see [Per-view refresh policy](#per-view-refresh-policy)).
That rebuilds it in place from its
sources' current columns with the types its definition gives now, keeps its
policy and the views that read it, and records the new types; later refreshes
are incremental again. Each column takes the type a `CREATE` of the definition
over the current columns gives it, a DECIMAL `AVG` the view derives from hidden
sum and count columns included: the rebuild records the projection that
`CREATE` would, and stores and publishes what it does. One that can't refuses
with `MATERIALIZED_VIEW_COLUMN_TYPE_CHANGE_REFUSED` before it writes and names
`DROP` and `CREATE` (#491). A view that reads it applies the change of its rows on
its next refresh, or is rebuilt or refuses the same way if it reads a column
whose type changed. The rebuild journals the version of the view's table
before it writes and pins a backing table's public view to that version until it
publishes the new types, as a policy change does, so a failure or a crash before
it publishes leaves the view's rows and types as they were once recovered.
Until its next statement recovers it, a view that reads it refuses with
`MATERIALIZED_VIEW_UPSTREAM_REBUILD_INTERRUPTED`, naming its
`REFRESH ... FULL`; it then reads the restored rows, and follows the completed
rebuild without a `FULL` of its own (#494). With state synchronization, the
rebuild publishes its journal before it writes, also with asynchronous
publication, so a driver lost at any later point leaves the next application
the same recovery. Until the rebuild completes, a `REFRESH` of the view refuses
as before, naming `REFRESH ... FULL`, and says its last rebuild stopped before
it completed and was undone.
A publication that does not complete within 15 minutes fails
the rebuild before it writes. A view whose stopped rebuild left no journal, as
an earlier build could after a lost driver, is restored as after any lost
refresh, and its refusal names that stopped rebuild, not an earlier build's
projection, and its `REFRESH ... FULL`.
`ALTER ... SET REFRESH POLICY FULL` rebuilds it the same
way, and a view under `REFRESH POLICY FULL` on its next refresh (#476).

Turning an input's change feed off leaves no new contract to adopt, only
commits without change data. While the change feed of a `cdf` input is off,
refresh refuses under every policy and names the input and the `ALTER TABLE
... SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')` that turns it on
again. Once it is on, `AUTO` rebuilds the view once from its inputs' current
snapshots, with the same eligibility as the history rebuild above. For a
skipping CDF input, the rebuild uses its Delta log to classify the interval
and preserve rows removed by skipped updates and deletes. It does not assume
the current snapshot is the accepted bag or read CDF across the gap. The
input stays bound in CDF mode after recovery. The rebuild reports
`outcome=correctness_repair_executed` and `reason=delta_input_history_rebuilt`.
`INCREMENTAL STRICT` and `INCREMENTAL` refuse and name `ALTER MATERIALIZED VIEW
... RESUME INPUTS FROM CURRENT SNAPSHOT`. A `log` input reads each commit's added and
removed files, never its change feed, so a commit that only turns the feed on
or off, with any writer protocol upgrade Delta makes for it, is maintenance.
Its views stay incremental under every policy, `INCREMENTAL STRICT` included,
keep reading the input's log, and read the commits made before, while and after
the feed was off (#464).

For a partitioned source, an unscoped `INSERT OVERWRITE TABLE` that replaces
every old file can look like a dynamic write covering every old partition.
File coverage proves the same snapshot for exact replay, not the writer's
intent. Tagged dynamic writes still use signed changes. A skipping input
must distinguish a reset from a change it should skip. `TRUNCATE`, an explicit
static mode, or a removed partition absent from the output proves a reset.
For a standard Apache Spark Delta Lake 4.2.0 `WRITE` with `partitionBy`, `engineInfo`
also allows this distinction: that writer tags dynamic writes. The reader's
version and current session settings are not evidence about the writer.

Without one of those proofs, a skipping input refuses the cut before publishing
or advancing, including after later appends. This includes an untagged Delta
3.2.0 reload that preserves every old partition key, or the same write with
missing or unrecognized writer metadata. Confirm a known full reload with the
reset guard below, or recreate the subscription to start from the current snapshot. To avoid ambiguity **before** a reload of a nonempty
source, use a static empty overwrite followed by an append from staged data.
These are two commits; readers can observe the empty table between them.

**Protect accepted rows from destructive resets.** Set the following in every
refresh session, including restarted jobs. The default is `apply`. The guard
checks each input whose recorded subscription skips change commits, including
inputs through shortcuts; it does not consult the session's current database list.

```sql
SET spark.openivm.deltaInputs.skipChangeCommits.onReset=fail;
REFRESH MATERIALIZED VIEW daily_events;
```

Before advancing any cursor or writing the view or its retained state, the
refresh compares the previously accepted rows to the last reset snapshot plus
accepted appends through the pinned version. It counts missing copies of each
row on the retained columns, including rows kept across skipped deletes. A
proved reset that loses none proceeds normally. This covers replacements,
whole-source overwrites (even with the same ID), and `TRUNCATE`. An untagged
partition overwrite with full file coverage but ambiguous intent always needs
confirmation, even at zero loss. Only confirm if the writer intended a full
reload. Tagged dynamic and predicate writes keep their usual semantics.
`DELETE` is still skipped, even if it empties the table. Do not implement a
reload as DELETE then append: retained rows can be duplicated.

`DeltaSourceChanges.DestructiveReset` names the input, operation, reset version,
old and pinned IDs and versions, missing row count and an acceptance digest.
With refresh profiling or query logging enabled, `SHOW OPENIVM REFRESH PROFILE`
records the input in `delta_input_reset_refused` (`change_capture_reason` is
`input_replaced` for replacements or `whole_source_overwrite` for other resets).
This diagnostic does not replace the last successful parity evidence.

After reviewing the loss, copy the digest from the exception into the same
session. Clear it even on failure. For multiple refusals on one view supply
only the reviewed digests, comma-separated, and retry the statement.

```sql
SET spark.openivm.deltaInputs.skipChangeCommits.acceptReset=<digest>;
REFRESH MATERIALIZED VIEW daily_events;
RESET spark.openivm.deltaInputs.skipChangeCommits.acceptReset;
```

Each digest binds one view generation, committed input state, input path,
reset and pinned end. A later source version or another view needs its own
approval **before** the reset commits. If the driver stops after the approved
overwrite but before state publication, retry `REFRESH`: a proven target
transaction publishes its sealed cut before checking later source changes.
Later appends do not need another reset approval; another destructive reset
does. The committed input cut and that refresh's evidence record
`accepted_reset`, including the digest and any `ambiguous_overwrites` versions.
A digest cannot authorize a disconnected history (drop/recreate), missing
proof or an incompatible schema. Restore the history or explicitly drop
and recreate the view to subscribe anew.

**Refuse destructive producer writes before commit.** The separate, default-off
writer guard runs in producer sessions using the OpenIVM extension and the same
OpenIVM catalog/state root as their consumers:

```sql
SET spark.openivm.deltaInputs.writeGuard.enabled=true;
```

It reads persisted skipping subscriptions, not the producer's current skip list.
Every name or path resolving to the same physical Delta table receives the same
protection. SQL, DataFrame batch writes, and native Delta streaming sinks are
checked against their actual Delta transaction before commit. The guard refuses
emptying or unconditional DELETE, TRUNCATE, overwrite writes (including partition
overwrites and streaming complete mode), and REPLACE/CREATE OR REPLACE. It also
refuses dropped columns and changes to existing types, including nested structs,
arrays and maps. Appends, partial deletes/updates, maintenance and additive
schema changes remain allowed, with Delta's normal isolation for blind appends.
Partial deletes and approved resets use whole-table serializable conflict detection:
disjoint partial deletes must not jointly empty a retained input.
Enable the guard in every producer; it cannot
protect writes from other applications that have not enabled it.

The typed `OPENIVM_RETAINED_INPUT_WRITE_REFUSED` condition (SQLSTATE `55000`)
names dependent views and exposes `operation`, `schemaChanges`, `definitionHash`
and `approval`. After reviewing the proposed reset, copy its approval into the
same producer session and retry the same write:

```sql
SET spark.openivm.deltaInputs.writeGuard.approvedReset=<table-id>:<definition-hash>;
-- Retry the reviewed overwrite or replacement.
RESET spark.openivm.deltaInputs.writeGuard.approvedReset;
```

Approval binds the physical table, current table ID/version, operation parameters,
schema, partition columns and table properties. It is consumed once at the commit
attempt, including an attempt that subsequently fails; another table, changed
definition or advanced source needs a fresh approval. DELETE cannot be approved:
use an empty overwrite, so the reader sees a reset rather than a skipped delete.
Producer approval never changes a view's accepted rows, source cursor, policy or
consumer reset approval. Keep `skipChangeCommits.onReset=fail` in consumers when
accepted-row loss must be refused; explicit RESUME INPUTS FROM CURRENT SNAPSHOT
and the existing read-contract checks remain separate.

On retry, only the exact committed target transaction can publish a prepared
input cut. If only target maintenance ran, refresh collects again from the
committed input history, even if a previous retry already discarded some
unwritten segments.

The view's own Delta table keeps the subscription's baseline only while its
log proves that the rows and the table contract are unchanged: row-preserving
`OPTIMIZE`, including Fabric's `OPTIMIZE_VORDER_FAST_REWRITE`, `REORG ... APPLY
(PURGE)` and `VACUUM`, the read-neutral properties
above and column comments, or a `RESTORE` back to the recorded version that
only such maintenance follows. Any other history since the last refresh is
`state_lag`. Examples are a `RESTORE` to another version, another writer's
commit, a change feed turned off and on again, a read-contract-changing
`delta.*` property or unknown protocol feature, and history that cannot be read
in full. Under `AUTO` the refresh then
rebuilds the view once from its inputs' captured snapshots, with the same
eligibility as the history rebuild above, and records those versions as the new
baseline. It reports `outcome=full_refresh_executed` and `reason=state_lag`, and
later changes stay incremental. If that refresh stops after its commit, the next
refresh publishes the rebuild without writing again; if it stops before, the
next refresh rebuilds again. `INCREMENTAL STRICT` and `INCREMENTAL` refuse with
`state_lag` before advancing any cursor or target row. The error names the first
unproven version. For `OPENIVM_INPUT_REBASELINE_REQUIRED` (SQLSTATE `55000`),
`ALTER MATERIALIZED VIEW ... RESUME INPUTS FROM CURRENT SNAPSHOT` rebuilds
once under the existing policy. If the subscription cannot be reproduced,
the error names `DROP MATERIALIZED VIEW` and `CREATE` instead. While the change feed
of the view's own table is disabled, refresh refuses under every policy because
consumers read that feed. Enable it again; the next refresh treats the disabled
range as `state_lag`. A change of the table's columns, such as `ALTER TABLE ...
ADD COLUMNS`, is refused under every policy with `target_contract_changed`,
because a rebuild writes only the subscription's columns. The error names a
`RESTORE TABLE` back to the recorded version, which keeps the subscription,
where that recovers it, and `DROP MATERIALIZED VIEW` and `CREATE`.

### Policy switches of a subscription

A Delta subscription accepts `ALTER MATERIALIZED VIEW ... SET REFRESH POLICY`
with `AUTO`, `INCREMENTAL` and `INCREMENTAL STRICT`. The switch writes nothing:
under each of them a refresh reads the same changes of the same inputs and
proves its inputs and its own table, and only `AUTO` rebuilds the view when that
proof fails. So a switch to `AUTO` is always accepted, and a switch to
`INCREMENTAL` or `INCREMENTAL STRICT` needs the view's own Delta table to hold
the rows its last refresh recorded. After a `state_lag` refusal, use `RESUME INPUTS
FROM CURRENT SNAPSHOT` to rebuild without switching policies.
`INCREMENTAL STRICT` also refuses a definition it refuses at CREATE, such as one
whose rows depend on how ties are broken.

A subscription refuses the following with `MATERIALIZED_VIEW_SUBSCRIPTION_CHANGE_REFUSED`,
which names the remedy, and keeps its policy, rows and cursors. The refusal
reports `outcome=subscription_change_rejected` with the reason in parentheses.

- `SET REFRESH POLICY FULL` (`policy_full`), which recomputes a view from its
  inputs' snapshots without reading their changes. Keep its policy, use `AUTO`,
  or `DROP` the view and `CREATE` it with `REFRESH POLICY FULL` and no `WITH`
  options.
- `REFRESH ... FULL` (`refresh_full`), which would recompute it from its inputs'
  snapshots without reading their changes the same way. `DROP` the view and
  `CREATE` it again. With readers this requires explicit `CASCADE` or dropping
  leaves first. Both discard retained history.
- `SET REFRESH POLICY INCREMENTAL` or `INCREMENTAL STRICT` while its own table
  holds history its last refresh did not record (`state_lag` or
  `target_history_unavailable`).
- `ADVANCE SOURCE VERSIONS` (`source_version_advance`): a subscription pins no
  `VERSION AS OF` snapshot, and its cursors advance only through `REFRESH`.
- Any refresh or `ALTER` while its recorded state differs from the witness of
  its last completed refresh (`unpublished_refresh`), which `DROP` and `CREATE`
  recover.

### Opt-in STRICT correctness repair

This legacy option does not apply to relation-local subscriptions. For
the ordinary `INCREMENTAL STRICT` partitioned windows, joined `GROUP_RECOMPUTE`,
DISTINCT-over-UNION and outer-join projections described above, it permits only
a verified whole-source overwrite, not a missing watermark or feed, a changed
identity, or a predicate or tagged dynamic overwrite. The same full-file
coverage rule as for exact inputs applies to untagged partitioned overwrites.

In Delta CDF mode, a refresh that finds a tracked source with a new table ID or
location recomputes the view instead of reading the new table's change feed.
It also recomputes when a column the view reads changed physical identity at any
version in the pending range, such as a column-mapped column dropped and added
again with the same name and type, two columns that swap names, or a column
renamed away and back; the change feed cannot be applied across such versions.
Columns the view does not read never take part in this check, and a changed type
is handled as for type widening above. Delta's change feed reader can
still refuse a range in which a column the view does not read was renamed or
dropped after other pending changes; that refresh fails with Delta's
`DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_*` error.
A change-data-feed source replaced in place, by `CREATE OR REPLACE TABLE` or
`REPLACE TABLE` with or without `AS SELECT` (as a DataFrame overwrite with
`overwriteSchema` records it), keeps its table ID. Its change feed would delete
and insert every row, and cannot be read across a replacement that retypes a
column. Refresh reads such a range instead as the exact difference between the
rows the view last read and the rows the source gives it now, as for a
relation-local input (see above): each row the source no longer has is a delete
and each new row an insert, counting duplicates and comparing only the columns
the view reads. The view stays incremental under every policy, `INCREMENTAL
STRICT` included, whether the replacement keeps the schema or changes only
columns the view does not read, and an identical reload reports
`noop_fast_exit` (#477, #478). The difference needs the rows the view last read:
when VACUUM or log cleanup removed them, a column the view reads changed its
type, the view reads a map or a variant, or the source is another materialized
view, the replacement takes the paths below, as does `TRUNCATE`. For `INSERT OVERWRITE`, a
STRICT reader uses the change feed instead when its acknowledged source ID,
path, watermark, metadata and complete file range are verified (see
[Publishing to a plain Delta table](#publishing-to-a-plain-delta-table-and-taking-over-production-data)). `spark.openivm.deltaInputs.replacementDiff.enabled=false` turns it
off.
This also covers a replacement that changed the input's ID before a `RESTORE`
returned it to a snapshot with the original ID, when the log proves both
transitions. Appends preserved by or made after the restore are included.
`INCREMENTAL STRICT` normally rejects that recomputation without writing.
`REFRESH MATERIALIZED VIEW <name> FULL` recomputes it in place and keeps its
policy and the views that read it, and the refusal names it. A
`CREATE IF NOT EXISTS` that restates the view runs it
once, with reason `cdf_rebaseline` and each source's code below in a
`cdf_rebaseline` step of its refresh profile. Or recreate the view, switch it to
`REFRESH POLICY INCREMENTAL`, or set
`spark.openivm.refresh.strictRepair.enabled=true` (session or Spark
configuration, default `false`) to allow it when the only cause is one of:

| Code | Cause |
| --- | --- |
| `cdf_watermark_missing` | The view has no recorded change-feed watermark for the source. |
| `cdf_change_data_unavailable` | Change data for the pending versions is disabled, removed or truncated. |
| `source_column_identity_changed` | A column the view reads was dropped and added again, or otherwise changed physical identity. |
| `source_identity_changed` | The source was dropped and recreated or replaced. |
| `source_replaced` | The source was overwritten. |

A no-op refresh can omit the change-file availability probe only when every version in its
range is still present and the range consists exclusively of row-preserving `OPTIMIZE`
commits, with change data feed enabled at the baseline and no table-identity, metadata,
protocol or deletion-vector changes. This proof trusts Delta's `dataChange=false` marker: a
writer that incorrectly marks a row-changing rewrite that way cannot be detected without
reading the data. All other ranges keep the normal availability preflight.

The repair reads every source at one pinned version, records those versions as
the view's watermarks and keeps the `INCREMENTAL STRICT` policy. Its refresh
receipt has outcome `correctness_repair_executed` and reason
`strict_repair:<codes>`, with the codes sorted and comma-separated. Any other
cause, such as a view changed outside OpenIVM (`state_lag`), a view whose own
table's history log cleanup removed (`target_history_unavailable`; see
[Guarded refresh](GUARDED_REFRESH.md)), a definition that
no longer compiles or a pending policy or layout change, is still rejected with
`incremental_strict_rejected`. Target commits that the view's own refresh wrote
but never published, because its driver stopped, are not a `state_lag` when
the next refresh can prove them as described below: when the stopped refresh
had written its final rows it publishes them as they are, and otherwise it
restores the recorded version, withdraws the changes it staged for downstream
views and applies the change again incrementally. Until then, a `REFRESH` or
`CREATE` of a view that reads it fails with `Upstream materialized view <name>
has unpublished changes`; refresh the upstream view first.

A refresh can commit target rows and then lose its state publication, or its
driver can stop between two target commits. The restored state then records an
older target version. Every Delta commit of a refresh carries an OpenIVM
`userMetadata` tag (`openivm.refresh.v2`, or the window and recompute tags)
followed by evidence of that refresh: a binding of the state it started from
(the view's generation, its recorded target version, its properties and its
source cursors), the target's Delta table ID, the refresh's ID and, once known,
where its source interval ends. In Delta CDF
mode, the next refresh of an `INCREMENTAL STRICT` view
restores the recorded version and replays the source interval incrementally
only when the commits after that version form a chain of the view's own
refreshes from the recorded state: the commits of the first refresh carry the
binding of the recorded state, or of that state with some source cursors past
commits that keep the source's rows, metadata and protocol (a refresh that
found only such commits, as after an `OPTIMIZE` of a source, advanced its
cursors past them without writing, and its publication can be lost too, #527),
and the commits of each later refresh carry
exactly the binding of the state that the refresh before it published, as that
refresh's own evidence determines it (the version of one of its commits, and the
end of each interval it states as that source's cursor and change watermark).
Commits that only maintain the view's table, keeping its rows, metadata and
protocol as `OPTIMIZE` (with V-Order) and `VACUUM` do, carry no evidence and may
come before, between or after those refreshes, as the maintenance between runs
does; a refresh can also have recorded the version of such a commit after it.
So two or more refreshes of one application whose publications were all lost
recover together. With the Delta catalog, whose catalog writes are durable, this
covers a driver that stopped between a refresh's target commits and its catalog
commit. Every stated interval must have positive evidence for both
bounds (it starts no earlier than the cursor of the state its refresh started
from and ends no later than the source's current version, so a missing cursor
or an unreadable source version leaves it unproven), no commit may be missing
from the history, and every file the restore re-adds must still exist. The
restore commits directly after the history it inspected, so a commit that lands
meanwhile makes it refuse. This needs no `strictRepair` setting. Any other
history remains `state_lag`, including a foreign commit, a tag without this
evidence, and the commits of a later refresh that started from a state its
predecessor's evidence does not determine, such as one with other property
changes that were never published. The binding leaves out what a refresh
records for its own planning while it runs, its compiled program and measured
costs, so a refresh that stopped after recording them still proves its chain.

Any reader can read those commits before the refresh publishes them, and a
restore would then show it older rows until the replay committed newer ones
(#389). So a refresh that publishes only its new target version and the end of
each interval it consumed marks its last write to the view's table as final
(`f` in its evidence): the last statement of its program that writes the table,
or a write that stands in for that statement and every later one, such as one
MERGE for a delete and its insert, an overwrite or a writer's `replaceWhere`.
A write that a cleanup of the rows it emptied may follow is not final, and a
refresh that fails marks nothing, not even the writes that restore the rows it
had replaced. When such a refresh cannot tell which of its writes is the last,
it adds a commit that changes nothing (`Manual Update`) to carry the mark
instead and logs `sealed_unmarked_refresh`. A recompute, a refresh policy
change, a source-version advance and drifted session settings each publish
another state, so their writes stay unmarked. Under a state-sync writer lease
the mark also carries the lease's fencing token (`s`). When the chain above
ends with a refresh whose last commit that changes rows, metadata or protocol,
or a later commit of that refresh, carries
the mark, the next refresh records that refresh's state rather than restoring
the recorded version: the head version and, in Delta CDF mode, the end of each
interval it states as that source's cursor and change watermark. Commits after
that refresh that only maintain the table, such as `OPTIMIZE` or `VACUUM`, keep
its rows, so they do not stop it. A token in the
mark must not exceed the one the next refresh's application holds on the same
root: the stamping application then lost or released the root, or is this one,
and otherwise the next refresh restores as below. It writes nothing to the
view's table and logs `unpublished_refresh_adopted`, so a reader
only ever moves on to newer rows. This needs no file of the recorded version. In
DML-intercept mode with the RocksDB catalog, the chain must be that one refresh,
and its evidence also names the staged records it consumed: the digest of their
staging paths and, for each source, the latest stamp among them. The next
refresh finds exactly those records among the pending ones, or restores as
below; it records them as consumed together with the published version and
replaces whatever the stopped refresh staged for the views that read this one
with the change of the view's rows from the recorded version to the published
one, which needs the recorded version's rows. A stop between two writes of one
refresh is restored as below.

A view whose inputs skip change commits (see
[Inputs without annotations](#inputs-without-annotations)) keeps its inputs' cut
and clock in its OpenIVM state, which a lost publication loses, and a rebuild
from its inputs' current snapshots would lose the rows that its skipped commits
removed. So the commit in which such a refresh writes the view's rows also
carries the intent it prepared, with its new cut and clock (`i` in its
evidence). When OpenIVM state restored from before that refresh's publication
holds no intent, the next refresh reads it there and publishes the stopped
refresh as its own driver would have, at its clock. It does so only when the
refresh started from the restored cut and clock, nothing but maintenance comes
before its write, the Delta transaction marker of that write proves it the
refresh's own with nothing but maintenance after it, and the cut it recorded
still proves the rows it wrote. The same statement then refreshes the view again
from the published cut, so it also applies the source commits after it. A
skipping input whose read columns the view keeps as a retained
chain in its OpenIVM state loses that chain's newest rows with the publication,
so an `INCREMENTAL STRICT` refresh of such a view restores the recorded version
and replays the stopped refresh as described above, from the chain the restored
state still holds. A stopped refresh that a release before this one wrote
carries no intent, so an `INCREMENTAL STRICT` view whose inputs skip change
commits restores and replays it the same way. Both apply only while the view's
state holds none of the stopped refresh's intent: a state that still holds it,
as after a stop in the same application, publishes that refresh from it. Where
neither works, as when VACUUM removed files of the recorded version, or for such
a stopped refresh under another policy, the refresh refuses with
`[OPENIVM_INPUT_REBASELINE_REQUIRED]` before it changes anything. The refusal
names `ALTER MATERIALIZED VIEW <view> RESUME INPUTS FROM CURRENT SNAPSHOT`, which
keeps the view's rows and resumes each input from its current snapshot, rather
than `DROP` and `CREATE`, which would lose the rows that its inputs' skipped
commits removed. A restating `CREATE MATERIALIZED VIEW IF NOT EXISTS` runs that
statement for such a view where it keeps every row exactly, so dbt's next run
resumes it. A foreign commit keeps its `state_lag` refusal.

`CREATE MATERIALIZED VIEW IF NOT EXISTS` returns one typed result row:
`refresh_id STRING`, `outcome STRING NOT NULL`, and `reason STRING`. When it
resumes or rebuilds an existing view, these are the inner refresh's actual ID,
outcome (for example `full_refresh_executed`) and reason. CREATE telemetry also
reports that outcome and records the inner ID as `reconciled_refresh_id`.
An unchanged no-op reports `create_already_exists` with
null ID and reason. Result rows work with telemetry disabled; policies and
resumption behavior are unchanged.

An identical CDF-mode CREATE can also finish an initial load after a driver dies
between its Delta commit and catalog publication. Before each actual Delta
commit attempt, after Delta's empty-write elision decision, OpenIVM
durably records the declaration and execution settings, table identity, source
cut, transaction identity, final actions, and preceding commit hashes. Skipped
writes create no proof. A conflict retry stages its actual commit version only
after proving that preceding commits belong to the same CREATE; another
statement's commit cannot become part of that proof. The final proof binds the
declaration to the hashes of **all** Delta commits in the completed load, including
maintenance that ran before the load returned. The same table ID, version and
properties do not prove that the history is unchanged. A cold retry verifies
the original commits and keeps the rows and input frontier without rerunning
the query. A final proof from an older writer that did not bind commit hashes
needs matching precommit evidence; without it the retry refuses to publish.

Uncertified reserved skip-listed first loads retain their separate recovery contract: the
original declaration must prove its reservation intent, generation and complete
file inventory before rebuilding its own unpublished, unclaimed load. The
general staged proof does not authorize adopting those rows before certification.
After certification, adoption also requires the reserved generation's native
ownership witness; missing or partial final proofs never authorize a rebuild.

For ordinary inputs that were replaced or redefined, the existing stale-load
rebuild remains available: a separate precommit receipt must prove the same
declaration, analysis namespace, settings and committed load before ownership checks can discard
that unclaimed, uncertified generation. Row changes alone do not trigger this
rebuild. A changed declaration cannot use this receipt to discard the old load.
Adoption with
missing or different evidence, a different declaration, or a changed target fails closed
with `OPENIVM_CREATE_NOT_ADOPTED`. A client query hash alone never replaces this
proof. Older interrupted loads without the precommit proof retain their existing
recovery restrictions.

For an unpublished `INCREMENTAL STRICT` partitioned window over ordinary CDF
inputs (no clock, per-source policy or time-travel pin), a retry can reuse the
sealed table without a `FULL` refresh. After verifying the original CREATE proof,
it compares the stored rows, including duplicates, with the defining query at
the recorded input versions. Only a match establishes the retry's window SQL
settings. Missing files or different rows prevent publication; a client query
hash alone does not establish those settings.

Initial-load proofs are published through a no-replace atomic rename. Publishing
identical bytes again is idempotent, including concurrent publishers and Delta
commit retries. Different bytes refuse with `OPENIVM_CREATE_PROOF_CONFLICT`
without replacing the winning proof or removing another writer's temporary.
Abandoned
temporary files or partial final proofs never authorize recovery: an incomplete
final proof can fall back only to the exact matching durable precommit evidence.
A complete mismatched final proof still refuses.
If the driver stopped before renaming the first dependency owner marker, an
empty temporary file written for that exact Delta generation does not prevent
the original CREATE from finishing. The temporary is not an ownership proof:
the original CREATE receipts are still required, and a child marker, another
generation's owner, or an unfamiliar file prevents first certification.
If a recorded CREATE attempt has lost its Delta history, its surviving files are
kept and the retry refuses rather than treating them as an uncommitted load.
For a skipped-input CREATE outside a managed Tables root, a reservation written
before any data identifies the exact `CREATE IF NOT EXISTS` that may retry
before the first Delta commit. The retry writes a fresh load without using or
deleting any abandoned Parquet. Unmarked data, unexpected files, or evidence
that the prior attempt reached commit preparation still cause refusal.
Retiring a known Delta generation during DROP or replacement also retires its
CREATE proofs while its identity remains readable. An empty proof directory
left by that retirement is not evidence of a new interrupted CREATE.

State synchronization's existing reclamation rules remain separate: a plain
`CREATE` or `CREATE OR REPLACE` with a changed declaration can discard an
unclaimed interrupted load that never reached certification and build afresh.
With precommit evidence, `CREATE IF NOT EXISTS` does not authorize that
changed-declaration rebuild.
Another relation's claim or completed certification keeps the old load, as does
a matching declaration without its required adoption evidence; `DROP IF EXISTS`
can reclaim only the still-unclaimed, uncertified load.

In DML-intercept mode with the RocksDB catalog, or with the Delta catalog and
state synchronization, the binding of an `INCREMENTAL STRICT` refresh also
covers the staging records its view has consumed. A refresh publishes the
records it consumed, and under the intercept witness a new completed-refresh
token, only after its target commits, so each refresh's evidence also states the
consumed cut and the token it started from; the commits of a later refresh of a
chain must carry exactly the binding of the state its predecessor published with
those stated values. The Delta catalog can already record a refresh whose
staging records and consumption were not published; the next refresh then treats
the version that the restored staging state witnesses as the recorded version.
Every incrementally maintained view recovers such refreshes unless it keeps
state outside its target or stamps a target version in its definition: a
snapshot pin, DISTINCT presence state, a clock rewrite, range-aggregate or
rolling-set state, a full-source snapshot or an interrupted source-version
advance. It first reconciles and collects its sources' changes, then restores
the recorded version only when the history conditions above hold and the view
still has consumed exactly the records the first lost refresh started from, each
base table's change position belongs to its live Delta table, every collected
record is a signed row change (`INSERT`, `DELETE`, `UPDATE_BEFORE` or
`UPDATE_AFTER`) of one of its base tables or the signed view delta of a
materialized view it reads, and every staged Delta table still has all of its
files. The changes the lost refreshes staged for views that read this one are
withdrawn with the restore; the refresh refuses without changes while one of
them was already consumed or a pending change for those views names no refresh.
The replay then consumes the lost refreshes' records again together with every
newer change and stages its own changes for those views. Otherwise the refresh
stays at `state_lag`, logs `unacknowledged_refresh_unproven_input` with a reason
when the target history was proven, and leaves the target, its version and the
view's consumed records unchanged. This includes staging that garbage collection
has since deleted, also behind a state snapshot that predates an earlier refresh
of the view, and a source change that only an `OVERWRITE` record can describe.

A refresh that does not restore such commits still recomputes or replays the
interval after the recorded version, for example after a policy change, which
publishes a new recorded state, after a foreign commit, or after a `RESTORE`
back to the recorded version, which is not a lag. In DML-intercept mode it
first withdraws the changes that the refreshes behind the view's own commits
after the recorded version staged for downstream views, so those views apply
them once. It refuses without changes while one of them was already consumed
or a pending change for those views names no refresh. An `INCREMENTAL STRICT`
refresh that refuses a state lag leaves them pending.

A clocked refresh checks the collected snapshots of aliases of the same
Delta path before restoring an unpublished write. If their IDs or versions
differ, retry `REFRESH`; the refused attempt leaves the target unchanged.

For a single-source calendar ranking view in ordinary Delta CDF mode, target
CDF becomes visible when Delta commits the rows, before OpenIVM acknowledges
the source cut. If the driver stops there, retrying `REFRESH` acknowledges
the proven final commit at its original clock and cut. It does not restore
or rewrite the target: a reader checkpointed at that commit sees no recovery
events. New source changes or a later clock can still produce new events.
If the final receipt is missing or another writer changed the target,
`calendar_publication_unproven` leaves both the target and the recorded cut
unchanged. Preserve the Delta history and diagnose the mismatch rather than
rewinding a consumer's checkpoint or treating the visible rows as acknowledged.

In Delta CDF mode, a refresh checks its recorded direct MV dependencies,
and CREATE checks the direct dependencies it resolves. The command fails
with `does not acknowledge` while one of those upstream targets has
commits after its recorded version that are not proven to leave its rows
unchanged, or history after that version that cannot be read in full. Only
commits that change no rows (OPTIMIZE, VACUUM, property changes), after the
recorded version or after a RESTORE back to it, are acknowledged. A partial or
unpublished refresh and a write outside OpenIVM are not, whatever their tag.
This check cannot protect an upstream omitted from the dependency map. A view
whose upstream's refresh policy switch can never finish, because the version
that switch pinned is gone, refuses instead and names the `DROP` of that
upstream, which also drops the view, and the `CREATE` of both.
CREATE compares each managed view's location with its sources in the form Delta
reports for the table, so a local `spark.openivm.managedTablesRoot` written
without a scheme, as `file:/` or as `file:///` records the same upstream and its
lock. A map recorded before this comparison is checked on every refresh: when a
source of the view is the Delta table of a managed view that the map does not
name, the refresh fails until the view is recreated (DROP and CREATE).
Consumers of any policy wait until the upstream's next refresh acknowledges, repairs or
recomputes those commits: an `AUTO` upstream recomputes on `state_lag`, and an
`INCREMENTAL STRICT` upstream replays its own lost refresh as described above
but stays at `state_lag` after a write outside OpenIVM.
A pending change whose staged data no longer exists is rejected with reason
`missing_staged_changes` and the missing locations; other policies recompute the
view instead. Rebuild it in place with `ALTER ... SET REFRESH POLICY FULL`
followed by `ALTER ... SET REFRESH POLICY INCREMENTAL STRICT`.

Consumers of a streaming table wait as well, in either change feed mode and
under every policy, while its stream cannot resume after a `RESTORE TABLE` of
its target or another change after its last batch that the stream did not
write. `REFRESH`, `ALTER ... SET REFRESH POLICY` and `CREATE` fail with
`cannot prove target continuity` before they write or advance anything, until
the streaming table is recovered. See
[Restoring a streaming table's target](STREAMING_TABLES.md#restoring-a-streaming-tables-target).

In Delta CDF mode, a data-only recompute of a materialized view can feed its
consumers incrementally, even if the parent uses `AUTO` or `FULL`. This requires
readable change history and no intervening replacement or public layout change.

CREATE and the compile-only commands check the syntax and routine names of the
generated refresh statements before publishing anything. The check does not
execute those statements or require the refresh-time scratch tables to exist;
their schemas and argument types are still analyzed at refresh time.
When replayed, a displayed program that needs an unpinned pre-refresh snapshot
creates a managed Delta scratch table before updating the view and drops it
after publishing the signed changes. Displaying the program does not create this table.

### Switching a filtered or limited view

While maintained incrementally, `AGGREGATE_HAVING` and `GROUP_RECOMPUTE`
views with a top-level `HAVING` keep every group in their backing table.
For `GROUP_RECOMPUTE`, an aggregate or grouping key that the `HAVING` uses but
the `SELECT` list omits is read from the hidden column that stores it. When no
stored column computes it (for example `AVG`, which is stored as a sum and a
count, or an aggregate with a `FILTER` clause), `AUTO` recomputes the view in
full and `INCREMENTAL` or `INCREMENTAL STRICT` refuses the definition.
A Top-K view (`ORDER BY ... LIMIT k [OFFSET m]`) keeps
the unlimited ordered result; the public view applies the `HAVING` filter or the
`ORDER BY ... LIMIT ... OFFSET` suffix when read. Under `FULL` the backing table
holds exactly the query result and the public view is a plain projection.
`ALTER ... SET REFRESH POLICY` switches between these layouts in place, in either
direction, including back to a view created incremental:

1. Journal the backing table's version and pin the public view, in its committed
   shape, to that version with `VERSION AS OF`.
2. Rewrite the backing table from one snapshot of the sources.
3. Point the public view at the live backing table in the new shape.

Readers see the committed result until step 3 and the new result after it, so
an `OFFSET` is never applied to an already limited result. A failed switch, or a
later command that finds the journal, restores the backing table and the public
view's committed shape, and a retry converges. `ADVANCE SOURCE VERSIONS`
journals its apply the same way. A switch of a view whose own log is older than
its log retention first commits a change to nothing and checkpoints it, so log
cleanup at the checkpoint of the switch's own commit cannot remove the version
the switch journals and pins. When log cleanup or `VACUUM` removed the journaled
version anyway, no `RESTORE` can return to it. A switch that changed the public
view's filter or limit then keeps the public view on the journaled version, so
readers fail instead of reading rows of another layout: once `VACUUM` removed
that version's files, a read refuses with `[OPENIVM_PINNED_VERSION_REMOVED]`
before it scans a file. Every later refresh of the view, or of a view that reads
it, refuses with the same condition, since neither its committed result nor its
layout can be restored. The refusals of the view's own reads and refreshes name
`DROP` and `CREATE`, and that `DROP ... CASCADE` also drops the views and streaming tables
that read it. A refresh with `spark.openivm.refresh.strictRepair.enabled`
refuses the same way: that
setting repairs lost source history, not the view's own table. `VACUUM` at its
default retention keeps
the pinned files for seven days, so `OPTIMIZE` and `VACUUM` between refreshes
leave a stopped switch readable, and the next refresh recovers it. `DROP` and
`CREATE` rebuild such a
view by any name a statement gives it, including dbt's three-part name and the
internal database a managed lakehouse reports, even though nothing resolves it:
its catalog entry still reads the backing table as of the version the switch
pinned. A `CREATE OR REPLACE` with the same definition rebuilds it where it can
redefine the view, and otherwise refuses and names `DROP` and `CREATE`. Any
other view keeps the version it recorded, which the next refresh treats as a
lag: `AUTO` recomputes the view, `INCREMENTAL STRICT` refuses and names its
rebuild, and a pinned view stays repair-required until `DROP` and `CREATE`.

An incremental consumer of the public view stays exact. In intercept mode a
consumer of a `HAVING` view receives the public diff of each refresh, while a
consumer of an incrementally maintained Top-K view is recomputed on each
refresh, as it is for a Top-K view created incremental. In CDF mode the consumer
recomputes once for the range that crosses the switch, which an
`INCREMENTAL STRICT` consumer refuses as it refuses any upstream overwrite, and
afterwards applies the public diff between the range's two snapshots.

**Output names.** The compiled program owns the `openivm_` prefix and spells
every output name as letters and digits joined by single underscores, so it
would store `_rn` as `rn`, `v__next` as `v_next` and `Order-Id` as `Order_Id`.
A view whose output names take another form stores those columns under
generated `ivm_alias_` names in its backing table, and its public view gives
them back the names the definition wrote. That covers aliases, columns read as
written and the columns of a single `*`, which CREATE writes out as the columns
it reads. Where no such mapping is proven, as for a name that two stars cover,
EXPLAIN and CREATE refuse the view with `MATERIALIZED_VIEW_OUTPUT_NAME_UNSUPPORTED`
before writing it, and name the column to alias. A view can't output
`_change_type`, `_commit_version` or `_commit_timestamp`, the columns Delta
adds to a read of a change data feed: EXPLAIN and CREATE refuse it with
`MATERIALIZED_VIEW_RESERVED_COLUMN_NAME`.

### CREATE OR REFRESH

`CREATE OR REFRESH MATERIALIZED VIEW name [clauses] [FULL] AS query` creates
an absent view or refreshes a proven, equivalent OpenIVM registration. Put
`FULL` immediately before `AS` for a one-shot `REFRESH MATERIALIZED VIEW name
FULL`; it does not change the stored refresh policy. Even with no pending
input, the full request rebuilds in place. Plain tables, substituted views,
unproven physical inputs and changed definitions are refused, not replaced.
This is not a migration or takeover command. `IF NOT EXISTS` is not allowed.

### CREATE OR REPLACE

`CREATE OR REPLACE MATERIALIZED VIEW` declares the complete desired state of a
view, so an omitted policy clause means `AUTO`. It cannot be combined with
`IF NOT EXISTS`. If the view does not exist, it behaves exactly like `CREATE`.

If the view exists with the same definition, the statement first runs the
refresh its **current** policy permits. Pending inserts are applied to the view
and its publication. A downstream reader sees those changes on its next
refresh. A Delta subscription advances its accepted inputs incrementally and
keeps rows retained under `skipChangeCommits`; it does not replace them with
the source's current snapshot. A current view can report no pending work.
Only after that refresh succeeds does the statement apply its requested policy.
Under `INCREMENTAL STRICT`, a refusal is returned without switching to `AUTO`
or advancing rows or cursors. When that refusal names `REFRESH MATERIALIZED VIEW
... FULL`, that explicit statement is the in-place rebuild, not an ordinary
restatement. A recompute that changes the columns of a backing table keeps
its partition columns, clustering, `NOT NULL` columns and `CHECK` constraints
(#451). Where this build's projection lacks a column that layout names, the view
is instead rebuilt through the redefinition, decided before anything changes,
and a switch of its policy refuses. Its refresh refuses and names that
redefinition, or, when the redefinition refuses the view, as it does when other
views read it or its database is a lakehouse that manages table locations, that
refusal and `DROP` and `CREATE` of the view and the views that read it. A
unique key the restatement declares is checked, before anything changes, on the
rows the view will hold: the definition's when it is recomputed first or its new
policy rebuilds it.
Switching between `AUTO`, `INCREMENTAL` and `INCREMENTAL STRICT` normally
retains the rows; switching to or from `FULL` rebuilds them.
The definition is the same only when all of these match the
registration:

- the query, compared as Spark SQL tokens: whitespace and comments between tokens
  are ignored, but string literals, quoted identifiers, hints and keyword case are
  compared exactly, and text the Spark lexer cannot account for exactly is
  treated as different;
- the `USING` provider, `PARTITIONED BY` and `CLUSTER BY` columns and user
  `TBLPROPERTIES`;
- the resolved source tables, their schemas and the analyzed output schema;
- in Delta CDF mode, the physical identity of each source and, at every version
  since the source version the view last consumed, of each source column the
  query reads: a source replaced by a table with the same schema (for example by
  `CREATE OR REPLACE TABLE`), a column dropped and added again, two columns that
  swapped names, or a column renamed away and back make it a redefinition even
  though the schemas match. Columns the query does not read are not compared.
  Views that pin source snapshots, and views in intercept mode, compare schemas
  only.

The same definition is still rebuilt as a redefinition when the columns of the
view's own Delta table changed after the version its last refresh recorded, as
`ALTER TABLE ... ADD COLUMNS` does: no refresh writes such a table again
(`target_contract_changed`). Other commits to that table, such as `OPTIMIZE` or
a column comment, keep the restatement in place. A view that cannot be
redefined, such as one another view reads, refuses with the recovery a refresh
names.

Any other definition is a redefinition. In Delta CDF mode, a changed query for a
view can be installed at the same location when the old and new definitions
can preserve the public relation kind. A public SQL view stays a view even if the new query would normally create a direct table. A direct table stays direct when the physical rows, types and column names are exactly the public result, even under `FULL`. A direct table cannot hide maintenance columns, apply a read-time HAVING filter or Top-K limit, or publish remapped output names.
OpenIVM uses this path when a lakehouse manages the table location or a
materialized view reads the old generation. It stages the new rows privately,
journals their source versions and the exact Delta commits, then replaces the
live schema and rows in one Delta commit without dropping the name. A plain
reader sees either generation, not a missing table. For a public SQL view,
OpenIVM first pins its projection (including HAVING and Top-K) to the old
backing version with `ALTER VIEW AS`. It installs the new backing schema and
data while that pin remains readable, then publishes the new projection over
the live backing table with `ALTER VIEW AS`. Neither name is dropped. Retrying the statement
after an interruption finishes installation from the journal. A dependent view
bound to the retired generation refuses refresh without advancing. If its stored
query still resolves and the new binding is verified, restate the reader's own
`CREATE OR REPLACE MATERIALIZED VIEW` to retain its name and history. If a used
column was removed, save its dependent definitions and retained history before
dropping and recreating it with corrected SQL.

When intercept staging, a streaming checkpoint, or an unverified reader still
belongs to the old generation, keep the target and create the replacement
under a new name. To reuse the name, first preserve history and dependent
definitions. For a
streaming reader run the named `DROP STREAMING TABLE`, or for an unbound MV
run the named `DROP MATERIALIZED VIEW`, then retry and recreate the affected
readers. For an intercept rebuild, drop and recreate the target and rebuild
its descendants. A drop can cascade; do not use it if
inputs cannot reconstruct the rows you need.

`CREATE OR REPLACE` over an unowned managed Delta table can install a direct MV
at the same location. This deliberately replaces the table's rows and schema;
it does not require them to match the query. The existing Delta UUID and
version are fenced before a private load is published in a single commit.
The name remains readable throughout, and the next OpenIVM statement can
finish a journaled publication after an interruption. This is not loss-free
adoption: to retain the existing rows and identity, use the separately named
publisher and guarded `CREATE ... IF NOT EXISTS` takeover described above.

If the new definition needs a wrapper, a single `CREATE OR REPLACE` can change
an owned direct MV or an unowned managed Delta table into a SQL view. OpenIVM
checkpoints the source cut and exact Delta generation, prepares and verifies the
new backing, then renames the old table to a private quarantine. It verifies
the quarantined UUID and version before creating the wrapper or retiring the
old table. External DDL that concurrently rebinds these names is unsupported,
as for `DROP MATERIALIZED VIEW`. On an identity mismatch, preserve the exact
quarantine named in the error; do not drop it to force a retry. The new
backing has its own Delta UUID and history. Preserve any history you need
from the old managed table before replacing it.

During staging, readers still see the old result. Between rename and wrapper
creation the public name can be missing; after a driver stop, retry an OpenIVM
statement on that name to complete the swap. A default Spark reader returns
the complete old or new result, or fails the whole read with a missing relation
or file. A reader setting `spark.sql.files.ignoreMissingFiles=true` opts into
skipping missing files and may see partial or empty results.

For an external view with no readers the new definition is built completely
at fresh physical paths, so it gets a new location and Delta table identity.
Plain Spark readers (including `CREATE TABLE AS SELECT`) continue to see the
old view while the replacement is prepared. The swap removes the old names,
publishes the new metadata, and only then registers the new table and optional
public view. A reader can get a missing-relation error during that gap, but
cannot read an unpublished replacement through either name.

The metadata write is the commit point, and it records the old data for
deletion. On a failure before it, the old definition remains authoritative. If
the driver stops during the swap, the next `CREATE OR REPLACE`, `REFRESH` or
`DROP` uses the journal to restore the old registrations before that point or
finish installing the new registrations after it. While the swap is still
running, such a command on another driver that shares the state root fails
after five seconds instead. If a journaled relation no
longer holds its recorded Delta table, recovery fails and changes nothing. The
old data is deleted only after installation. If that delete fails, the
statement still succeeds and the record stays with the view: the next
redefinition deletes the data first, and `DROP` deletes it before it removes
anything else, failing with `registration retained for retry` while the data
cannot be deleted. Only data that still holds its recorded Delta table and that
no materialized view uses is deleted. A recorded path that exists without a
`_delta_log` directory, for example after a delete that stopped partway, holds
no Delta table: its record is settled with a warning that names the path, and
its remaining files are left in place. A `_delta_log` that cannot be read keeps
the record. A failure after the commit does not roll
the published definition back.
Installation also forgets the source versions that the old definition had
consumed, as `DROP` does, so the new definition reads every source from the
snapshot its initial load used, even after a source was dropped and re-created
and its versions restarted.

A redefinition is rejected, before anything is touched, when streaming tables or materialized
views without a verified generation binding read the view, under its name or through another
catalog name or SQL view that resolves to its Delta table, either now or when
that reader was created, when either definition pins source
snapshots or keeps grouped-window state, when a source-version advance, policy
switch or pin repair is pending, when the new definition reads the view itself,
when OpenIVM does not own the view's catalog registration, or when
a managed table location requires a layout the in-place installation cannot preserve. Use `ALTER ... SET REFRESH POLICY` or
`DROP` followed by `CREATE` for those views. A switch whose pinned version no
`RESTORE` returns to can never finish, so it rejects no redefinition, which
rebuilds the view; a rejection for another reason, such as views that read it,
names `DROP ... CASCADE`, which also drops them, and `CREATE`. A
`CREATE MATERIALIZED VIEW` whose
sources resolve to the view's Delta table, under any name, waits for a running
redefinition and fails if that redefinition retired the table, and a
redefinition waits for such a `CREATE` to finish. A source that is a non-Delta
V2 table counts as reading every materialized view's Delta table. CREATE
also takes read locks for all known streaming targets in this case. It checks
their reset journals and pending DROP receipts again under lock, including
operations that outlive a catalog entry. A mixed query still checks each
resolved Delta source by physical identity, even through an alias or path.

### Interrupted CREATE

After an interrupted first CREATE, let the unchanged statement finish once,
then change the SQL. To discard the interrupted view instead, make sure that
no run can still resume it, drop its leftover managed relations
(`DROP VIEW <name>` if it exists, then `DROP TABLE <name>` or
`DROP TABLE <name>__ivm_data`), and create it with the new SQL.

If a CDF CREATE stopped after installing its public view but before registering the materialized view,
repeat the identical `CREATE MATERIALIZED VIEW IF NOT EXISTS`. The retry keeps the public view only if
its definition and properties match, it reads the original backing table, and that table's completed
CREATE proof verifies. It does not drop or replace a different view with the same name.

With the RocksDB catalog, a first CDF CREATE can also stop after recording its publication
but before registering the view. Retry the identical `CREATE MATERIALIZED VIEW IF NOT EXISTS`.
Only the original, unchanged version-zero load with a matching single-use record in the view's
state and the publication ledger can finish this way. Registration consumes that record.
An older ledger entry alone, a lost registration after success, or a later commit is not proof
of an interrupted first load. Preserve the data and state for investigation in those cases.

`DROP MATERIALIZED VIEW IF EXISTS` can find no registration and leave CREATE data in place.
Check the driver warning and verify the catalog and location before retrying. Stop competing
writers and check the table ID, history, readers, aliases and any publication. If this is an
isolated, reproducible first load, rebuild under a new name and location or have the catalog
and storage owner quarantine the original and release its name. A managed `DROP TABLE` can
delete the data. Never delete the publication ledger or shared state to force a retry.

With a Delta catalog and intercepted changes, CREATE publishes the catalog row
and then a completed-refresh witness in the view's state. If that witness write
fails, or the driver stops between the two, the next `REFRESH` of the same
generation recomputes the view once from its sources and then refreshes
incrementally again. A retried CREATE in the same driver reports that the view
exists, and `CREATE ... IF NOT EXISTS` succeeds. DROP deletes the witness, and
a witness from an earlier generation of the name is never accepted. A
relation-local `cdf` or `log` subscription cannot be recomputed this way and
keeps failing its refresh; drop and recreate it.

After the initial load, `CREATE` reads the committed Delta table ID before
publishing the view. For connection or socket timeouts and service-busy
responses such as HTTP 503, it retries only that read, not the load, after
0.5, 1 and 1.5 seconds. A missing or unreadable ID still prevents publication.

With required (`NOT NULL`) columns, the first Delta commit declares the schema
before the initial rows are written. If the driver stops, rerun the same CREATE.
For a proved, unpublished CDF load, the retry can seal an already committed
append without rewriting it. If only the empty declaration committed, it can
instead replay the original input snapshots and recorded clock, committing the
rows and seal together. Both keep the table ID and leave uncommitted Parquet
files untouched. Another catalog claim, an unproved commit, or an input cut
that cannot be replayed prevents recovery.

For a fresh CDF load without required columns, CREATE writes the direct or backing table
in a private directory when the destination supports a same-filesystem, no-overwrite
rename (local filesystem or ABFS). In a managed `Tables` layout the private directory
is under `Files`; for an absent external destination it is under the work root.
A stop before promotion leaves no partial table at the public name. Repeat CREATE to
load a fresh input cut. A stop after promotion uses the existing committed-load checks.
This does not authorize recovery of historical unlogged Parquet: if a previous
attempt left files but its Delta history is missing, CREATE refuses unless ownership
is positively established. A backing folder's name alone does not prove ownership:
CREATE can use an empty backing folder, but leaves unproven files untouched.

For an unregistered direct CDF table with required columns and only empty Delta log
directories, repeat `CREATE MATERIALIZED VIEW IF NOT EXISTS`. CREATE verifies the
target is unclaimed and installs just the pending schema in version zero before writing
any rows. It neither deletes the directories nor adopts any data.

A managed lakehouse such as Fabric registers every table folder that holds a
`_delta_log`. A CREATE cancelled before its initial load's first Delta commit
therefore leaves the view's backing table registered over a log without a commit
(an empty `_delta_log`, possibly with an empty `_staged_commits`), next to any
table format conversion output OneLake writes under `metadata/`. Every read of
that table fails. The next CREATE of the view, such as dbt's `CREATE
MATERIALIZED VIEW IF NOT EXISTS`, removes the location, drops the registration
when it is a Delta table at exactly that location, logs a warning that names
what it removed and builds the view. It reads the registration from the
metastore only, because resolving the table fails. A log that holds any file (a
commit, a checkpoint or a staged commit), a catalog row that uses the location,
a public relation or another relation registered under the backing name keeps
everything, and the CREATE fails.

## Supported RefreshTypes

| RefreshType            | Code | Strategy                                         | Reference spec         |
| ---------------------- | ---- | ------------------------------------------------ | ---------------------- |
| `AGGREGATE_GROUP`      | 0    | Keyed MERGE (additive monoid)                    | `AggregateGroupSpec`   |
| `SIMPLE_AGGREGATE`     | 1    | Scalar MERGE / UPDATE                            | `SimpleAggregateSpec`  |
| `SIMPLE_PROJECTION`    | 2    | Rowid-keyed signed MERGE                         | `SimpleProjectionSpec` |
| `FULL_REFRESH`         | 3    | `INSERT OVERWRITE`                               | `FullRefreshSpec`      |
| `AGGREGATE_HAVING`     | 4    | MERGE on data table + view wrapper               | `AggregateHavingSpec`  |
| `WINDOW_PARTITION`     | 5    | Partition-scoped DELETE+INSERT                   | `WindowPartitionSpec`  |
| `GROUP_RECOMPUTE`      | 6    | Affected-keys DELETE+INSERT                      | `GroupRecomputeSpec`   |
| `TOP_K`                | 7    | Explicit demote to `FULL_REFRESH`                | `TopKSpec`             |
| `DISTINCT_INCREMENTAL` | 8    | COUNT(\*)-monoid MERGE                           | `DistinctSpec`         |
| `SEMI_ANTI_RECOMPUTE`  | 9    | Rewritten as joins to distinct keys (see below)  | `SemiJoinStrictSpec`   |
| `CLOCK_WINDOW_RECOMPUTE` | 101 | Recompute at one recorded instant over bounded inputs, write changed rows | `ClockWindowCdfSpec` |

MIN/MAX grouped aggregates use the `AGGREGATE_GROUP` affected-groups path
(`AggregateMinMaxSpec`). N-way INNER/LEFT/RIGHT/FULL OUTER joins ride on the
AGGREGATE_GROUP or SIMPLE_PROJECTION path (`JoinsSpec`). MV-over-MV chains are
supported at depth ≤ 2 (`ChainedSpec`); depth > 2 is out of scope.

`IN (SELECT ...)`, `EXISTS`, `NOT EXISTS`, `NOT IN`, `LEFT SEMI JOIN` and
`LEFT ANTI JOIN` are maintained as joins (`SemiJoinStrictSpec`,
`AntiJoinStrictSpec`). CREATE writes each one as a join of the one table it
filters to the distinct keys of its subquery: an inner join for a semi-join, and
a left join that keeps the rows without a match for an anti-join. The table keeps
its alias and columns, so `*` and `struct(*)` read the same columns, and
duplicate subquery rows never repeat a row. An anti-join may compare several
columns, and so may a `NOT IN` whose compared columns are kept from being NULL
on both sides, for example with `IS NOT NULL`. For a single compared column, a
NULL in the subquery removes every row, and a NULL value is removed while the
subquery returns any row. When the query as written would be recomputed in full,
CREATE keeps this form as the view's query if it is incrementally maintainable. A
query that already refreshes incrementally, or that reads the clock, keeps its
own form. `EXPLAIN` reports the same verdict.

A subquery can be correlated only through equalities, which may compare
expressions such as `b.k = lower(a.k)` or match NULLs with `<=>`. `INCREMENTAL
STRICT` refuses with `OPERATOR_NOT_INCREMENTALIZABLE`, naming the fix, a semi- or
anti-join that correlates through anything else, sits under `OR`, `NOT` or
`CASE` or in `HAVING`, compares columns of more than one table or of a table an
outer join pads with NULLs, correlates a subquery that aggregates, deduplicates
or limits rows, compares subquery values as a type that can make two of them
equal or through an implicit cast, or is a `NOT IN` that compares values that
can be NULL with a correlated subquery, or matches NULLs
with `<=>` between two nullable columns. It also refuses a query that keeps rows
through more than one anti-join or `NOT IN` that the compiler can't maintain
together, as in a query without `DISTINCT` or `GROUP BY` above them; split it
into a view per anti-join.

In CDF mode, STRICT also maintains a nullable tuple `NOT IN` between two
distinct sources when the projection and comparisons use plain columns, each
pair has the same supported exact type, and the view outputs at least one
compared column. A right tuple blocks a left tuple unless some coordinate is
known to differ. A right-side change revisits the left keys compatible with
either change image; deleting the last blocker restores all left copies.
The target change feed contains only the projected copies gained or lost.
Unchanged rows sharing a projected key do not produce change images.
Other nullable tuple shapes remain refused ([#423](https://github.com/openivm/openivm-spark/issues/423)).

A `DISTINCT` that the query reads below its output, such as
`JOIN (SELECT DISTINCT k FROM t)` or the distinct keys a semi-join is written as,
changes the view only when a value gains its first row or loses its last. A
refresh counts each changed value's rows in that `DISTINCT`'s input at the
refresh's current state of its source, the same table, snapshot or view the rest
of the program reads, and applies only those changes in membership
(`DistinctLookupMembershipSpec`). Deleting one of two duplicates keeps the value,
and deleting both removes it once. This holds for a `DISTINCT` that reads one
table or view row by row, through filters and projections.

An aggregate over the groups of another, such as
`SELECT COUNT(*) FROM (SELECT g, SUM(i) AS u FROM t GROUP BY g) s` or the same
over a CTE, changes by those groups' rows: a refresh reads each group a change
touches at the refresh's current state of its source, and applies its
aggregates before the change as removed and after it as added
(`GroupedInputAggregateSpec`). A row inserted into a group that exists leaves the
count of groups as it was
([#495](https://github.com/openivm/openivm-spark/issues/495)). This holds for an
inner aggregate that reads one table or view row by row, through filters and
projections, and whose groups the query keeps. Otherwise, as through a `HAVING`
or a filter on the inner groups, over another aggregate or over a union, a
refresh recomputes the view after a change with reason `nested_group_change`,
and CREATE, `ALTER ... SET REFRESH POLICY` and `EXPLAIN` refuse it under
`INCREMENTAL STRICT`. Aggregate the inner groups in a materialized view of its
own and aggregate that view instead. A view that plans as `GROUP_RECOMPUTE`,
such as one that groups the inner groups again by a key, joins them to another
table or aggregates the groups of a join, already recomputes the groups a change
reaches and keeps its plan.

A row-level (`SIMPLE_PROJECTION`) view also recomputes in full under `AUTO`, and
`INCREMENTAL STRICT` refuses it, when it tests a `LEFT JOIN`'s right side for
`NULL` in a way its program misses: a column the join doesn't compare, of a right
side that deduplicates or groups (`outer_join_null_test`), or the right sides of
more than one `LEFT JOIN` (`several_anti_joins`). Test a column the join compares
instead, or keep one such join per view; `DISTINCT` or `GROUP BY` above the joins
keeps the view incremental.
[#383](https://github.com/openivm/openivm-spark/issues/383) tracks maintaining
them exactly.

A view that keeps a count for each of its rows, as `SELECT DISTINCT` does
(`AGGREGATE_GROUP`), over a join to the distinct rows of a lookup (a `DISTINCT`
subquery, one grouped by its columns alone, or an `IN` or `EXISTS` subquery
written as one) that a refresh can't count that way, such as a `DISTINCT` over a
join, a union, a window or another `DISTINCT`, has a program that takes a change
in how many rows of the lookup share a key for a change in whether the key is
there ([#444](https://github.com/openivm/openivm-spark/issues/444)). A row-level
view that keeps the rows a deduplicated lookup doesn't match also misses the
rows a change to the lookup moves when the join compares a column the lookup
computes, such as `lower(k)`
([#443](https://github.com/openivm/openivm-spark/issues/443)), unless the
refresh traces the change itself. A refresh
recomputes such a view when its lookup changed, with reason
`deduplicated_lookup_count` or `computed_lookup_null_test`, and refreshes it
incrementally when only its other inputs changed. `ADVANCE SOURCE VERSIONS`
refuses such a change to a pinned lookup instead of recomputing. CREATE, `ALTER
... SET REFRESH POLICY` and `EXPLAIN` refuse it under `INCREMENTAL STRICT`, which
would refuse each such recompute. In CDF mode, `INCREMENTAL STRICT` accepts the
anti-join on a computed column, whose refresh keeps it exact, and keeps a count
over materialized views that compare their columns as they are incremental when
its refresh keys a change to the groups it reaches: the count has one join, no
window, union or subquery, and a column it groups by either binds through the
join's equalities or is anchored by the one equality of an inner join. It refuses
the others, such as a lookup over a join of views, a second join or two
equalities that no grouped column binds through, whose every refresh after the
lookup changed would recompute
([#542](https://github.com/openivm/openivm-spark/issues/542)). On a Fabric
lakehouse it finds each input view by the published schema too, so `dbo` admits
what `default` admits
([#536](https://github.com/openivm/openivm-spark/issues/536)). In intercept
mode, a refresh traces a lookup change to the rows it moves, under `AUTO` and
`INCREMENTAL STRICT`, when the view `LEFT JOIN`s one table or view to lookups on
the right, each reading one table or view row by row, by equalities only, the
first comparing a column the view outputs as it is. It evaluates the lookup's
computed column over both images of the staged lookup rows, then replaces the
rows of the preserved keys they reach at the collected cut. Deduplicate the
lookup, or compute the compared column, in a materialized view of its own and
join that view instead (`DeduplicatedLookupSpec`,
`DeduplicatedLookupKeysCdfSpec`).

When an `AGGREGATE_GROUP` or `AGGREGATE_HAVING` refresh recomputes its affected
groups, it applies them to the view's table in one `MERGE`: a group that no
longer exists is deleted, a remaining group is replaced and a new group is
inserted, all in one commit. Every committed version of the table therefore holds
every group, so a reader of any version, such as the SQL analytics endpoint or a
Direct Lake model framed at it, never sees affected groups missing. In the
table's change feed a remaining group appears as update images, or, for a view
with a consumer whose program inserts the recomputed groups, as a deleted and an
inserted row; both net to the same change. When a refresh changes a group whose
keys are all NULL, that `MERGE` rewrites the files it touches instead of writing
deletion vectors. The recompute program keeps its separate delete and upsert, and
the refresh profile records `atomic_group_apply_eligibility`, when a key is not
boolean, integral, decimal, string, binary, date or timestamp
(`rejected=group_key_schema`), when Spark cannot prove the key unique in the
recomputed groups (`rejected=group_key_not_unique`), or when the recomputed
groups read the view's own table (`rejected=replacement_reads_target`). The
snapshot program keeps its separate delete and insert when the inserted rows read
the view's own table. See `AtomicGroupPublishSpec`.

An aggregate without `GROUP BY` keeps its one row, and any projection of it,
incrementally. A `WHERE` or `HAVING` that filters that row, or a `UNION ALL` of
such aggregates, decides whether the row is output at all, which the
`SIMPLE_AGGREGATE` program can't maintain: `INCREMENTAL STRICT` refuses it, and
`AUTO` recomputes it in full with reason `whole_aggregate_operator`
(`SimpleAggregateFilterSpec`). Filter the aggregate in the query that reads the
view instead.

A `SIMPLE_AGGREGATE` refresh with `MIN` or `MAX` recomputes the view's one row
from the source, and one with `AVG` derives the average from its running sums
in a second update. Refresh publishes either as one `MERGE` that replaces the
stored row (#338), so a reader of any version never sees the view empty, or new
counts and sums beside the old average. `SUM`, `AVG` and `STDDEV` over `FLOAT`
or `DOUBLE` also recompute the row from the source between the two updates; that
recompute joins the same `MERGE`, so no version holds sums it has yet to correct.
In the table's change feed the refresh appears as a deleted and an inserted row.
A `DECIMAL` sum that an update widens is cast to its column's type, as the
update stores it. The updates stay separate when one changes the type of any other
value the next reads. See `ScalarPublishSpec` and `FloatScalarPublishSpec`.

A `DECIMAL` `SUM`, and the sum behind a `DECIMAL` `AVG`, keeps its additive
update until it passes its type's range. With `spark.sql.ansi.enabled=false` the
view's query then returns NULL, and the exact sum once the sum is back in range;
a refresh used to read the NULL an overflowing addition returns as no change, and
silently stored the old sum or restarted it from the next batch. Every write of
such a sum now fails before the refresh writes when a batch's sum or the new sum
overflows, when the new sum does not fit its column, or when the stored sum is a
NULL that an earlier overflow, or `CREATE`, left beside a non-zero count. An
`AUTO` view then recomputes from its query in one commit, storing the NULL the
query returns, and recomputes again while a refresh changes a group whose stored
sum is unknown; once the sum is back, it applies its changes again. An
`INCREMENTAL STRICT` view refuses with `DecimalSumOverflowException`, keeps its
rows and its pending changes, and refreshes again once they bring the sum back in
range, unless `CREATE` stored it unknown. With ANSI on, Spark fails the
overflowing addition itself, as it fails the query, and the view keeps its rows.
The refresh profile records `decimal_sum_guard` for a guarded program and
`decimal_sum_overflow` for a refresh it stopped. See `DecimalOverflowRefreshSpec`.

A `DECIMAL` `SUM`, and the sum behind a `DECIMAL` `AVG`, with more than 6
fractional digits keeps every digit (#345). With
`spark.sql.decimalOperations.allowPrecisionLoss=true`, Spark's default, a
`DECIMAL` result that would need more than 38 digits keeps its integer digits and
rounds its fraction, to as few as 6 digits. A batch's sum multiplied each change
by its multiplicity, an `INT`, and `DECIMAL(28,8)` times an `INT` is
`DECIMAL(38,7)`; the stored sum plus the batch's was `DECIMAL(38,6)`. Each
refresh rounded the whole stored sum, under every policy, and a later change
smaller than half its last kept digit vanished. A refresh now subtracts a change
whose multiplicity is -1 from 0, as Spark 4 rounds a negated `DECIMAL` to 34
digits, multiplies a larger multiplicity in a type narrow enough to keep the
scale, and adds two values of `DECIMAL(37, s)` in `DECIMAL(38, s)`, which needs
no rounding. A larger value adds the way Spark does
when its rounding keeps every digit, and otherwise the refresh recomputes the
view, or refuses under `INCREMENTAL STRICT`, as it does for an overflow. Spark
rounds any sum of two non-zero `DECIMAL(38,38)` values, so a sum of that type
recomputes or refuses the same way unless one of them is 0. A sum
with 6 or fewer fractional digits keeps the program's arithmetic, which Spark
does not round. See `DecimalScaleRefreshSpec`.

A refresh that empties a `GROUP BY` group or a `SELECT DISTINCT` row deletes it
in the same `MERGE` that applies the change, under every policy and in both
change-feed modes. The compiled program ends with a delete of the rows whose
counts reached zero, and the refresh can follow it with one more; both become
clauses of that `MERGE`. It deletes a group whose count the change brings to
zero and does not insert a new group whose change nets to zero. If the table
already holds such a row, for example from an earlier version that stopped
between the `MERGE` and the delete, the same `MERGE` deletes it too. Every
committed version of the view's table therefore holds only the definition's
groups: a reader never sees an emptied group as a row with a zero count and
blank totals. A NULL or zero sum or a zero conditional count does not remove a
nonempty group. When the change touches a group whose keys are all NULL, or the
`MERGE` deletes rows an earlier version left, it rewrites the files it touches
instead of writing deletion vectors. A program whose `MERGE` and delete Spark
cannot combine exactly keeps the separate delete. The refresh profile records
`empty_group_fold` for each combined `MERGE`. These guarantees cover row changes,
not catalog publication or `state_lag` recovery. See `ZeroCountGroupPublishSpec`.

Adding signed changes to a stored floating-point sum can give a different
result from summing the rows, even without deletes. `AGGREGATE_GROUP` and
`SIMPLE_AGGREGATE` views therefore recompute `SUM`, `AVG` and `STDDEV` over
`FLOAT` or `DOUBLE` from the source for every group a refresh changes; insert-only
batches take the same path. Integer and `DECIMAL` sums keep the additive update,
while an `AVG` of integers sums them in `DOUBLE`, as Spark does (#390), and is
recomputed like an `AVG` of `DOUBLE` values.
The refresh reads the source again for the changed groups and publishes their
recomputed rows in the one `MERGE` that applies the change, deletes the groups
it emptied and inserts the new ones, so no version holds a sum the recompute has
yet to correct or an emptied group (`FloatGroupPublishSpec`). The refresh profile
records `floating_repair_fold` for that `MERGE`. The recompute runs as a second
`MERGE`, followed by the delete of emptied groups, when Spark cannot prove the
recomputed groups unique on keys that compare exactly (`rejected=group_key_schema`
or `rejected=group_key_not_unique`) or they read the view's own table
(`rejected=repair_reads_target`).

The recompute, and the initial load at `CREATE`, compute `STDDEV`, `STDDEV_POP`,
`VARIANCE` and `VAR_POP` with Spark's own aggregates over the group's rows, as
the definition does. Deriving them from the stored count, sum and sum of squares
by the textbook formula differs from Spark's result in the last digits for some
inputs, `INT` among them (#341). A scalar view keeps the recomputed values
instead of deriving them again from its sums.

`AVG` over a `DECIMAL` value is Spark's own average (#343). The compiler derives
an average from its stored sum and count in `DOUBLE`, which differs from Spark's
`DECIMAL` result once the average needs about 17 significant digits: the
sub-cent digits of a `DECIMAL(18,2)` average from 10^10, and its cents from
10^14. A view created from this release stores each output column that is `AVG`
of a `DECIMAL` value in Spark's result type, `DECIMAL(p+4,s+4)`, and the initial
load and every refresh divide the exact sum by the count as Spark's `AVG` does,
with its rounding and, under ANSI mode, its overflow error. A view created
before keeps storing the average as `DOUBLE`, and keeps its `DOUBLE`
arithmetic, until `DROP` and `CREATE`, a `CREATE OR REPLACE` that changes the
definition, or `SET REFRESH POLICY FULL` and back rebuilds it. Restating the
same definition keeps the view, and no refresh changes its schema. A second or
third `AVG` of the same argument shares the first one's stored sum and count,
and is stored and derived the same way, and so is an average that a refresh
statement computes once and renames into its column, as a view over a common
table expression does (#496). An earlier build kept such a further average in
`DOUBLE`; its views are rebuilt once with reason `projection_changed`, as
described above. A value of the view's rows that computes over such an average
without being one, such as `ROUND(AVG(x), 2)`, `CAST(AVG(x) AS DECIMAL(18,2))`,
`COALESCE(AVG(x), 0)` or `CASE WHEN AVG(x) >= 0.025 THEN 1 ELSE 0 END`, applies
its function to the exact average, at CREATE and after every refresh, and the
view stores it at the type Spark gives it (#497). A value of another type,
such as `CAST(AVG(x) AS FLOAT)`, casts the exact average, and arithmetic over
such a value, such as `ROUND(AVG(x), 2) * 100`, applies its call to the exact
average too. An
earlier build applied the function to the `DOUBLE` derivation, which a
boundary rounds or compares the other way: six values averaging exactly
0.025 gave `ROUND(AVG(x), 2)` = 0.02 where Spark gives 0.03. Its views are
rebuilt once with reason `projection_changed`, even where the stored type is
the same. In a view that filters its groups with `HAVING`, or orders its rows
by a computed expression, such a value keeps the native evaluation, as a sum
or difference over an average there does; a view that orders and limits its
rows by output names or positions, as a top-k view does, keeps it exact. A
refresh statement that would still derive a
stored `DECIMAL` average in `DOUBLE` fails before it writes. See
`DecimalAverageSpec`, `RepeatedAverageCdfSpec` and `NestedAverageCdfSpec`.

`AVG` over an integral value, from `TINYINT` to `BIGINT`, sums the values in
`DOUBLE`, as Spark's `AVG` does (#390). The compiler kept that sum in the
values' own type. With ANSI mode off, a group whose `BIGINT` total passed the
type's range, such as six epoch-nanosecond timestamps, stored an average with
the wrong sign; with ANSI mode on, `CREATE` failed with an overflow. A view now
stores the sum in `DOUBLE` and recomputes every group a refresh changes, as for
an `AVG` of `DOUBLE` values, so a deletion that brings a group's total back into
range returns Spark's average too. An average in `HAVING` or `ORDER BY` that
Spark resolves to one in the select list sums the same way. A `DISTINCT`
average keeps its values as written, since two integers can cast to one
`DOUBLE`. A view created before is rebuilt once, as described above. See
`AverageIntegralSpec`.

A `DECIMAL` product or quotient stores the type and digits Spark gives it
(#353). The compiler typed them by DuckDB's rules: it widened one operand of a
product to the other's width, so `x * -1` over `DECIMAL(38,18)` was
`DECIMAL(38,6)` where Spark's is `DECIMAL(38,16)`, and it divided `DECIMAL`
values as `DOUBLE`. `CREATE` stored those types, so a view held fewer digits
than its query returns and a filter on a product kept rows the query rejects; on
Spark 3.5, which compares the stored `DECIMAL(38,6)` with a refresh's
`DECIMAL(38,16)` at the latter, each delete or update also left the old row
behind. Each product and quotient of row values or of aggregates now reaches the
compiler as a value of Spark's type, and the initial load and every refresh
compute it with Spark's arithmetic: each `DECIMAL` aggregate at the type Spark
gives it, and an `AVG` of a `DECIMAL` as Spark's average of the exact sum and
count. A projection refresh nets and removes changed rows at the types its table
stores, so a view created before keeps removing the rows a change replaces, and
keeps its stored types and digits until `DROP` and `CREATE` rebuild it. See
`DecimalArithmeticRefreshSpec`.

`DECIMAL` arithmetic over a window aggregate, such as
`SUM(p) OVER w * 100.0 / NULLIF(SUM(b) OVER w, 0)`, also holds the value Spark
computes (#398). The compiler typed it by its own rules: it divided by a window
`SUM` in `DOUBLE` and multiplied a `DECIMAL` window `AVG` in `DOUBLE`, so
`CREATE` and each partition a refresh recomputed stored other last digits than
the query. Such arithmetic now reaches the compiler as a value of Spark's type
whose inputs are the window aggregates themselves: the compiler still computes
each window, so the view keeps `WINDOW_PARTITION`, and Spark evaluates the
arithmetic over them. See `WindowDecimalArithmeticSpec`.

A `DECIMAL` sum or difference of aggregates holds the value Spark computes
(#375). Spark rounds each step: two sums of `DECIMAL(38,18)` add in
`DECIMAL(38,17)`, and adding a third rounds to `DECIMAL(38,16)`. A refresh
derives such a column from the aggregates the view's table keeps, and the
`DECIMAL` sum guard added all of them exactly and rounded once, so
`SUM(a) + SUM(b) + SUM(c)`, or `(SUM(a) + SUM(b)) * 2`, could differ from the
query in its last digit. The guard now computes exactly only each aggregate's
own addition of a change, and Spark evaluates the arithmetic between them as
the query does, reading each aggregate at the type Spark gives it. A change's
sum is `DECIMAL(38, s)`, so `SUM(e) - SUM(f)` over `DECIMAL(20,10)` rounded to
9 places after an `INSERT` even before. An `AVG` of a `DECIMAL` inside one, as
in `SUM(a) + AVG(b)`,
was derived in `DOUBLE` from `CREATE` on. Among a view's output rows such a sum
or difference now reaches the compiler as a value of Spark's type, like a
product, so the average is Spark's own; under a `HAVING`, `ORDER BY` or `LIMIT`
it keeps the `DOUBLE` derivation, as `ROUND(AVG(x), 2)` does. See
`DecimalAggregateArithmeticSpec`.

A `DECIMAL` sum or difference whose operands the compiler types apart from
Spark holds the value Spark computes (#388). The compiler sums a
`DECIMAL(p, s)` in `DECIMAL(38, s)` and integers in `HUGEINT`, and adds or
subtracts at a common type of at most 38 digits, to which it casts an operand
of another scale or of fewer digits. Spark adds a carry digit to such a cast
operand, so where the common type has 38 digits it dropped a fractional digit:
over a `DECIMAL(20,10)` `e` and a `DECIMAL(18,8)` `p`, `SUM(e) - SUM(p)` was
stored as `DECIMAL(38,9)` where the query returns `DECIMAL(31,10)`, from
`CREATE` on. So were a `SUM` beside a narrower aggregate or constant, such as
`SUM(p) + 0.0000000001` or `SUM(e) - MAX(r)` over a `DECIMAL(12,10)` `r`, a
`SUM` of integers beside a `DECIMAL`, a difference of window `SUM`s or of a
subquery's sums, and a difference of rows whose common type has 38 digits, such
as `x - y` of a `DECIMAL(37,10)` and a `DECIMAL(27,8)`, in a projection, a
filter or the argument of an aggregate. Each such sum or difference now
reaches the compiler as a value of Spark's type, so the initial load and every
refresh compute it as the query does, and the view keeps its refresh type.
Sums of one type keep the compiler's arithmetic. An output that a `HAVING`
reads or repeats holds Spark's value too: the view evaluates its `HAVING` over
the stored outputs as Spark does, so the clause filters on that value, and the
view keeps its refresh type, such as `AGGREGATE_HAVING` (#411).

Below 38 digits Spark keeps the value of such a sum or difference but gives it
an integer digit more than the query's type, so the view stored the column
wider (#427): `MAX(e) - MIN(p)` as `DECIMAL(22,10)` where the query returns
`DECIMAL(21,10)`, `SUM(e - p)` as `DECIMAL(32,10)`, and `SUM(m) + SUM(c)` of a
`DECIMAL(18,2)` and a `DECIMAL(20,4)` as `DECIMAL(38,4)` where the query
returns `DECIMAL(31,4)`, as were `e - p` in a projection and a difference of
window aggregates. Such a sum or difference now takes the same marker where the
view stores it, an output that a `HAVING` reads or repeats included (#411), and
the view keeps its refresh type; in a filter, a join condition or an ordering,
which store no value, it keeps the compiler's arithmetic. See
`DecimalMixedScaleSpec`.

Such a sum or difference of aggregates was stored at the compiler's type, and
so rounded, wherever it sat outside the aggregate whose rows the view outputs
(#489). The prepass finds that aggregate from the query's root through
projections, filters, derived tables, ordering and limits, and stopped at a
CTE, so `WITH h AS (SELECT g, SUM(e) - SUM(p) AS u FROM t GROUP BY g) SELECT
g, u FROM h` stored `DECIMAL(38,9)` where the query returns `DECIMAL(31,10)`,
and a `HAVING` over such a value dropped rows. Only that aggregate took
markers, so the same sum in any other aggregate was rounded too: under a join
or a union, such as a CTE read twice in a self-join, under a window, inside
another aggregate, or in a subquery. Every refresh of such a view stayed
incremental. The prepass now reads a CTE as the derived table it stands for,
and every other aggregate takes the same markers, which refresh evaluates as
Spark does, as does a `HAVING` of such an aggregate that repeats one of its
outputs. A CTE whose `HAVING` repeats a sum the native types round, which
refreshed incrementally and dropped rows, is now handled as the same query
without the CTE: its outputs hold Spark's value, which its `HAVING` filters on
(#411). See `DecimalAggregateArithmeticSpec`.

On Spark 4.1 a negated `DECIMAL` wider than 34 digits holds the value Spark
4.1 computes (#350). Spark 4.1 rounds `-x` and `abs(x)` of such a value to 34
significant digits (SPARK-45438), while Spark 3.5 and the compiler negate
exactly. The compiler folded a negated constant to its exact value and moved a
negation compared with a constant onto the constant, and a view that applies its
`HAVING` when read printed a negated literal there as a negative literal. So on
Spark 4.1 a filter, `HAVING`, `CASE` or join condition on `-x` or on
`-(<literal>)`, and a constant column of one, kept other rows than the query; a
change-feed projection with a negated constant also failed every refresh after
its first delete. Spark now folds each such constant, a negation compared with a
constant reaches the compiler as a value it cannot move, and the view's `HAVING`
keeps the negation, so the initial load, every refresh and every read evaluate
it as Spark does. A definition Spark cannot evaluate fails `CREATE`, as
under `REFRESH POLICY FULL`. A view created on Spark 4.1 before this change keeps
the rows it stored until `DROP` and `CREATE` rebuild it. See
`DecimalNegationRefreshSpec`.

On Spark 4.1 a `COALESCE`, `IFNULL`, `IF`, `CASE`, `GREATEST` or `LEAST` of a
`DECIMAL` with more than 28 fractional digits and an integer holds the value
Spark 4.1 computes (#364). Spark 4 types `COALESCE(x, 0)` over `DECIMAL(38,30)` as
`DECIMAL(38,28)`, keeping the integer's digits, so it rounds each row before a
`SUM`; Spark 3.5 and the compiler keep `x`'s scale. So on Spark 4.1 a view that
sums `COALESCE(x, 0)` stored another last digit than its query, or failed
`CREATE` with an overflow where Spark's `DECIMAL(38,28)` holds the sum. Each such
expression now reaches the compiler as a value of Spark's type, so the initial
load and every refresh evaluate it as Spark does. On both lines, such a call
whose `DECIMAL` values need more than 38 digits at one type, as
`LEAST(x, y)` of a
`DECIMAL(38,30)` `x` and a `DECIMAL(38,18)` `y` does, also holds Spark's value:
Spark 3.5 keeps the larger scale where the compiler kept the integer digits and
rounded `x`. See `DecimalCoalesceRefreshSpec`.

A `DECIMAL` sum or difference over rows whose operands need more than 38
digits at one type holds the value Spark computes (#364). Spark keeps their
integer digits and rounds the fraction, so `x + i` of a `DECIMAL(38,30)` `x`
and an `INT` `i` is `DECIMAL(38,27)`. The compiler cast both operands to `DECIMAL(38,30)`
instead, which has no room for an `INT` of ten digits. With ANSI mode off a view
stored `NULL` for such a value, or left out a row a filter on it keeps, where
its query returns the value, and with ANSI mode on `CREATE` failed. Each such
sum or difference, in a projection, a filter, a grouping key or the argument of
an aggregate, now reaches the compiler as a value of Spark's type. A sum or
difference of aggregates keeps its own derivation (#375). See
`DecimalIntegerOperandSpec`.

A view that compares, computes or combines a `STRING` with a number, date or
boolean returns the rows its query returns. Spark converts such a mix through
casts it adds, at types that depend on ANSI mode, but the compiler bound the
definition by DuckDB's rules. It refused most such mixes, so
`INCREMENTAL STRICT` refused `WHERE branchid > 0` over a `STRING` column
(`compile_failed`) and `AUTO` recomputed the view in full. It cast the others
its own way: without ANSI mode, `k IN (1, 2)` compared numbers where Spark
compares the strings `'1'` and `'2'`, and a refresh matched `n = '5.7'` with 6
where the initial load, like Spark, matched 5. Each such cast now reaches the
compiler written out at Spark's type, and a constant as the value Spark
computes. The initial load and every refresh evaluate filters, join keys,
projections and aggregates as the query does: an invalid string becomes `NULL`,
or fails the statement under ANSI mode, where it does in the query. Rows an
earlier build stored with other casts stay until `SET REFRESH POLICY FULL`
followed by an incremental policy, a same-SQL `CREATE OR REPLACE`, or `DROP` and
`CREATE` rebuilds the view. See `ImplicitCastFilterRefreshSpec` and
`ImplicitCastProjectionRefreshSpec`.

A `SIMPLE_PROJECTION` counts and replaces copies of `-0.0` and `0.0`
separately, so each stored copy keeps the sign of its source value.

A bounded window replacement binds each affected partition key as an exact
value: text as its UTF-8 bytes, a timestamp as microseconds and a date as
epoch days. String escaping, the session time zone and the JVM time zone
cannot change which partition it replaces. A `FLOAT` or `DOUBLE` key is typed
exactly, and a zero key is matched as the range from `-0.0` to `0.0`: Spark
puts both zeros in one partition, but a Parquet dictionary filter on an
equality treats them as different values and would skip rows holding `-0.0`.

A projected boolean flag based on `current_timestamp()` or `now()` can use
`calendar_flag_repair` when its inputs are stored and its partition keys are
stable. Each refresh checks for flag changes, including within one day, at
the recorded instant. Timestamp-based integer ages do not use this fallback.

A calendar repair with a proven direct temporal lookup can keep the owner
and date together. Both change images are checked against the original
interval boundaries, including open ends. Other lookups keep the broader
repair when that narrower scope cannot be proven.

### Stored groups

When a CDF refresh depends on prior groups, a new driver replays the recorded
cut before applying changes. This includes STRING groups behind CTEs and
clocked grouped repairs at the previous evaluation instant. A Delta subscription
uses its accepted rows, not just the physical snapshot. A mismatch refuses
`INCREMENTAL STRICT` before changing rows or cursors. After a fresh, single-commit
CTAS using strict file reads, the creating driver can reuse its pinned cut on
the first grouped refresh. The proof is specific to the build, target version,
input identities and versions, query, clock and subscription state. Reused or
recovered loads do not establish it. A durable proof for clocked groups also
covers the definitions of the catalog views the query reads. If a definition
changes or its text is unavailable, the next grouped repair checks the stored
rows again before using them.

For eligible clocked groups over pinned Delta snapshots, CREATE also saves the
proof with the source cursors, so a new driver can reuse it. Partitioned tables,
CHAR/VARCHAR, floating-point or nested output, and timestamps written at
millisecond precision still require the row check. The CREATE proof
requires the original Delta table at version zero; even a row-preserving target
commit takes the existing check path. A proof saved by a later refresh can
survive a verified row-preserving maintenance suffix.

For a direct DOUBLE-valued `SUM` or `AVG`, the proof bounds summation roundoff
by the group's non-null count and sum of absolute inputs. The rounding evidence
and expected public row come from the same evaluation: pruning a sibling
`COUNT(DISTINCT ...)` could otherwise change the order of addition. When a
projection or lookup hides the full group key, a visible key can supply
evidence only if it identifies one replay row. Ambiguous keys compare exactly.
The proof does not relax comparisons of ranks, computed expressions,
row multiplicity, or other columns. Changes inside the bound cannot be
distinguished from rounding by the sum alone.

## Pinning a run's evaluation clock

Set `spark.openivm.evaluationClock.instant` to one ISO-8601 instant (for
example, the run's UTC start time) in each session before CREATE, EXPLAIN
CREATE or REFRESH. Clear it after the run. Only clocks OpenIVM binds use
this instant, at microsecond precision; ordinary Spark SQL is unaffected.
`evaluation_clock.pinned` in refresh evidence identifies a matching pin.
Set the same key to `application` to pin all sessions to the Spark application
start time for the lifetime of that application. The command rejects future
pins. Only explicit ISO-8601 pins expire when they reach
`spark.openivm.evaluationClock.maxAgeSeconds` (default 3600 seconds).
REFRESH rejects a pin earlier than the view's recorded clock. Without a
pin, statements use the normal evaluation clock.

With CDF change propagation, clocked queries without source tables also support
`INCREMENTAL STRICT`: literal rows, `VALUES`, `UNION ALL` and `range()` use the same bound clock.
A refresh at the same instant writes nothing; a later instant compares the
new rows with the stored rows and publishes only their difference, including
change-feed rows for dependent views. To preserve exact duplicate counts, a
source-free `INCREMENTAL STRICT` clock requires an unpartitioned, unclustered
view with comparable scalar columns (no `CHAR` or `VARCHAR`), CDF enabled
and a Delta protocol supported by the exact writer. These checks include
session defaults and declared table properties. Leave both Delta idempotent
DML settings (`spark.databricks.delta.write.txnAppId` and
`spark.databricks.delta.write.txnVersion`) unset. Other nondeterministic expressions,
such as `rand()` and `uuid()`, remain refused.

## Clock windows (`CLOCK_WINDOW_RECOMPUTE`)

A view that reads `current_timestamp()`, `now()` or `current_date()` anywhere
(its SELECT list, joins, GROUP BY, windows or filters) can use `INCREMENTAL` and
`INCREMENTAL STRICT` as a last resort. Every exact clocked strategy above is
tried first and keeps the views it accepts. Otherwise the view qualifies when
every input is bounded:

- **By a clock window**: the input's rows reach the result only through a lower
  bound that reads only the clock and never decreases as it advances, such as
  `t >= current_timestamp() - INTERVAL 168 HOURS`,
  `t >= CAST(current_date() AS TIMESTAMP) - INTERVAL 12 HOURS`,
  `day_key >= DATE_FORMAT(DATE_SUB(current_date(), 7), 'yyyyMMdd')`,
  `snapshot_date >= ADD_MONTHS(DATE_SUB(current_date(), 1), -12)` or
  `BETWEEN ... AND current_timestamp()`. Month arithmetic with a constant count
  (`ADD_MONTHS`, `- INTERVAL 1 MONTH`) qualifies: a day past the target month's
  end clamps to its last day, so a later clock never gives an earlier start.
  The same bound beside `row IS NULL`, such as
  `valid_to IS NULL OR valid_to >= CAST(DATE_SUB(current_date(), 7) AS TIMESTAMP)`,
  also qualifies and keeps the rows without a value, such as intervals that have
  not ended; it moves below neither the null-extended side of an outer join nor
  a window ordered by that column. So does an OR of such bounds on different
  columns, such as `event_date >= DATE_SUB(current_date(), 27) OR seen_at >=
  CAST(DATE_SUB(current_date(), 27) AS TIMESTAMP)`, which admits a row when
  either column is recent; the bound of each branch may sit beside other
  conditions, such as an upper end.
  Clock values of a one-row CTE joined to
  the input count too. The bound reaches each scan through projections, filters,
  UNION ALL branches, joins, GROUP BY keys, window partition keys, windows whose
  frame starts at the current row of an ascending first key (such as `LEAD`), and
  inequality join conditions (`i.t >= L AND i.t <= d.deleted_at` bounds `d`),
  also through a function of the bounded side that never decreases, such as a
  lookback: `e.t >= CAST(d.day AS TIMESTAMP) - INTERVAL 28 DAYS` bounds `e` by
  the window of `d.day`, 28 days earlier.
- **As a lookup**: an input that no window bounds, such as a dimension or a
  small state view, is read whole. `CREATE` refuses one whose current Delta
  snapshot is larger than `spark.openivm.clockWindow.maxLookupBytes` (default
  `16m`) with `CLOCK_WINDOW_LOOKUP_TOO_LARGE`, naming the input and its size.
  Where a view keeps aggregates of such inputs as state (see below), the error
  also says why it keeps none of this one, such as `avg(x)`, an expression of
  aggregates, or a join before the aggregate; `EXPLAIN CREATE` and refresh
  evidence give that reason as the lookup's `not_maintained_because`. A clock
  reason beside the error then says the clock can stay where it is, since only
  the input's size refuses the view. A
  refresh always runs; refresh evidence records each lookup's `lookup_bytes`
  and marks one that has since outgrown the limit `oversized`. A view that
  reads a larger input whole on purpose sets its own limit, such as
  `TBLPROPERTIES ('openivm.clockWindow.maxLookupBytes' = '1g')`. `CREATE`,
  `EXPLAIN CREATE` and every refresh of that view use it instead of the
  session's, and `CREATE` fails on a value that is not a size in bytes.
- **As a probe**: a lookup whose rows reach the result only by matching keys.
  Either it is equi-joined to a side whose keys are bounded (an inner join, the
  optional side of an outer join, or a semi or anti join), or a filter keeps
  only constant values of a column, such as `account_id = -1`. A side's keys
  are bounded when a clock window bounds every row it outputs, such as rows
  dated within the window, even if it also joins them to an input it reads
  whole, or when it reads no input whole. The keys reach its scan through
  projections, filters, UNION ALL branches, and GROUP BY, window partition and
  deduplication keys. A refresh still scans it (Spark reads only the columns
  the view uses), so it has a limit of its own:
  `spark.openivm.clockWindow.maxProbeBytes` (default `8g`), or the view's
  `TBLPROPERTIES ('openivm.clockWindow.maxProbeBytes' = ...)`. The lookup limit
  admits a probe too when it is larger, so raising it never leaves a view
  refused for a probe it covers. `CREATE` refuses a probe over both limits with
  `CLOCK_WINDOW_PROBE_TOO_LARGE`, naming the input, its keys, its size and the
  setting of the larger limit. Unlike a lookup, a probe that outgrows the limit
  after `CREATE` stops each refresh before it is scanned, with the same error,
  which also names the view and the size in bytes. The view keeps its rows.
  `EXPLAIN CREATE` and refresh evidence list probes under `probes` with `keys`,
  `probe_bytes` and `oversized`. An input that any read takes whole stays a
  lookup.
- **As a windowed view**: an input that is itself a materialized view whose
  own clock window bounds every row, directly or through the views it reads,
  holds only that window's rows. It is read whole without the size limit and
  listed under `windowed_views`. Its window is not applied to the reading view,
  because it holds the window of its own last refresh.
  `CREATE` records with each view whether a window bounds its rows, in terms of
  the inputs its definition reads. A view that reads it takes that from its row
  and doesn't analyze the definition again. For a view an older build created,
  a driver analyzes the definition once. Changing a plain catalog view that the
  definition reads doesn't renew the record; only the size limit depends on it.
  Each dependency path has its own cycle check and the same four-level limit.
- **As maintained state**: in CDF and `WITH (...)` views, a read of a lookup, a
  probe or a windowed view that only feeds an aggregate is kept as state next to
  the view instead. Each such read is a `MIN`, `MAX`, `COUNT` or integral `SUM`,
  with or without `GROUP BY`, or a `SELECT DISTINCT`, of projections and filters
  of the input that do not read the clock, such as
  `SELECT MAX(CAST(event_ts AS DATE)) FROM usage WHERE event_ts IS NOT NULL` or
  `SELECT DISTINCT subscription_id, tenant_id FROM tenant_map`. The aggregate
  can also read through row-local `STACK`, `EXPLODE`, `POSEXPLODE` and `INLINE`
  generators whose arguments are deterministic, clock-free and contain no
  subquery (`POSEXPLODE` accepts arrays only: map positions have no stable
  ordering). Each inserted or removed input contributes all of its generated
  rows, including duplicates and rows produced by `LATERAL VIEW OUTER`.
  `COUNT_IF`,
  `BOOL_OR` (`ANY`, `SOME`) and `BOOL_AND` (`EVERY`) count as the `COUNT`, `MAX`
  and `MIN` Spark runs them as. So does `COUNT(DISTINCT ...)` without `FILTER`,
  once split as Spark's optimizer splits it: the state keeps a row per group and
  distinct argument value, which a delete removes with that value's last input
  row, and each refresh counts those rows. A single scalar `COUNT(*)` or `COUNT(column)` over
  positional `UNION ALL` branches that each read a different input can use one
  count per branch. Each refresh pins each input independently and adds the
  counts. `COUNT(*)` counts every row, including duplicates and NULL-valued rows;
  `COUNT(column)` excludes NULL values. Empty branches contribute zero. This split
  does not apply to `COUNT(DISTINCT column)` or `UNION DISTINCT`. A single scalar
  `MIN(column)` or `MAX(column)` over the same branches similarly combines their
  independently maintained extrema. Empty or all-null branches contribute NULL;
  the result is NULL if every branch does. Deleting a saved extremum can rebuild
  only that branch's summary. This split does not apply to `SUM`, whose partial
  sums can overflow even when the combined result would fit.
  A grouped inner equijoin of two distinct direct inputs on matching INT or
  BIGINT columns can also use independent state. Each side groups by its join
  key and its own grouping columns (boolean, INT, BIGINT, binary-collated
  STRING, DATE or TIMESTAMP). The view can project those columns, including
  aliases, together with `COUNT(*)`, `COUNT(column)` and timestamp `MIN` or
  `MAX` from either side. For each matching pair of summaries, a column's
  non-null count is multiplied by the opposite side's row count; its extremum
  is unchanged by that repetition. A final grouping adds those BIGINT counts
  and combines the extrema. NULL join keys never match, but NULL grouping
  columns still form groups. All-null timestamps produce NULL extrema. Outer joins, extra join predicates, distinct counts and
  expressions mixing both inputs are not admitted by this split. Losing a
  saved extremum can rebuild just its input's summary.
  A clock-free window between the read and the aggregate can also keep state
  (`shape: windowed`). Its input may be a positional `UNION ALL`. The partition
  keys must be plain columns, and the partition and order keys together must
  determine the input tuple: peers with the same ordering must be indistinguishable.
  For example, an interval-history view can compute a preceding `MAX(end_day)`
  by entity, emit start and end deltas with `STACK`, and sum them by day. The
  state keeps both the aggregate and a versioned copy of the window input. A
  change reads the copy's affected partitions, recomputes the window over their
  before and after rows, and applies the signed difference to the aggregate.
  Clock-only refreshes reuse the aggregate. An unprovable order stays on the
  existing path; a missing generation, replaced input or unusable copy requires
  rebuilding from the pinned input cut. Change-feed and skip policies do not change.
  The state of a
  `DISTINCT` read counts the input rows of each of its rows, so a row leaves
  only with the last input row behind it. An
  input is maintained when every read of it whole is such a read; its other
  probes stay probes. No size limit applies, and `EXPLAIN CREATE` and refresh
  evidence list the input under `maintained` with its grouping keys. Each refresh
  brings the state to the input version it pins by applying the input's accepted
  changes since the state's version, read as the view reads them, and the
  recompute reads the state instead of the input. Refresh evidence records under
  `maintained_reads` whether the state was `reused`, `updated` or `rebuilt`
  from the input, with the reason: `no_state` (the first refresh after
  `CREATE`), `input_replaced` (a whole-table replacement), `history_unavailable`
  (the changes since the state's version are gone), `extremum_deleted` (a
  delete removed a group's minimum or maximum and no inserted row restores it,
  once the changes' inserts and deletes of the same values cancel)
  or `input_columns_changed`. A republish that gives an input a new table ID,
  as SQL `CREATE OR REPLACE TABLE` does, is read by recomputing the window at
  the refresh's clock from the inputs' new snapshots, without the state, under
  every policy; the next refresh rebuilds the state once (`no_state`) and reads
  changes again. A view whose load took `CREATE` less than
  `spark.openivm.clockWindow.maintainedReads.minLoadMs` (default 30000) on a
  cluster of the same size reads its inputs without the state, since updating
  the state takes longer. It is also recomputed without first reading the
  changes of an input that allows no narrower refresh. Two more kinds of read are kept the same way, with
  `shape` `sliced` or `ranked` in `maintained`:
  - A `GROUP BY` over the input's whole history that groups by a date,
    timestamp or integer column, the slice, which its filters may compare with
    the clock and nothing else may read it with, such as daily totals with a
    clock inside a conditional `MAX`. Its state holds the groups. A refresh
    recomputes only the slices that input changes touched or that the clock
    crossed, from all their rows, so any aggregate qualifies, floating-point
    sums too.
  - A read that only feeds the first row of each partition of
    `ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)`, kept by `= 1`, such as
    each node's latest status before the window starts. Its filters and joins
    may read the input's columns alone and without the clock, or only through
    columns that are themselves partition keys and at most one more column, the
    slice, such as a month compared with the clock or a key joined to another
    input. A key computed from a column, such as `LOWER(node_key)`, does not
    count: a join on `node_key` makes `node_key` the slice. The ordering's
    terms over the input's columns alone must decide which of its rows comes
    first; a term that mixes them with another input's columns refuses the
    read. Its state holds the first row of each partition and slice. A refresh
    merges the rows that changes added without reading the input. A change that
    removed a row recomputes the slices it touched from the input, or, with no
    slice, rebuilds the state for the reason `rows_deleted`.

  A `joined_rank` read keeps the winning **joined row** rather than choosing
  a winner from each input separately. It admits a clock-free inner join of
  two distinct inputs on one equality key, with that key exposed in the result
  and in the `ROW_NUMBER()` partition. The filter must select row number 1,
  and the ordering must decide the winner. Order terms may then depend on
  both inputs, for example `ORDER BY ABS(f.x - d.y), STRUCT(*)`. A clock tick
  reuses the winners; changes on either side recompute the affected keys.
  A restored generation is checked against **both** pinned input versions.

  These reads rebuild for the reason `too_many_slices` when changes touch more
  than 10,000 slices. The state at an input version is a function of
  that version and of the view's definition and own table, so a refresh that
  stops after writing it leaves nothing to repair, and a view created again
  under the same name never reuses an earlier view's state. Each read's state
  is also signed by what it keeps (its keys, its aggregates or window, and the
  projections and filters down to the input), so after an engine upgrade or
  rollback that keeps other reads, or numbers them differently, a read rebuilds
  its state rather than reading another read's. It is kept as
  immutable Delta tables under the work root (`_ivm/whole_reads`); a refresh
  keeps the newest two per aggregate, data-preserving maintenance such as
  `OPTIMIZE` keeps them valid, and `DROP` removes them. By default, when a
  readable whole base's Delta checksum (or original write's `numOutputBytes`)
  reports bytes above both Spark's
  `spark.sql.files.maxPartitionBytes` and `spark.sql.files.openCostInBytes`
  budgets (128 MiB with Spark's defaults), a refresh writes the groups it changes
  in a grouped aggregate's
  state as a delta table on top of the tables before, rather than every group,
  and a group no row is left in as a row that counts none (#529). A read takes
  each group's newest row. The refresh that would take a chain past 8 deltas
  with rows, 32 deltas, or deltas holding a quarter of its whole table's rows
  writes a new whole table instead, and a refresh also keeps every table the
  kept ones read. When refreshes switch back to whole writes, they reclaim
  the old layers only after no retained generation needs them.
  Admission measures the whole base, not the latest delta or
  net group growth; missing size metadata keeps whole writes without an eager
  count or scan. Explicit `spark.openivm.refresh.maintainedDeltas.enabled=true`
  or `false` overrides automatic admission (session configuration, then SparkConf).
  An older engine, or an explicitly disabled reader, lists only the whole tables, so
  it never reads a delta as a whole state and replays the input's changes since
  the newest whole table instead. Copies of one read, such
  as those Spark makes of a CTE that the view reads more than once, share one
  state: a refresh writes it once and every copy reads it. Intercept-mode views
  read such inputs whole. Set `spark.openivm.clockWindow.maintainedReads.enabled`
  to `false` to read them whole in every mode.

Each `CREATE` and `REFRESH` evaluates the view at one instant: every clock call
binds to it in the session time zone `CREATE` recorded, and refresh evidence
records it (`evaluation_clock`), so `RefreshEvidence.expected` replays the view
at that instant and the recorded source versions. STRICT refuses a refresh in
another session time zone. The refresh recomputes the view over one captured cut
of its inputs, with each proven bound applied directly above its scan so Delta
skips files outside the window, and writes only the rows that changed, so
downstream views keep consuming its change feed incrementally. A column whose
value every row takes from the clock alone, such as the first hour of a window
that a one-row CTE defines and the view keeps through projections, filters,
inner joins, `GROUP BY` keys and windows, changes every row when that value
moves: a CDF or log-mode refresh then writes the recomputed rows in one
overwrite instead of comparing them with the stored rows, and downstream views
read it as change rows. A clock value that some rows lack, from the side an
outer join extends with nulls, or that a `UNION ALL` takes from different
branches keeps the comparison. With `spark.openivm.profile.refresh=true` the
refresh records `clock_window_diff` with the rows the comparison found changed
and `clock_window_merged` with those it removed and appended, or
`clock_window_overwrite` with the column that moved. In CDF and
log-mode (`WITH (...)`) views, a refresh without input changes whose clock
expressions all keep their values (such as `DATE_TRUNC('HOUR', now())` within one
hour) writes nothing. `EXPLAIN CREATE MATERIALIZED VIEW` keeps its default-policy
verdict and reports under `clock_window` how `INCREMENTAL` and
`INCREMENTAL STRICT` maintain the view: the strategy, each bound, each lookup and
each maintained input, with a warning for an oversized lookup. A view that fails
the rule keeps its refusal, which now names the first unbounded input.

Clocked baseline comparisons use one signed aggregation of both row bags,
rather than evaluating each bag again for the reverse difference. They preserve
duplicate counts, NULLs, nested values and raw floating-point bits. Cached rows
still cannot prove a baseline; snapshot verification and strict file-read
requirements remain unchanged.

Range sweeps with maintained additive input groups also compare their final
result with the stored bag and publish only differing tuples, preserving duplicate
counts. A quiet result writes no data commit, while its clock and source state can
still advance. The `recompute_diff` profile step reports shrinking tuples and
appended copies. A single-input prefix sweep that exposes its window partition
keys through deterministic projections and filters can restrict its final
evaluation to changed partitions when every clock expression keeps its value.
The partition and ordering keys must together cover every maintained grouping
key. Differences of the previous and next groups include both signed totals and
support counts, so NULL keys, retractions, and live zero-sum edges stay exact.
The refresh restricts groups before running the window and compares only the
matching stored output partitions at its verified target version; the
`range_output_domain` profile step identifies this path. It still reads the
maintained groups to discover changes; it does not claim bounded physical scans
of those groups or of an unclustered target.

When the inputs are unchanged but the clock moves, a separately proven
clock-output region can restrict the final comparison to entering and leaving
output keys. This path retains the full preceding window input; it does not
claim boundary-only reads of maintained state. Its `range_output_domain` detail
starts with `clock_only`. Delta subscriptions keep their accepted-row writer
rather than directly consuming range groups; skipped source mutations never
become accepted changes through this optimization.

Joins, hidden partition keys, outer aggregation, other window shapes, or clock
changes without a proven output region keep the complete final-result comparison. A moved uniform
clock column, or an output type the exact diff cannot group, keeps the existing
whole-result writer. Physically stored ages and moving-spine prefix totals still
require their existing recomputation.

Range publication, including its whole-result writer, skip-listed Delta input
subscriptions, and writes using the projection target proof register a
whole-target read in the actual Delta write transaction. That transaction uses
Serializable conflict detection without
changing the table's persisted isolation setting. A competing append or file
removal (including an OPTIMIZE rewrite with `dataChange=false`) prevents the
stale write from committing. Range retries keep the same verified target cut;
they do not silently accept a newer target. Refusal leaves the competing write
intact and does not advance the view catalog or input cursors. A later refresh
rechecks the normal target-recovery policy. Successful writes restore the previous
transaction observer while running post-commit hooks, so their own automatic
compaction is not mistaken for a concurrent precommit writer.
Between projection statements, maintenance can advance the verified snapshot
only after the interval proof succeeds. During a statement, a newer snapshot
requires proof of that statement's own marked write plus any maintenance, on the
same table identity. The first statement keeps the original target cut; unproven
intervening data writes prevent the next target write from starting.

A projection over `UNION ALL` branches of one upstream view replaces the rows of
the keys its input's changes reach. When the changes remove every file the input
held, each in a commit whose change feed lists all of their rows, as after such an
overwrite, those keys reach every row: the refresh then writes the recomputed view
in one overwrite, which downstream views again read as change rows, and records
`union_projection_keys_overwrite`. A commit that rewrote files to change only some
of their rows, such as a `MERGE`, keeps the key replacement. When the keys outgrow
a predicate, that replacement is one `MERGE` that spreads the rows it inserts over
the shuffle by their keys.

A refresh rewrites only the rows the clock's move and its inputs' accepted changes can reach,
when it can bound them. It looks for each clock value that moved since the last refresh in a
comparison with a column of the row-local part of the plan (projections, filters, `UNION ALL`
branches, inner joins and the preserved side of outer and semi joins), such as
`event_time >= DATE_TRUNC('HOUR', now()) - INTERVAL 197 HOURS`, `event_time <= now()` or
`CASE WHEN arrival_time < now() - INTERVAL 12 HOURS THEN ...`, whose compared value reaches the
view's output. Only rows whose value lies between the clock value at the last refresh and now can
change. The rows a rising floor drops are found in the view, the rows a rising ceiling admits are
read through the windows, and a comparison that not every row passes compares both. Each changed
input adds the rows whose value of a column it maps to lies between the smallest and largest
value its changed rows give that column. The changes are read as the view reads them, so a
skipping input contributes only its accepted appends. The refresh compares the recompute and the
stored rows in that region alone and writes the difference in one `MERGE` restricted to it, so
Delta skips the view's other files.

A window partitioned by a column that output columns hold functions of, which never decrease as
it grows, such as a day kept as `DATE_FORMAT(day, 'yyyyMMdd')` and `CAST(day AS TIMESTAMP)`,
keeps the rows of each value apart, so the refresh can treat each value as a slice of the view:

- a clock comparison with that column, such as `day <= TO_DATE(now())`, changes only the slices
  between the clock's two values;
- a clock value under the window, such as `event_time <= now()`, changes only the slices of the
  rows it decides differently, which the refresh finds by running the window's input on those rows
  alone, through a range read where the value is compared with a column;
- a changed input read under the window changes only the slices of the rows its changed rows give
  the window's input.

So a view that ranks, for each resource and day, the events whose expiry covers the day
(`ROW_NUMBER() OVER (PARTITION BY resource, day ORDER BY event_time DESC)` over each event's
`EXPLODE(SEQUENCE(TO_DATE(event_time), TO_DATE(event_time + INTERVAL 60 HOURS)))`) rewrites only
the days its new events and the clock reach, and its recompute reads and expands only the events
whose days fall in them. A view that derives each event's days from the next event's time with
`LEAD` over all of a resource's events can also restrict a **clock-only** tick when it exposes
its generated day (or a supported monotone function of it). For example, with
`EXPLODE(SEQUENCE(start_day, LEAST(COALESCE(next_day, current_date()), expiry), INTERVAL 1 DAY))`,
only days between the previous and current clock dates can gain or lose rows. The partition key
need not reach the output. A change to the events still needs a different proof: a new event
can change the validity interval of its predecessor. A change to an input that a left join only matches, such as a dimension of
subscription keys, leaves the region as it is when that side holds the same rows after the change
as before it.

A cumulative `COUNT`, `MIN`, `MAX` or integral `SUM`, ordered by one exposed DATE
column through `CURRENT ROW`, can also restrict a clock-only tick to the days its
upper ceiling reaches. The input must have one proven ceiling: either a filter
every row satisfies, or a fixed-start daily `SEQUENCE` with an explicit positive
step and a clock-only stop. The rule refuses UNION branches, following frames,
nested windows, moving starts and input changes. The final window still sees all
preceding rows, from maintained summaries where available; only the target
comparison and publication are bounded. A moving lower bound can change every
retained cumulative total, even when no source changed, so it keeps the exact
recompute rather than claiming that only boundary output rows can change.

The refresh recomputes the whole view instead when:

- a moved clock value sits elsewhere: inside an aggregate, a window or a generator without a proven day range, in an age such as `DATEDIFF(current_date(), d)`, or in a column every row holds;
- the compared column does not reach the output, such as a month bound on a partition column the
  view drops, which moves at most twice a month;
- an input read outside the row-local part changed, a lookup a left join matches holds other rows
  than before, or two changed inputs are joined;
- the cut was recovered or an input replaced, or the session time zone is not the view's;
- its table does not hold rows its `CREATE` loaded or a refresh of this build wrote, as on the first
  refresh after an upgrade or after a commit changed its rows outside OpenIVM's refreshes (#597).

On a clock-only tick, a dense departing partition can cost more to subtract than the current window costs to read.
For a single input with partition filters, refresh compares the selected files.
If the departing files exceed 16 KiB and the entire new window has fewer file bytes, refresh uses
the current-window recompute (`clock_window_dense_departure`). These estimates choose work, not results.

With `spark.openivm.profile.refresh=true` the refresh records `clock_window_region` with the
values that moved and the ranges it compared, `clock_window_region_generator` with the key range it
fed a generator of slices, or `clock_window_region_skipped` with the reason.
Set `spark.openivm.clockWindow.clockDelta.enabled=false` to recompute the whole view at every
refresh.

When writing recomputed rows, repeated deterministic joins, aggregates, windows and
deduplications can be evaluated once and shared by their readers. Sharing happens after
input versions and maintained state are bound, and after any regional restriction.
Shared stages evaluate only the columns their readers need, including through nested
references, so unused expressions are not evaluated just to stage a subplan. Each shared
read keeps the filters its readers need; staged rows are released after the write, including
on failure. This does not change the refresh type or admit unsupported clock expressions.
With refresh profiling enabled, `clock_window_shared_plan` records the input and shared
logical-plan node counts and the number of recovered definitions.

A row-local projection, including `UNION ALL` branches, can slide even when a filter uses
a calendar key the view does not expose. This also applies when no input changed, or when
several independent inputs changed. The `clock_window_signed_projection` step counts the
accepted change images visible at the old clock plus rows entering or leaving the window
on the new pinned input. Its `signed_rows` is the number of rows before cancellation, not
the number of source records scanned. A retained log input still ignores skipped commits.
Without proven stored rows or readable change images, refresh uses the existing comparison.
When the signed rows expose a small set of temporal or target partition keys, the write
restricts the target to those keys rather than scanning the whole view for matching rows.
Physical read savings depend on file layout: all disjuncts of a boundary predicate need
usable partition predicates or safe file statistics. In particular, a hidden string month
key that is not a partition column can still make a scan read the interior of the window.
For date projections with nested payloads, slice repair prefers an exposed key from a moving
predicate (such as month) over a static filter key (such as region).

For a scalar `COUNT(*)` or `COUNT(column)` over an unchanged Delta input or an inner equijoin of two unchanged Delta inputs, a refresh can
instead subtract the counts of rows that left the clock window and add the counts of rows that
entered. The window must directly compare date or timestamp columns with clock bounds. Additional
boolean filters built from columns, literals, comparisons and null tests stay on both boundary reads
and on the source change images. A bound may put the clock on either side of the comparison;
the signed read preserves whether that edge is inclusive or exclusive. The
`clock_window_signed_aggregate` profile step identifies this path. It also handles `SUM` of a
`TINYINT`, `SMALLINT`, or `INT` column when the same result includes its `COUNT(column)` and
the counts bound every possible partial sum within `BIGINT`. When exactly one source has a verified change feed,
refresh applies its before/after images at the previous clock, then slides the updated input. For an inner equijoin, both the images and the new bands join against the unchanged
side at its pinned version. Changes to both sides of the join, a skipping policy, or missing proof of the prior target leaves the ordinary clock-window path in charge.

A grouped clock slide (`clock_window_signed_groups`) uses the same signed edges for a direct input or a stable
inner equijoin when the view projects all its simple grouping keys and `COUNT(*)`. Duplicate
join matches contribute separately. With a verified change batch for one input, the refresh
applies pre- and post-images at the old clock before sliding the updated groups. For an inner
equijoin, the images join against the unchanged side at its pinned version; either side can be
the changed input. Changes to both sides leave the ordinary clock-window path in charge. `COUNT(*)` determines
whether a group still exists; a non-empty group can have `COUNT(value) = 0` and `SUM(value) IS NULL`.
Spark groups the stored and edge aggregates together, including NULL keys; the driver does not
collect the groups. The same source, target-proof and integral-sum restrictions apply.

Sliding the edges alone is not exact when the clock changes retained output values. For example,
each retained non-null `DATEDIFF(CURRENT_DATE(), event_day)` increases by one at the next day.
For a three-day running count with one event per day, advancing a moving floor changes the two
retained counts from `2, 3` to `1, 2`, as well as dropping the oldest row and adding the newest.
These cases keep the exact recompute; a fixed-floor prefix ending at the clock can still add new
days without changing earlier outputs.

When the clock only affects a thin layer above a clock-free join and aggregate,
define that core as a separate materialized view and refresh it before its clocked consumer:

```sql
CREATE MATERIALIZED VIEW event_core REFRESH POLICY INCREMENTAL STRICT AS
SELECT f.kind, COUNT(*) AS n
FROM event_fact f JOIN event_mapping m ON f.id = m.id
GROUP BY f.kind;

CREATE MATERIALIZED VIEW event_status REFRESH POLICY INCREMENTAL STRICT AS
SELECT kind, n, as_of FROM event_core
CROSS JOIN (SELECT CURRENT_TIMESTAMP() AS as_of) clock;
```

The core uses its normal incremental plan; without input changes it does not rewrite its rows.
The consumer reads the stored core, not its base tables. This still rewrites each output row
when its stored `as_of` changes. Both definitions must qualify independently under `INCREMENTAL
STRICT`; the core can still count as a lookup for the consumer and must fit its lookup limit.
The two views have independent refresh and publication lifecycles.

A region leaves every other stored row as it was, so a wrong one, left by a defect or a write
OpenIVM did not make, would stay. `CREATE` and each refresh, a whole recompute included, record, in
`_ivm_clock_window_rows_proven_v1`, the version of the view's table they wrote, with the instant
they recorded and their build. A refresh rewrites a region only while that record is its own
build's and no commit since changed the table's rows. Otherwise it compares every stored row with
the recompute and rewrites those that differ. The `stored_rows_proof` step reports
`proof=clock_window` with `outcome=reused`, `proved`, or `repaired` and the rows it removed and
appended outside the region. A refresh that repaired rows reports
`outcome=correctness_repair_executed` with `reason=stored_rows_repaired`. Set
`spark.openivm.clockWindow.regionProof.enabled=false` to compare the whole view rather than trusting rows outside a region. This also applies to Delta subscriptions.

A `skipChangeCommits` input keeps no copy of its rows. `CREATE` and each refresh
read its snapshot at the captured version through the view's windows, so both
cost what the windows select, not the input's history. Its accepted rows differ
from that snapshot only by the change commits it skipped since its last reset:
the rows they removed, which the view still sees, and the rows they added, which
it never sees. Each refresh nets the rows of those commits that the input's
windows can still select (at the refresh clock less 48 hours, so a later clock
that falls back up to a day still finds them; one that falls back further
fails with `RETAINED_FLOOR_CLOCK_REGRESSION` before anything advances) and adds
the result to the snapshot. A commit whose rows the windows
have passed, such as a retention delete of old partitions, leaves nothing
behind. The net is an immutable Delta table under the work root
(`_ivm/skipped_changes`), named by the view's recorded cut as `compensation`.
The next refresh removes those the cut no longer names, and `DROP` removes the
rest; there is none until a skipped commit touches rows the windows can still
select. A refresh needs the files of each skipped commit it reads, so a `VACUUM`
that removes them first fails it with the missing-history error. `EXPLAIN
CREATE` reports such an input as `accepted_source: snapshot` under
`delta_inputs`. An input whose read columns include a map keeps the retained
copy.

A clock window above a UNION ALL is pushed into each branch and merged with the
branch's own filters when no exact clocked strategy accepts the view as written,
and the strategies are tried again, so a day window above log-mode reads that
carry month windows stays exact.

Set `spark.openivm.clockWindow.enabled=false` to stop `CREATE` from choosing
`CLOCK_WINDOW_RECOMPUTE`: a view then gets the verdict it would have without
it, and views already created with it keep refreshing.

## Reloads that change nothing

A refresh whose inputs only deleted rows and appended them again, as an
in-place seed reload does, checks whether those change rows cancel exactly,
row for row. When they do, the view's rows can't change: the
refresh commits nothing, reports `cdf_net_zero_skip`, and advances its input
cursors, so the next refresh reports `no_pending_deltas`. That holds for
inputs read through their change data feed and for those read from their
Delta log. When another input changed, the check leaves out an input whose
new commits change no rows, such as a stream's empty micro-batch, whatever its
column types. With file statistics, which Delta collects by default, Delta
commits an empty micro-batch without files. Without them it writes an empty
file that reads as an insert, and the view refreshes. A view
whose query reads the clock still refreshes. The check
costs one aggregate of the change rows. Set
`spark.openivm.refresh.netZeroReloadSkip.enabled=false` to turn it off.
The whole-source probe for inputs that `UPDATE` or `MERGE` changed runs only with
`spark.openivm.refresh.runtimeEmptyDeltaSkip.enabled=true`.

Independently, refreshes cancel balanced change images on the columns each
consumer reads, including filter and ordering columns, when the query is
value-determined and those columns can be compared exactly. This also applies
to signed intercept-mode cascades. An upstream timestamp restamp therefore
does not rewrite a downstream view that never reads that timestamp. If all
registered inputs become empty after this cancellation, refresh verifies and
consumes the input cut without a target write, even with the optional
whole-source probe disabled. This default skip does not apply to clocked
queries, recovery or source-rebaselining work. Mixed batches keep their real changes and signed
multiplicities; floating-point bit patterns and malformed-text safeguards
remain in force.

Clocked multi-input refreshes reuse the signed images evaluated by their empty-input
probes. Complete tiny bags remain local; larger bags use refresh-owned disk
checkpoints released on success or failure. Empty bags still prune unrelated joins,
and surviving duplicates and change types are preserved.

The bounded terminal-projection fold also consolidates signed changes before
publishing its replacement. A balanced restamp therefore consumes its input cut
without replacing a terminal view's files, including with compact writes enabled.

## Opt-in lookup cache for remote storage and catalogs

Where storage and the catalog answer over a network, a refresh can wait longer
for lookups than for Spark: it lists the same Delta logs, reads the same
commit files and asks for the same catalog entries many times, one call after
the other. Set `spark.openivm.lookupCache.enabled=true` (default `false`) in
the session or in Spark's configuration to avoid most of these calls. Each
refresh reads the setting when it starts.

With the cache, a refresh

- looks up at the same time what it is about to need, with up to 16 threads per
  driver;
- looks at each catalog entry and lists each log once while it plans, from its
  locks until it has collected its changes;
- analyzes a plan that it only inspects without a query, once a query of each
  source succeeded. A user without rights to a source still fails in every
  refresh;
- keeps the content of finished commits in driver memory for later refreshes,
  up to 256 MB or 2% of the heap, whichever is less. A commit counts only
  when a new listing names its file with the same path, length, modification
  time and ETag. Storage without ETags keeps nothing between refreshes.

It writes nothing for the cache to storage and never keeps an error, a missing
table or the finding that nothing changed.

When it has planned, the refresh looks again at each table and catalog entry it
planned with, and every later check looks again as it does without the cache.
If a name leads to another table or view by now, or a table has another ID, the
refresh starts over without the cache. It also does so when it would have to
write while it plans, for example to recover a refresh that stopped. It has
changed nothing by then. The driver log says `a refresh starts over without the
lookup cache` and why.

Only an ordinary refresh that reads change data feeds uses the cache. `CREATE`,
`ALTER`, `REFRESH ... FULL`, intercept mode and sessions that keep OpenIVM's
state in Delta tables work as without it. The `lookup_cache` step of the
[refresh profile](#refresh-timing) counts the answers a refresh took from it.

## Opt-in running-window refresh

Set `spark.openivm.refresh.windowRunningIncremental.enabled=true` before starting
the Spark or Fabric session to test the cumulative-window suffix path. It remains
disabled by default. Supported append batches extend cumulative results from
the pre-refresh state; backdated partitions use the recompute path. The compiler
materializes suffix results once, and Spark eagerly caches them so the MV write
and downstream delta append reuse the same rows. This is separate from the
DuckLake-only compact-diff and publication optimizations.

Fast/fallback key filters reuse cached bounds without separate cache actions.
One probe over those bounds skips branches with no matching partitions. An
append-only refresh still creates the empty fallback delta table needed by the
downstream append; state, suffix positions and results remain materialized.

`WindowRunningIncrementalSpec` and `WindowRunningIncrementalCdfSpec` exercise
this setting with exact bag comparisons, including mixed fallback/append batches
and downstream materialized views. Performance must be measured with the setting
explicitly enabled; updating the compiler pin alone does not enable it.

## Opt-in grouped state before window evaluation

In CDF mode, set `spark.openivm.refresh.groupedWindowState.enabled=true` to
maintain supported grouped inputs in the MV's existing RocksDB state store.
This setting is disabled by default. Spark still evaluates the window functions,
including ranking, over the maintained grouped result; this is not a general
incremental rank index.

The cache stores exact group counts and distinct-value frequencies. Creation
seeds it from the grouped input, and refresh applies the compiled signed input
delta before evaluating the window. Checkpoints bind it to source identities,
schemas and consumed versions, and to the target's identity and version. Each
string of a checkpoint is written with its length, so a source schema of any
width fits, such as one with hundreds of documented columns (#535). A checkpoint
an earlier engine wrote still reads, and one that cannot be read is a cache
miss.
Unsupported shapes or a cache miss retain the native incremental program.
Exceeding a cache capacity limit during preparation also uses that program,
without publishing partial cache state. Identity and integrity failures still
fail the refresh.
The cache is published only after the target write succeeds.

## Opt-in refresh projection-candidate limit

Set `spark.openivm.refresh.projectionCandidateLimit.enabled=true` to cap
`spark.sql.optimizer.expressionProjectionCandidateLimit` to `1` while a REFRESH
plans its compiled program. The setting is disabled by default, and the inherited
Spark value is then used unchanged. It is applied only to the REFRESH's isolated
session: CREATE, the calling session, sibling refreshes and ordinary SQL keep
their own value. It tunes planning cost only, so it does not change refresh
types or rows. Persisted-state fingerprints (the FULL no-op source snapshot and
the grouped-state identity) leave the setting out, and earlier ones are checked with
the value the refresh inherited, so toggling the gate never invalidates existing state.

Set `spark.openivm.profile.refresh` in the issuing session to override its startup default for subsequent commands.
With `spark.openivm.profile.refresh=true`, `SHOW OPENIVM REFRESH PROFILE` records
one `projection_candidate_limit` step per refresh whose detail reports the gate,
whether it was applied, and the inherited and effective values.

## Deletion-vector checks of copied scans

Spark copies a common table expression into every reference, so a definition
whose CTEs read one another several times plans many scans of a few tables. When
Delta plans a scan of a table that can hold deletion vectors, as every view
OpenIVM creates can, it lists the table's files to learn whether any holds one:
a Spark job, and the planning of Delta's own query, for every copy. A definition
that Spark expands to a thousand scans spends most of its CREATE and REFRESH
planning on these listings.

With OpenIVM enabled, a query asks once per table version instead. A version's
files never change, so the answer serves every scan of it: a version without
deletion vectors is read unchanged, and a version with them still filters the
deleted rows in each scan, so results are the same. Delta still lists the files
of a version with deletion vectors once for each scan that reads them, so the
saving is largest when the inputs hold none. The check covers scans
that Delta pinned to a version, except change-data reads, and only while
`spark.databricks.delta.deletionVectors.useMetadataRowIndex` is on, as it is by
default. Set `spark.openivm.optimizer.deletionVectorScans.enabled=false` to let
Delta list the files for every scan again.

## Deletion-vector changes that Delta's change feed cannot pass

From Delta 3.3, Delta's change-feed reader passes the rows by which a commit
changed a file's stored deletion vector as an inline deletion vector, encoded in
at most 65,535 bytes (delta-io/delta#5662). It fails on a commit without change
files that changes one file's vector by more: in a file of more than 393,216
rows, one commit that deletes about 26,000 scattered rows is enough. View tables
have deletion vectors on, so a view that reads another view's change feed meets
such commits as well as a view over a large table.

Every batch change-feed read of a refresh checks the commits of its range in the
Delta log first. A commit is replayed from its files when it re-adds a file
whose old and new stored vectors differ by enough rows that the inline vector
could exceed `spark.openivm.cdf.inlineDeletionVectorBytes` encoded bytes
(default 62,000), counting at most one 65,536-row container for each the file
holds when its statistics record its rows. A replay reads the rows of each file
the commit removed, under its old vector, against those of each file it added,
under its new one, as a [log input](#inputs-without-annotations) is read, and stamps
them with the commit timestamp Delta's reader gives that commit. The other
commits of the range are still read by Delta's reader, and the refresh stays
incremental. A replay scans the files the commit rewrote and compares their rows,
so a table with a `MAP` or `VARIANT` column, whose rows Spark cannot compare as
bags, still fails. An interval of appends cannot hold such a commit, so the insert-only path
reads Delta's change feed directly. A streaming table that reads a change feed
natively replays such commits as well (see
[Native change data feed inputs](STREAMING_TABLES.md#native-change-data-feed-inputs)).

A table with a `MAP` or `VARIANT` column, which a replay cannot read, is
checked exactly instead. For each file the estimate flags, the check reads the
file's two stored vectors and encodes the rows each one marks and the other
doesn't, as Delta's reader encodes them. Only a commit with an encoding over
65,535 bytes is replayed, and fails. Delta's reader reads every other flagged
commit: one within the default's margin, or one whose changed rows fill a few
containers, which the estimate can overstate several times over.

A `RESTORE` can re-add a file under a vector that marks other rows than the one
it removes. Delta's reader then passes both differences inline: the rows only
the new vector marks and those only the old one marks. So for a restore, or for
any commit that re-adds a file under a vector no larger than its old one, the
check counts each difference as up to every row of its own vector, rather than
as the difference of the two counts.

Delta 3.2 passes such vectors without that limit, so on it no read replays a
commit and `spark.openivm.cdf.inlineDeletionVectorBytes` has no effect.

## Exact text comparisons in refresh scans

Spark pushes a comparison's text literal into a Parquet scan through a Java
string, which replaces bytes that aren't valid UTF-8 with U+FFFD. Delta records
a file's lowest and highest text values the same way, so its data skipping can
drop a file that holds rows a valid non-ASCII value matches (#562).

In the plans OpenIVM runs itself (refreshes, maintenance and compiled
programs), a comparison, `IN` list or prefix test of a text column is evaluated
on the column's bytes instead, which neither Parquet nor Delta pushes into the
scan, when:

- its text isn't valid UTF-8; or
- its text isn't ASCII and the scanned Delta version's statistics for the
  column hold U+FFFD, which a table version is checked for once per column.

When a filter casts a binary constant to text, as in
`k IN (CAST(X'E7958C' AS STRING), CAST(X'F09F9881' AS STRING))`, Spark evaluates
the original cast in the refresh program. The native compiler's printable
representation of those bytes is not the key. A grouped change feed keeps
the original bytes even when only the filter or join reads the text (#626).

Text that OpenIVM collects from rows to build such a comparison, such as the
slices of a ranked read, is taken as its bytes, and a folded text constant that
isn't valid UTF-8 keeps its cast. The opt-in active-keys rewrite leaves a
non-ASCII key to its join. Delta's change feed decodes text the same way, so a
change batch that a clocked view or a ranked read takes keys from is read again
byte for byte when its decoded text holds U+FFFD; a batch without it is used as
read.

ASCII text and clean statistics keep their pruning. The rewrite runs only on
the session clones OpenIVM uses for its own work: queries that users and dbt
run in the same session are never changed.

A WINDOW_PARTITION refresh that would replace partitions with `REPLACE WHERE`
keeps its compiled program instead when the view's statistics could misplace
one of its text keys, because Delta picks the files `REPLACE WHERE` replaces
by those statistics. Set `spark.openivm.optimizer.textScanGuard.enabled=false`
to push those comparisons into the scan as before.

## Redundant window sort keys

After analysis, OpenIVM can drop trailing order keys when the partition columns
and an order prefix already cover an exact unique key of the window input.
For example, filtering `ROW_NUMBER() OVER (PARTITION BY k, t ...)` to `1`
makes `(k, t)` unique. A subsequent `LAG` partitioned by `k` and ordered by
`t, STRUCT(*)` then needs only `t`. `RANK` and `DENSE_RANK` filters do not
establish this key. The rule keeps at least one ordering term and leaves
nondeterministic plans and inexact keys alone. Set
`spark.openivm.optimizer.redundantWindowOrder.enabled=false` to retain the
written order.

## Global ROW_NUMBER

A view that numbers rows over no PARTITION BY, such as the surrogate key
`ROW_NUMBER() OVER (ORDER BY k, STRUCT(*))` that INCREMENTAL STRICT needs, used
to run Spark's window operator. It moves every row to one partition, so one
task sorts and numbers all of them, at CREATE and whenever a refresh recomputes
the view.

With OpenIVM enabled, every partition numbers its own rows instead. The rows are
range-partitioned and sorted by the window's ORDER BY, as for a global ORDER BY.
A first pass counts the rows of each partition, and each partition then numbers
its rows on from the rows of the partitions before it, so the numbers are those
of one sort of all rows.

It applies only when rows that tie on the ORDER BY are identical in every column
the window reads: the ORDER BY ends in `STRUCT(*)`, lists every column, or covers
a unique key Spark proves, such as a GROUP BY output. Any numbering of such rows
returns the same rows. Spark ties `0.0` with `-0.0`, and on Spark 4.1 strings
that a non-binary collation compares as equal, so a FLOAT, DOUBLE or such a
string column that only the ORDER BY pins keeps Spark's window operator unless a
unique key separates the rows. So do windows with a PARTITION BY, other ranking
functions, orderings that leave other ties, and windows over an input Spark
already reduces to one partition, such as a LIMIT, a top-N filter on the number
or a global aggregate.

`EXPLAIN` shows the operator as `DistributedRowNumber` above an
`Exchange rangepartitioning`, whose shuffle files both passes read. If an
executor that held them is lost between the passes and the window's input
depends on the order Spark reads rows, such as `first()` without a total
ordering, Spark can recompute other rows, and the query fails instead of
returning other numbers. Set
`spark.openivm.optimizer.distributedRowNumber.enabled=false` to number the rows
in one task again.

## CDF window net-change detection

For a downstream-fed window MV that has selected bounded single-pass
replacement, the existing net-change probe uses the signed change views
registered for that refresh. It groups by the source's declared row columns,
not the CDF timestamp or sign. This lets a managed source MV's private state
change without rewriting or cascading an unchanged public result; normal
refresh finalization still records the consumed source version.

The probe requires one exact registered CDF range per changed source and a
matching, unambiguous schema. If it cannot prove the public row bag is
unchanged, the normal refresh continues. Terminal windows do not run the probe.

## Skewed existence joins

With OpenIVM and Spark adaptive execution enabled, standard sort-merge and shuffled-hash
`ExistenceJoin` operators can split skewed left shuffle partitions. This includes the
`EXISTS` expressions used to resolve dimension keys without multiplying fact rows.
Each split reads the complete matching right partition, preserving duplicate left rows,
NULL-key results and the existence flag. When coalescing is enabled and not excluded,
the small partitions are coalesced again within the split join, so splitting a hot
partition does not recreate the original count of tiny reducers.
Spark's skew thresholds and
`spark.sql.adaptive.forceOptimizeSkewedJoin` policy still apply; AQE validates the
surrounding and requested output distributions. There is no additional OpenIVM setting.
Unrecognized physical operators, local shuffle reads and the execution-time shuffle
fallback of `BudgetedHashJoinExec` are not changed.

## Refresh file sizing

For an unpartitioned, unclustered view with table-level auto-compaction and no
session override of `spark.databricks.delta.autoCompact.enabled`, refresh limits
compaction candidates to the smaller of 16 MiB and one sixteenth of
`spark.databricks.delta.autoCompact.maxFileSize`. A smaller explicit
`spark.databricks.delta.autoCompact.minFileSize` is preserved. The refresh uses
its isolated session, so the caller's settings and the table properties do not
change. Tiny files still compact automatically; medium files from the initial
load are not rewritten just to fill the target size.

When a driver has no Delta auto-compaction counts for a view, refresh seeds
them from the registered target snapshot. This keeps a small first append
below the file threshold without disabling compaction when the threshold is
reached. Partitioned views count files per partition, up to Delta's per-table
statistics limit. Partitions outside that limit retain Delta's own behavior.
This applies when the table enables auto-compaction, partition statistics are
enabled and the session has no explicit auto-compaction override. Sessions
with a OneLake default filesystem or warehouse keep their native counter
management; the refresh candidate-size ceiling still applies.

CREATE and REFRESH use the application-level
`spark.sql.adaptive.coalescePartitions.enabled` value (default `true`) in their
private sessions, without inheriting temporary caller changes during a write.

On cluster and local masters, projection appends and staged window replacements
use estimated or measured bytes to limit the number of writers. The target is
`spark.databricks.delta.autoCompact.maxFileSize`. This does not require Spark
to change the partitioning of cached plans. Already computed rows can be
coalesced; larger inputs that still need computation are redistributed.

Calendar key replacements plan their key producer before registering the SQL
cache. Each repair consumer reads that same staged key set, so an explicit
`spark.sql.optimizer.canChangeCachedPlanOutputPartitioning=false` does not force
the producer to materialize every configured shuffle partition. The setting is
not overridden, unrelated caller caches keep their partitioning, and the staged
keys are unpersisted after the replacement.

For keyed replacements and MERGEs that would otherwise write one file per
shuffle partition, the refresh can enable Delta optimized write for the
statement. The session's explicit bin size is preserved. This does not set a
table property or change the caller's session.

The CREATE initial load and a clock-window refresh that overwrites the whole
view bin output by bytes with multiple shuffle partitions, unless the table sets
`delta.autoOptimize.optimizeWrite` itself. This changes the file layout, not
the rows downstream views replay.

## Window partitions keyed by several columns

The compiled program scopes a window partitioned by several columns, such as a
latest row per `(entity, day)`, by one key set per column. Their union is every
row that shares any one value with a change: a change to ten `(entity, day)`
pairs replaces each of those entities' days and each of those days' entities.

When the view proves it, a refresh replaces only the partitions that hold a
changed row. That holds when:

- the session uses case-insensitive name resolution;
- the view reads one relation through projections, filters and one window;
- each scoped column is one of that window's partition expressions, read from
  the same changed rows;
- each key column has the stored column's type: an integer, boolean, date,
  timestamp, decimal or binary-collation string;
- no changed partition has NULL in every key column.

One MERGE generally deletes those partitions' stored rows and inserts their new rows,
matching the changed tuples exactly. Each column's key list, where it fits,
also lets Delta skip the view's files and Spark the other partitions' input
rows. This also covers an append-only change that falls back from publishing
its new winners. Every other view keeps the per-column scope.

If a netted CDF change proves exactly one tuple and Delta can safely use the
literal predicate, a selective `REPLACE WHERE` can read the new snapshot directly.

With `spark.openivm.profile.refresh=true`, such a refresh records a
`window_tuple_slice` step. Its detail starts with one of the following and ends
with `by=merge` or, for the direct selective overwrite, `by=replace`:

- `write=direct`;
- `write=cascade`, when the target is written from the view delta that a
  downstream view reads;
- `write=append_fallback`, when an append-only change falls back from
  publishing its new winners.

Set `spark.openivm.refresh.windowTupleSlice.enabled=false` to replace every
partition the per-column scope reaches again.

## Refresh timing

`acquire_locks` is the historical acquisition envelope, not just mutex waiting.
With `spark.openivm.profile.refresh=true`, successful refresh acquisitions also
record separate `lock_*` intervals. `lock_dependency_resolution`,
`lock_downstream_resolution` and `lock_owner_resolution` precede
`lock_mutex_wait`; `lock_group_commit` measures admission after the mutex.
`lock_catalog_lookup`, `lock_registration_check`, `lock_publication_check`,
`lock_dependency_check` and `lock_witness_check` separate the checks under it.
`lock_state_admission` includes state restoration, writer admission and barrier
acquisition, and precedes `lock_guard_check`,
`lock_upstream_identity_check` and `lock_streaming_check`.

These acquisition subphases do not overlap one another. Compare their sum with
`acquire_locks` to find its remaining overhead; do not add that sum to the
enclosing acquisition interval. Their details include monotonic starts,
durations and status. Timing does not change the locks, source cuts or check order.

Plain-table publishers record `publish` around the complete publication, including
receipt validation and catalog work. Its `publish_read`, `publish_write` and
`publish_commit` intervals cover net-change materialization and row location,
Parquet/deletion-vector writes, and the Delta commit including its synchronous
hooks, respectively. A phase can have several intervals; sum those with the same
name, but do not add them to their enclosing `publish` interval. Time not covered
by these inner intervals remains visible in `publish`. An unchanged receipt has
no write or commit interval. Each observed interval includes its monotonic start,
duration and success/failure status.

With `spark.openivm.profile.refresh=true` and synchronous remote backup enabled,
`SHOW OPENIVM REFRESH PROFILE` includes `state_backup` for the required durable state backup, `after_query_span`
for finalization after the historical `query_span`, and `command_span` for the
enclosing refresh through backup and synchronous cleanup. The final diagnostic
profile write and telemetry publication are outside `command_span`.

These are nested intervals: do not add `state_backup`, `after_query_span` and
`command_span` together. Execution telemetry and insight capture remain attached
through finalization even when profile collection is disabled; a backup failure
reports a failed command. CREATE retains its existing timing fields and does
not yet emit `command_span`.

A refresh of a view a `STRING` input feeds records the proof of its stored rows
as `stored_rows_proof`. The one-time proof of a view's `DECIMAL` sums (#370)
records the same step. Its detail ends with `outcome=skipped` for the input
versions CREATE loaded, `outcome=reused` with `from=session` or `from=recorded`
and the `version` of the view's table whose proof it reused, or
`outcome=proved` when it compared the stored rows with the definition's. An
`INCREMENTAL STRICT` refresh that finds commits after the version its view
recorded records its check of them as `unacknowledged_refresh_recovery`, with
`outcome=proven` or `outcome=unproven`. When they are the commits of refreshes
that started from that version, such as one that stopped or that a repeated
unique key refused, the check compares the file lists of the two versions.

Remote backups run asynchronously by default
(`spark.openivm.stateSync.async.enabled=true`). CREATE, REFRESH and DROP
return after local commit and enqueue a coalesced remote backup. A failed
pass is retried with backoff, and session end waits, up to
`spark.openivm.stateSync.drainTimeout`, for pending passes before closing the
local state; see [asynchronous publication](STATE_SYNCHRONIZATION.md#asynchronous-publication).
If the driver is lost before publication, recovery starts from the last
published generation. Garbage collection still waits for successful
publication; a failed upload leaves its staging files intact until a later
pass publishes them. Likewise, a view that keeps range groups deletes the
generation its published state names only after its refresh publishes a state
that names another, so a restored state always finds its groups (#526).
Set `spark.openivm.stateSync.async.enabled=false` to wait for remote publication
and cleanup before the command returns, with upload failures failing the command.
Only one application at a time may change the views of a state-sync root; see
[one writer application per state-sync root](STATE_SYNCHRONIZATION.md#one-writer-application-per-state-sync-root).

DROP resolves the state-sync destination before removing the view and its managed
dependents, then publishes the catalog. A failed upload does not undo the local
deletion. On the same driver, retry `DROP MATERIALIZED VIEW IF EXISTS` with the
same resolved destination to publish it unless a later snapshot there already
covered the deletion. Publishing to another destination does not clear that
retry. With no pending deletion, dropping a missing view with `IF EXISTS`
neither opens the state-sync destination nor creates a snapshot. It does
remove an initial load that an interrupted CREATE of that name left before
certification, as described in [Streaming tables](STREAMING_TABLES.md).
A sibling's snapshot can capture an unfinished CREATE's input store before
its registration. The eligibility probe reports `registration_missing`, so
the identical `CREATE MATERIALIZED VIEW IF NOT EXISTS` can perform guarded
recovery before REFRESH. Recovery still checks declaration, ownership and
load proofs; a V3 restore keeps the portable Delta-input identity when the
new driver uses a different local state directory.
For an older failed retained-input capture with no table,
`DROP MATERIALIZED VIEW name` (with or without `IF EXISTS`) removes the
unpublished input store and publishes its removal. It refuses a partial
catalog record, an existing target, or state it cannot identify as an
unpublished capture. Do not delete the state directory by hand.
DROP deletes the storage it owns before the catalog entry. If that location
remains, DROP fails and keeps the registration, so the same DROP can be retried.
If DROP stops after the storage is gone, the retried DROP first removes the
registration it left, once the stopped DROP's retirement is proven. Before the
delete starts, DROP records the generation it deletes under
`_openivm-materialized-drops-v1` in the warehouse. If the delete stops partway
and leaves the location without a Delta table (an empty or missing
`_delta_log`), the retried DROP, or a retried streaming rebuild that cascades
to the view, finishes deleting that location first. A location that lost its
Delta log without such a record is never deleted.

In async mode, `state_backup_enqueue` measures submission, replacing `state_backup`.
`command_span` excludes the later remote upload and cleanup. The state-sync log
records each coalesced pass's actual `duration_ms`, `succeeded` and request count.
Do not compare this command span with synchronous durable-command timing without
labeling the backup mode.

## IVM DDL

```sql
-- Create a materialized view
CREATE MATERIALIZED VIEW sales_summary AS
  SELECT region, SUM(amount) AS total, COUNT(*) AS cnt
  FROM sales GROUP BY region;

-- Refresh after DML on base tables
REFRESH MATERIALIZED VIEW sales_summary;

-- Atomically advance every immutable VERSION AS OF source pin
ALTER MATERIALIZED VIEW historical_sales
  ADVANCE SOURCE VERSIONS (sales = 43, regions = 17);

-- Bring a view to its Delta inputs' current snapshots after a refusal that names it
ALTER MATERIALIZED VIEW sales_summary RESUME INPUTS FROM CURRENT SNAPSHOT;

-- Drop
DROP MATERIALIZED VIEW IF EXISTS sales_summary;

-- Check the latest refresh against the query at the source versions it recorded
VERIFY MATERIALIZED VIEW sales_summary;
```

[`VERIFY MATERIALIZED VIEW`](VERIFY_MATERIALIZED_VIEW.md) is read-only and
returns `PASS`, `FAIL` or `UNAVAILABLE` with a reason.

`DROP MATERIALIZED VIEW [IF EXISTS] name [RESTRICT | CASCADE]` defaults to
`RESTRICT`. A root with dependent materialized views or streaming tables
raises `OPENIVM_DROP_RESTRICTED` before any reader is removed or stopped.
`IF EXISTS` ignores a missing root only. `CASCADE` explicitly removes the
readers, leaves first. Overlapping cascades recheck the remaining readers
before dropping them; an already-removed root is a no-op even without
`IF EXISTS`. A successful DROP returns one row per dependent it removed
(`dropped_dependent`, `kind`) in removal order, not a row for the requested view.
`dropped_dependent` is fully qualified (for example, `spark_catalog.sales.daily`).
A leaf or an ignored missing root returns no rows. An MV-only cascade also
logs a single `WARN` listing the same qualified names in the same order.

Before upgrading a job that intentionally removes a whole graph, change the
statement to `DROP MATERIALIZED VIEW IF EXISTS p CASCADE` or drop leaves first.
For an unmodified legacy client, `SET spark.openivm.dropMaterializedView.defaultBehavior=CASCADE`
restores the old default for that session. Explicit `RESTRICT` still wins.
`RESET spark.openivm.dropMaterializedView.defaultBehavior` after the migration.

**Destructive recovery:** save the definitions and back up accepted rows for
the root and every named dependent first. DROP discards their retained-only
history; rebuilding from today's source snapshots cannot recover those rows.
Prefer an approved in-place adoption where possible. Only after reviewing the
loss, stop writers, drop explicitly with `CASCADE`, then recreate the root
first and the dependents in reverse removal order. Verify each accepted bag
and cursor before resuming writers. For dbt, `dbt run --select p+` selects the
whole graph after an intentional wipe. `dbt-fabricspark` ignores DROP result
rows. Running just `p` cannot restore missing descendants or retained history.

Remove a materialized view with `DROP MATERIALIZED VIEW`, not with `DROP VIEW`
and `DROP TABLE` of its public view and backing table. Those leave its
registration, so `CREATE`, `CREATE OR REPLACE`, `REFRESH`,
`ALTER ... SET REFRESH POLICY`, `SHOW OPENIVM REFRESH ELIGIBILITY` and the
refresh of a view that reads it refuse with `[OPENIVM_ORPHANED_REGISTRATION]`
before they change anything. The refusal names `DROP MATERIALIZED VIEW`, which
requires `CASCADE` to release the registration together with its readers. A bare-name
`CREATE` refuses the same way rather than register the view a second time.
A view created under a bare name records no database, so a view that reads it
looks for it in the database its own query read it from, and a statement that
names it from another database refuses as orphaned only once no database holds
its data.
That DROP also works once the storage went with them, as it does when a
lakehouse drops a managed table. The view's own registration and its missing
storage prove the view, the DROP deletes nothing at that location, and with
state sync it records the view's retirement, as any DROP does.
It works too when the storage went and the view's relations stayed: deleting
the table folder keeps its public view and backing table, and a lakehouse's
`DROP TABLE` of the managed backing table keeps the public view. The DROP then
removes those relations from the catalog with the registration. Until then,
`REFRESH`, guarded or not, `ALTER ... SET REFRESH POLICY` and the refresh of a
view that reads it refuse before they change anything: the refusal says that no
Delta table is at the view's location and names that `DROP`, with the views it
also drops, and `CREATE`. When files remain at the location without a Delta
table and no DROP recorded deleting them, the DROP refuses while they remain,
so the refusal names removing that location first. A location that holds
another Delta table refuses as that other table. The DROP never
removes a relation at the view's names that is not its own, such as another
view or a backing table at another location: with state sync the DROP refuses
and changes nothing, and without it the DROP keeps that relation.
A view whose own Delta table was replaced outside OpenIVM, as `CREATE OR
REPLACE TABLE` on its location does, holds a table that no `CREATE` wrote.
`REFRESH`, a guarded `REFRESH` and `ALTER ... SET REFRESH POLICY` refuse it with
`MATERIALIZED_VIEW_TARGET_UNPROVEN` and change nothing. For a view stored
behind a backing table, the refusal names `DROP MATERIALIZED VIEW` and
`CREATE`. While its public view still reads that backing table at the view's
location, the DROP removes the table that replaced it with the view, whether
the view was created with a database or without one, and `CREATE` rebuilds it.

### Recovering a foreign-replaced table

For a same-name, table-shaped MV replaced by another writer, `CREATE MATERIALIZED
VIEW` can re-upgrade directly, whether the foreign Delta table is still registered
or an external `DROP TABLE` removed only its catalog entry. It requires a different
Delta UUID without OpenIVM ownership properties, or complete same-UUID history
showing a foreign `REPLACE TABLE` after the recorded owned version. A missing
relation alone, missing history, or still-owned data never authorizes retirement.
The old registration survives staging; only its state is retired when the normal
plain-table replacement journal publishes. Foreign rows remain unchanged until
that replacement commits, and a retry resumes the journal after a crash. Upstream
stream checkpoints are preserved. Existing readers are not automatically cascaded.
For proven foreign replacement with still-owned materialized dependents, CREATE
lists ready-to-run `DROP MATERIALIZED VIEW ... RESTRICT;` statements in leaf-first
order. State-sync dependency witnesses must also prove that no readers were omitted.

1. Stop concurrent writers and preserve any retained-only results you need.
2. Execute the listed statements in their exact order. They remove **only derived
   materialized views**, never the rebuilt plain parent, sources, or streaming
   tables/checkpoints. A streaming or unproven dependent requires separate recovery
   rather than a generated destructive command.
3. Retry the **same CREATE** for the parent. Its foreign rows remain untouched until
   the normal replacement commits.
4. Recreate the dependent views in source-to-leaf order. As at first go-live,
   creation seeds them from their source queries; retained-only history not present
   in those sources is not reconstructed.

When ownership or dependency evidence is unavailable, do not execute DROP or CASCADE
as a shortcut. Preserve the tables and registrations, restore matching OpenIVM state
and Delta ownership/history evidence from backup, verify their generations, and
retry the original CREATE. If that evidence cannot be restored, retain the data for
an operator-reviewed recovery rather than deleting an unproven generation. This
path does not adopt a publisher's distinct destination table.

An application that sets no `spark.openivm.stateSync.uri` keeps the state of a
view outside every lakehouse only on its driver. A new driver finds such a
view's relations and Delta table in the catalog, and none of its state. When
OpenIVM created the view and refreshed it, `CREATE` (with or without
`IF NOT EXISTS`), `REFRESH` in every form, `ALTER MATERIALIZED VIEW` and
`VERIFY MATERIALIZED VIEW` refuse with `[OPENIVM_VIEW_STATE_LOST]` before they
change anything, and `SHOW OPENIVM REFRESH ELIGIBILITY` declines with
`state_lost`. The refusal names the remedy: `DROP MATERIALIZED VIEW` removes
what OpenIVM left of the view, its relations and its Delta table's directory,
also with `IF EXISTS`, and `CREATE` then creates it again from its inputs.
`CREATE OR REPLACE MATERIALIZED VIEW` does both. Where views registered in this
application read it, the refusal names them, and the DROP refuses until they
are dropped first. Only relations OpenIVM provably created count: a Delta table
with a CREATE's markers at the location a CREATE of that name stores it, behind
a public view that reads exactly that table when the view has one, at a
location no registration claims. A view that no refresh has committed to is
what a first CREATE that stopped before it registered the view leaves; `CREATE
... IF NOT EXISTS` adopts it as before. Set `spark.openivm.stateSync.uri` when
applications start to keep the state of their views across drivers.

If OpenIVM created and refreshed a view but the current application cannot find
its state, CREATE can refuse with `OPENIVM_VIEW_STATE_LOST`. Restore the state
from the original `spark.openivm.stateSync.uri` or rebuild the view. With state
sync configured, DROP and CREATE OR REPLACE remove lost relations only when the
CREATE proof at the current state-sync location still identifies them. Otherwise
both statements refuse before changing them. If the source skips change commits,
a rebuild uses its current snapshot and can discard rows the view kept after
those commits.

A cascade of materialized views needs no streaming checkpoint archive.
If it includes a streaming table, configure
[`spark.openivm.streaming.checkpointArchive.uri`](STREAMING_TABLES.md) first.
A refusal identifies the known dependents and the reason for stopping.

DROP finds the dependents from what OpenIVM recorded about each view when it
was created: its dependency map, the managed views and streaming tables it read,
and its recorded source snapshots and source names. It reads the Delta logs of
the views it drops and of the tables their readers name, not those of every
table in the lakehouse. While it holds the dependents' lifecycle guards, it
reads again only the logs of the views it drops, and reuses what it read of
other tables while planning.
`spark.openivm.streaming.lifecycleAdmissionTimeout` bounds the wait for those
guards from when the wait starts, so planning the cascade does not use it up.
DROPs that run at the same time on views that one view reads all complete. The
first DROP to reach that view drops it, and each of the others drops its own
view.

Run `REFRESH MATERIALIZED VIEW`, `ALTER ... SET REFRESH POLICY` and
`ALTER ... ADVANCE SOURCE VERSIONS` with both `spark.databricks.delta.write.txnAppId`
and `spark.databricks.delta.write.txnVersion` unset. Delta skips a view or
catalog write when it has already committed that transaction. If either setting
is present, refresh fails before recovery, leaves the session settings unchanged
and does not advance source cursors. Unset both and retry. In `foreachBatch`,
pass `txnAppId` and `txnVersion` as options on the intended writer instead.
[Relation-local Delta inputs](#relation-local-delta-inputs) and projection
writes still use their own transactions internally, with one Delta app ID per
view and writer ([guarded refresh](GUARDED_REFRESH.md)).

`ADVANCE SOURCE VERSIONS` requires an exact map covering all and only pinned
sources. It never resolves "latest": each supplied Delta version is validated,
the old/new snapshot delta is applied through the existing incremental program,
and the query pins, pin telemetry, source watermarks, and MV version are
published together only after the data apply succeeds. Repeating the same map is
a no-op. A change to a pinned lookup, or to the groups a view aggregates again,
that a refresh would recompute (`deduplicated_lookup_count`,
`computed_lookup_null_test`, `grouped_lookup_null_test` or `nested_group_change`)
refuses the advance with
`ADVANCE_SOURCE_VERSIONS_NOT_INCREMENTALIZABLE` and leaves the view as it was;
drop the view and create it at the new versions. Before advancing a pin, refresh any changed unpinned CDF inputs.
Their paths, table IDs and versions must still match the consumed cut, even
when a replacement table has the same version as its predecessor.
For views with both pinned and live CDF inputs, a refresh that proves no
rows changed records the live versions without moving the pins or writing
the MV. If an older refresh advanced only the secondary cursor, refresh
rechecks the interval from the version recorded in the MV catalog.

Even an empty delta requires a committed target before refresh can consume
staging or advance cursors. A failed preflight leaves the cut unchanged and
does not create a recovery guard. An interrupted guarded publication remains
protected.

DML on a tracked base table (INSERT / DELETE / UPDATE / MERGE) is intercepted
by `IvmDmlInterceptorRule`, which tees the change set to a per-base-table Delta
staging path keyed by `(base_table, op_type, txn_ts)`. `REFRESH MATERIALIZED VIEW`
recompiles the view via openivm + lpts (target dialect `spark`), rewrites the
emitted DuckDB-style SQL into Spark-executable form (`SparkRefreshRewriter` +
`LptsSparkDialect`), and applies it to the MV's Delta table.

## Intercepted MERGE changes

In intercept mode, MERGE publishes signed **target** changes from the committed
Delta-version interval, not its source rows. The existing exact multiset-difference
capture handles matched updates/deletes, unmatched inserts and target-only actions
without enabling Delta CDF. Staging records and the source ledger position publish
together only after capture succeeds; an identity mismatch or unavailable exact
comparison fails without advancing that position or substituting a full refresh.
The MERGE itself may already have committed when capture fails; do not blindly
retry the DML. The existing reconciliation path can recover unrecorded commits.

## Intercept change stamps and CREATE cuts

In intercept mode every staged change of a source table gets a millisecond stamp
that never goes back: the wall clock, unless that has not passed the newest stamp
the table has assigned. That newest stamp is persisted with the table's staging
records, so a fresh driver continues after it. A view's CREATE cut is the newest
stamp at CREATE, stored as an exact instant. A clock step back, a driver time-zone
change or a daylight-saving repeated hour cannot hide a change from a view or
replay one.

Views created by earlier releases store the cut as local text without a time
zone. REFRESH never reads that text in the driver's zone. A refresh that
recomputes the view (`REFRESH POLICY FULL`, or the first refresh after leaving
it) does not need the cut: it collects every change the view has not applied and
replaces the text with an exact cut. An incremental refresh uses the text only
when the staged changes fix its meaning: no change the view has not applied lies
within a day of it, or exactly one staged change is an instant that some time zone
writes as that text, the view has not applied it and has applied nothing at or
before it. Otherwise REFRESH fails before writing and names the view. Rebuild it
in place, which reloads it from its sources with an exact cut:

```sql
ALTER MATERIALIZED VIEW sales_summary SET REFRESH POLICY FULL;
ALTER MATERIALIZED VIEW sales_summary SET REFRESH POLICY AUTO; -- or its policy
```

`DROP MATERIALIZED VIEW` followed by `CREATE MATERIALIZED VIEW` also works.
`CREATE OR REPLACE` with the same definition does not rebuild the view.

## Managed initial CTAS namespaces

When `spark.openivm.managedTablesRoot` is set, or the view's database is a
[lakehouse database](LAKEHOUSE_DEFAULTS.md), initial CREATE data writes use the
logical qualified target identifier plus LOCATION, not a `delta.<path>` CTAS
identifier. This keeps Fabric auto-discovery in the target's real namespace.
An absolute local root and its `file:/` or `file:///` URI spellings identify the
same managed parents for CREATE locks and the child's direct dependency map.
For a fresh CDF view whose public name is its data table and whose columns do
not require a separate schema declaration, a lakehouse load writes under
`Files/_ivm-create-staging` first. Only after verifying the initial Delta commit
does CREATE rename the directory into `Tables`, without overwriting an existing
destination, and register the name. Before staging on a verified local filesystem, CREATE can
move a pre-existing unregistered, logless directory to
`Files/_ivm-create-residue/<attempt>` without overwriting anything. CREATE
keeps the original contents there; if the folder or registration changes,
it refuses and restores the directory when its public name is still free.
It does not traverse links or clean occupied ABFS paths: OneLake shortcuts
look like ordinary folders to Hadoop. Quarantine is local-only, not an HDFS feature.
A fresh staged ABFS load refuses an occupied destination before writing data;
verify ownership and shortcut status before manually removing anything.
Promotion still refuses a new claimant. A registered MV's DROP checks its
owned storage for absence before and after catalog cleanup, polling for up
to five seconds per check without deleting again. A plain Spark DROP gives a
later CREATE no OpenIVM ownership proof.
A cancelled load therefore never exposes an
empty public Delta log to Fabric auto-discovery. An already occupied, unproven
public name is not dropped. Non-managed deployments retain concurrent path CTAS.

A view's managed path is `<managedTablesRoot>/<folder>/<table>`. Without the
setting, `<managedTablesRoot>` is the `Tables` folder of the view's lakehouse.
`<folder>` is the
folder directly under the root that the catalog reports as the location of the view's
database, or of the current database when the name has none. Otherwise it is the
database name, and a name without one has no folder. A Fabric lakehouse keeps schema
`dbo` in `Tables/dbo` under an internal database, which is also the current database of
its notebooks. A view named without a schema therefore lives in `Tables/dbo`, like one
named `dbo.<view>`. A view that reads another view finds it by either name its relation
reports: it gets the other view's unique keys, derived or declared, and a same-SQL
CREATE OR REPLACE rebuilds it when its refresh can't read the other view's history. A
clock-window view reads a view its own window bounds as a windowed view, not as a
lookup its lookup limit refuses (#534).
A refresh pairs each view it reads with the lock it holds on that view by the table the
view keeps its rows in, so the view takes the same incremental paths as in any other
database.

## Native namespace session isolation

CREATE/REFRESH session clones retain inherited current-catalog/database state
without revalidating unchanged namespaces through public catalog setters. This
preserves Fabric internal database names while still propagating non-default
V2 catalogs and multipart namespaces when their cloned state differs.

## Related contracts

- [Guarded refresh](GUARDED_REFRESH.md) describes query-hash and physical-table identity checks.
- [Lakehouse defaults](LAKEHOUSE_DEFAULTS.md) describes the settings OpenIVM derives from each lakehouse.
- [Verify a materialized view](VERIFY_MATERIALIZED_VIEW.md) compares a refresh's committed rows with its recorded evidence.
- [State synchronization](STATE_SYNCHRONIZATION.md) describes checkpoint publication and restore.
- [Generated SQL](GENERATED_SQL.md) describes native-to-Spark dialect translation.
