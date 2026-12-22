# Materialized views

The bridge classifies materialized-view queries (via openivm's `PRAGMA
compile_refresh`) and dispatches to one of several Spark-side rewrite paths:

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

## Per-view refresh policy

A refresh policy applies to one materialized view, not to its sources or its
consumers. Put `REFRESH POLICY` after any table clauses and immediately before
`AS`. Omit it to keep the existing `AUTO` behavior.

```sql
CREATE MATERIALIZED VIEW sales_summary USING delta
  REFRESH POLICY INCREMENTAL STRICT AS
  SELECT region, SUM(amount) AS total FROM sales GROUP BY region;

ALTER MATERIALIZED VIEW sales_summary SET REFRESH POLICY FULL;
REFRESH MATERIALIZED VIEW sales_summary;
```

| Policy | Behavior |
| --- | --- |
| `AUTO` | Use the engine's normal classification and fallback rules. Older registrations without a policy also use `AUTO`. |
| `FULL` | Recompute from the defining query on refresh rather than applying an incremental update. A later refresh skips the recompute and reports no pending deltas when the query is deterministic, reads no views, user-defined functions or session values (the current catalog, database or user, or a session variable), every source is a Delta table with the identity and version that the last recompute read, and the SQL session settings that can affect its rows (such as the session time zone, ANSI mode and the Spark version) match the last recompute's. In CDF mode its sources do not need `delta.enableChangeDataFeed`: the view reads source snapshots, not change rows, and its own table still records a change feed for incremental consumers. Changing the view to another policy requires the sources to enable the change feed. |
| `INCREMENTAL` | Require an incrementalizable definition on CREATE or ALTER; allow a safe runtime fallback if incremental maintenance is unavailable for a refresh. |
| `INCREMENTAL STRICT` | Require an incrementalizable definition and fail a refresh rather than silently switching to full recomputation. |

The initial load still materializes the view. `ALTER ... SET REFRESH POLICY`
changes the policy on the existing registration; it is not a one-time override
for the next refresh. To inspect the registered policy with a guarded refresh,
see [Guarded refresh](GUARDED_REFRESH.md). `EXPLAIN CREATE MATERIALIZED VIEW` and
`SHOW REFRESH SQL FOR CREATE MATERIALIZED VIEW` describe the default compiler
strategy and do not accept an explicit policy clause or `OR REPLACE`.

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
aggregate whose entire output group is being repaired.

Only a clock-independent, constant calendar is fixed. A single-row parameter
or calendar bound must also be stable: Spark checks nested aggregates even
when that input has no changes. For a generated calendar with changing bounds,
Spark compares the referenced endpoints or generated dates at both source
cuts. A projected global `ROW_NUMBER` above scoped groups
can also shift later rows. Spark numbers that suffix using retained rows and
the repaired groups, without reevaluating the earlier partitions.

An unprovable scope fails before the target or its consumption cursors change.
If a snapshot-pinned lookup precludes keyed repair, the rejection does not
leave a pending pinned operation.

Every `INCREMENTAL STRICT` refresh that writes incrementally checks the Spark
version and a digest of the baseline `spark.sql.*` settings, including
defaults. CREATE and every recompute record the settings that computed the
stored rows. For example, the session time zone can change
`CAST(ts AS DATE)`, and ANSI mode or `spark.sql.legacy.sizeOfNull` can change
`size(NULL)`. The check is conservative: even a reader setting such as
`spark.sql.parquet.enableVectorizedReader` can invalidate it. File and shuffle
partition sizing can change. Restore the baseline settings before retrying.
After a Spark version change (including a patch), or if the settings record
is missing or cannot be reproduced, recreate the view on the new runtime.

`AUTO` and `INCREMENTAL` refreshes compare the same record before applying
changes to a view that reads the session time zone, such as
`CAST(ts AS DATE)` or `hour(ts)`. If it differs, Spark recomputes the view
from the source snapshot instead of merging rows evaluated in both zones. The
refresh reports `full_refresh_executed` with reason `sql_settings_changed` and
records the current settings, so later refreshes under them are incremental
again. A refresh with nothing to apply keeps the rows and the record. The
digest cannot tell which setting changed, so any recorded setting change or a
Spark version change triggers one recompute of such a view. Other views stay
incremental and drop a record that no longer matches. Views without a record
are unchanged. `ALTER MATERIALIZED VIEW ... ADVANCE SOURCE VERSIONS` does not
recompute, so run it under the recorded settings.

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
or protocol stops the refresh.

Spark matches every lossless output field, including derived and nullable
fields, against all current arms **before** `DISTINCT`. `FLOAT` and `DOUBLE`
values remain in the result, not the key. At least one lossless field is
required. Spark compares the full slice for each key, replacing it only if
membership changes. Removing one of several identical copies alone does
not rewrite the slice.

For a `SIMPLE_PROJECTION` over a `LEFT JOIN`, the first right-hand match
withdraws a NULL-extended row even if the compiler's key probe contains only
inserts. Spark resolves the optional inputs from the analyzed query, including
qualified names, aliases and CTEs.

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

Before choosing an intercept writer, Spark checks the SQL settings recorded
at CREATE and matches the collected stages to the source snapshots, even
when only the preserved input changed. A write between collection and
capture requires a `REFRESH` retry. Probes, appends and replacements read
the same snapshots, so later changes remain pending. Restore incompatible
settings before retrying; recreate a view that lacks the settings record.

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

For row-local `LEFT JOIN` projections, STRICT CDF uses Spark equality to
find affected `FLOAT` and `DOUBLE` keys. Both signs of zero match, NaN
matches NaN, and only `<=>` matches NULL to NULL. The row comparison
still checks the original floating-point bits, so a sign-only payload
change is not lost.

**Upgrading incremental views.**
Views created before the SQL settings record was introduced lack that record.
A metadata-only or net-zero cut records the consumed versions without changing
the stored rows or their settings. Earlier releases let an `AUTO` or
`INCREMENTAL` write under incompatible settings, including a window refresh,
merge rows from both sessions and drop the record: retained and updated rows
may use different dates for the same timestamp. Restoring the old settings
cannot repair those rows. Such a write to a view that reads the session time
zone now recomputes the view and records its settings instead, so a
policy-only promotion keeps a valid baseline for them. Other views still drop
the record.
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
`CREATE MATERIALIZED VIEW` with the original definition. If the view supports
both policy transitions, you can instead rebuild it in place:

```sql
ALTER MATERIALIZED VIEW sales_summary SET REFRESH POLICY FULL;
ALTER MATERIALIZED VIEW sales_summary SET REFRESH POLICY INCREMENTAL STRICT;
```

These are explicit recomputations. The second captures the source versions
and SQL settings for subsequent incremental refreshes.

For clock-dependent CDF views, `OPTIMIZE`, `VACUUM` and ordinary table
property updates can leave the rows unchanged. When the Delta log proves
this for every commit up to a newer snapshot, refresh can read that
snapshot instead of files removed by maintenance. It still consumes all
signed changes and evaluates the clock. Missing history or a change to
table identity, schema, partitions, protocol or CDF is not a maintenance
proof.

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
decoding can replace malformed UTF-8. A non-skipping, single-source
projection that copies a `STRING` column or filters on it, or an aggregate
that groups by a `STRING` column, can instead preserve the original bytes
on both change images and in the corresponding intercept cascade. This
applies to supported, non-clocked scalar results without joins. A derived
expression such as `hex(s)` alone does not select this path. Retained
appends keep their existing decoder.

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

For exact inputs, including managed lookups, refresh can read the before
image from newer files only when the Delta log proves every intervening
commit preserved the snapshot and the comparison is independent of scan
order. This stops at the first change, even if more maintenance follows.
Ranked lookups, `FIRST`, floating-point sums and `DISTINCT` on collated
strings can change after a file rewrite. When repair needs one of these
comparisons, it uses the recorded snapshot even if compaction is the only
commit. Only files selected by the prior scan are required. A missing
required file or deletion vector stops the refresh before staging; a
pruned partition or a comparison proven unnecessary does not. The recorded
interval and signed feed stay intact.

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
MVs, streaming tables or their aliases: these remain exact. A definition
without annotations retains the existing session behavior. See also
[streaming input options](STREAMING_TABLES.md).

For a skipping input, the MV's synchronized RocksDB shard retains projected
rows from the initial snapshot and accepted appends. Lookup changes, clock
advances and historical evidence can use those rows after a source delete
and VACUUM. The published result remains in Delta. Keep state sync enabled
when moving between drivers. Changing the input policy requires a new
definition, not an offset edit.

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
Queries with a separate proof for replacing whole output groups keep that
plan when the key cannot be pushed through every lookup, the result contains
nested values that cannot be compared by the scoped writer, or early
evaluation could fail on a transient change or a row excluded by `STACK`.
This includes unsafe conversions in `HAVING` or a filter on a grouping alias.

The only full recomputation allowed for these subscriptions is a proved
whole-source overwrite (including an empty one). The operation, scope and
removed file set must agree. After validating every commit through the
captured end version, exact inputs use that pinned snapshot, not the latest
table. Skipping inputs retain their own history, restarting at their last
proved overwrite and adding only accepted rows through the cut. For these
inputs, files superseded by that overwrite may expire, but the full log
interval, the replacement snapshot and files needed for later accepted
changes must remain readable. Restore missing required files before retrying.
Predicate and dynamic overwrites, removing the last partition with DELETE,
and internal MV writes are not reset proofs. Missing history or required
files, ambiguous resets, identity or incompatible schema changes, unsupported
plans and unproved state lag fail instead of advancing the cursor.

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
missing or unrecognized writer metadata. Recreate the subscription to start
from the current snapshot. To avoid ambiguity **before** a reload of a nonempty
source, use a static empty overwrite followed by an append from staged data.
These are two commits; readers can observe the empty table between them.

On retry, only the exact committed target transaction can publish a prepared
input cut. If only target maintenance ran, refresh collects again from the
committed input history, even if a previous retry already discarded some
unwritten segments.

### Opt-in STRICT correctness repair

This legacy option does not apply to relation-local subscriptions. For
the ordinary `INCREMENTAL STRICT` partitioned windows, joined `GROUP_RECOMPUTE`,
DISTINCT-over-UNION and outer-join projections described above, it permits only
a verified whole-source overwrite, not a missing watermark or feed, a changed
identity, or a predicate or tagged dynamic overwrite. The same full-file
coverage rule as for exact inputs applies to untagged partitioned overwrites.

In Delta CDF mode, a refresh that finds a tracked source with a new table ID or
location recomputes the view instead of reading the new table's change feed.
`INCREMENTAL STRICT` normally rejects that recomputation. Set
`spark.openivm.refresh.strictRepair.enabled=true` (session or Spark
configuration, default `false`) to allow it when the only cause is one of:

| Code | Cause |
| --- | --- |
| `cdf_watermark_missing` | The view has no recorded change-feed watermark for the source. |
| `cdf_change_data_unavailable` | Change data for the pending versions is disabled, removed or truncated. |
| `source_identity_changed` | The source was dropped and recreated or replaced. |
| `source_replaced` | The source was overwritten. |

The repair reads every source at one pinned version, records those versions as
the view's watermarks and keeps the `INCREMENTAL STRICT` policy. Its refresh
receipt has outcome `correctness_repair_executed` and reason
`strict_repair:<codes>`, with the codes sorted and comma-separated. Any other
cause, such as a view changed outside OpenIVM (`state_lag`), a definition that
no longer compiles or a pending policy or layout change, is still rejected with
`incremental_strict_rejected`.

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
view's committed shape, and a retry converges.

An incremental consumer of the public view stays exact. In intercept mode a
consumer of a `HAVING` view receives the public diff of each refresh, while a
consumer of an incrementally maintained Top-K view is recomputed on each
refresh, as it is for a Top-K view created incremental. In CDF mode the consumer
recomputes once for the range that crosses the switch, which an
`INCREMENTAL STRICT` consumer refuses as it refuses any upstream overwrite, and
afterwards applies the public diff between the range's two snapshots.

### CREATE OR REPLACE

`CREATE OR REPLACE MATERIALIZED VIEW` declares the complete desired state of a
view, so an omitted policy clause means `AUTO`. It cannot be combined with
`IF NOT EXISTS`. If the view does not exist, it behaves exactly like `CREATE`.

If the view exists with the same definition, only its refresh policy changes, in
place, through the same path as `ALTER ... SET REFRESH POLICY`. The Delta table
and its identity are kept. Restating the current policy commits nothing.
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
- the resolved source tables, their schemas and the analyzed output schema.

Any other definition is a redefinition. The new definition is built completely
at fresh physical paths, so it gets a new location and Delta table identity.
Plain Spark readers (including `CREATE TABLE AS SELECT`) continue to see the
old view while the replacement is prepared. The swap removes the old names,
publishes the new metadata, and only then registers the new table and optional
public view. A reader can get a missing-relation error during that gap, but
cannot read an unpublished replacement through either name.

The metadata write is the commit point. On a failure before it, the old
definition remains authoritative. If the driver stops during the swap, the
next `CREATE OR REPLACE`, `REFRESH` or `DROP` uses the journal to restore the
old registrations before that point or finish installing the new registrations
after it. While the swap is still running, such a command on another driver
that shares the state root fails after five seconds instead. The old data is
retired only after installation. A failure after the commit does not roll the
published definition back.

A redefinition is rejected, before anything is touched, when other materialized
views or streaming tables read the view, under its name or through another
catalog name or SQL view that resolves to its Delta table, either now or when
that reader was created, when either definition pins source
snapshots or keeps grouped-window state, when a source-version advance, policy
switch or pin repair is pending, when the new definition reads the view itself,
when OpenIVM does not own the view's catalog registration, or when
`spark.openivm.managedTablesRoot` is set. Use `ALTER ... SET REFRESH POLICY` or
`DROP` followed by `CREATE` for those views. A `CREATE MATERIALIZED VIEW` whose
sources resolve to the view's Delta table, under any name, waits for a running
redefinition and fails if that redefinition retired the table, and a
redefinition waits for such a `CREATE` to finish. A source that is a non-Delta
V2 table counts as reading every materialized view's Delta table. CREATE
also takes read locks for all known streaming targets in this case. It checks
their reset journals and pending DROP receipts again under lock, including
operations that outlive a catalog entry. A mixed query still checks each
resolved Delta source by physical identity, even through an alias or path.

### Interrupted CREATE

With a Delta catalog and intercepted changes, CREATE publishes the catalog row
and then a completed-refresh witness in the view's state. If that witness write
fails, or the driver stops between the two, the next `REFRESH` of the same
generation recomputes the view once from its sources and then refreshes
incrementally again. A retried CREATE in the same driver reports that the view
exists, and `CREATE ... IF NOT EXISTS` succeeds. DROP deletes the witness, and
a witness from an earlier generation of the name is never accepted. A
relation-local `cdf` or `log` subscription cannot be recomputed this way and
keeps failing its refresh; drop and recreate it.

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
| `SEMI_ANTI_RECOMPUTE`  | 9    | Currently fallbacks to FULL_REFRESH (documented) | `SemiAntiSpec`         |

MIN/MAX grouped aggregates use the `AGGREGATE_GROUP` affected-groups path
(`AggregateMinMaxSpec`). N-way INNER/LEFT/RIGHT/FULL OUTER joins ride on the
AGGREGATE_GROUP or SIMPLE_PROJECTION path (`JoinsSpec`). MV-over-MV chains are
supported at depth ≤ 2 (`ChainedSpec`); depth > 2 is out of scope.

Adding signed changes to a stored floating-point sum can give a different
result from summing the rows, even without deletes. `AGGREGATE_GROUP` and
`SIMPLE_AGGREGATE` views therefore recompute `SUM` and `AVG` over `FLOAT` or
`DOUBLE` from the source for every group a refresh changes. Such a refresh
reads the source again, joined to the changed groups, and rewrites their rows
a second time; insert-only batches take the same path. Integer and `DECIMAL`
sums keep the additive update.

A `SIMPLE_PROJECTION` counts and replaces copies of `-0.0` and `0.0`
separately, so each stored copy keeps the sign of its source value.

A bounded window replacement binds each affected partition key as an exact
value: text as its UTF-8 bytes, a timestamp as microseconds and a date as
epoch days. String escaping, the session time zone and the JVM time zone
cannot change which partition it replaces. A `FLOAT` or `DOUBLE` key is typed
exactly, and a zero key is matched as the range from `-0.0` to `0.0`: Spark
puts both zeros in one partition, but a Parquet dictionary filter on an
equality treats them as different values and would skip rows holding `-0.0`.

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
schemas and consumed versions, and to the target's identity and version.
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
the grouped-state identity) are computed from the value the refresh inherited,
so toggling the gate never invalidates existing state.

With `spark.openivm.profile.refresh=true`, `SHOW OPENIVM REFRESH PROFILE` records
one `projection_candidate_limit` step per refresh whose detail reports the gate,
whether it was applied, and the inherited and effective values.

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

## Refresh timing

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

Remote backups run asynchronously by default
(`spark.openivm.stateSync.async.enabled=true`). CREATE, REFRESH and DROP
return after local commit and enqueue a coalesced remote backup. If the
driver is lost before publication, recovery starts from the last published
generation. Garbage collection still waits for successful publication; a failed
upload leaves its staging files intact and is logged in the background.
Set `spark.openivm.stateSync.async.enabled=false` to wait for remote publication
and cleanup before the command returns, with upload failures failing the command.

DROP resolves the state-sync destination before removing the view and its managed
dependents, then publishes the catalog. A failed upload does not undo the local
deletion. On the same driver, retry `DROP MATERIALIZED VIEW IF EXISTS` with the
same resolved destination to publish it unless a later snapshot there already
covered the deletion. Publishing to another destination does not clear that
retry. With no pending deletion, dropping a missing view with `IF EXISTS`
neither opens the state-sync destination nor creates a snapshot.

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

-- Drop
DROP MATERIALIZED VIEW IF EXISTS sales_summary;
```

Run `REFRESH MATERIALIZED VIEW`, `ALTER ... SET REFRESH POLICY` and
`ALTER ... ADVANCE SOURCE VERSIONS` with both `spark.databricks.delta.write.txnAppId`
and `spark.databricks.delta.write.txnVersion` unset. Delta skips a view or
catalog write when it has already committed that transaction. If either setting
is present, refresh fails before recovery, leaves the session settings unchanged
and does not advance source cursors. Unset both and retry. In `foreachBatch`,
pass `txnAppId` and `txnVersion` as options on the intended writer instead.
[Relation-local Delta inputs](#relation-local-delta-inputs) still use their
own transactions internally.

`ADVANCE SOURCE VERSIONS` requires an exact map covering all and only pinned
sources. It never resolves "latest": each supplied Delta version is validated,
the old/new snapshot delta is applied through the existing incremental program,
and the query pins, pin telemetry, source watermarks, and MV version are
published together only after the data apply succeeds. Repeating the same map is
a no-op. Before advancing a pin, refresh any changed unpinned CDF inputs.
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

When `spark.openivm.managedTablesRoot` is set, initial CREATE data writes use the
logical qualified target identifier plus LOCATION, not a `delta.<path>` CTAS
identifier. This keeps Fabric auto-discovery in the target's real namespace.
An absolute local root and its `file:/` or `file:///` URI spellings identify the
same managed parents for CREATE locks and the child's direct dependency map.
Non-managed deployments retain concurrent path CTAS. Ownership, table identity,
precommit cleanup, committed-path reuse and subsequent registration are unchanged.

## Native namespace session isolation

CREATE/REFRESH session clones retain inherited current-catalog/database state
without revalidating unchanged namespaces through public catalog setters. This
preserves Fabric internal database names while still propagating non-default
V2 catalogs and multipart namespaces when their cloned state differs.

## Related contracts

- [Guarded refresh](GUARDED_REFRESH.md) describes query-hash and physical-table identity checks.
- [State synchronization](STATE_SYNCHRONIZATION.md) describes checkpoint publication and restore.
- [Generated SQL](GENERATED_SQL.md) describes native-to-Spark dialect translation.
