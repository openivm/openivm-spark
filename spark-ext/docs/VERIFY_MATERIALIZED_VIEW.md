# Verify a materialized view

`VERIFY MATERIALIZED VIEW` checks that the rows one refresh of a materialized
view committed are the rows its defining query returns at the source versions and
statement clock that refresh recorded. It writes nothing.

```sql
-- The refresh that committed the view's current version
VERIFY MATERIALIZED VIEW sales_summary;

-- A named refresh
VERIFY MATERIALIZED VIEW lakehouse.dbo.sales_summary AT REFRESH '<refresh_id>';
```

VERIFY returns one row. `status` is `PASS`, `FAIL` or `UNAVAILABLE`. It never
returns `PASS` unless it compared the committed rows with the query at pinned
versions. An error while reading the rows it compares fails the statement.

## Before you verify

- Enable `spark.openivm.profile.refresh=true` in the session before refreshing, or set
  `spark.openivm.queryLog.enabled=true` when the application starts. Each
  successful CREATE and REFRESH then records a `refresh_evidence` row (see
  [Guarded refresh](GUARDED_REFRESH.md)). Both settings record the same row; with
  the query log alone it is the only row `SHOW OPENIVM REFRESH PROFILE` lists for
  the operation. A refresh recorded without evidence cannot be verified.
- Verify a refresh within `spark.openivm.profile.retention` (default `7d`). The
  refresh profile drops older rows, but keeps the evidence of each view's latest
  CREATE or REFRESH until the view is dropped, so VERIFY without `AT REFRESH`
  keeps working for a view that stopped refreshing.
- With [state synchronization](STATE_SYNCHRONIZATION.md), evidence reaches the
  published state with the next publication. A refresh that changed no other
  state, such as one that reports `no_pending_deltas`, publishes none of its
  own: the application's end publishes it, unless the driver is lost first. The
  refresh that committed the view's current version published its evidence
  with that version.
- Run VERIFY in a session with that refresh's Spark version, SQL settings and
  `spark.sql.session.timeZone`. New evidence excludes options of registered
  catalogs the defining query can be proven not to read. Catalog registrations,
  options of catalogs the query reads, and ambiguous dependencies remain
  guarded. Older evidence retains its original settings comparison.
- Name the view as `REFRESH` would. That includes the internal database a
  managed lakehouse reports for a schema, and a bare name in that database.

Find a refresh id in the `refresh_id` column of a guarded
`REFRESH ... EXPECT QUERY HASH ... IF EXISTS`, of an earlier VERIFY, or of the
`refresh_evidence` rows in `SHOW OPENIVM REFRESH PROFILE`.

Without `AT REFRESH`, VERIFY checks the refresh that committed the view's
current version. If that refresh recorded no evidence, VERIFY returns
`UNAVAILABLE` rather than check an older one. If the view's table has commits
after that version that no recorded refresh made, such as an `UPDATE`, a
`RESTORE` to another version or a refresh stopped after its write, readers may
see rows that refresh did not commit, so VERIFY returns `UNAVAILABLE` with
`TARGET_ADVANCED` and names both versions and the commits. Commits that change
no rows, such as `OPTIMIZE`, and a `RESTORE` back to that version keep its rows,
so VERIFY still checks it. `AT REFRESH` checks the named refresh at the version
it committed, whatever followed.

For a view with a hidden clock-free core, VERIFY also compares the exact child
snapshot named by that parent commit with the core query at its journaled source
cut. It checks that the cut and clock agree with the parent refresh evidence.
Later child commits are never used, even when checking the latest parent.
The command does not expose the child as a relation or grant access to mutate
either member of the pair.

## Output

| column | type | meaning |
|---|---|---|
| `status` | STRING | `PASS`, `FAIL` or `UNAVAILABLE` |
| `target` | STRING | the view, as named in the statement |
| `target_table_id` | STRING | Delta table ID of the view that refresh wrote |
| `refresh_id` | STRING | the refresh checked |
| `target_version` | BIGINT | the view's Delta version that refresh committed |
| `source_versions` | MAP<STRING, BIGINT> | the version recorded for each input; NULL when none was |
| `schema_equal` | BOOLEAN | same column names, in order, with the same types (nullability ignored) |
| `missing_rows` | BIGINT | rows of the query's result that the view lacks (`expected EXCEPT ALL view`) |
| `extra_rows` | BIGINT | rows of the view that are not in the query's result (`view EXCEPT ALL expected`) |
| `tie_handling` | STRING | `exact` or `tie_aware` |
| `reason` | STRING | why the view failed or could not be verified; NULL on `PASS` |
| `message` | STRING | an explanation, and the tie count of a `tie_aware` `PASS` |
| `hidden_core` | STRING | hidden core view name, set on `PASS` for a paired view |
| `hidden_core_table_id` | STRING | Delta table ID of the verified hidden core |
| `hidden_core_version` | BIGINT | exact hidden core version consumed by the verified parent commit |

`schema_equal` is set once VERIFY compared the query's and the view's schemas,
and NULL when it stopped before. `missing_rows`, `extra_rows` and
`tie_handling` are set only when it compared rows, so they are NULL on
`SCHEMA_MISMATCH` and on every `UNAVAILABLE` reason except
`TIE_DEPENDENT_SHAPE_UNSUPPORTED`.

## How VERIFY compares

1. It evaluates the defining query with each input read at the version the
   refresh recorded. That is the snapshot an initial load or full refresh read
   (`exact`), or the change-feed version an incremental refresh consumed
   (`consumed`). A `skipChangeCommits` input is that snapshot corrected by the
   skipped-change compensation the refresh read (`logical`; see
   [skipChangeCommits inputs](#skipchangecommits-inputs)). It binds
   `CURRENT_TIMESTAMP()` and related functions to the recorded statement clock.
2. It reads the view at the Delta version that refresh committed, through the
   public filter or limit recorded with it.
3. It compares the two schemas. Different schemas fail with `SCHEMA_MISMATCH`
   without comparing rows, and a column that cannot be grouped, such as a
   `MAP`, makes the view `UNAVAILABLE`.
4. It counts both `EXCEPT ALL` directions in one aggregation that reads each
   side once. NULLs compare equal.

`PASS` needs `schema_equal` and both counts at 0.

### Tied rows

Some views keep one of several rows that tie on their ordering. The common case
is the latest row per key:

```sql
CREATE MATERIALIZED VIEW latest AS
WITH ranked AS (
  SELECT k, updated_at, v,
         ROW_NUMBER() OVER (PARTITION BY k ORDER BY updated_at DESC) AS rn
  FROM src)
SELECT k, updated_at, v FROM ranked WHERE rn = 1;
```

When two rows of a key share its latest `updated_at`, either one is a correct
answer. If the view returns its `PARTITION BY` and `ORDER BY` columns, VERIFY
also evaluates every row that ties for first place.

- **No such ties at the recorded versions:** `tie_handling` is `exact`.
- **Ties:** `tie_handling` is `tie_aware`. For each value of the partition and
  order columns, the view must hold as many rows as the query returns, and each
  one must be a row that ties for first place. `missing_rows` and `extra_rows`
  count the fewest rows to add and to remove.

The refresh evidence key `tie_dependent` (#352) marks a query whose rows can
depend on how other orderings break ties.

- If it is `true` and the exact comparison differs, VERIFY returns `UNAVAILABLE`
  with `TIE_DEPENDENT_SHAPE_UNSUPPORTED`, and still reports the counts.
- An exact match passes.
- Evidence recorded without the key is compared exactly.

## Reasons

| reason | status | meaning |
|---|---|---|
| `ROWS_DIFFER` | `FAIL` | the counts are not both 0 |
| `SCHEMA_MISMATCH` | `FAIL` | `schema_equal` is false |
| `HIDDEN_CHILD_ROWS_DIFFER` | `FAIL` | the hidden child snapshot differs from the core query at its journaled input cut; `message` describes the child mismatch |
| `HIDDEN_PAIR_EVIDENCE_MISMATCH` | `UNAVAILABLE` | the parent version, child lineage, clock, or source cut cannot be reconciled |
| `REFRESH_EVIDENCE_NOT_FOUND` | `UNAVAILABLE` | no evidence for that refresh, or the latest refresh recorded none |
| `REFRESH_EVIDENCE_EXPIRED` | `UNAVAILABLE` | with `AT REFRESH`, the refresh ran before `spark.openivm.profile.retention` and was not the view's latest, so the refresh profile dropped its evidence |
| `REFRESH_EVIDENCE_UNSUPPORTED` | `UNAVAILABLE` | evidence of an unknown format, or more than one row for the refresh |
| `REFRESH_EVIDENCE_INCOMPLETE` | `UNAVAILABLE` | the evidence lacks a field the replay needs |
| `TARGET_REPLACED` | `UNAVAILABLE` | the view was dropped and created again, or its table replaced, after that refresh |
| `TARGET_ADVANCED` | `UNAVAILABLE` | without `AT REFRESH`, the view's table has commits after that refresh's version that no recorded refresh made and that may change its rows |
| `QUERY_CHANGED` | `UNAVAILABLE` | the defining query changed after that refresh |
| `SOURCE_POLICY_CHANGED` | `UNAVAILABLE` | the view's relation-local Delta input options changed |
| `PUBLIC_WRAPPER_CHANGED` | `UNAVAILABLE` | the view's public filter or limit changed |
| `VIEW_DEFINITION_CHANGED` | `UNAVAILABLE` | a catalog view the query reads changed |
| `INPUT_NOT_PINNED` | `UNAVAILABLE` | the refresh read an input without recording its version |
| `INPUT_NOT_DELTA` | `UNAVAILABLE` | an input is not a Delta table |
| `INPUT_BINDING_LOGICAL` | `UNAVAILABLE` | a `skipChangeCommits` input that keeps a copy of its rows in the view's state rather than reading its snapshot |
| `INPUT_COMPENSATION_UNAVAILABLE` | `UNAVAILABLE` | a generation of the skipped-change compensation the refresh read is gone, is another table, was changed by a commit that does not keep its rows, or lost a file |
| `INPUT_REPLACED` | `UNAVAILABLE` | the input's name or path now holds a different Delta table |
| `INPUT_VERSION_UNAVAILABLE` | `UNAVAILABLE` | log cleanup removed the commits the input's version is read from |
| `INPUT_FILES_UNAVAILABLE` | `UNAVAILABLE` | VACUUM deleted files that the input's version reads |
| `TARGET_VERSION_UNAVAILABLE` | `UNAVAILABLE` | log cleanup removed the commits of the view's version |
| `TARGET_FILES_UNAVAILABLE` | `UNAVAILABLE` | VACUUM deleted files of the view's version |
| `NONDETERMINISTIC_QUERY` | `UNAVAILABLE` | the query uses a random function or `TABLESAMPLE` |
| `CLOCK_NOT_RECORDED` / `CLOCK_NOT_REPLAYABLE` | `UNAVAILABLE` | the query reads the clock and the refresh recorded none, or VERIFY cannot bind the clock the refresh recorded |
| `SESSION_DEPENDENT_QUERY` | `UNAVAILABLE` | the query reads a session value, such as `CURRENT_DATABASE()`, that evidence does not record |
| `SETTINGS_CHANGED` | `UNAVAILABLE` | the session's Spark version or SQL settings differ from the refresh's |
| `SESSION_TIME_ZONE_MISMATCH` | `UNAVAILABLE` | set `spark.sql.session.timeZone` to the value in `message` |
| `UNCOMPARABLE_COLUMN_TYPE` | `UNAVAILABLE` | the schemas match, but a column, such as a `MAP`, cannot be grouped |
| `TIE_DEPENDENT_SHAPE_UNSUPPORTED` | `UNAVAILABLE` | see [Tied rows](#tied-rows) |
| `REPLAY_REFUSED` | `UNAVAILABLE` | the replay refused for another reason; see `message` |

VERIFY checks that log cleanup and VACUUM left every version it reads intact
before it reads them. A file deleted while it reads is reported the same way.
Verify a refresh before its versions age out of the table's
`delta.logRetentionDuration` and `delta.deletedFileRetentionDuration`.

## Change feed modes

In CDF mode every refresh records its input versions.

In intercept mode, a refresh records the version each input's staged changes
reach, as that input's source change ledger records it under the input's
mutation lock (#358). CREATE and a FULL recompute read their inputs at those
versions. An incremental refresh records the versions it consumed. An input
whose ledger can't place its latest commit, such as an upstream view that has
staged no change for this view yet, leaves that refresh's versions unrecorded,
and VERIFY returns `UNAVAILABLE` with `INPUT_NOT_PINNED`.

## skipChangeCommits inputs

A refresh reads a `skipChangeCommits` input from its snapshot at the recorded
version, corrected by its skipped-change compensation: the rows the skipped
commits removed, which the view still sees, less the rows they wrote (see
[relation-local Delta inputs](MATERIALIZED_VIEWS.md#relation-local-delta-inputs)).
VERIFY reads it the same way. It checks the input's version as it checks any
input's, and that each generation of the compensation the refresh's cut names:

- still holds the Delta table OpenIVM wrote;
- has changed since only by rewrites that keep its rows, such as `OPTIMIZE`;
- still has every file of its latest version.

Otherwise it returns `UNAVAILABLE` with `INPUT_COMPENSATION_UNAVAILABLE`. A
refresh can be verified while the input's recorded version is within that
input's `delta.logRetentionDuration` and `delta.deletedFileRetentionDuration`,
and while the generations its cut names remain. A generation the view's cut no
longer names stays for `spark.openivm.deltaInputs.compensationRetention`
(default `168h`) after a later refresh finds it so, and until a state
publication requested after that has succeeded.

An input that keeps a copy of its rows in the view's state instead, such as each
new skipping input under `spark.openivm.deltaInputs.retainedCopy.enabled=true`,
returns `UNAVAILABLE` with `INPUT_BINDING_LOGICAL`.

## Read-only

VERIFY makes no Delta commit and changes no catalog or state row, temporary view
or session setting. It reads the view's catalog row, the refresh profile (only
when it exists), Delta logs and versions of the view, its inputs and the
skipped-change compensation they read. Like any
openivm read, it can restore local state from
[state synchronization](STATE_SYNCHRONIZATION.md).
