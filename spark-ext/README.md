# Spark extension

Spark SQL extension delivering **OpenIVM incremental view maintenance** without
requiring Delta CDF, with opt-in CDF paths where supported.

> Status: under active development.

## Documentation

- [Runtime support](docs/RUNTIME_SUPPORT.md) lists the pinned Spark, Delta, Scala and Java targets and artifact coordinates.
- [Activation](docs/ACTIVATION.md) explains how to load the opt-in extension in Spark.
- [Development](docs/DEVELOPMENT.md) covers the pinned devcontainer, Nx validation and publication workflow.
- [Materialized views](docs/MATERIALIZED_VIEWS.md) documents DDL, refresh strategies, namespaces and experimental CDF paths.
- [Guarded refresh](docs/GUARDED_REFRESH.md) explains query-hash and physical-table identity checks.
- [Verify a materialized view](docs/VERIFY_MATERIALIZED_VIEW.md) checks a refresh's committed rows against the defining query at the source versions it recorded.
- [State synchronization](docs/STATE_SYNCHRONIZATION.md) describes snapshot durability, restore and optional checkpoint optimizations.
- [Generated SQL](docs/GENERATED_SQL.md) describes the native-to-Spark dialect and expression bridge.
- [Standalone streaming tables](docs/STREAMING_TABLES.md) covers streaming sources, managed targets and status polling.
- [Completed execution telemetry](docs/EXECUTION_TELEMETRY.md) defines synchronous export and generated-action diagnostics.
- [Bounded telemetry queue](docs/BOUNDED_TELEMETRY_QUEUE.md) explains the optional best-effort mirror, trace interpretation and health counters.

For a trusted, local benchmark driver only, set the startup configuration
`spark.openivm.telemetry.privateStatementDir` to a fresh absolute local directory
owned by the driver with mode `0700`. Capture is off by default and requires a
`dbt-bench-<32 lowercase hex>` request ID (`openivm.request_id` local property,
or `spark.openivm.request_id` session configuration). Keep this directory out of
shared logs, uploads and exports, and delete it after the run. Do not enable
capture for inputs that may contain secrets.

Capture writes up to 8,192 immutable UUID-named `.json` files with mode `0600`.
Each v1 `executed` record contains the request and refresh IDs, a zero-based
sequence scoped to that refresh, and the submitted SQL for an observed
successful execution boundary. Oversize SQL (over 65,536 UTF-8 bytes) and
potentially sensitive SQL are omitted with `text_status` set to `truncated` or
`unavailable`. This is best-effort, not an audit log: failures, operations with
no SQL statement, and uninstrumented helpers are not captured. A surrounding
Spark execution ID cannot identify nested SQL, so these records do not claim
execution IDs or timing/stage ownership.
- [SQL insights](docs/SQL_INSIGHTS.md) documents request-scoped SQL capture and query-hash annotations.
- [SQL log export](docs/QUERY_LOG_EXPORT.md) documents the request-scoped JVM export API.
- [RocksDB window experiments](docs/ROCKSDB_WINDOW_EXPERIMENTS.md) records experimental measurements and their limitations.
- [Darwin experiments](../experiments/darwin/README.md) introduces the trusted state-guard evaluator and maintained lane samples.

## Materialized view storage

Repeated calendar references with global `MIN`/`MAX` windows can share a
bounded, fixed-width calendar on both local and cluster masters. Each pinned
snapshot materializes its own calendar; old and fresh cuts never share rows.
The existing row and byte budgets include every direct consumer and the null
bitmap. Unsupported shapes or over-budget calendars retain their original
plans. This removes repeated window planning, not the cost of the bounded
materialization job, and does not persist or cache Cartesian outputs.

Put table properties before the partition clause. Partition columns name
top-level output columns and cannot be combined with `CLUSTER BY`.

```sql
CREATE MATERIALIZED VIEW sales_by_day USING delta
TBLPROPERTIES ('openivm.contract.notNullColumns' = '["sale_day"]')
PARTITIONED BY (sale_day)
AS SELECT sale_day, SUM(amount) AS total FROM sales GROUP BY sale_day;
```

For a ranked daily snapshot, include the exposed `DATE` in the window's
`PARTITION BY`. When a skip-listed input appends a single new day and a
moving lower date bound expires old days, refresh can replace those days
in one Delta write (`calendar_window_new_day`). If the day already has rows,
the existing key repair still applies. Relational repairs can broadcast their
staged keys for exact source and prior-target probes when the built key table
fits the broadcast budget. Tiny key domains can return with the staging count
(at most 256 rows and 64 KiB divided across partitions), avoiding a second
collection job. For a large lookup filtered by those keys, Spark can also
build the outer join from the matches. The actual hash table must still fit
the budget, even for a single key with many matches. Independent lookup change sets can share one Spark action in
batches of up to four inputs. For ordinary source CDF and direct Delta subscriptions,
the repair publishes only the difference between the old and new output bags:
unchanged ranks produce no change-feed events, and duplicate changes retain
their multiplicity. Replacement change files are written only when identical
delete/insert images cancel; otherwise the repair retains Delta's original
change feed, without a second writer. On an unpartitioned target Delta may
copy unchanged rows from mixed files; declare `PARTITIONED BY (sale_day)` on
the view itself when daily partitions fit the workload. A new-day ranking
repair bins its output by actual size if the plan cannot size the write,
without changing an existing target's layout.
On both local and distributed Spark, eligible unpartitioned window repairs
can reuse the old rows read during key repair. Deletion vectors use row
positions to avoid rereading data files. Without deletion vectors, repairs
that delete complete keys can retire fully removed files and reread only
touched files that still contain live rows. This includes distributed
window and left-join repairs when the target snapshot and measured output
fit the smaller of the file-open and scan-partition byte budgets and Delta
collects file row counts. Small distributed left-join repairs can also use
row positions on deletion-vector targets when Delta supports persistent
merge vectors and metadata row indexes. When persistent merge vectors are
disabled, a compact whole-key repair can use copy-on-write on a vector-capable
table only if no active file has a deletion vector.
Survivors are rewritten as data, not as changes. A bounded replacement and
its change feed are still published in one Delta commit; larger or unsupported
rewrites keep using Delta MERGE.

For partition-key and ordered-partition repairs, `RepairWindow` evaluates
Spark's window frames over the rows of one sorted key at a time. It keeps
small groups in memory and spills a larger group to a single local Spark
block, so `LAG`, `LEAD`, and aggregates can replay it without opening a
reader per spill run. Shrinking frames ending at `UNBOUNDED FOLLOWING`
retain Spark's native window operator. No task-concurrency setting is needed.

For a compact distributed `ROW_NUMBER() = 1` repair, an existing partition
can carry its unchanged lookup rows forward when only its integer descending
order value advances. The input must be insert-only, the integer partition
key and order must both be exposed, and no other output or later join may
depend on the winner's other fields. Missing partitions, null comparisons or
incomplete bounded replies retain the ordinary partition repair.
During strict left-join discovery, a large integer lookup restricted by all
keys of a small, unchanged preserved input can supply the same join's
current matches during repair. A changed key subset alone is not sufficient.

For strict incremental projections with a single left join on a published
equality key, a change to only the lookup table can identify affected keys
from the lookup change feed without scanning the preserved table to discover
them. The repair still evaluates the original join and filters for those
keys and publishes only the exact output changes. Null lookup keys name
affected rows only for null-safe equality (`<=>`).

The optional `openivm.contract.notNullColumns` property declares physical
Delta `NOT NULL` constraints. Its value is a JSON array of distinct, top-level
output names. The initial load and subsequent writes must satisfy those
constraints. A contracted load uses a typed Delta table before inserting data;
an interrupted, unsealed load is never reused as a completed MV. Without this
property, ordinary Delta CTAS nullability is unchanged.

For a fresh path-based CREATE over a `skipChangeCommits` input, the writer
reserves the definition, Delta table ID and transaction before writing rows.
If the driver loses that initial commit before publishing or certifying the
view, repeating the same `CREATE MATERIALIZED VIEW IF NOT EXISTS` rebuilds
it from fresh inputs. The reservation is not permission to adopt the rows.
Another registration, an unmarked file, a later commit or a missing receipt
prevents removal. Managed-catalog CTAS keeps its catalog-specific lifecycle.
Location checks include the target catalog's namespace and table inventory,
even when it is not the current catalog. Overlapping locations and unreadable
or location-opaque entries still prevent reservation or reclamation.

### Delta snapshot replay

Refresh execution keeps small Delta state replays at eight partitions. Larger
replays scale from the existing checkpoint and log file sizes, targeting 8 MiB
per partition and at most twice Spark's default parallelism (never below eight).
This changes only the lazy Delta state-reconstruction exchange: version-only
snapshot lookups do not trigger replay. An explicit session setting for
`spark.databricks.delta.snapshotPartitions` takes precedence. The automatic
setting is scoped to the refresh and is restored on failure as well as success.

### Delta source history after storage failover

OpenIVM records the Delta commit fingerprint at each input cursor. If storage
reuses that version for a different commit or falls behind it, `INCREMENTAL
STRICT` refuses and ordinary `AUTO` refreshes rebuild from current snapshots.
For a skip-listed input, restore the original Delta history or recreate the
view: `RESUME INPUTS FROM CURRENT SNAPSHOT` cannot recover rewritten history.
Byte-identical copies remain valid. Streaming tables keep Delta's own offsets.

CDF and subscription refreshes also check the recorded commit of the view's own Delta table.
An `OPTIMIZE` on a rewound table cannot substitute for the original commit;
ordinary maintenance after that commit is still accepted.

## License

See [LICENSE](../LICENSE).

### Selecting CREATE receipts by writer

The state-sync reset index retains the legacy `create-<path hash>.json` with exactly 64 ASCII hex bytes. Its sibling
`writer-v1-create-<path hash>.json` is a JSON attestation. Recovery never uses the companion to authorize a CREATE.
With warehouse write ACLs in force, this is application provenance, not an independently signed user identity.

`creator` identifies the application that started the CREATE. `publisher` identifies the application that actually
wrote these digest bytes (including a cold finisher or a staged replacement promotion). Both contain `applicationId`,
`sparkVersion`, `runIdSource` and `runId`. Run identity is drawn from the first nonblank Spark local property among
`openivm.run_id`, `spark.jobGroup.id`, and `spark.sql.execution.id`; otherwise a fresh `operationId` identifies just
this operation. Set `openivm.run_id` for batch cleanup. Match the entire application/source/run tuple, not a run name.

For a sealed generation, check `formatVersion == 1`, normalized `dataPath`, `deltaTableId`, and `deltaVersion` against
the live snapshot. Check `nonce` equals its `_ivm_pending_generation_v1` property. The creator must equal the JSON
decoded from the nonce after `writer1.` (unpadded URL-safe Base64, UTF-8); the random `createId` distinguishes CREATEs.
Reconstruct the original declaration binding (`MvCommandHelper.materializedCreateBinding`): concatenate the MV name,
original query text, `MvCatalog.mvIdentity`, and stored managed-parent-generations string, each prefixed with its
UTF-16 code-unit length and `:`. Do not substitute normalized SQL or the current session's declaration.
Recompute `initial = SHA256(binding + "\n" + nonce)`, then
`sealed = SHA256(initial + "\n" + deltaTableId)` (UTF-8, lowercase hex). Both `digest` and the legacy file must equal
`sealed`. `MaterializedCreateWriter.publishedBy` implements this conservative read in the extension. Pending attestations
have `digest == initial` and omit the generation fields; never select them as sealed. A later table version, an old
UUID nonce, a missing, unreadable or stale companion (including an interruption between atomic publications), or an
unprovable binding means **do not select**. Never infer ownership from the filename or backfill it on recovery.
Serialize cleanup against writers or use conditional writes; a read is not a deletion lock.
