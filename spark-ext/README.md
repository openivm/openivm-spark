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

### Internal hidden-pair lifecycle

A clock-free-core pair reserves both Delta identities and uses one durable source
and clock cut. Its parent commit records the exact child version consumed;
recovery and read-only verification never substitute the latest child version.
The child is private and cannot be operated on independently.
Fabric schema aliases are matched to the recorded internal source names during
exact snapshot rebinding; they never substitute a live table for the pinned input.
Automatic refresh keeps the owner locks across both members but publishes the
child before entering the parent's state mutation. Synchronous state capture
never runs inside that mutation; the parent then consumes the journaled child cut.
Catalog probes use logical identifiers, not hidden `delta` path execution SQL.
Private generation checks retain the reserved Delta identity and pair ownership.

Dropping a published parent retires its child first. Managed discovery lives
outside the final table directory; unmanaged retirement retains an authenticated
external discovery copy before removing member storage. Discovery is released
only after both catalog generations and member paths are gone. Retry the parent
DROP after an interrupted retirement.

Paired `CREATE OR REPLACE` is refused without changing either member; explicitly
drop the parent before redefining it. Once an unpublished pair has bound its
member names, DROP is also refused: retry the original CREATE to finish its
pinned publication first. Managed and unmanaged reservations that have not started
member execution can be rolled back directly by DROP. An unmanaged reservation
retains authenticated external discovery before removing its original parent
marker; foreign files in either member still refuse retirement. Ordinary
single-view registrations retain their existing behavior.

## License

See [LICENSE](../LICENSE).
