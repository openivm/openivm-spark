# Request-scoped SQL insights (SQL API v1)

The insight broker exposes OpenIVM behavior through SQL. It retains
bounded request captures in driver memory; it writes no insight files, does not
use Spark UI state, and `SHOW OPENIVM INSIGHTS` is a driver-only
`LeafRunnableCommand` that submits no Spark job.

Wrap one outer dbt/model SQL action with a unique request identity:

```sql
OPENIVM INSIGHTS BEGIN REQUEST 'request-42'
  RUN 'dbt-run-20261003'
  NODE 'model.analytics.sales_summary'
  MATERIALIZATION 'materialized_view'
  TARGET 'analytics.sales_summary';

CREATE MATERIALIZED VIEW sales_summary AS
SELECT region, SUM(amount) AS total
FROM sales
GROUP BY region;

OPENIVM INSIGHTS END REQUEST 'request-42' STATUS SUCCEEDED;

SHOW OPENIVM INSIGHTS FOR REQUEST 'request-42' AFTER 0 LIMIT 1000;

OPENIVM INSIGHTS RELEASE REQUEST 'request-42';
```

The `MATERIALIZATION ... TARGET ...` pair is optional, so the original short
`BEGIN ... NODE ...` form remains valid. The broker derives stable
`execution_mode` (`streaming`, `materialized_view`, or `regular_spark`) from
the declared materialization and emits the model context in request-start and
request-end details.

Use `STATUS FAILED` when the wrapped SQL action throws. It may carry bounded
identity-only failure context; both fields are optional as a pair and are
invalid with `STATUS SUCCEEDED`:

```sql
OPENIVM INSIGHTS END REQUEST 'request-42' STATUS FAILED
  ERROR_CLASS 'org.apache.spark.SparkException'
  ERROR_CODE 'SPARK_JOB_CANCELLED';
```

The failure fields accept only short identifier characters, not exception
messages or SQL. `BEGIN` reserves the capture before model SQL. A request that
names a dbt node execution is keyed by that node; see
[dbt nodes on a shared driver](#dbt-nodes-on-a-shared-driver). Any other
request is bound to its thread: `BEGIN` sets the Spark local properties
`openivm.request_id`, `openivm.run_id`, and `openivm.node_id`, and `END`
restores their prior values. This relies on BEGIN, the wrapped SQL, and END
executing on the same driver thread, as they do for a synchronous sequence of
`SparkSession.sql(...).collect()` calls. Servers that dispatch consecutive SQL
statements to different driver threads must key their requests by dbt node,
use a same-thread bridge, or preserve/propagate these local properties.

For Py4J `JavaGateway` hosts, including Fabric, a request that is not keyed by
dbt node must execute the entire action in one JVM call rather than assuming
separate Python calls use the same thread:

```python
bridge = spark._jvm.org.openivm.spark.common.FabricCommandBridge
result = bridge.executeCommand(
    spark._jsparkSession, request_id, run_id, campaign_id, node_id,
    "materialized_view", target_relation, phase, title, sql, job_group_id, True
)
```

The bridge sets the job group and request properties, begins the insight and
optional query-log captures, collects the SQL result, ends both captures with
the actual outcome, and restores the caller's prior properties. It propagates
failures. The result exposes Spark schema JSON via `getSchemaJson()` and a
Java list of materialized Spark rows via `getRows()`. Pass both
`materialization` and `target_relation` as null to omit them. Captures remain
available to a separate polling thread until explicitly released; collect
results only when their size is appropriate for driver memory. For query-log
capture, set `spark.openivm.queryLog.enabled=true` at application startup.

An active materialized-view request can record the dbt query-hash decision
before its existing DROP/CREATE behavior through the typed annotation command:

```sql
OPENIVM INSIGHTS ANNOTATE MATERIALIZED VIEW QUERY HASH
  TARGET 'analytics.sales_summary'
  OLD '0123456789abcdef0123456789abcdef'
  NEW 'fedcba9876543210fedcba9876543210'
  POLICY 'rebuild'
  DECISION 'rebuild'
  REASON 'query_hash_changed';
```

This fixed shape accepts a 32-character hexadecimal new hash, a hexadecimal
old hash (or the typed `missing` / `invalid` sentinel), and only the
`rebuild/rebuild` or `fail/rejected` policy/decision pair. Relation and reason
fields are bounded safe identities. It is not an arbitrary logging surface and
has no SQL or message field.

`SHOW` always returns a `status` row first, followed by events whose
`sequence > AFTER`, up to `LIMIT`. `next_sequence` is the last returned event
sequence, or the supplied cursor when no event was returned. `has_more`
indicates another page. An unknown or released request returns one
`capture_status=missing` status row instead of throwing. Capture status is one
of `running`, `complete`, `failed`, `degraded`, or `missing`; `degraded` means
insight emission or a configured bound failed, never that OpenIVM changed the
model outcome.

The ordered output schema is:

| Column              | Type      | Nullable | Meaning                                                                           |
| ------------------- | --------- | -------- | --------------------------------------------------------------------------------- |
| `record_type`       | STRING    | no       | `status` or `event`                                                               |
| `request_id`        | STRING    | no       | Request capture identity                                                          |
| `run_id`            | STRING    | yes      | dbt/run identity supplied to BEGIN                                                |
| `dbt_node_id`       | STRING    | yes      | dbt node identity supplied to BEGIN                                               |
| `capture_status`    | STRING    | no       | Broker capture state                                                              |
| `next_sequence`     | BIGINT    | no       | Cursor for the next SHOW page                                                     |
| `has_more`          | BOOLEAN   | no       | Whether later retained events exist                                               |
| `sequence`          | BIGINT    | yes      | Monotonic per-request event sequence                                              |
| `event_timestamp`   | TIMESTAMP | yes      | Driver event timestamp                                                            |
| `operation_id`      | STRING    | yes      | Refresh/profile or drop/preflight operation ID                                    |
| `materialized_view` | STRING    | yes      | Materialized-view identity                                                        |
| `operation`         | STRING    | yes      | `request`, `preflight`, `create`, `refresh`, `drop`, `streaming`, `regular_spark` |
| `stage`             | STRING    | yes      | Stable lifecycle stage                                                            |
| `event_type`        | STRING    | yes      | Stable semantic event type                                                        |
| `level`             | STRING    | yes      | `info`, `warn`, or `error`                                                        |
| `code`              | STRING    | yes      | Stable action/reason/failure code                                                 |
| `message`           | STRING    | yes      | Bounded human-readable message                                                    |
| `status`            | STRING    | yes      | Request/operation/action outcome                                                  |
| `duration_ms`       | BIGINT    | yes      | Measured duration                                                                 |
| `parent_sequence`   | BIGINT    | yes      | Parent operation-start sequence                                                   |
| `details_json`      | STRING    | yes      | Bounded Jackson-encoded structured details                                        |
| `terminal`          | BOOLEAN   | yes      | Whether the record closes its scope                                               |

Events cover request start/end, CREATE/REFRESH/preflight/DROP operations,
refresh classification and route decisions, source versions and pending
deltas, profile steps, query-log action categories, no-op and failure outcomes,
and DROP cascade/cleanup domains. Query-log action events carry category,
statement kind/order/attempt, duration, `refresh_id`, `request_id`, and whether
query logging is enabled. They never carry SQL. Raw SQL remains exclusively in
the existing `QueryLogExport` / `SHOW OPENIVM QUERY LOG` surfaces.

Native stop failures close the owning operation with `stage=query`,
`event_type=operation.failed`, `status=failed`, and `terminal=true`.
`streaming_query_stop_timeout`, `streaming_query_stop_failed`,
`streaming_query_stop_rejected`, and `streaming_query_stop_interrupted`
distinguish deadline expiry, native exceptions, bounded-pool rejection, and
caller interruption. Lock admission uses `streaming_lifecycle_lock_timeout`.
The terminal record includes bounded root/native-target identities, query/run
IDs, timeout/remaining budget, observed activity/progress, last batch ID,
termination confirmation, and scoped-cancellation evidence, never raw
exception messages or plans. Native inactivity does not prove termination.
The outer orchestrator should end its request as FAILED and retain storage
until the writer is known to have terminated.

Startup stalls remain visible in SHOW as `unhealthy`; a subsequent lifecycle
observation can emit `streaming_query_first_progress_timeout`. Background
watchdogs and stop workers do not append late events to ended captures or
borrow another request's thread-local identity.

`details_json` carries stable `branch_code`, `execution_mode`,
`materialization`, and `target_relation` fields where applicable. Public
branch codes are `S1`–`S8` for streaming, `M1`–`M8` for materialized views,
and `R1`–`R3` for regular Spark. Their exact labels are exposed by
`OpenIvmInsightsContract.BranchCode`; human wording remains consumer-owned.
The MV mapping distinguishes incremental create/refresh/no-op (`M1`–`M3`),
compiler-native full refresh (`M4`), an incremental classification demoted to
full refresh with its exact persisted reason (`M5`), verified signed-delta
recompute (`M6`), and query-change rebuild/reject decisions (`M7`/`M8`).
For a request not owned by a streaming or materialized-view operation, END
emits `R1` on success or `R3` on failure. A successful ordinary Spark write
intercepted because its source has dependent OpenIVM views also emits `R2`; it
remains `operation=regular_spark` and is never presented as an MV refresh.
`R2` details contain only the source/target identities, sorted
dependent-MV identities/count, staging operation categories, signed old/new
row semantics, and SHA-256 staging-path identities. They contain neither raw
SQL nor raw storage paths.

The broker installs one application-scoped Spark listener and correlates jobs
only through `openivm.request_id` in job-start properties. The optional
`metrics` object aggregates the wall-clock job span; unique job, stage, and
logical-task counts; input/output records and bytes; shuffle read/write records
and bytes; memory/disk spill bytes; and recognized file read/write
accumulators. Successful stage/task attempts supersede retries, accumulator
IDs are deduplicated, and stage accumulator scans are bounded. A metric key is
omitted when Spark did not expose evidence for it; an absent key must not be
interpreted as zero. Listener synchronization at END drains already-posted
events and never launches a Spark job.

`EXPLAIN CREATE MATERIALIZED VIEW` keeps every existing JSON field and also
adds `graph_version`, `operation`, `materialized_view`,
`compile_refresh_type_name`, `direct_dependencies`, and
`cascade_capability` for DAG rendering, and `delta_inputs`, which shows how
CREATE would read each Delta input (see
[Materialized views](MATERIALIZED_VIEWS.md#inputs-without-annotations)).

Retention settings use the `spark.openivm.insights.` prefix and are read from
SparkContext configuration when the application's first request begins:

| Suffix                |  Default | Bound                                        |
| --------------------- | -------: | -------------------------------------------- |
| `maxCaptures`         |     1024 | Unreleased request captures                  |
| `maxEventsPerCapture` |     4096 | Events retained per request                  |
| `maxBytesPerCapture`  |  8388608 | UTF-8 event bytes retained per request       |
| `maxTotalEvents`      |    65536 | Events across unreleased requests            |
| `maxTotalBytes`       | 67108864 | UTF-8 event bytes across unreleased requests |
| `maxDetailsBytes`     |    32768 | `details_json` bytes per event               |
| `maxMessageBytes`     |     2048 | Human message bytes per event                |
| `maxFieldBytes`       |     4096 | Identity/stage/code/status bytes per field   |

There is no eviction of unreleased captures. Duplicate IDs, invalid
configuration, exhausted capture slots, or a second node-keyed request for a
running dbt node fail `BEGIN` explicitly before model SQL. Event/byte overflow
and emitter defects drop later insight events, mark the capture `degraded` with
a stable `INSIGHTS_*` code, and never fail the wrapped model SQL. `RELEASE`
requires a terminal capture; releasing a missing request is idempotent.

The public constants and row/page types live in
`org.openivm.spark.insights.OpenIvmInsightsContract`; the broker entry point is
`OpenIvmInsightsBroker`.

## dbt nodes on a shared driver

A shared driver such as Fabric's Py4J `JavaGateway` serves each call on
whichever of its threads is free, so a dbt node's `BEGIN` and each of its
statements can run on different threads, and a thread's request properties
would follow other nodes' statements. A request is therefore keyed by its dbt
node when `BEGIN` names one dbt node execution: `NODE` is the node's dbt
`unique_id` (`model`, `seed`, `snapshot`, `test`, `unit_test`, `analysis`,
`operation`, `sql_operation`, `source`, or `function` resources) and `RUN` is
the UUID of its dbt invocation (dbt's `invocation_id`):

```sql
OPENIVM INSIGHTS BEGIN REQUEST 'request-42'
  RUN '6f1c8e1e-2a77-4b8e-9d0e-0c8f5f3c1a2b'
  NODE 'model.analytics.sales_summary'
  MATERIALIZATION 'materialized_view'
  TARGET 'analytics.sales_summary';
```

- dbt's query comment must name the node. dbt's default `query-comment` does:
  a bracketed JSON object with a string `node_id`, such as
  `/* {"app": "dbt", "dbt_version": "1.9.4", "node_id": "model.analytics.sales_summary"} */`.
  dbt places it before each statement, or after it (ahead of a final
  semicolon) with `query-comment: {append: true}`; the engine reads both
  places. A custom comment must keep `node_id` in that JSON form.
- `BEGIN` and `END` of a node-keyed request leave no request properties on
  the thread that runs them.
- An OpenIVM statement (`CREATE`, `REFRESH`, `ALTER`, `DROP`, `VERIFY`, or
  `EXPLAIN` of a materialized view, the streaming-table statements, and
  `ANNOTATE`) whose comment names the node runs as the node's request,
  whatever request the serving thread carries: its events, its execution span,
  and the `openivm.request_id`, `openivm.run_id`, and `openivm.node_id`
  properties of the jobs it starts belong to that request, and the thread's
  own properties are restored after it. A statement the engine runs inside
  another runs as the outer one.
- A statement without a dbt node comment, and every request that is not keyed
  by node, keep the thread-bound behavior. A same-thread bridge
  (`FabricCommandBridge.executeCommand`, `ScopedSqlBridge.execute`), or a host
  that holds a query-log capture for the thread's request, owns that request for
  its call, and a dbt query comment does not rebind its statement. The
  execution span of a statement without a dbt node comment may name the running
  request whose `TARGET` is its relation when its thread's request names another
  relation or none; a statement whose comment names a node never takes another
  node's request that way.
- Spark's own statements, such as `INSERT`, `MERGE`, or
  `CREATE TABLE ... AS SELECT`, are not bound to a node-keyed request, so the
  request's regular-Spark `R1`/`R3` events carry no job `metrics` rather than
  metrics of other nodes' jobs.
- A node's statement that runs as no request, because its node has none or is
  ambiguous, is logged and mirrored to the OneLake telemetry directory but not
  exported to `spark.openivm.telemetry.uri`, which exports requests' spans.
- The request-start event's `details_json.attribution` is `dbt_node` for a
  node-keyed request and `thread` otherwise.

Attribution fails closed and never guesses:

- `BEGIN` for a node with a running node-keyed request fails with
  `INSIGHTS_NODE_REQUEST_CONFLICT`, naming that request. The running request
  turns `degraded` with `INSIGHTS_NODE_REQUEST_AMBIGUOUS`, and until it ends no
  statement of the node is attributed to either request. END the named
  request to recover.
- `ANNOTATE` whose comment names a node without a running request fails with
  `INSIGHTS_NODE_REQUEST_MISSING`. One whose node is ambiguous, or whose
  comments name two nodes, fails with `INSIGHTS_NODE_REQUEST_AMBIGUOUS`. One
  whose `FOR REQUEST`, or thread, names another node's request fails with
  `INSIGHTS_ANNOTATION_CONTEXT_MISMATCH`.

## Cross-thread query-hash annotations

When an event callback began capture on a different Java thread, append
`FOR REQUEST '<existing-request-id>'` to `OPENIVM INSIGHTS ANNOTATE MATERIALIZED VIEW
QUERY HASH ...`. The exact application-scoped request must already be active and
have matching materialized-view model context. Missing, ended, mismatched, or
conflicting bound requests fail closed. No new request, global/session binding or
thread-local rebinding occurs; the lifecycle owner still ENDs, exports and RELEASEs
the original capture. Omitting FOR REQUEST retains thread-bound behavior. With a
node-keyed request, the annotation's dbt query comment selects the request, and
`FOR REQUEST` must name that same request.
