# 10. Concurrency model: mutex, retry, and multi-process catalog locking

This chapter documents the concurrency boundary around `REFRESH MATERIALIZED VIEW`.
It covers three mechanisms that are easy to confuse:

1. the in-JVM `RefreshMutex`,
1. the Delta-conflict `RetryPolicy`, and
1. the optional RocksDB multi-process file lock.
   They protect different resources.
   They do **not** compose into a fully crash-safe distributed transaction.
   For the refresh call-site context, read this with [chapter 8: lifecycle](08-lifecycle.md).

______________________________________________________________________

## 10.1 Threat model

A Spark driver can issue multiple `REFRESH MATERIALIZED VIEW` commands concurrently.
The concurrency can come from explicit user threads.
It can also come from orchestration tools that submit SQL concurrently through one driver.
Within one JVM, the dangerous case is two refresh threads targeting the same MV.
Both can observe the same unconsumed staging rows.
Both can compile or reuse the same refresh program.
Both can execute a Delta `MERGE` against the MV table.
Both can then mark the same staging rows consumed.
That looks harmless for some refresh types.
It is not harmless for count-monoid paths.
The count-monoid paths include:

- `AGGREGATE_GROUP`,
- `AGGREGATE_HAVING`, and
- `DISTINCT_INCREMENTAL`.
  Those paths maintain counts or count-like hidden state.
  A staging-derived delta must be applied exactly once per MV.
  If the same delta is applied twice, counts double.
  For example, one inserted source row can become `+2` in the MV state.
  For a later delete, the corresponding `-1` will not restore the correct value.
  Delta Lake has optimistic concurrency control (OCC).
  OCC retries, or asks the caller to retry, the failing statement.
  It does not know the logical `REFRESH MATERIALIZED VIEW` transaction.
  It does not automatically rewind the openivm-spark staging snapshot.
  It does not know which staging rows were meant to be consumed by this refresh.
  Therefore a naive whole-refresh retry is unsafe.
  If the first attempt partially applied the MV update, a second whole-refresh attempt may re-apply the same staging-derived delta.
  That is the core correctness threat.
  A second threat is multi-JVM access to the same warehouse.
  A common example is `dbt-spark-livy` with `threads=8`.
  Depending on deployment, those threads may talk to multiple Livy sessions.
  Each Livy session can have its own Spark driver JVM.
  Those JVMs can share the same Spark warehouse path.
  The in-JVM mutex cannot coordinate those processes.
  RocksDB also rejects concurrent native opens of the same database directory.
  The optional multi-process mode solves the native-handle problem for catalog operations.
  It does not solve MV data-table `MERGE` serialization.
  Keep these two planes separate:
- the **catalog plane**: RocksDB metadata and staging records,
- the **data plane**: Delta MV tables and staging Delta tables.
  `RefreshMutex` serializes the refresh body in one JVM.
  `RetryPolicy` retries individual Delta SQL statements on recognized transient conflicts.
  `multiProcess=true` serializes each RocksDB catalog operation across JVMs.
  None of them is a distributed transaction manager.

______________________________________________________________________

## 10.2 Source landmarks

The relevant implementation files are:

- `spark-ext/ivm-extension/src/main/scala/org/openivm/spark/commands/MaterializedViewCommands.scala`
- `spark-ext/ivm-common/src/main/scala/org/openivm/spark/common/RetryPolicy.scala`
- `spark-ext/ivm-common/src/main/scala/org/openivm/spark/common/SparkExceptions.scala`
- `spark-ext/ivm-common/src/main/scala/org/openivm/spark/common/rocksdb/OpenIvmRocksDB.scala`
- `spark-ext/ivm-common/src/main/scala/org/openivm/spark/common/rocksdb/OpenIvmRocksDBConf.scala`
- `spark-ext/ivm-common/src/main/scala/org/openivm/spark/common/MvCatalog.scala`
- `spark-ext/ivm-common/src/main/scala/org/openivm/spark/common/StagingCatalog.scala`
  The high-level refresh flow is in `RefreshMaterializedViewCommand.run`.
  The body under the per-MV mutex is in `runUnderLock`.
  The post-execution metadata and staging cleanup is in `postRefreshCleanup`.

______________________________________________________________________

## 10.3 `RefreshMutex`

`RefreshMutex` lives in `MaterializedViewCommands.scala` near the top of the file.
The exact current implementation is:

```scala
private[commands] object RefreshMutex {

  private val locks: java.util.Map[String, AnyRef] =
    Collections.synchronizedMap(new java.util.HashMap[String, AnyRef]())

  /** Acquire (creating if absent) and synchronize on the lock object that
    * keys this MV. The lock identity is the fully-qualified MV name so two
    * refreshes targeting the SAME logical MV serialise, even if they
    * originate from different Spark sessions in the same JVM.
    */
  def withLock[A](mvKey: String)(body: => A): A = {
    val existing = locks.get(mvKey)
    val lock =
      if (existing != null) existing
      else
        locks.synchronized {
          val again = locks.get(mvKey)
          if (again != null) again
          else {
            val l = new Object
            locks.put(mvKey, l)
            l
          }
        }
    lock.synchronized(body)
  }
}
```

The map is JVM-wide.
The key is the fully-qualified MV name produced by `MvCommandHelper.metaName(name)`.
That key has the shape `<db>.<mv>` when the MV has a database.
For a database-less identifier, it is just the table name.
The implementation currently uses `Collections.synchronizedMap(new java.util.HashMap...)`.
It is a concurrent lock registry, but it is not literally `java.util.concurrent.ConcurrentHashMap`.
The lock value is a plain `Object`.
The refresh body is executed under `lock.synchronized`.
The call site is:

```scala
RefreshMutex.withLock(metaName(name)) {
  runUnderLock(spark)
}
```

That wraps the full refresh operation.
The protected region includes:

1. `MvCatalog.lookup`,
1. `StagingCatalog.hasPendingDeltas`,
1. `StagingCatalog.collectFor`,
1. schema fingerprint validation,
1. compile-cache lookup or compile-cache back-fill,
1. temp delta view registration,
1. refresh SQL rewrite,
1. Delta SQL execution,
1. count-monoid zero-row cleanup,
1. cascade view-delta recording, and
1. `postRefreshCleanup`.
   The important property is atomicity from the MV's point of view.
   No second same-MV refresh in the same JVM can collect the same unconsumed staging snapshot while the first one is still applying it.
   No second same-MV refresh in the same JVM can run `collectFor` between the first one's `execute` and `markConsumed`.
   Different MVs get different lock keys.
   Different MVs can refresh concurrently in the same JVM.
   The mutex is per MV, not global.
   The mutex is JVM-wide, not SparkSession-wide.
   Two Spark sessions in the same driver JVM share the same singleton object.
   Two driver JVMs do not share it.

______________________________________________________________________

## 10.4 Single-JVM sequence: three concurrent refreshes

The following diagram shows three threads refreshing the same MV in one JVM.
It shows arrival order for clarity.
Java monitors do not provide a formal fairness guarantee, so do not build correctness on fairness.
Correctness only requires one-at-a-time execution of the protected refresh body.

```mermaid
sequenceDiagram
    autonumber
    participant T1 as Thread 1
    participant T2 as Thread 2
    participant T3 as Thread 3
    participant M as RefreshMutex[db.mv]
    participant R as runUnderLock
    participant C as RocksDB catalogs
    participant D as Delta MV table

    T1->>M: REFRESH db.mv / enter withLock
    M-->>T1: acquire monitor
    T1->>R: runUnderLock
    R->>C: lookup metadata
    R->>C: collect unconsumed staging deltas

    T2->>M: REFRESH db.mv / enter withLock
    M-->>T2: waits on same monitor

    T3->>M: REFRESH db.mv / enter withLock
    M-->>T3: waits on same monitor

    R->>D: execute rewritten MERGE/UPDATE/DELETE statements
    R->>C: advance metadata and mark staging consumed
    R-->>T1: done
    T1->>M: release monitor

    M-->>T2: acquire monitor
    T2->>R: runUnderLock
    R->>C: collect staging again
    R-->>T2: usually no_pending_deltas
    T2->>M: release monitor

    M-->>T3: acquire monitor
    T3->>R: runUnderLock
    R->>C: collect staging again
    R-->>T3: usually no_pending_deltas
    T3->>M: release monitor
```

The first refresh sees and consumes the pending deltas.
The second and third refreshes run only after the first releases the monitor.
By then, the first refresh has attempted cleanup.
In the normal success path, the same staging paths are recorded as consumed.
The later refreshes short-circuit as `no_pending_deltas`.
This is the intended first-come, first-served operational behavior within one JVM.
Again, the monitor gives mutual exclusion, not a strict scheduling contract.

______________________________________________________________________

## 10.5 Why the mutex is enough for `AGGREGATE_GROUP` within one JVM

`AGGREGATE_GROUP` refreshes are count-monoid refreshes.
They are sensitive to duplicate application.
The refresh code first collects staging rows:

```scala
val stagingDeltas = StagingCatalog.collectFor(
  spark,
  viewNameStr,
  meta.sourceTables,
  sourceWatermarks
)
```

It then builds per-source temp views from that fixed `stagingDeltas` value.
It rewrites the openivm refresh program against those temp views.
It executes the rewritten Delta statements.
It finally advances metadata and marks the staging paths consumed.
Within one JVM, `RefreshMutex` makes that sequence indivisible relative to another same-MV refresh.
The sequence is:

```text
collect staging
  -> build temp delta views
  -> rewrite SQL
  -> execute SQL
  -> cleanup count-monoid zero rows
  -> record cascade view-delta if needed
  -> commit the catalog advance and staging receipts (one RocksDB intercept batch)
  -> prune fully consumed staging
```

The Delta `MERGE` statement itself may be retried by `RetryPolicy`.
That retry re-executes the same SQL statement.
It does not re-run `collectFor`.
It does not discover new staging deltas.
It does not widen the refresh snapshot.
That is exactly what we want for a statement-level Delta OCC conflict.
If an outside writer changed the MV table concurrently, retrying the statement can re-read the latest Delta table snapshot.
But the source delta input remains the same fixed temp view for this refresh.
Because no other same-JVM same-MV refresh can slip in and consume or re-apply those staging rows, the count-monoid delta is applied once in the normal success path.
That is the core correctness reason for `RefreshMutex`.

______________________________________________________________________

## 10.6 `RetryPolicy`: actual defaults and behavior

`RetryPolicy` is defined in `ivm-common`.
The current defaults are verified from source:

```scala
val DefaultMaxAttempts: Int = 5
val DefaultBackoffMs: Long = 1000
```

The sleep calculation is linear:

```scala
val sleep = backoffMs * attempt
```

Therefore the default retry sleeps are:

- after attempt 1: `1000ms`,
- after attempt 2: `2000ms`,
- after attempt 3: `3000ms`, and
- after attempt 4: `4000ms`.
  There are five total attempts including the first.
  There are four sleeps.
  This is not a `3` attempt policy.
  This is not exponential `100ms / 400ms / 1600ms` backoff in the current source.
  If older design notes mention those numbers, they are stale for this checkout.
  The policy is implemented as a by-name operation wrapper:

```scala
def execute[T](operation: => T): T = executeInternal(operation, attempt = 1)
```

Every retry re-evaluates the operation block.
A retry happens only when both conditions hold:

1. the current attempt is less than `maxAttempts`, and
1. some exception in the cause chain matches a configured regex.
   The regexes are matched against both:

- the exception class name, and
- the exception message.
  The predefined Delta policy is:

```scala
val DeltaConflicts: RetryPolicy =
  RetryPolicy(SparkExceptions.DefaultDeltaRetryPatterns.map(_.r))
```

`SparkExceptions.DefaultDeltaRetryPatterns` currently includes:

- `DELTA_METADATA_CHANGED`,
- `DELTA_PROTOCOL_CHANGED`,
- `DELTA_CONCURRENT_APPEND`,
- `DELTA_CONCURRENT_DELETE_READ`,
- `DELTA_CONCURRENT_DELETE_DELETE`,
- `DELTA_CONCURRENT_TRANSACTION`,
- `AlreadyExistsException`,
- `DELTA_CREATE_TABLE_WITH_NON_EMPTY_LOCATION`, and
- `SparkFileNotFoundException`.
  This catches the common Delta OCC conflict family.
  It also catches some Spark/Hive race signatures seen in tests.
  It is pattern-based, not type-based.
  A Delta `ConcurrentAppendException` is retried because the message normally contains `DELTA_CONCURRENT_APPEND`.
  A Delta concurrent modification class is retried if its class name or message matches one of the configured patterns.
  An `IllegalStateException` is retried only if its class name or message matches one of those patterns.
  A generic `IllegalStateException` with an unrelated message is not retried.

______________________________________________________________________

## 10.7 What `RetryPolicy` wraps during refresh

The refresh code uses `RetryPolicy.DeltaConflicts.execute` around individual SQL statement executions.
For full refresh:

```scala
assembled.statements.foreach { sql =>
  RetryPolicy.DeltaConflicts.execute { spark.sql(sql).collect() }
}
```

For incremental refresh, the helper is:

```scala
def executeSql(sql: String): Unit =
  RetryPolicy.DeltaConflicts.execute { spark.sql(sql).collect() }
```

The rewritten program's individual statements are then passed to `executeSql`.
The count-monoid zero-row cleanup `DELETE` is also wrapped:

```scala
RetryPolicy.DeltaConflicts.execute { spark.sql(deleteSql).collect() }
```

The retry wrapper is therefore statement-scoped.
It does not wrap all of `runUnderLock`.
It does not wrap `collectFor` plus `execute` plus `markConsumed` as one unit.
That is intentional.
Retrying the whole refresh would be dangerous for count-monoid paths.
A partially successful first attempt could already have changed the MV table.
A second whole-refresh attempt could re-collect the same unconsumed staging rows and apply them again.
The mutex removes the need for whole-refresh retry inside one JVM.
The statement retry handles a narrower case.
That case is Delta observing a transient data-table conflict while committing one statement.
One example is an operator manually updating the MV table while openivm-spark is refreshing it.
That should be extremely rare.
It is still better to retry the one conflicted Delta statement than to fail immediately.
The statement retry should not be interpreted as a general idempotency guarantee.
It is a pragmatic Delta OCC conflict handler.

______________________________________________________________________

## 10.8 Multi-process RocksDB lock

The RocksDB-backed catalogs are local filesystem databases under the Spark warehouse.
They include:

- the global index DB,
- one DB per tracked base table, and
- one DB per tracked MV.
  RocksDB itself uses a native lock file inside the DB directory.
  Concurrent opens of the same RocksDB directory from multiple processes fail.
  The optional openivm-spark multi-process mode coordinates those opens.
  Enable it with:

```text
spark.openivm.rocksdb.multiProcess=true
```

The config key is defined in `OpenIvmRocksDBConf.scala` as `MultiProcessKey`.
The default is `false`.
When `multiProcess=false`, each Spark driver JVM keeps RocksDB handles open through the registry.
That is fast and appropriate for single-JVM deployments.
When `multiProcess=true`, every catalog operation follows this pattern:

```text
acquire POSIX FileChannel lock on <dbPath>/openivm-jvm.lock
  -> open native RocksDB handle
  -> run the catalog operation
  -> flush and close RocksDB handle
  -> release POSIX lock
```

The external lock helper is `withExternalLock` in `OpenIvmRocksDB.scala`.
The native-handle wrapper is `withNativeHandle` in the same file.
`withExternalLock` creates or opens `<dbPath>/openivm-jvm.lock`.
It repeatedly calls `FileChannel.tryLock()` until it gets the lock or times out.
It sleeps `50ms` between failed attempts.
The default timeout is `60s`.
The timeout key is `spark.openivm.rocksdb.lockTimeout`.
The lock is reentrant for callbacks on the same thread.
The code tracks `externalLockOwner` and `externalLockDepth`.
That avoids `OverlappingFileLockException` when a catalog callback re-enters another catalog method on the same DB.
`withNativeHandle` always holds the in-JVM `writeMutex` first.
Then, in multi-process mode, it enters `withExternalLock`.
If the native handle is not open, it opens RocksDB.
It runs the operation.
It closes RocksDB in `finally`.
Closing the native handle releases RocksDB's own `<dbPath>/LOCK`.
Then `withExternalLock` releases `openivm-jvm.lock`.
This is required when multiple JVMs share one warehouse.
The `dbt-spark-livy` `threads=8` deployment is the common motivating example.
Without this mode, two Livy session drivers can try to open the same catalog RocksDB directory.
The one that finds the store open in the other fails with `OpenIvmStateLockedException` (section 10.8.1).
With this mode, those catalog operations queue on the POSIX file lock instead.

### 10.8.1 Reading other views' state without its lock

Opening a store read-write takes RocksDB's `LOCK`, and in single-process mode the registry keeps it open for
the life of the application. A command opens its own view's store read-write (through `MvCatalog.lookup`)
before it writes any data. That first open is the only thing that keeps two applications from changing one
view at once, so a lookup by name stays read-write, also for an upstream view in a chain.

Every scan of other views and sources goes through `OpenIvmRocksDBRegistry.read` instead: listing every view
(which CREATE does in CDF mode to decide whether each input is a view's table), a source's dependents, readers'
cuts and consumed markers, staging references and the publication ledger. A statement that only reads another
view's definition, as STRICT's check of an upstream view's keys does, reads it the same way through
`MvCatalog.lookupPublished`.

- A store this JVM keeps open is read through that handle, consistent with its own commits.
- Any other store is read from a RocksDB read-only instance. It takes no lock, writes no file and is closed
  before the read returns, so it never blocks the owner or pins a handle.
- A transaction records which column families it changes, beside its undo rows. A read-only reader retries a
  snapshot in which a transaction without a published manifest changed a family it reads. Bulk view state
  in `default` never delays a metadata reader. A transaction whose owner stopped is recovered first, as any
  open would.
- Native scans check iterator status before accepting completion: a read error is not end-of-data.
  Recovery rejects an incomplete transaction inventory, and a failed rollback retains its entire undo
  log so reopening can finish the rollback after the read error is resolved.
- A reader also retries when the owner deletes a file it is opening, as a compaction, a log rollover, a reopen
  or a DROP does. While the RocksDB MANIFEST that `CURRENT` names is being replaced, RocksJava lists no column
  family instead of failing, and the reader retries that listing too.
- Results are cached by the store's RocksDB `IDENTITY` and newest manifest version.

Writes outside a command's own view are made only when needed and never keep a store open. Pruning another
source's staging and deleting tombstoned locations happen only in a JVM that holds that source's store. The
CREATE publication ledger is opened for each write and closed again. So are the refresh profile and the refresh SQL
log, which every application on a shared root writes: their writes are best-effort, so one that cannot open the store
in time logs a warning instead of failing the command, and SHOW, query-log export and VERIFY read them from read-only
snapshots.

A read-write open of a store another process holds waits up to two seconds, then fails with
`OpenIvmStateLockedException`. Its message starts with `[OPENIVM_STATE_LOCKED]`, it names the view (or the
shared store, such as a source's staged changes) and `retryable` is true. Multi-process lock timeouts fail
the same way. A reader that waits longer than `spark.openivm.rocksdb.lockTimeout` for a commit fails with
`[OPENIVM_STATE_BUSY]`.

In single-process mode, two applications that share a state root can therefore create, refresh and drop
different views over different sources at the same time. Refreshing a view the other application holds, or
writing a source table both applications track, still fails with `[OPENIVM_STATE_LOCKED]`; use
multi-process mode for that.

______________________________________________________________________

## 10.9 Throughput cost of multi-process mode

Multi-process mode is intentionally conservative.
It trades throughput for process safety around RocksDB native handles.
Every catalog operation now does at least these extra operations:

1. open or create the lock file,
1. acquire and release a POSIX file lock,
1. open RocksDB cold, and
1. flush and close RocksDB.
   The shorthand cost model is:

```text
catalog op ~= 3+ filesystem syscalls + cold RocksDB open/close + actual work
```

The cold open is usually the dominant cost.
Small catalog reads that were effectively memory-resident in single-process mode can become order-of-magnitude slower.
This matters because one refresh performs multiple catalog operations.
A refresh may look up MV metadata.
It may scan staging records.
It may read per-MV consumed keys.
It may update MV metadata.
It may mark consumed staging.
It may list all MVs for cascade and pruning.
In multi-process mode, each of those can acquire and release RocksDB locks separately.
Do not enable this mode for speed.
Enable it only when you must allow multiple JVMs to share one warehouse catalog.

______________________________________________________________________

## 10.10 Multi-JVM sequence with `multiProcess=true`

This diagram shows two JVMs refreshing the same MV with RocksDB multi-process mode enabled.
The file lock serializes each catalog operation.
It does not hold one lock across the entire refresh.
It does not cover the Delta `MERGE` data-plane operation.

```mermaid
sequenceDiagram
    autonumber
    participant A as JVM A
    participant B as JVM B
    participant LA as RefreshMutex A[db.mv]
    participant LB as RefreshMutex B[db.mv]
    participant F as POSIX lock<br/><dbPath>/openivm-jvm.lock
    participant C as RocksDB catalog DB
    participant D as Delta MV table

    A->>LA: acquire in-JVM MV mutex
    B->>LB: acquire separate in-JVM MV mutex

    A->>F: lock for MvCatalog.lookup
    F-->>A: granted
    A->>C: open RocksDB, read metadata, close
    A->>F: release

    B->>F: lock for MvCatalog.lookup
    F-->>B: granted
    B->>C: open RocksDB, read metadata, close
    B->>F: release

    A->>F: lock for StagingCatalog.collectFor
    F-->>A: granted
    A->>C: open RocksDB, collect unconsumed staging, close
    A->>F: release

    B->>F: lock for StagingCatalog.collectFor
    F-->>B: waits if A still holds that DB lock
    F-->>B: granted after A releases
    B->>C: open RocksDB, collect unconsumed staging, close
    B->>F: release

    A->>D: execute Delta MERGE
    B->>D: execute Delta MERGE concurrently possible

    A->>F: lock for MvCatalog.advance / markConsumed
    A->>C: update catalog state
    A->>F: release

    B->>F: lock for MvCatalog.advance / markConsumed
    B->>C: update catalog state
    B->>F: release
```

The key point is that both JVMs can pass their own in-JVM mutexes.
The POSIX lock prevents simultaneous RocksDB native access.
It does not prevent both JVMs from collecting the same logical staging set in separate catalog critical sections.
It does not prevent concurrent Delta MERGE statements against the same MV table.
Delta OCC may make one statement retry or fail.
That is not the same as exactly-once refresh semantics.

______________________________________________________________________

## 10.11 DO NOT rely on multi-process mode for MERGE correctness

> **DO NOT DO THIS:** Do not assume `spark.openivm.rocksdb.multiProcess=true` makes concurrent multi-JVM refresh of the same MV correct.
> The file lock is a catalog native-handle lock.
> It is not a distributed MV refresh mutex.
> It is not a Delta table lock.
> It is not held across the whole `REFRESH MATERIALIZED VIEW` command.
> It cannot make two JVMs agree that only one of them owns a staging snapshot.
> It cannot make the Delta data-table update and RocksDB consumed mark atomic.
> Recommended deployments are:

1. use a single Spark driver per warehouse, or
1. coordinate `REFRESH MATERIALIZED VIEW` calls externally so only one process refreshes a given MV at a time.
   External coordination can be an orchestrator lock.
   It can be a database advisory lock.
   It can be a scheduler rule that routes all refreshes for one warehouse to one driver.
   The important requirement is end-to-end same-MV serialization across JVMs.
   `multiProcess=true` should be viewed as a compatibility switch for shared catalog access.
   It is not a correctness switch for concurrent refreshes.

______________________________________________________________________

## 10.12 Failure-window analysis

The success path is not one atomic transaction.
It spans Delta commits and RocksDB writes.
A process crash can leave those systems out of sync.
In intercept mode with the RocksDB catalog, `postRefreshCleanup` orders the work as follows:

1. Execute refresh SQL against the MV Delta table and remove zero-count rows where needed.
1. Record a cascade view-delta if needed.
1. Read the committed target version.
1. Commit the target version and input staging receipts in one MV shard batch (`MvCatalog.finalizeIntercept`).
1. List dependents and prune staging rows covered by their receipts or tagged initial instants.

Every incremental intercept CREATE, fresh or replacement, records a load ID in Delta and prepares
RocksDB reverse edges before CTAS. Each edge holds a proof of the load, query, sources and saved
cuts, plus the load ID, its sources, its location and whether a retry may adopt it. A
replacement's unique path is never adopted. A preparation replaces the reader's own older edge.
CREATE holds each intercept source lock until publication, so no newer stage appears on the same
driver while it runs.

From before it writes the edges until publication or rollback, CREATE also holds an exclusive
lock keyed by its load ID in `_openivm-create-loads.lock` beside the state root. The operating
system drops it with the driver, so drivers that share the state root see which loads are still
running, without a timeout. Publication then reduces the edges to plain entries: the bound cut
takes over, and a later DROP leaves no proof to adopt.

A FULL view promoted to incremental is no reader until its new registration commits. Before it
captures its baseline it holds a lock under a fresh load ID and writes a non-adoptable load
edge to each source. It reduces the edges to plain entries and releases the lock once the
promotion commits or rolls back. A lost promotion's journal rolls the view back to FULL.

No other reverse-index write overwrites another command's edge. Each reads a source's entry and
writes it in one RocksDB session of that source. A dependency lookup or a preparation that
backfills a legacy source adds only missing entries. A rollback or DROP deletes an entry only
while it still holds the value that command wrote or read, so a CREATE of the same name that
prepares in the meantime keeps its edge.

Commands of one view name on different drivers do not interleave their reverse-index writes. A
CREATE, replacement, promotion or DROP holds the view's lifecycle lock, a second kind of region in
the same lock file keyed by the lowercased table name. It takes the lock before its first
reverse-index write and keeps it until that cleanup ends: publication or rollback, the
promotion's commit or rollback, or the DROP's last delete. A command of the same name on another
driver waits five seconds and then fails before it writes anything. So a replacement's old-source
cleanup never deletes a newer load's edge, a second preparation never replaces a running load's
edge, and a DROP never deletes the plain entry a later CREATE wrote. A `CREATE OR REPLACE`,
`REFRESH` or `DROP` that recovers an interrupted replacement from its journal holds the lock while
it restores or finishes the swap, so it fails instead of recovering a swap that is still running on
another driver. Commands of one driver share the lock, since they are already serialized by name
there. Prunes, DML interception and other refreshes never take it, and views of other names are
unaffected. Same-named views of different databases share the lock.

After selecting deletion candidates, write and runtime-empty refreshes and unconsumed-parent
cleanup re-read each source's edges and its readers' current metadata. Every registered
incremental reader must still cover a candidate with its cut or a receipt, whatever the catalog
listing saw. Any other edge keeps every stage of the source while its load is running, or while
the view is unregistered and a retry could adopt the load: a committed Delta table at its
location carries its load ID and each of its sources still carries the same edge. Otherwise the
edge is retired before its stages are pruned, in the RocksDB session that compares it, so no later
retry adopts the load. The retired edge is deleted, or reduced to a plain entry while a
registration still reads the source. The prune takes the load's lock without waiting before it
reads the registration and holds it until the edge is retired. It keeps every stage if the lock
is taken or the edge changed in the meantime. This covers reclaimed, rolled-back, restored,
superseded, FULL and replacement loads, and fragments a DROP leaves behind.

A retry checks every original edge **before** preparation, and again once it holds the load's
lock, so it refuses an edge a prune retired in between. If a restore predates those edges,
or an older load lacks this proof, CREATE refuses to adopt the rows. Recreating an edge cannot
recover a stage already pruned. The Delta catalog has no such proof and uses only receipts for
pruning.

Rollback removes only this attempt's edges after the load path is gone and only for sources
not used by a surviving registration. Replacement builds at fresh paths. Uncertain cleanup can
still delay reclamation. Only drivers sharing one state root see each other's running loads.
The target Delta commit and the RocksDB batch are still separate.

### Window A: crash after execute, before `MvCatalog.advance`

The MV Delta table has already changed.
The catalog metadata still has the old `lastVersion`.
The staging paths have not been marked consumed.
The next refresh will collect the same unconsumed staging paths again.
For count-monoid refresh types, this can duplicate the delta.
`AGGREGATE_GROUP` is the obvious example.
The duplicate replay can double-count.
The current source comments call this an at-least-once semantics gap.
A future mitigation would need idempotency at the refresh-program level.
Possible approaches include:

- a durable per-refresh fingerprint recorded before execute,
- idempotent MERGE keys that include the staging fingerprint,
- a transaction log table that records applied staging sets, or
- a two-phase protocol that can detect an already-applied MV Delta commit.
  Those mitigations are not implemented here.

### Window B: interruption at the catalog commit

The RocksDB intercept path writes `last_version` and the per-path `consumed` keys in one logical
commit, including when the refresh replaces metadata. A restart from that committed local root
cannot observe the advance without its receipts. Another reader can still consume the same stage.
The Delta catalog uses a separate protocol; the RocksDB guarantee does not span stores. Its advance
commits a fresh completion token with `last_version`, and the per-MV state records that token as a
witness only after the receipts. A same-session retry or a fresh driver that finds the witness
disagreeing with the catalog recomputes the view instead of replaying the stage. Without state sync
or guarded SQL nothing restores a lost witness: a view without one recomputes once, and a Delta
subscription, whose source cut commits with the advance, keeps the catalog's cut.

### Window C: crash after `markConsumed`, before prune

The MV Delta table has changed.
`lastVersion` has advanced.
The staging paths are marked consumed for this MV.
A later refresh of this MV should skip those staging paths.
The unpruned base-table staging rows may remain on disk.
That is a space leak or delayed cleanup, not a same-MV double-apply.
A later prune can remove them when every reader has a receipt or a proven CREATE cut for the stage.
Legacy local timestamps cannot establish that cut, even when collection proves their instant.

### Window D: crash during cascade view-delta recording

Some refresh types emit a downstream-consumable `openivm_delta_<view>` Delta table.
The code records `MV_VIEW_DELTA` staging rows before `postRefreshCleanup`.
If the process crashes after the data table update but before recording the cascade row, downstream MVs may not see a trigger for that upstream change.
The source comment notes that the view-delta file may become an orphan.
The orphan sweep is expected to clean the file eventually.
That cleanup does not recover the missing downstream trigger.
If the process crashes after recording the cascade row but before marking input staging consumed, a retry can replay the upstream input and may record another cascade row.
Downstream correctness then depends on its own refresh semantics.

### Window E: requested `markConsumed` then `putMeta(watermark)` scenario

Some older designs describe the order as `markConsumed` followed by `putMeta(watermark)`.
That is not the current refresh ordering in this source.
The intercept `_ivm_watermark:<src>` properties describe the initial low-water marks, not
per-refresh receipts. RocksDB finalization commits the version and receipts together (Window B).

______________________________________________________________________

## 10.13 Why Delta OCC cannot close the crash window

Delta OCC protects the Delta table commit protocol.
It can detect concurrent file-level conflicts.
It can reject a commit that read an obsolete snapshot.
It can retry the failing SQL statement when openivm-spark asks it to.
It cannot atomically update RocksDB consumed markers.
It cannot know that a set of staging paths has already been applied logically.
It cannot infer openivm-spark count-monoid idempotency from Delta files.
After a crash, Delta can only tell us that the MV table has some latest version.
It cannot say whether that version corresponds to staging set `S`.
It cannot say whether all statements in a multi-statement refresh program completed.
It cannot say whether `markConsumed(S)` completed.
That is why any future crash-safe design needs an explicit applied-staging fingerprint or transaction record.

______________________________________________________________________

## 10.14 Operational guidance

Use the default single-process RocksDB mode when one Spark driver owns the warehouse.
Keep `spark.openivm.rocksdb.multiProcess=false` in that deployment.
The catalog handles stay warm.
Refresh throughput is better.
Use `spark.openivm.rocksdb.multiProcess=true` only when multiple JVMs must share one warehouse directory.
When enabling it, also coordinate refreshes externally.
Do not run same-MV refreshes concurrently from multiple JVMs.
Avoid manual writes to MV data tables.
Manual `UPDATE`, `DELETE`, `MERGE`, or `INSERT` against an MV table can race with refresh.
If a manual write causes a Delta OCC conflict, `RetryPolicy` may retry a statement.
That does not make the manual write semantically compatible with openivm-spark state.
Treat MV tables as owned by openivm-spark.
If a refresh fails after applying data but before marking staging consumed, inspect before retrying count-monoid MVs.
A blind retry may duplicate counts.
The safe recovery pattern today is conservative:

1. stop concurrent refresh writers,
1. compare the MV against its full query result,
1. rebuild the MV if it diverged, and
1. resume serialized refreshes.
   Future work should make this recovery less manual.

______________________________________________________________________

## 10.15 Summary table

| Mechanism                    | Scope                           | Protects                                        | Does not protect                                     |
| ---------------------------- | ------------------------------- | ----------------------------------------------- | ---------------------------------------------------- |
| `RefreshMutex`               | One JVM, one MV key             | Same-MV refresh body serialization              | Multi-JVM refreshes, crash recovery                  |
| `RetryPolicy.DeltaConflicts` | One SQL statement execution     | Recognized transient Delta/Spark conflicts      | Whole-refresh idempotency                            |
| RocksDB `multiProcess=true`  | One RocksDB DB path across JVMs | Native RocksDB open/close and catalog op safety | Delta MERGE correctness, whole-refresh serialization |
| The safe mental model is:    |                                 |                                                 |                                                      |

```text
RefreshMutex: make one driver behave like openivm's per-view mutex.
RetryPolicy: make one Delta statement robust to transient OCC conflicts.
RocksDB file lock: make one catalog DB safe to open from multiple JVMs.
```

Do not substitute one for another.

______________________________________________________________________

## 10.16 Checklist for reviewers

When reviewing concurrency changes, ask these questions:

- Does the change preserve `RefreshMutex.withLock(metaName(name))` around the whole refresh body?
- Does any new count-monoid operation re-read staging inside a retry loop?
- Does any retry wrapper cover more than one Delta SQL statement?
- Does any new RocksDB operation bypass `withNativeHandle`?
- Does any multi-process change assume the file lock is held across the full refresh?
- Does any crash recovery claim account for both Delta commits and RocksDB consumed markers?
- Does a new cascade path record downstream triggers before inputs are marked consumed?
- Does a new cleanup path remain safe if it runs after a crash?
  If the answer is unclear, treat the change as concurrency-sensitive.
  Add targeted tests before relying on it.

______________________________________________________________________

## 10.17 Cross-link back to lifecycle

Chapter 8 describes the normal MV lifecycle:

```text
CREATE MATERIALIZED VIEW
  -> DML interceptor records staging
  -> REFRESH MATERIALIZED VIEW
  -> collect staging
  -> rewrite and execute refresh SQL
  -> update catalogs
  -> downstream cascade, if any
```

This chapter zooms in on the `REFRESH MATERIALIZED VIEW` part of that lifecycle.
The key call-site context is that refresh is not a single Spark or Delta transaction.
It is a Spark command that orchestrates several Delta and RocksDB operations.
The mutex, retry policy, and file lock are local safeguards around that orchestration.
They make the common single-driver path safe enough for incremental count-monoid refreshes.
They do not remove the need for deployment-level serialization across drivers.
