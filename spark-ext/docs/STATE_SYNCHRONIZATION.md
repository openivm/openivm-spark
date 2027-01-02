# State synchronization

## Where state lives

![OpenIVM state stores: Delta row data, local RocksDB metadata, and optional OneLake recovery](../../docs/images/openivm-state-stores.drawio.png)

The local quickstart uses RocksDB metadata and intercept staging; configured
Delta catalogs and CDF keep progress in Delta. Optional recovery copies do not
contain the Delta tables, and asynchronous state sync can lag.
[Open the editable DrawIO](../../docs/images/openivm-state-stores.drawio).

Writers to one source dependency index queue fairly within a JVM. Each
operation releases the store it opened so other drivers can publish.
A writer fails once no operation on that index has finished for
`spark.openivm.rocksdb.lockTimeout` (default 60 seconds), whether an operation
of this JVM or another driver's lock holds it up. A queue that keeps moving can
take longer. Retry `OPENIVM_STATE_BUSY` (local queue) or `OPENIVM_STATE_LOCKED`
(held store). Synchronized roots still require one writer; other shared stores
still need `spark.openivm.rocksdb.multiProcess`.

RocksDB diagnostic info logs roll at 1 MiB and retain five recent files, even
while a store stays open. These local `LOG` and `LOG.old.*` files are excluded
from state-sync uploads; numbered `.log` write-ahead files are not info logs.

## Crash-safe snapshots

Synchronous backups retain per-namespace request barriers: only requests captured
before a pass receive its outcome. Later requests require a follow-up pass;
covered failures propagate and a later explicit request can retry. Fair pass
admission prevents asynchronous work overtaking waiting synchronous requests.

A local capture barrier checkpoints RocksDB shards, including their OpenIVM
transaction manifests, as one coherent generation. Independent in-flight
shards can retain their prior committed state; mutations without a proven
independent cut are drained first (see [publication cuts](#publication-cuts)).
Packing and upload run after the barrier is released,
so later mutations can proceed. A generation under
`.openivm-state-sync/snapshots/<generation>/` contains a `writer` marker
with the writer lease's token and one of two payloads.

- V2 packs the complete state tree into one immutable `snapshot.zip`.
- V3 publishes a complete `manifest.v3` over immutable files and directory
  pages shared between generations. See [incremental snapshots](#incremental-snapshots-v3).

No synchronous request succeeds before uploads close, validation succeeds
and the writer publishes the commit. The format does not change when a
command waits for publication.

With state sync configured, `CREATE MATERIALIZED VIEW IF NOT EXISTS` waits for
publication if it changes the registered unique key, even in asynchronous mode.
A fresh driver therefore restores the key the statement accepted. Restating an
already verified key does not itself require a new publication.

[Streaming table](STREAMING_TABLES.md) dependency reads restore state before
checking for a local catalog. With `spark.openivm.stateSync.async.enabled=false`
or guarded SQL persistence, the target and reverse edges must be published
before the native writer starts or resumes. If publication fails, retry the
same declaration. DROP synchronously publishes the graph before removing a
streaming target, even in asynchronous mode, then publishes the completed
cascade under the configured policy. `DROP STREAMING TABLE IF EXISTS` retries
a failed publication in the same driver. After restore, retry the original
DROP with the same warehouse and checkpoint archive. OpenIVM reconciles
already removed children only when their archived generations match the
restored edges. Asynchronous backups can still lag committed streaming batches.

A CDF-mode materialized view can read a managed view in another lakehouse's
default state home. The consumer binds the analyzed Delta path and table ID
to exactly one registration in the owner's committed state snapshot. It
keeps its own state home and records the owner's home with the dependency.
A newer physical version is also covered when every intervening Delta commit
contains only commit information or row-preserving `dataChange=false` file
rewrites, as with VACUUM and OPTIMIZE. If the owner has not published a
data-changing version being read, or the location has
ambiguous registrations, CREATE or REFRESH refuses the read. Retry after the
owner publishes its state. An owner marker alone does not establish a binding.

Packing stores RocksDB table and blob files (`.sst`, `.blob`) with level-zero
DEFLATE: RocksDB has already compressed their blocks, and compressing them
again costs far more time than uploading the few bytes it saves. For other
files, packing samples full 64 KiB blocks as it reads them. When a sample saves
less than 2%, the writer uses level-zero DEFLATE for that block. Every entry
remains a DEFLATE entry, so earlier readers
restore these archives unchanged. This keeps ZIP CRC and SHA256 verification
intact without a second read. Archives can be slightly larger, so captures near
the size limit retain default compression throughout.
Packing feeds zlib through direct buffers, so it never pins a Java array in a
JNI critical region, during which every garbage collection would have to wait.

The capture barrier coordinates threads within one driver JVM. Existing
per-database multi-process locking remains in force, but the barrier does not
provide an atomic cross-process cut or order publishers in different processes.
Across applications, the [writer lease](#one-writer-application-per-state-sync-root)
admits one publisher per root.

The closed `OPENIVM_STATE_SNAPSHOT_V2` completion record contains generation,
archive length and SHA256; same-filesystem rename publishes it under
`.openivm-state-sync/commits/`. Restore verifies archive length/checksum and bounded
safe ZIP entries/CRC in an isolated local staging directory before atomically
publishing local state. Corrupt committed snapshots fail closed, without falling
back to older or empty state. Incomplete generations are ignored.

After verifying the archive, cold restore opens each native RocksDB store and
checks its table checksums before installing the local root. This includes
stores with no OpenIVM transaction manifest. If only `refresh_profile/rocksdb`
fails native validation, restore moves that private copy to a sibling
`.openivm-profile-quarantine-*` directory and logs its location. The original
published archive is unchanged. Historical diagnostics, including the latest
refresh evidence, are unavailable until new commands record evidence. The
authoritative MV, staging and dependency stores never take this fallback.
A committed reader that receives native corruption reports
`OPENIVM_STATE_CORRUPT`, not a retryable writer conflict.

On first use of `spark.openivm.stateSync.uri`, an empty local root restores
the latest committed snapshot. Without the setting, the first command that names
a view or streaming table in a lakehouse binds the application to that
lakehouse's `Files/_openivm-state-sync`; see
[Lakehouse defaults](LAKEHOUSE_DEFAULTS.md). A nonempty root must cover every committed
RocksDB store, including source dependencies. OpenIVM verifies the entire V2 or V3 snapshot
once per application and state root, extracting only the manifests and
`CURRENT` files for this check. It opens the required local column families
read-only. For each versioned store, the transaction ID and version in
RocksDB must match its OpenIVM manifest. New or newer local stores must
also identify the published generation they descend from. This protects
unpublished additions and commits after manifest pruning without accepting
a dropped shard or a higher version from another branch.

A restore or check that fails, for example on a transient storage error,
fails the OpenIVM commands waiting for it before they open local state. The
next OpenIVM command in the same application retries it. A successful restore
is not repeated.

An empty-root restore records missing native commit evidence for versioned
pre-witness stores, including source dependencies, in a private staging
directory. Packed, V1 and legacy flat snapshots become visible in one rename
only after this step succeeds. A read-only session can therefore restart
without a backup. The remote snapshot, transaction IDs and versions do not
change. When sync is enabled after local writes, the first synchronized
backup records this evidence for unchanged stores. A matching manifest alone
still cannot admit an unverified retained store against a published snapshot.

A release before native heads deletes the native head of every store it
opens, since its recovery takes the head for a transaction it does not know.
That happens when a root this build sealed runs that release again, as in a
rollback. The next empty-root restore of a published generation seals each
such store at its newest commit once no transaction is in flight, whether that
commit is the release's, as for a store it wrote, or still this build's, in a
store the release only opened. A published generation captures each store's
data and commits together, and this build captures no store without its head,
so only such a release can have deleted it. A store this build still cannot
prove is refused with `OPENIVM_STATE_SYNC_UNPROVEN_STORE`, and nothing is
restored.

A reader that reports `Corrupt or unsupported format_version: 6` may simply
be older than the writer. The version here belongs to a native RocksDB
table file, not the V2 or V3 state-sync snapshot. Keep the root intact and
retry with the writer runtime or a compatible reader before attempting
repair. This applies to the diagnostic profile too: an unsupported format
does not prove that the profile is damaged. Starting from an empty root is
not recovery. A fresh baseline can include corrections the old subscription
skipped, changing a retained sum from 9 to 609
([#724](https://github.com/openivm/openivm-spark/issues/724)).

If a store still has transaction records awaiting cleanup, startup runs
normal recovery on a temporary copy, not the live files. A store with no
first commit is safe only if recovery leaves no catalog rows. Every
registered MV must also be present in the reverse index for each of its
sources. An extra index entry written before an interrupted registration
does not make the view visible.

If the first upload was interrupted and there is no published or legacy
snapshot, an intact local catalog can retry. An empty local root restores the
newest generation whose archive was fully uploaded and recorded in a
`.pending` completion record, verifying its length and SHA256 like a commit; a
`.pending` record beside a committed generation is never a restore source. A
partial upload has no record: it is ignored with a warning and the root starts
empty. An uploaded generation whose record or archive cannot be read or
verified fails closed without changing the remote root, naming the files to
repair or delete.
If the check fails, including when an older local store lacks native proof
against a publication, preserve the local state for investigation. To restore
the published cut, move the local root aside and restart with the same
`spark.openivm.statePath`. No files are merged into or rolled back over the
existing tree.

A view's Delta input subscription records where the driver keeps its local
state relative to that root, so a driver with another `spark.openivm.statePath`
restores and maintains it too. A view subscribed by an earlier build recorded the
driver's absolute state paths: its first refresh by a driver with the original
`spark.openivm.statePath` records that directory on the view, after which a
driver with any `spark.openivm.statePath` maintains it. Streaming tables with raw
Delta inputs still need the `spark.openivm.statePath` they were created with.

A view's or stream's Delta input subscription records where the driver keeps
its local state only relative to that root, and not its state-sync destination,
so a driver with another `spark.openivm.statePath` or destination restores and
maintains it too. One subscribed by an earlier build recorded the driver's
absolute state paths and destination: its first refresh, or a stream's first
resume, by a driver with the original `spark.openivm.statePath` and destination
records its location-free equivalent, after which any driver maintains it.

V1 committed tree snapshots and legacy flat snapshots remain readable.
A reader that does not understand the latest commit version refuses the
namespace. Upgrade every application that might access the root before it
starts writing a newer format.

### Incremental snapshots (V3)

Set `spark.openivm.stateSync.incremental.enabled=true` at Spark startup to
use V3 on the first ordinary backup. With the default `false`, a small root
stays on V2 until the captured tree exceeds 100,000 files or 64 GiB expanded,
or its ZIP exceeds 64 GiB encoded. Either overflow selects V3 for **the same
capture**. Once a V3 generation is committed, restarts keep publishing V3
while the flag is unset. An application started with the flag set to `false`
publishes V2 again, so that a build without V3 can read the root, unless the
root holds V3-only state or outgrows V2. Its driver log then says why it still
publishes V3. See
[Rolling back to a build without V3](#rolling-back-to-a-build-without-v3).

For synchronous deployments with many `skipChangeCommits` subscriptions, use
`spark.openivm.stateSync.async.enabled=false` and opt into
`spark.openivm.stateSync.incremental.enabled=true` at startup **after every
reader of the root supports V3**. One changed view then publishes changed
objects and references unchanged siblings instead of uploading the entire V2
ZIP. Check `uploaded_bytes`, not `archive_bytes` (the V3 root manifest size),
and verify the retained inputs on a cold restore before rollout. Keep the
single-writer lease enabled. Leave `spark.openivm.stateSync.incremental.oneWay.enabled`
off to preserve the option of [publishing a V2 generation before downgrading](#rolling-back-to-a-build-without-v3);
an over-limit root cannot downgrade. This deployment choice does not change
the engine default.

V3-only state is retained input in the `retained_blocks` column family. A new
segment goes there only after you commit to V3 with
`spark.openivm.stateSync.incremental.oneWay.enabled=true` at Spark startup,
and only once a V3 generation is committed. Until then, and in any application
started with `spark.openivm.stateSync.incremental.enabled=false`, segments
keep the layout every build reads. A local store with V3 retained blocks
requires V3, also if moved to another destination, and so does an empty
`retained_blocks` family.

The first line of each completion record names the state format of its
generation, from `OPENIVM_STATE_SNAPSHOT_V1` to `OPENIVM_STATE_SNAPSHOT_V3`.
Every change to what a generation stores raises that version. A build that
finds a newer version than it reads refuses with
`OPENIVM_STATE_SYNC_UNSUPPORTED_FORMAT`. It restores and changes nothing, and
never falls back to an older generation, which would roll the root back.
**A build without V3 cannot read a root whose newest generation is V3.** Such
builds fail closed on it, but report `invalid snapshot commit` instead of a
named error. They read only the newest generation, so older V3 generations
behind a newer V2 one do not stop them.

The `OPENIVM_STATE_SNAPSHOT_V3` completion record proves the length and
SHA-256 of the root manifest. A root in a generation-scoped object namespace
is 112 bytes; a legacy root in the shared pre-namespace object area is 88
bytes. The additional 24 bytes store the generation timestamp and UUID. The
manifest contains aggregate file and byte counts and the reference to a
compressed directory page. Stable hash prefixes group files by store and then
by path within a large store. A leaf holds up to 256 files and expands to at
most 256 KiB. Files of up to 8 KiB are inline.
Larger files use blocks of up to 8 MiB and, if needed, a tree of block
references. The encoder samples the block and uses DEFLATE only when the
result is smaller. A reference shorter than the expected block length
indicates compressed data. Decoding must produce that exact length. Every
reference carries the encoded length and SHA-256. A new
inventory omits deleted files. It can restore independently of all earlier
inventories.

If the final commit rename returns a failure after the storage service
published the record, the writer checks the exact record at its destination.
The bytes must match exactly. With writer fencing enabled, the application
must also pass the usual post-commit lease check.

Publication hashes the captured contents and verifies new objects before
installing them under `.openivm-state-sync/objects-v3/<generation>/`, a
namespace named after the generation it publishes. No earlier publication
wrote there, so publication never checks for an existing object before an
upload. Each reference names its object's namespace. Builds before
namespaces kept every object in one shared namespace,
`objects-v3/<first two digest characters>/`. Their generations still restore.
Their objects stay, since such a build may still reuse one. A V3 build from
before namespaces refuses every generation this build publishes: its root
references a page in the publication's own namespace. When this
application committed or restored the generation the root descends from, and
that generation is still committed at the destination, publication reuses what
that generation holds, and no other existing object:

- A store unchanged since that generation is neither checkpointed nor read,
  and its files keep their entries. An open store is unchanged while its
  `IDENTITY` (both its contents and its file key, modification time and size),
  RocksDB sequence number, column families and transaction manifests (their
  names, sizes and file identities) are. Without a file key, the store is
  recaptured. A copy has a different `IDENTITY` file even when neither store
  has transaction manifests. A flush or compaction alone keeps the same rows,
  so the earlier capture still restores them. A closed store is
  unchanged while its files are. This requires single-process RocksDB and V3
  selected before the capture.
- A table file of a changed store, inline or not, keeps its entry without
  being read when it is the same file on disk, by its file key, modification
  time and size, as the one whose bytes publication or restore verified. A
  checkpoint links the live file, and RocksDB never rewrites a table file. A
  recreated store, or a store replaced by a copy that keeps its `IDENTITY`, has
  other files. A known `IDENTITY` that differs also refuses reuse. A file
  without that evidence is read and hashed.
- An object that generation references is reused without a status call or a
  read-back. This relies on a storage guarantee, not on storage metadata:
  objects are written once, under their publication's namespace and their
  digest, and never rewritten, and only OpenIVM's collection deletes them,
  never one that a retained generation references. Nothing else may delete or
  rewrite files under `objects-v3`. If something does, restore detects it,
  since it checks every object's length and SHA-256, and refuses. An object
  listing that finds one of them missing or resized, or the whole directory
  gone, stops trusting the generation, and so does collection that cannot read
  one of its pages. When that happens to the generation a publication has just
  committed, the publication runs once more before it acknowledges anything:
  it captures every store, checks each object of that generation it keeps, and
  uploads afresh, under its own namespace, what is missing or has other bytes.
  The damaged object stays until no retained generation references it, and
  collection then deletes it. If that generation loses objects too, the request
  fails. The same holds on storage without ETags. A same-size replacement is
  found by the next restore, not by a listing.

Set `spark.openivm.stateSync.confirmedReuse.enabled=false` to capture every
store and write a fresh set of objects. A confirmed inventory is not kept
when reuse is off or when the index exceeds 64 MiB of inline bytes and file
names or 1,048,576 file and object references. In either case the next
publication recaptures the entire root rather than carrying a partial index.

For V3, a cached checkpoint acknowledgment also needs the same trusted
generation and a current object listing. Once the hourly listing is due,
even an unchanged synchronous request takes the publication path. A failed
listing does not renew the deadline. External damage between listings may
still go undetected until the next check.

A restore records what it verified, so a new application's first publication
reads, checks and uploads only what changed since. When publication checks an
object it keeps, a bounded cache can skip the read-back when a strong storage
ETag matches the previous confirmed publication for that destination. An
absent, weak, changed or evicted version requires verification of the bytes.
A filename or timestamp cannot establish identity. Publication verifies the
length and full bytes of every new object, even with a strong ETag. In a new
generation's private namespace, it creates the final object name once without
overwriting or renaming it. Failed or partial uploads remain unreferenced;
no manifest is exposed until all transfers finish and verify. Legacy shared
object names retain their staged-rename installation. Commit-record publication,
writer fencing, synchronous coverage, and object-collection grace are unchanged.
A cold restore checks
available local space, verifies all objects and totals, and installs the
staged tree only after verification. A warm check currently also reads all
objects. Provision the driver for the full live state, capture files,
recovery work and normal RocksDB compaction.

A V3 publication overlaps at most 16 object transfers per pass (up to 128 MiB
of encoded payload in flight, plus the block being encoded). Restore reads up
to eight non-inline files concurrently, in block order within each file. The
manifest is written only after every upload or reuse check succeeds. Restore
drains all readers before installing or discarding its private staging tree.

With `spark.openivm.stateSync.incremental.oneWay.enabled=true`, after the first
V3 commit, new retained-input segments use the
`retained_blocks` column family. Markers and segment seals remain in the
default family. A seal ending in `retained_blocks:2` selects ordered keys.
Within the segment, a fixed-width big-endian ordinal puts block `i` at
`2 × i` and its checksum at `2 × i + 1`. Successive flushes of one large
append can then occupy disjoint key ranges. Older decimal keys in either
family remain readable without rewriting the segment. The seal digest
covers the layout marker. An unknown marker stops recovery.

New segment IDs use [UUIDv7](https://www.rfc-editor.org/rfc/rfc9562.html#section-5.7)
to keep adjacent appends close together. Existing UUIDv4 IDs remain valid.
Clock changes can affect compaction locality. Recovery uses the complete
segment IDs, source versions, parent links and digests independently of
clock order.

**Driver native memory (opt-in).** By default, RocksDB keeps its existing per-store
cache and write-buffer behavior. To bound native cache and memtable allocations
across writable and read-only stores in one driver JVM, set the startup option
`-Dopenivm.rocksdb.memory.maxBytes=512m` (recommended starting value; minimum
`16m`). This is a driver JVM option, not a Spark SQL setting. When enabled, all
stores share a total budget: the write-buffer manager receives the lesser of
one quarter of the budget and 32 MiB; the shared block cache receives the
remainder, including index and filter blocks. Cgroup v1/v2 detection and
physical-memory-derived defaults are not used; the budget is enabled only when
the option is present. Native owners live for the JVM lifetime, so closing one
store cannot invalidate another or a later reopen.

A local 854-store fixture found that a 128 MiB budget cut after-read memtable
usage from about 3.6 GB to 36 MB, while increasing median elapsed time by
22–23%; larger budgets did not improve that fixture's median. A previous
40-view publication-cost A/B measured a small-change cycle at 152.5 s / 156.5 s
for a 512 MiB budget with 32 MiB write-buffer cap, versus 137.4 s / 145.4 s
unbounded on Spark 4.1 / 3.5. A 2 GiB budget measured 165.4 s / 131.5 s.
The latest memory-derived-budget A/B measured 118.7 s bounded versus 135.4 s
unbounded on Spark 3.5, and 208.8 s versus 124.9 s on Spark 4.1; these were
single runs, and the Spark 4.1 remote output bytes differed (9.68 GB versus
7.53 GB), so the comparison is not controlled. Because that run exceeded the
5% regression threshold on Spark 4.1, the bound remains opt-in. The harness did
not capture RocksDB stall/compaction counters or peak native memory. The cap
bounds shared cache/write-buffer allocations, not total process RSS: per-store
structures, pinned blocks, in-flight writes, handles and JVM memory still need
headroom. With the budget enabled, retained payload point reads do not fill
the shared cache and new retained-block SSTs use a whole-key Bloom filter.
Existing key encoding and files do not need a rebuild.

Publication takes a RocksDB checkpoint and never requests compaction.
RocksDB schedules automatic compaction per column family. Separately, the
OpenIVM maintenance loop checks registered databases every 60 seconds by
default (`spark.openivm.rocksdb.maintenanceInterval`). It calls
`compactRange()` when a store's SST count exceeds **both** the configured
threshold (32 by default, `spark.openivm.rocksdb.compactionThresholdSstCount`)
and twice the count after the last maintenance compaction for that registration.
These settings govern the maintenance sweep only. A compaction can replace
multiple immutable files and cause a burst of writes on the next publication.
The maintenance threshold counts files across families. The current
no-argument `compactRange()` targets the default family. A range deletion
in `retained_blocks` can therefore leave dead bytes until RocksDB reclaims
them during automatic compaction.

**Retention.** Generation pruning removes old commits and their snapshot
directories, then collects objects. At most once an hour, and at an
application's first publication, it lists the destination's objects and marks
every object that no retained generation and no newer snapshot references. The
mark is a time since which no newest generation can have referenced the
object: the later of the oldest retained generation's commit and the object's
own write, plus five minutes of clock skew, or the listing time when that is
earlier. A marked object is deleted when a publication finds it still
unreferenced at least a grace period after its mark. A new application thus
collects at its first publication what earlier applications replaced long
enough ago, while a fresh upload of an unfinished publication waits a whole
grace period. The grace is 30 minutes, or the writer lease TTL plus the longest
publication seen plus five minutes of clock skew when that is longer, so an
application that began restoring a replaced generation can finish. A reader
slower than the grace period finds an object missing and refuses; it never
reads other rows. Each publication deletes at most 1,024 objects. It confirms
the writer lease before each batch of deletes and waits for every delete it
started before it returns, even when one fails. A delete that lands late, as
from a writer that stalls after that check for longer than the lease TTL while
another application takes the root over, still removes only an object that no
later generation references. A later publication writes new objects only under
its own namespace, and reuses only objects of the generation it descends from,
which were all referenced when the delete was planned. A listing also deletes
the namespace directories it finds empty. A publication with no listing due and
no mark old enough reads nothing for collection.

Marks outlive the application that made them. With object deletion on, each
listing writes the marks to `.openivm-state-sync/collection-marks`, with the
newest committed generation that the listing found them unreferenced against
and a SHA-256 of the record. The writer keeps that record's generation among
its newest `retainGenerations - 1` by rewriting the record while marks remain.
Between listings it moves the generation forward only over generations it
committed itself, since each of those drops every mark of an object it
references. A generation another application committed leaves the record where
it is until the next listing. A listing in a later application takes a recorded
mark when that is earlier than the mark it would make, but only while the record's
generation is still retained. Then every generation that
was the newest since the record was written is retained too, and the listing
found the object unreferenced by all of them, so the object has been
unreferenced since that mark however often applications replaced each other.
Since another application's clock dated that mark, such an object waits five
more minutes of clock skew before it is deleted.
Under frequent driver replacement, such as one driver per dbt run, an object
therefore goes once it has been unreferenced for the grace period in total, not
only within one application (#730). A missing, torn or altered record, or one
whose generation left retention, gives no mark, and no record can mark an
object that a retained generation or newer snapshot references.

Set `spark.openivm.stateSync.incremental.objectDeletion.enabled=false` to keep
every object. Then only staged uploads older than a day, which no generation
references, and the namespace directories they leave empty are deleted, and
the directory grows. Without a writer lease
(`spark.openivm.stateSync.writerLease.enabled=false`), nothing fences a delete,
so objects stay the same way, and the driver log says so once, unless you set
`spark.openivm.stateSync.incremental.objectDeletion.enabled=true`. Set it only
where one application at a time writes the root. That includes a root that never opted in to V3: once its
capture exceeds a V2 limit, it publishes V3, and keeps doing so. Each listing
still walks every object the root ever kept. Do not apply your own time-based
deletion policy to this directory.

**Observability.** The publication span reports `snapshot_version`,
`captured_files`, `captured_bytes`, `v2_max_files` and `v2_max_bytes`.
For V3, `archive_bytes` and the receipt SHA-256 describe the root manifest.
`uploaded_bytes` includes new objects and the root. `uploaded_objects`,
`reused_objects`, `reused_bytes`, `object_read_back_bytes`,
`object_status_calls` and `object_io_nanos` describe object traffic during
packing. Reuse counts each distinct object once at its encoded length, including
file indexes and their children, even when several files share them.
Object I/O time is summed across transfers and can exceed elapsed
time. `object_status_calls` counts every status read: one for each object
publication checks before it keeps it, and two for each object it uploads. The
separate upload phase transfers the root. Lease traffic and the commit marker
are excluded. The span also reports `pruned_paths` and `deleted_objects`, and,
when the publication listed the destination's objects, `listed_objects`,
`listed_object_bytes`, `unreferenced_objects` and `unreferenced_object_bytes`:
every object the destination holds, and those that no retained generation and
no newer snapshot references, before that publication's deletes. The driver
log records each listing's numbers too.

### Wider V3 rollout gate

[Issue #594](https://github.com/openivm/openivm-spark/issues/594) remains the
release gate for wider or unattended V3 deployment. V3 is not the default,
and neither a local passing suite nor automatic V2 overflow is rollout
approval. Overflow already selects V3 for that capture; do not remove its
large-state support or change existing roots' formats to implement this gate.

Before expanding deployment, retain evidence for the exact integrated revision
on Spark 3.5 and 4.1:

- First capture, idle reuse, small changes and fresh compaction: elapsed phase
  times, store opens, SST bytes read, status calls, uploaded bytes and full
  read-back bytes. Compare compression choices on identical checkpoints, with
  strong storage versions and without them. Summed worker I/O time is not
  elapsed caller time.
- Cold and warm restore: exact keys/values and no extras, peak local disk and
  memory, and first publication after restore. Include natural file-count
  overflow; limit-injection tests do not establish a measured 64-GiB transfer.
- Interrupted retained appends and two interleaved inputs: capture before seal,
  recovered exactness, physical dead bytes after reclaim, and unchanged live
  bytes rewritten while retiring only one input. Logical key deletion alone
  does not prove physical reclamation.
- Repeated resets and floor moves: local live bytes and remote live/unreferenced
  bytes through collection grace, retained generations and reader grace,
  delayed deletes after writer takeover, missing pages/blocks, destination
  rewind and failed/partial listings. Preserve refusal and trust-expiry checks.
- Reader compatibility and replacement drivers: reversible snapshots versus
  one-way retained writes, explicit opt-in and overflow, and a commit racing
  restore/lease acquisition. A dirty stale root must refuse; any retry requires
  proof the local root is unchanged. A transient-download retry is not evidence
  for this race.

The release owner must record supported reader versions, acceptable caller
latency, physical retained/remote growth bounds, and driver headroom for the
deployment's workload. Missing measurements or unmet bounds keep the rollout
hold in place; they are not waived by a performance fix. Current bounded
transfer concurrency, caches and per-pass GC deletion limits do not themselves
bound the entire live state or all physically retained bytes. Completing the
evidence matrix and accepting those operational limits is separate from
merging code. Do not mark this gate complete or enable the one-way format on
the strength of the small-root or entry-count-overflow evidence alone.

### Rolling back to a build without V3

A deployment that still needs rollback to a pre-V3 release must keep
`spark.openivm.stateSync.incremental.enabled=false` and remain below every
V2 limit; the setting does not disable automatic overflow to V3. Qualify
the actual deployed reader with an old-build create, new-build refresh,
old-build restore and refresh sequence, checking exact rows at each step.
Clear V3 opt-in only after that pre-V3 rollback requirement is retired.

A V2 marker proves archive readability, not application compatibility. A
pre-V3 reader also requires a subscription bound to its absolute state path
and remote URI. Views newly subscribed under reversible V3 keep that binding
alongside the portable identity used by current readers. Do not assume a
portable-only subscription created before this change can be downgraded.

1. Pause every writer of the root, and note the newest file under
   `.openivm-state-sync/commits/`. Unless you set
   `spark.openivm.stateSync.incremental.oneWay.enabled=true`, the root holds no
   V3-only state.
2. Start one application with the same state path and remote URI, and with
   `spark.openivm.stateSync.incremental.enabled=false` and
   `spark.openivm.stateSync.async.enabled=false` at Spark startup.
3. Restore and refresh each subscribed view before handing off the root.
   A skipping input maintained from snapshot plus compensation must export
   the accepted rows as a legacy retained chain. Merely packing the same files
   into V2 does not do that. Do not hand off if any refresh refuses. For a root
   without subscribed views, call `maybeRestore(spark)` and then `backupNow(spark)` on
   `org.openivm.spark.common.rocksdb.OpenIvmStateSync` from Scala, or on
   `spark._jvm.org.openivm.spark.common.rocksdb.OpenIvmStateSync` with
   `spark._jsparkSession` from Python.
4. Check that the newest file under `.openivm-state-sync/commits/` is newer
   than the one you noted and starts with `OPENIVM_STATE_SNAPSHOT_V2`. If it
   starts with `OPENIVM_STATE_SNAPSHOT_V3`, the driver log says why: a store
   holds V3-only retained state, or the root exceeds a V2 limit. That root
   cannot go back.
5. Stop that application. Start one application of the build without V3 and
   run a command on the root, such as a `REFRESH`, before you move every job
   to that build. On a root whose newest generation is V3 it fails with
   `invalid snapshot commit` and changes nothing.
6. V3 objects stay under `.openivm-state-sync/objects-v3/` until a build with
   V3 publishes again and deletes the ones no retained generation references,
   unless object deletion is off for it, as above. A build without V3 ignores
   them. If you stay on that build, delete the directory once no file under
   `.openivm-state-sync/commits/` starts with `OPENIVM_STATE_SNAPSHOT_V3`, which
   takes `spark.openivm.stateSync.retainGenerations` V2 publications.

### Recovering a root that outgrew V2

A V2-only application can reject a publication **after** committing its Delta
target. The ordinary writer now warns at 80% of either V2 inventory limit,
including the three largest captured store groups. The exact inventory is
known after capture. A command does not need to predict its next ZIP size
to avoid the V2 limits. Storage, lease and other publication failures are
still possible after a target write.

1. Pause competing writers. Preserve the intact local state, the last remote
   generation and the Delta history. Do not remove individual SSTs, transaction
   manifests, source cursors or commit records.
2. Upgrade the applications and start the writer with the same state root
   and remote URI. Set `spark.openivm.stateSync.incremental.enabled=true` and
   `spark.openivm.stateSync.async.enabled=false` for the first recovery pass.
3. Allow normal startup verification and the failed command's recovery
   protocol to reconcile the target. Retry the original operation as described
   in [materialized views](MATERIALIZED_VIEWS.md). Check for a successful V3
   publication before restarting downstream work.
4. If the driver was lost or local evidence fails verification, preserve it for
   investigation. Use a separate empty local root to restore the last published
   generation and recover using the retained input and target history. An
   unpublished local change may need replay. Resolve any missing history
   before continuing.

A STRICT retry can publish a completed refresh's target commit after losing
its local bookkeeping, including when ordinary Delta inputs have change data
feed disabled. The commit's recorded intent must prove the same target,
definition, prior state and source-version cut; the target history must prove
the refresh's write without an intervening foreign write. Adoption does not
write the target again.

If a strict refresh reports `state_lag` after a restore, keep the target
and its history intact until the refresh can prove the intervening writes.
For inputs with `skipChangeCommits`, the view can still contain rows that
were deleted upstream. Rebuilding from current source snapshots can lose
those rows. Switching to V3 alone cannot supply missing refresh evidence.

### Local growth probe

From `spark-ext`, run the following command to exercise the two encoders
on the same real RocksDB checkpoints.

```sh
sbt 'ivmCommon/Test/runMain org.openivm.spark.common.rocksdb.StateSyncGrowthProbe 4096'
```

The optional argument is the largest history in KiB per owner, a power of
two from 64 through 65536. The probe doubles history each round, appends one
latest receipt, corrects 28 reporting dates, captures with no application
write, and forces a compaction on the two active stores. A third store grows
only at backfill. These are storage patterns derived from IVM-DS
[`int_engagement_receipt_latest`](https://github.com/openivm/ivm-bench/blob/87b843b0ef14858c59ead07a9b97d95c56bac803/src/workloads/extended-tpcds/models/int_engagement_receipt_latest.sql)
and [`int_hist_active_candidates_28d`](https://github.com/openivm/ivm-bench/blob/87b843b0ef14858c59ead07a9b97d95c56bac803/src/workloads/extended-tpcds/models/int_hist_active_candidates_28d.sql).
The probe uses seeded synthetic bytes. It runs neither SQL nor a cloud
benchmark. Each row reports the V2 ZIP, new V3 bytes including the root,
object reads during publication and timings in microseconds. V2 packing
writes a local ZIP. V3 packing includes local object I/O and verification.
Neither timing includes a remote commit. Every cut checks the restored file
inventory byte for byte.

At the largest no-change step the probe deletes a referenced object during
restore. It must reject the incomplete snapshot. The probe uses the intact
checkpoint to republish just that object and reproduce the original manifest.
`REPAIRED_ONE` means the subsequent cold restore also passed. Timings and
byte counts exclude the injection and repair. The probe cleans up its
temporary local directory on exit.

For a grouped retained append, run the companion regression from `spark-ext`.

```sh
sbt 'ivmIt/testOnly *RetainedSegmentFlushSpec'
```

It commits a V3 root with
`spark.openivm.stateSync.incremental.oneWay.enabled=true`, the setting that
orders retained segments, then sends 12 single-row partitions through
`RetainedDeltaRows.append` in three groups. A small test-only pull budget
and synchronous flushes make the file boundaries repeatable. It checks
that the three live SST ranges in `retained_blocks` do not overlap and
that a cold restore returns all 13 rows including the parent. Production
keeps its 32 MiB pull budget and normal WAL policy. Without that setting,
the default that keeps the way back to V2, segments keep the legacy layout,
whose key ranges can overlap, so a backfill there still pays that compaction
cost.

### Stores opened per operation

A store that OpenIVM opens for one operation at a time, such as the query log or
the CREATE publication ledger, never stays open for the maintenance pass that
retires old commit manifests (`spark.openivm.rocksdb.minVersionsToRetain`) and
compacts, so it does that work itself after each use: it retires its old
manifests and, once more than `spark.openivm.rocksdb.compactionThresholdSstCount`
small table files pile up, compacts them. Each write would otherwise leave
another manifest and more table files in the state root, and in every
generation, for good. The query log also drops statements older than
`spark.openivm.queryLog.retention` (default `7d`). The refresh profile drops
rows older than `spark.openivm.profile.retention` (default `7d`) the same way,
except the `refresh_evidence` row of each view's latest command, which it keeps
until the view is dropped so that `VERIFY MATERIALIZED VIEW` can check its
current version.

V2 pays for that entire retained history on **every** publication and cold
restore. V3 can reuse unchanged files when publishing, but still restores the
whole generation. Turning off refresh profiling does not stop query logging
from recording evidence. To trade historical coverage for smaller snapshots,
set `spark.openivm.diagnostics.historyMaxBytes` (for example `16m`; default
`0`, no size limit). At its first write and at most hourly on later writes,
**each** durable history store keeps the newest rows that fit that many
uncompressed encoded key/value bytes, subject also to its age retention.
Rows are never truncated. A single oversized row and everything older leave
the history. This is a sweep target, not a ZIP-size limit: writes between
sweeps, the latest receipt per view, unreleased query-log exports and other
stores are outside the budget. Existing snapshots remain unchanged. Leave the
budget unset for a complete age-based history, or export diagnostics before
relying on them for a longer period.

### Asynchronous publication

With `spark.openivm.stateSync.async.enabled=true` (the default), CREATE, REFRESH
and DROP enqueue a coalesced background pass. A failed pass keeps its requests
and retries after `spark.openivm.stateSync.async.retry.backoff` (default `1s`),
doubling up to `spark.openivm.stateSync.async.retry.maxBackoff` (`30s`). After
`spark.openivm.stateSync.async.retry.maxAttempts` (`8`) consecutive failures it
logs an error and parks; the requests stay pending until the next asynchronous
request or the end of the session. A successful pass publishes the then-current
state, so it covers every earlier request, and only then runs their cleanup.
A refresh that rewrites a view's table schema, such as a rebuild with new
column types, publishes its restore journal synchronously before that write, in
this mode too, so a lost driver never leaves the write without it (see
[materialized views](MATERIALIZED_VIEWS.md), #494).

Application end (`SparkContext.stop()`) and JVM shutdown wait for pending and
in-flight passes, retrying failures, before RocksDB closes. The wait is bounded
by `spark.openivm.stateSync.drainTimeout` (default `120s`, read at startup), so
`spark.stop()` can take that long while storage is unavailable. On Spark 4.x, a
lower `spark.scheduler.listenerbus.exitTimeout` lets `spark.stop()` return
earlier (Spark 3.5 has no such setting); the JVM shutdown hook still waits.
That hook runs before Spark's own shutdown
hook and before Hadoop closes its cached file systems. OpenIVM hears of the
application's end on a listener-bus queue of its own, `openivm`, so another
library's listener that slows Spark's shared queue cannot keep this wait, or
the release of the writer lease after it, from running: not while the end of
the application waits behind that queue's backlog, nor once the full queue
drops it (#595).
If the wait expires, an
error reports the unpublished requests and the remote copy stays at the last
published generation. A fresh driver restores that generation. A refresh whose
target commits were not published is then recovered as after a lost driver
(see [materialized views](MATERIALIZED_VIEWS.md)); a lost CREATE or DROP leaves
the last published catalog.

### Guarded SQL checkpoints (opt-in)

For an externally exclusive single writer, configure
`spark.openivm.stateSync.guarded.uri` at Spark startup and call
`GuardedCheckpointDriver.attachSqlPersistence(spark, storageCredential)` on
the driver before accessing OpenIVM. Use a pre-provisioned guarded V1
namespace and an initially empty local state root. Do not configure
`spark.openivm.stateSync.uri`; explicitly set
`spark.openivm.stateSync.async.enabled=false` and `spark.openivm.gc.enabled=false`.
The route refuses legacy fallback or the legacy collector's unguarded deletes.
This separate transport requires a sealed V2 ZIP, retains its size limits
and refuses the incremental startup option and V3-only retained state.

First OpenIVM access restores only the latest verified published archive.
A failed restore is retried by the next OpenIVM access in the application.
CREATE, REFRESH and DROP return their existing SQL responses after a covering
publication has been confirmed. Failed publications do not return
success. This does not change archive retention or enable pruning. The
per-generation terminal decision is not a namespace writer fence: independent
drivers must not write the same namespace concurrently, and the
[writer lease](#one-writer-application-per-state-sync-root) does not cover it.
The qualification-only `publish`, `restore`, and `retire` methods remain separate.

### Covered acknowledgment

A synchronous request is acknowledged by the newest generation this application
committed when that generation already covers it, without a new capture or
upload: no state change that recovery reads happened since its capture. A no-op
REFRESH therefore returns at once instead of waiting for a publication. A
request whose change a running publication already captured waits only for that
publication, and any other request for the next one. Disable this with
`spark.openivm.stateSync.checkpoint.enabled=false`, which publishes a fresh
generation for every synchronous request batch.

A complete, verified V2 restore into an empty local root also supplies coverage
for unchanged requests once the application owns the writer lease. It avoids
republishing the restored root on the first no-op REFRESH. Local-ahead state,
quarantined stores, uncommitted uploads, V3 upgrades and unsafe telemetry sinks
do not qualify. A change after restore still requires a covering publication;
a failed publication is never acknowledged by the older restored generation.

Owned REFRESH admission tracks recovery-state writes through the command's
complete epoch. Read-only scopes and writes confined to the diagnostic
`refresh_profile` and `refresh_sql_log` stores hold the barrier during their
operation, not during the command's later computation. Store-only writes can
use the independent publication cuts below; arbitrary root writes retain the
whole-epoch barrier.

The driver counts completed mutation epochs: a write to a RocksDB store, the
creation or deletion of a store, and any other change made under the state
barrier. Writes that change nothing, such as an empty batch, are not counted.
A clock-independent view over Delta inputs keeps its recorded evaluation clock
when REFRESH proves the identical source cut, target version and metadata, with
no pending recovery, cursor repair or input resume. It skips that redundant
catalog write and can reuse covered acknowledgment, including an older exact
CDF cut whose maintenance advance predates the byte-exact decoder marker. Its
idle exit preserves that legacy cut rather than rewriting only its clock.
An idle subscription also keeps the last committed interval report (start
version and accepted/skipped/maintenance ranges), instead of publishing a
second generation just to replace that report with an empty interval. Every
input identity, version, retained proof, nonzero compensation count and other
metadata field must still match; the original report is retained, not discarded.
All source, target and scope checks still run. Clock-dependent definitions, changed input cuts (including
maintenance or skipped commits), and recovery still finalize and publish their
state; a no-write target alone never grants a publication exemption.
A maintenance pass that compacts a store or retires its old commit manifests is
not counted: neither changes a row or the version a reader or a restore uses, so
a publication from before it restores the same state, and the next publication
captures the store as maintenance left it. A `CREATE MATERIALIZED VIEW IF NOT
EXISTS` that finds its view unchanged therefore leaves a REFRESH after it that
writes nothing covered, even once maintenance retires the old manifests of the
stores it opened.
Writes to the refresh-profile and query-log stores, which only report on past
commands, are counted separately: a later publication captures them, but no
request waits for one. A request acknowledged while such rows are unpublished
does not wait for them, so a lost driver can lose the profile and query-log rows
of the commands since the last publication. That includes the
`refresh_evidence` of a command that changed no other state, such as a REFRESH
that reports `no_pending_deltas`, which `VERIFY MATERIALIZED VIEW ... AT REFRESH`
reads. The evidence of a command that changed state is published with that
change. An asynchronous pass also captures the evidence its command wrote. With
synchronous publication, once the root goes
`spark.openivm.stateSync.evidenceTailDelay` (default `5s`; a negative value
turns this off) without a running command, a publication captures the evidence
still unpublished, with the query log's pending rows, so a driver stopped
without its application's end loses at most the last few seconds of it (#595).
That publication waits while a command holds or waits for the root, uses the
application's writer lease but never takes one, so it publishes nothing once
the lease is released, lost or taken over, and never runs alongside the
application end's publication.
V3 counts only the evidence captured by a trusted generation. If collection
finds a missing object and the full repair fails, that evidence stays pending
for the next command or the application-end drain. Evidence written after
capture also stays pending, even when the publication succeeds.

### Publication cuts

`spark.openivm.stateSync.publicationCuts.enabled=true` (the default) lets a
completed CREATE or REFRESH publish without waiting for an unrelated admitted REFRESH
that has already written its own RocksDB shards. This requires covered
acknowledgment and the single-process RocksDB catalog. Guarded SQL keeps its
existing barrier. Set the key to `false` to restore whole-mutation waiting;
the V2/V3 formats, default format and reader compatibility are unchanged.

The capture barrier freezes store operations while it selects a cut. It records
all stores written by every unfinished command, and carries those stores' prior
committed contents into the new generation, never their partial live contents.
A command spanning several shards excludes all of them together. A newly
created unfinished shard that was absent at the prior cut remains absent.
Completed writes are captured together and their coverage is acknowledged only
after the generation commits under the existing writer-lease fence.

Exclusion is conservative: a completed mutation that wrote or read an active
shard forces a wait. Catalog enumeration can prove a narrower dependency:
the exact metadata it returned must equal the prior committed metadata. This
allows metadata readers past a watermark-only mutation, but never past a changed
metadata projection. Unknown root writes, replacement windows, missing baseline
proof and overlapping mutations keep the original barrier.
CREATE tracks its RocksDB preparation, reverse edges and final registration
by store rather than marking the whole root changed. A capture still denied
exclusion after 60 seconds reports its current reason once at WARN.

V2 retains one immutable local capture per active backup destination and copies
excluded shards from it. V3 reuses the committed inventory's objects. Only a
successfully committed local capture becomes the next baseline; an interrupted
capture or upload cannot replace it. A fresh driver first establishes a full
committed baseline. The previous retained capture is removed on replacement or
application stop; crash recovery still uses only the remote committed generation.

The publication-cut log identifies the active store paths considered for
exclusion and the paths actually carried forward. `spark.backup.barrier_wait`
measures any remaining conservative wait; `spark.backup.capture` includes
constructing the coherent cut. A no-op or net-zero REFRESH does not wait for an
unrelated admitted store mutation solely because that mutation is in flight.

Buffered phase timings are local to the state directory (`_openivm/refresh_profile/local_phases`).
V2, V3 and guarded SQL publications do not capture them. A cold restore keeps the
`refresh_evidence` receipts needed by `VERIFY`, including `AT REFRESH`, but not
new timing rows from the previous driver. Export phase history before recycling
the local state directory if it must survive. Earlier mixed-format stores stay
readable; their old phase rows age out under the configured retention.

Set `spark.openivm.profile.refresh` in the issuing session to override its startup default for subsequent commands.
With `spark.openivm.profile.refresh=true`, `SHOW OPENIVM REFRESH PROFILE` records
monotonic intervals for adoption (`unpublished_refresh_adoption`), state-lag
validation (`state_lag_check`), mutation admission (`state_barrier_wait`), and
synchronous publication. `state_sync_request_generation` includes admission to
the generation fence; `state_sync_destination_wait` measures destination-lock
acquisition; `state_sync_publication` covers the publishing pass. Its
`spark.backup.barrier_wait`, `spark.backup.capture`, and subsequent backup phases
separate waiting for mutations from capture and remote I/O. Cached acknowledgment
has no publishing-pass interval. Failed intervals retain `status=failed`.
These are overlapping intervals, not additive costs: use their
`start_monotonic_ns` and `duration_ns` within the same `clock_domain_id`.
The bounded phase timeline also receives these intervals when enabled. No new
timers or rows are allocated for the observer when profiling, metrics, insights
capture and that timeline are all disabled. Async publication keeps its existing
publication telemetry rather than attaching background work to a finished profile.

Whenever state sync has a destination, `spark.openivm.stateSync.uri`
or the home lakehouse's `Files/_openivm-state-sync`, the application's end
publishes once more if refresh evidence is still unpublished, with the query
log's pending rows. A query log row alone does not. The root's last
publication, or else the driver's restore of its archive, estimates how long
that takes. The publication is skipped with a warning when there is no
estimate, or when the estimate exceeds what remains of
`spark.openivm.stateSync.drainTimeout`; raise it for a large state root. Each
such publication is a generation, so it counts toward
`spark.openivm.stateSync.retainGenerations`.

The same count spares a REFRESH the garbage-collection plan that reads every
view's metadata: while no durable change has finished since a plan that left
nothing to delete, such as one whose consumed staging other views still
reference, a REFRESH plans nothing. The first orphan sweep shares one background
reference scan across concurrent refreshes. Cleanup still requires a publication
after the scan and rejects a plan invalidated by a staging registration. If a cold
attempt cannot sweep, the next background attempt waits at least ten minutes;
refreshes do not wait for it. Later sweeps retain their usual planning.

Eligibility requires an explicit or default local `spark.openivm.statePath`
disjoint from the Spark warehouse (a warehouse on OneLake or another remote
filesystem is disjoint), single-process RocksDB, telemetry file sinks outside
the state root, and a destination URI not observed with a second local state
root in this driver. A telemetry sink is outside the state root when its
`file:` path lies outside it, whichever filesystem serves `file:`, or when its
URI names an authority on a filesystem that is not the local one, such as
OneLake's `abfss:`, whichever class implements it. This holds whether the
OneLake telemetry directory is configured or derived from the home lakehouse.
Any unresolved/shared configuration takes a fresh
synchronous capture on every request; it never reuses an in-flight pass or
cached archive. Overlapping or unresolvable telemetry sinks invalidate the
coverage proof for the live state root. Receipts bind acknowledgements to the
committed generation, captured/requested mutation generations, archive SHA256
and byte count. Async backups retain their existing behavior and invalidate
synchronous reuse proof. The URI must still have a single writer across JVMs:
the in-process root check cannot see another process, but the
[writer lease](#one-writer-application-per-state-sync-root) refuses it.
Snapshot format selection is independent of request coalescing.

### Parallel shard capture

`spark.openivm.stateSync.parallelCapture.enabled=true` is a separate, default-off
option for single-process RocksDB. It checkpoints independent shards on at most
four workers while the publisher holds the same root capture barrier. Shard
handles retain their existing locks, and the publisher joins all workers before
packing or releasing the barrier, including after errors. Multi-process mode
continues to capture serially. Publication, acknowledgement and restore are unchanged.

The metrics plugin exposes `openivm.state_sync.capture.serial` and
`openivm.state_sync.capture.worker_pool` counts, worker-pool width, and
`openivm.state_sync.capture.databases` timing for the database-capture portion.

Read-only catalog lookups reuse committed projections across commands, including
after restore. The local directory identity and newest committed transaction
manifest keep the cache key stable when a checkpoint first gains RocksDB's
`IDENTITY` file. Without a usable cache key the lookup reads the store instead.

## One writer application per state-sync root

A state-sync root holds one application's whole OpenIVM state, and each
publication replaces it. Two applications writing the same root would roll back
each other's views, so only one application at a time may write a root. Give
each writer application that runs at the same time as another its own
`spark.openivm.stateSync.uri`, or keep their views in different lakehouses.

OpenIVM enforces this with a writer lease on the root. A CREATE, REFRESH, ALTER
or DROP of a materialized view, or a CREATE, STOP or DROP of a streaming table,
first checks the root, after restoring it: while another application holds the
lease, or after one published a generation this application did not restore,
the command fails without changing anything. The application takes the lease
before its first change of OpenIVM state, such as that command's, a DML
statement that OpenIVM stages for a view, or the collector's, and before its
first publication. A command that changes nothing takes no lease. Restoring and
reading never take it, so any number of applications can read a root while one
writes it.

The holder renews its lease in the background every quarter of
`spark.openivm.stateSync.writerLease.ttl` (default `120s`, read at startup), so
long commands keep it. It releases the lease when the application ends, after
its last publication. If its driver is lost, another application can take the
lease over a quarter TTL after it expires: up to 150 seconds after the crash
with the default TTL.

On large roots, measure gaps between successful renewals during capture,
upload and driver garbage collection. A long publication can span multiple
renewals. Immediately before commit the writer needs more than a quarter
TTL remaining and attempts to extend the lease if necessary. With the
default TTL, a gap of 90 seconds after a renewal reaches that margin.
If driver pauses or storage delays routinely approach it, increase
`spark.openivm.stateSync.writerLease.ttl` at startup and account for the
longer takeover delay. Keep the fencing checks enabled.

A command that finds another application's lease watches it before refusing.
A holder that renews the lease meanwhile is still running, so the command is
refused at that renewal, within a quarter TTL; once an application has seen a
holder renew, its later commands are refused at once. A holder that stops
renewing has lost its driver, so the command waits for its lease to expire or
be released, then takes it over. An application rerun right after a crash
therefore proceeds on its first command. The command waits at most
`spark.openivm.stateSync.writerLease.wait` (default one and a half times the
TTL, so `180s`; read per session), and `0` refuses at once. The threads of one
application share its lease: while several of them wait, the first to change
OpenIVM state takes the lease over for all of them. A background publication
does not wait.

Every publication checks the lease just before and just after its commit. The
lease is a log of small records under `.openivm-state-sync/writer/`, and each
takeover starts a new tenure whose number is the fencing token. A publication
records its token beside its archive. A commit that lands after a takeover, for
example a rename held up in storage retries, is ignored by the new writer and
sorts below everything the new writer publishes: a generation's name sorts
above every generation whose publication had begun, committed or not. An
application checks the root's newest generation again once it has taken the
lease, so a generation committed before its tenure began is never taken for
a late one. Only the tenure that named a generation commits it. An application
that restored an interrupted first publication, which was never committed,
refuses to write once any other generation is committed. Restore ignores the
folder.
A refresh also stamps the token on its last write to a view's table, so the
next refresh publishes that write after a stop only under the same lease or a
later one (see [Materialized views](MATERIALIZED_VIEWS.md)).

The lease alone cannot stop a Delta commit. A driver that loses it, such as one
that hung for minutes, can still have a write of a view's table open, which
would land behind the new holder's back. A takeover therefore reaches the
tables too:

- A lease record names the newest takeover from a holder that never released
  the lease, or released it while a CREATE or REFRESH still ran. Every later
  holder repeats it.
- The first refresh of each view under such a lease commits that takeover to the
  view's table as the property `ivm.writer.takeover`, before it reads the view's
  state. Delta fails every write that was open on a table whose properties
  changed, also one of an earlier release. The commit changes no row and its
  change feed is empty. A published table gets a commit of its own.
- Every write of a CREATE or REFRESH confirms the lease once it has read its
  table, so a driver that lost the lease starts no new write.

Without a takeover there is no such commit, and a view created after the
takeover needs none. Run the same release in every application that writes a
root: an earlier one does not repeat the takeover.

The lease lives in the root's folder, not in the text of its URI. Applications
that name one folder differently, such as a lakehouse's GUID form and its name
form or either OneLake host, share one lease. So do applications that set no
`spark.openivm.stateSync.uri` and keep their views in one lakehouse, in any of
its schemas: each derives that lakehouse's one state-sync folder.

Each record is created only if its name is still free. OneLake and ADLS Gen2
(`abfss://`) and HDFS provide that atomically, and so does a local path for
tests and local development, though a local path only separates applications on
the same machine. On any other filesystem OpenIVM refuses to write unless
`spark.openivm.stateSync.writerLease.enabled=false` declares that only one
application ever writes the root. Drivers' clocks must agree to within a quarter
of the TTL, as NTP keeps them.

The lease does not cover [guarded SQL checkpoints](#guarded-sql-checkpoints-opt-in),
whose namespace must already have one externally exclusive writer.

### When a write is refused

Each refusal is a `StateSyncWriterException`, an `IOException` with an
`errorClass`, a `sqlState`, a `retryable` flag and the `root`. A conflict also
names the `holder`.

| Error class | SQLSTATE | What happened | What to do |
| --- | --- | --- | --- |
| `OPENIVM_STATE_SYNC_WRITER_CONFLICT` | `55P03` | Another application holds the root's lease and is still running, or its lease outlasted `spark.openivm.stateSync.writerLease.wait`. The message names its application ID and name, host, process and local state, when its lease expires, and whether it is running or how long the command waited. Nothing was changed. | Retry after it ends. If its driver is gone, the next command waits for its lease to expire and takes it over; raise the wait if the lease outlasts it. To run both at once, give one its own `spark.openivm.stateSync.uri`. |
| `OPENIVM_STATE_SYNC_STALE_STATE` | `40001` | Another application published a newer generation after this one restored the root, or pruning removed the selected V3 manifest before restore opened it. Writing would roll state back, so OpenIVM refused. | If this application has not acquired its writer lease since restoring, retry the command: OpenIVM replaces the unchanged local restore from the newest committed generation and rechecks the lease. A pruned manifest is reselected within the command when possible; if retention keeps advancing, retry the command. If it has acquired the lease, restart to restore the newest generation before retrying; OpenIVM will not discard potentially changed local state. |
| `OPENIVM_STATE_SYNC_STALE_LOCAL_STATE` | `55000` | Restore found this application's local state older than the root's newest generation, as when another application published while this driver kept its `spark.openivm.statePath`, or incomplete. It refused to use it, and nothing was changed. | Delete the local state directory the message names, or move it aside, then restart the application with the same `spark.openivm.statePath`. |
| `OPENIVM_STATE_SYNC_INCOMPATIBLE_STORE` | `0A000` | RocksDB reports a possibly unsupported native table format. | Retry on the unchanged root with the writer runtime or a compatible reader. |
| `OPENIVM_STATE_SYNC_UNPROVEN_STORE` | `55000` | Restore cannot prove the commits in a store in the newest generation. | Preserve the root and its commit evidence. Check writer compatibility and use a verified copy that preserves accepted history if repair is necessary. |
| `OPENIVM_STATE_SYNC_WRITER_LEASE_LOST` | `40001` | This application lost the lease, for example after a pause longer than the TTL, and another application took it over. Its publication was refused. A refresh reports this retryable error if the target changes before its fenced Delta transaction opens or a subscription's post-write proof fails, and the persisted lease confirms ownership loss. With the lease still held, the original target conflict or proof failure remains non-retryable. | Restart the application and rerun the command. A refresh that was not published is recovered as after a lost driver. |
| `OPENIVM_STATE_SYNC_WRITER_LEASE_UNSUPPORTED` | `0A000` | The root's filesystem cannot create a file only if it is absent. | Use `abfss://`, `hdfs://` or a local path, or disable the lease if only one application ever writes the root. |
| `OPENIVM_STATE_SYNC_UNSUPPORTED_FORMAT` | `0A000` | The root's newest generation, or the first upload restore would adopt, is in a newer state format than this build reads. Nothing was restored or changed. | Run a build that reads that format. A root never returns to an older format. |

With asynchronous publication, a refused background publication is logged and
stays unpublished. The application's next command reports the refusal.

## CDF source snapshots and watermarks

In CDF mode, CREATE reads its initial rows from the captured Delta source
versions and records their physical identities with the CREATE watermarks.
Concurrent source commits are left for a subsequent refresh; explicit snapshot
pins remain part of the stored query.
An interrupted legacy CDF CREATE without recorded snapshot identities is
refused rather than reusing data with an unproved baseline.

### When a restored registration points to a different generation

REFRESH refuses a changed Delta ID or a public registration that points
to a different generation, even when the old Delta log is intact. For an
external leaf in the Spark session catalog with RocksDB state sync, use
`DROP MATERIALIZED VIEW` (also `IF EXISTS`) to release the stale row, then
CREATE again; REFRESH names that DROP when the evidence below proves it.
DROP requires the old retirement receipt and a new registration
seal for same-path reuse, or a seal that identifies both sides of an
interrupted swap. A surviving local swap journal takes precedence. The seal
of a public view binds the Delta version its CREATE loaded. A refresh before
the publication was lost only adds row changes to that Delta table, so DROP
also accepts the seal of one of its first 32 versions when every later commit
only changed rows, under unchanged view and backing descriptors.

DROP records the retained paths and Delta IDs as inert `mv-orphan-v1`
entries in the warehouse reset index. It leaves the deployed data in
place. Until CREATE runs, REFRESH refuses the deployed view and names that
CREATE. CREATE publishes the stale row's removal before reusing the name
and computes the result at a fresh location. For a direct table it switches
the external registration after loading. For a public view it first
rechecks the exact view and backing table, detaches only those registrations,
and creates both again. The backing proof remains independently checkable
if the driver stops between the two catalog operations.

This procedure does not adopt rows, infer an intercept load boundary, or
delete orphan data. It does not authorize automatic orphan collection.
If registration evidence is missing, readers exist, or managed parents
are involved, restore the matching catalog instead.

### When a lost re-CREATE holds the name of a restored row

A DROP followed by a CREATE of the same name under another definition, as dbt
runs when a model's SQL changes, can lose both publications, for example when
the driver stops before an asynchronous publication. The next application then
restores the dropped view's row while the name holds the new view, which no row
registers. A new view at the old location follows the previous section. When
it keeps its rows elsewhere, for example a GROUP BY that no longer needs a
backing table or one that now needs it, REFRESH and CREATE refuse it and name
the DROP that recovers it. In the Spark session catalog with RocksDB and
`spark.openivm.stateSync.uri`, `DROP MATERIALIZED VIEW [IF EXISTS]` removes it
with its data when its CREATE proved it: the registration seal of a direct
table, or the receipt of a CDF public view described below. No catalog row,
other relation or dependency marker may use that location. The same DROP then
releases the restored row whose retirement receipt shows that its DROP
completed, so the next publication names neither, and CREATE starts again. A
direct table whose first CREATE publication was lost is removed the same way.

### When CREATE publication fails

Even without state sync, CDF CREATE records a definition proof beside a backing
table. A retry without a client query hash must match that proof. A legacy
load without either proof or hash cannot establish its definition: CREATE
refuses it with `OPENIVM_CREATE_NOT_ADOPTED` and leaves the data untouched.

A CDF CREATE loads its rows and records their proof, then registers the
table, creates the public view of a backing table, and only then publishes
the catalog. When the next application finds these objects without a catalog
entry, the outcome depends on where the CREATE stopped:

| Stopped after | Next application |
| --- | --- |
| Loading, before the proof | CREATE fails with "Missing the original CREATE proof". Drop any table registered at that location, remove the location and run CREATE again. |
| The proof, before the public view | The original CREATE reuses the stored rows. |
| The public view, before its receipt | `DROP MATERIALIZED VIEW` cannot prove ownership. Remove the view with `DROP VIEW`, then run the original CREATE again. |
| The receipt, before publication | Direct table: run the original CREATE again, or remove it with `DROP MATERIALIZED VIEW [IF EXISTS] <name>`. Public view: `DROP MATERIALIZED VIEW [IF EXISTS] <name>` removes it, then CREATE starts again; `DROP VIEW` and the original CREATE also recover it. |

The first load records a 64-byte digest in `_openivm-direct-create-v1`, or
`_openivm-backed-create-v1` for a backing table, under its Delta location
when input views have replayable definitions. It binds the qualified target,
Delta ID and version, SQL, input definitions and schemas, SQL settings,
policy, layout, properties and sync destination. The data is marked
`_ivm_create_proof_v1`, so a load that lost its proof is refused instead of
being taken for an older path-only load. Only the same declaration reuses the
rows: another definition, or another client query hash (including its
absence), is refused, and a retry cannot create the proof. Older sealed paths
without the marker or a named relation keep their source-snapshot checks.

A proof shows which declaration loaded the rows, not that no view published
them. Publication records the target's Delta table ID under
`_openivm/create_publications` in the same state change as the catalog entry,
so a synchronized generation has both or neither. CREATE refuses a Delta table
that its restored catalog generation published, for any declaration, including
the same SQL and schema, and leaves the rows unchanged: they may hold later
refreshes that their CREATE watermarks do not describe. If no other relation
uses that location, remove it and run CREATE again. With
`spark.openivm.catalog.backend=delta`, which commits the entry at once,
`_openivm-create-published-v1` beside the data records the publication. A
driver that stops between the record and the entry leaves rows that CREATE
refuses in the same way. A catalog generation restored from before the CREATE,
or a view published before this record existed, cannot be distinguished from
an interrupted first CREATE.

Public-view recovery applies to new CDF wrappers over external tables under
the default warehouse layout, in the Spark session catalog with RocksDB and
`spark.openivm.stateSync.uri`. It excludes grouped-window state, clocked CDF
and source subscriptions. A view with managed parents cannot use automatic
wrapper deletion: the missing catalog row also held the incoming edge
bindings. Remove only the public view with `DROP VIEW`, then retry the
exact CREATE to reattach the original generation. Elsewhere, including under
`spark.openivm.managedTablesRoot`, `DROP MATERIALIZED VIEW [IF EXISTS]`
refuses an unregistered public view that CREATE marked; remove it with
`DROP VIEW` and run the original CREATE again. A load and every reuse of its
rows bind both relations to one generation. `_openivm-wrapper-v1` verifies
the public SQL and properties, backing registration, physical Delta ID and
the version CREATE loaded, and sync destination. A refresh before the
publication was lost only adds row changes, so DROP accepts the receipt of one
of the first 32 versions of the same Delta table when every later commit only
changed rows. DROP refuses altered or unproved marked wrappers, including a
metadata or protocol change since CREATE, and never cascades from an
unregistered view. These checks assume trusted storage, not authentication
against writers with access to both catalog and files.

## Native checkpoint byte reuse

The experimental `spark.openivm.stateSync.checkpointReuse.enabled` setting defaults
to `false`. When enabled, eligible unchanged, live single-process stores can reuse
verified in-memory checkpoint bytes; other stores use the normal native checkpoint.
For legacy V2 publication, each backup still publishes an independently
restorable generation. Guarded SQL checkpoints take a fresh store capture.
The cache
retains at most 128 MiB of file bytes across 256 stores, with at most 16 MiB
and 1,024 files per store. Successful
generation logs report `fresh`, `reuse`, `fallback` or `closed` per hashed store path;
failed publication logs are reported separately.

## Closed-store capture

A publication captures every store in the state root, including stores no
statement has open. Capturing a closed store opens it, which writes a new
MANIFEST, write-ahead log and OPTIONS file into it, recovers its logical
transactions and seals its newest commit, then checkpoints and closes it.

Once such a capture left nothing to seal, a capture of the same files would
recover and seal nothing either, and so capture the same state. So while the
store's files stay exactly as that capture left them (the same paths, sizes,
modification times and file keys, checked before and after), the next capture
publishes that checkpoint again instead of opening the store: its table files,
linked again from the store, and the bytes of its other files, kept in memory.
The kept bytes are bounded at 128 MiB across 65,536 stores and 4 MiB per store.

A store whose files changed, whose newest commit still awaits its native head,
or that this application has not captured yet is opened and checkpointed, and
so is every store in multi-process mode and for guarded SQL. Set
`spark.openivm.stateSync.closedStoreCopy.enabled` to `false` to open every
closed store at every capture.

See [guarded refresh](GUARDED_REFRESH.md) for synchronous acknowledgement
requirements and [bounded telemetry](BOUNDED_TELEMETRY_QUEUE.md#checkpoint-safety-and-sink-topology)
for sink-topology constraints.
