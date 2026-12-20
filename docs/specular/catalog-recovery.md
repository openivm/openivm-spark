# Catalog publication, restore and shared cleanup

## Required

### Goal

Can a restart acknowledge a mixed generation, apply a committed change twice,
or discard state still needed by another view?

### Scope

- In scope: a synthetic orders table, a parent MV and two consumers refreshing
  at different speeds. Follow Delta data, MV registration, per-source progress,
  local RocksDB state and synchronous snapshot publication to a fresh root.
- Boundaries/exclusions: one writer per namespace. Start with CDF. Compare
  intercept staging and asynchronous backup in separate control runs; do not
  assume that all catalogs or durability modes share a commit boundary.
  Exclude concurrent independent publishers and external storage services.

### Priority Questions

1. If the driver stops after the target commit but before catalog, consumption
   or snapshot publication, can retry double-apply or skip a batch? Expect
   recovery from verified identity and version evidence, or explicit refusal.
   No synchronous acknowledgement may precede a covering publication.
2. On cold start with a partial upload or partial local restore, can shards
   from different generations be combined? Ignore unpublished generations.
   A corrupt committed generation must fail closed, not silently fall back to
   old or empty state. A metadata snapshot does not roll Delta data back.
3. Can a dropped view's progress or cleanup survive recreation under the same
   name? A new physical generation must not inherit old consumption or allow
   a stale operation to mutate the replacement.
4. If the fast child refreshes twice and the slow child restarts, can cleanup
   erase its pending changes? Each live consumer must still recover its own
   interval. In intercept mode shared staging must outlive the last reader
   that needs it; obsolete generations must not receive new changes.

### Must-cover Interactions

- Target commit, catalog advance, watermark or consumption witness, publication
  barrier, archive validation, local restore and first refresh after restart.
- Race a second mutation with capture and compare failure before versus after
  the completion record. Async completion may lag ordinary SQL success; do not
  mistake that documented lag for a synchronous durability failure.

### Assumptions

Keep the warehouse separate from local state. Preserve source history and
compare both consumers with uninterrupted Spark/Delta runs using two-way
`EXCEPT ALL` at identical versions, retained input histories and clock.
Record table IDs, cursors, snapshot generation and cleanup evidence. A safe
refusal is not corruption; a successful but inconsistent restore is.

## Optional

### Suggested Starting Points

- `MaterializedViewCommands.scala` (`postRefreshCleanup`), `MvCatalog`,
  `CdfWatermarkCatalog` and `StagingCatalog.pruneFullyConsumed`.
- `OpenIvmStateSync`, `OpenIvmSnapshotArchive`, `StateRestoreConsistencySpec`
  and `InterceptStaleSnapshotRecoverySpec`. Run `npm ci --no-audit --no-fund`
  in each private copy before `npx --no-install nx run spark-ext:test`.
