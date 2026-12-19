# Streaming checkpoint identity and safe dependency changes

## Required

### Goal

Can a restart lose or duplicate an accepted event, or can a destructive
lifecycle operation remove data owned by another writer or generation?

### Scope

- In scope: synthetic Delta events, a stateless `AvailableNow` streaming table,
  a materialized view and downstream streams. Include fan-out, a shared
  descendant and an unrelated target. Exercise stop, restart, drop and rebuild.
- Boundaries/exclusions: one owner per checkpoint. Use isolated Delta paths and
  a separate checkpoint archive. Treat changed identities or missing files as
  fault cases, not permission to reset. Exclude live external systems.

### Priority Questions

1. After failure between an offset record, the Delta sink transaction and the
   Spark commit record, does retry emit the batch exactly once? Distinguish
   persistent query ID, per-start run ID, batch ID, source offset, sink
   transaction epoch and Delta table version. A committed sink may legitimately
   precede the checkpoint commit. An unproved mismatch must not skip input.
2. Does an identical declaration resume the same checkpoint and query ID with
   a new run ID? Expect no duplicate output on an idle restart and exactly the
   accepted new events after an append. A discarded committed replay is not
   unread input; missing required history must not be silently advanced.
3. Can stale dependency edges, a stop timeout or a late termination event let
   `DROP` remove a replacement or active target? Expect generation validation
   and confirmed stops before deletion. Visit owned descendants once, leaves
   first. Preserve unrelated data and refuse unsafe checkpoint archival.
4. Can an interrupted `onQueryChange=rebuild` resume against the wrong target?
   Only the matching replacement may complete its reset. Descendants require
   resubmission in dependency order. Contrast a supported whole-driver overwrite
   reset that preserves the checkpoint and children; a lookup-only reset must
   not rewrite prior output.

### Must-cover Interactions

- Native offsets and commits, query identity, sink transactions, retained
  lookup selection, target manifest, reverse edges, archive and reset intent.
- Match `SHOW STREAMING TABLES` to the exact query and run through termination.
  Successful `CREATE` means admission, not completion. Include retries after
  a failed archive move and after same-path recreation.

### Assumptions

Compare against uninterrupted native Spark/Delta execution with the same
accepted batches, retained lookup history and clock. Use two-way `EXCEPT ALL`
on visible rows and inspect durable progress and surviving identities separately.
Expected refusal of a changed definition or expired required offset is not a bug.

## Optional

### Suggested Starting Points

- `StreamingTableManager`, `StreamingTableMetadata`, `StreamingDependencyCatalog`
  and `StreamingTableStopLifecycle` for admission, ownership and cascade.
- `StreamingCommittedReplayRepair`, `StreamingDeltaReset` and
  `StreamingCheckpointParitySpec` for replay. Run `npm ci --no-audit --no-fund`
  in each private copy before `npx --no-install nx run spark-ext:test`.
