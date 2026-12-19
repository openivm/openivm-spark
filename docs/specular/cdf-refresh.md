# Strict CDF refresh across data, clock and maintenance changes

## Required

### Goal

Can a successful incremental refresh return a wrong multiset or acknowledge
source changes it did not apply? Check the result and the next retry.

### Scope

- In scope: materialized views with `REFRESH POLICY INCREMENTAL STRICT`,
  `spark.openivm.changeFeed.mode=cdf`, `delta.enableChangeDataFeed=true` on
  each source and `spark.openivm.refresh.strictRepair.enabled=false`.
  Use synthetic orders, a mutable label lookup and a date boundary.
- Boundaries/exclusions: distinguish initial load from refresh. Exclude
  unsupported definitions, opt-in strict repair and external target writes
  from the normal path. Test marked raw inputs as a separate policy case.

### Priority Questions

1. Two orders project to identical rows. If one changes key or is deleted,
   can the refresh remove both, lose a match or replay an insert? Expect the
   exact signed multiplicity, including nulls, fan-out and net-zero batches.
2. If only a label changes or the date crosses the boundary, can an unchanged
   fact cursor suppress a required change? Expect one statement instant and
   one captured version per input. Later commits belong to the next refresh.
3. Can `OPTIMIZE` followed by `VACUUM` conceal an intervening correction?
   A newer equivalent snapshot requires proof over the entire interval.
   Missing required history or a changed identity must not be treated as a
   no-op or silently trigger a full refresh.
4. Can a no-op advance an input cursor without a target write, or compaction
   advance the target without source progress? Both can be valid. The recorded
   input vector must describe what was consumed, not copy `mv_version`.

### Must-cover Interactions

- Delta log and CDF availability, before/after lookup rows, clock evaluation,
  target transaction, per-input cursors and downstream change visibility.
- As a control, use a raw input with `skipChangeCommits=true`. Preserve its
  baseline plus accepted appends, excluding entire skipped mutations. A proven
  whole-source overwrite starts a new history; a partial overwrite does not.

### Assumptions

Use disposable Delta tables with the extension enabled. Compare public rows
by two-way `EXCEPT ALL` at the same versions, time zone and clock. Use retained
logical history for skipping inputs, not the latest physical table. Reproduce
on Spark/Delta before calling a counterexample a defect. Refusal without false
progress when evidence is unavailable is a control, not a failure.

## Optional

### Suggested Starting Points

- `MaterializedViewCommands.scala`, `ClockedCdf`, `CdfCreateSnapshots` and
  `CdfChangeAvailability`: capture, maintenance proofs and strict admission.
- `DeltaInputRefresh`, `RefreshEvidence.expected` and `CalendarFilteredAppendCdfSpec`:
  retained inputs and replay. Run `npm ci --no-audit --no-fund` in each private
  source copy before using `npx --no-install nx run spark-ext:test`.
