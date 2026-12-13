# CDF UNION source-resolution baseline

**Gain: N/A — not demonstrated.** This baseline records repeated source-resolution work in the
existing direct change data feed (CDF) `UNION ALL` append path. No eligible candidate or paired
end-to-end run was available. This document does not propose a runtime change.

## What the baseline measured

Spark 3.5 / Delta 3.2 at OpenIVM Spark `899d03101d30bda09b91710bc172538a67f0553a`:

| Delta sources | UNION arms | Refreshes | Source-resolution calls | Availability log walks | Classifier summary log walks | Spark jobs | Median refresh wall time |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 20 | 3 | 62 | 8 | 8 | 6 | 1.204 s |
| 12 | 30 | 3 | 90 | 12 | 12 | 6 | 1.536 s |

Counters are totals across three refreshes per fixture. Source-resolution calls count entries to
Delta log resolution (`DeltaTableVersion.deltaLogFor` / `deltaLogOption`) and public projection
analysis (`MvProjectionSource.projectionView`). Availability walks count calls to `getChanges` in
`CdfChangeAvailability`; classifier summary walks come from `DeltaCommitSummaries.logReads`.
These are selected call sites, not counts of all filesystem operations. Jobs are counted within the
refresh's Spark job group. The timed interval excludes fixture ingestion and parity queries.

Both fixtures passed typed, duplicate-sensitive parity against full SQL recomputation after every
refresh. The refresh profile showed `direct_cdf_union_append` and `cdf_union_reuse_analysis` each time.

## Reproduce the baseline shape

1. In the pinned devcontainer, use a fresh catalog with OpenIVM and Delta CDF enabled. Enable
   `spark.openivm.profile.refresh` and the direct CDF projection and UNION append options used by
   `DirectCdfProjectionAppendSpec`.
2. Create eight CDF-enabled Delta tables with `BIGINT`, `INT`, and `STRING` columns. Start each
   with one matching and one filtered row. Create an `INCREMENTAL STRICT` materialized view over
   a `UNION ALL` of qualified projections of those columns. Include the sources forward, then
   reversed, then the even-indexed sources again. Repeat in a fresh catalog with 12 tables.
3. In three successive rounds, append duplicate matching rows and a filtered row to a rotating
   third of the tables; leave the other tables untouched. Time only `REFRESH MATERIALIZED VIEW`
   and sample the call-site counters before and after each refresh. Check names and types and run
   `EXCEPT ALL` in both directions against the original query. Use `SHOW OPENIVM REFRESH PROFILE`
   to confirm the direct UNION path rather than giving credit to a different execution strategy.

The checked-in parity test covers the related changed/unchanged-source UNION behavior, including
repeated arms and retractions. It is not a timing benchmark:

```bash
npx --no-install nx run spark-ext:test --configuration=spark-3.5 -- \
  'ivmIt/testOnly org.openivm.spark.commands.DirectCdfProjectionAppendSpec'
```

## Limits

The counts show that these paths do work, not that it is safe to remove any individual check or
that source resolution dominates larger workloads. A candidate must preserve retained-file and
missing-commit checks, table replacement and rebinding detection, exact pinned version ranges,
and schema validation. Synthetic baseline timings alone cannot establish an end-to-end gain.
