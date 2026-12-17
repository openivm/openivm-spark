# CDF UNION source-resolution baseline

This baseline records repeated source-resolution work in the direct change data feed (CDF)
`UNION ALL` append path. It describes the control at the pinned revision, not a comparison with
a candidate. The timings below cannot establish an end-to-end gain on their own.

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


## Current-base follow-up

The measurements above describe the historical control only. A separate neutral Spark fixture
compared the same ideas against OpenIVM Spark `e1aa5dcda9b87dd8b8528063511cdad0c0acc534`.
The extension's `spark.openivm.refresh.appendOnlyUnionProjection.enabled` setting defaults to `false`.
This fixture set it to `true`; that explicit setting is not a claim about a deployment's configuration.

Current stock reuses commit summaries from availability checks and can prove direct UNION appends
without a classifier range scan. On Spark 3.5.1 and 4.1.0, the cold and naturally warm direct
refreshes recorded no classifier reopens. In the Spark 4.1.0 fixture:

| Idea | Observed result |
| --- | --- |
| Reuse an exact-end snapshot | Snapshot lookup entries fell from 4 to 0 per refresh; covered log and data file opens did not change. |
| Share summaries for later commits already inspected | A bounded helper control eliminated 2 commit JSON opens while still classifying the later delete as mutating. The real direct refresh showed no reduction in opens. |
| Reuse projections across repeated aliases | Executed projection analyses fell from 11 to 4 per refresh. The wider holdout preserved output parity but showed no repeatable elapsed gain or reduction in file opens on either Spark target. |

The neutral fixtures verified direct routing, duplicate-sensitive parity, later mutation handling,
and independent missing-file detection. The filesystem meter counts covered opens, not physical
disk or cloud reads. That follow-up was evidence only and changed no Spark behavior. No candidate
from that follow-up qualified for a timed SF100 comparison; this is not a measured loss.

### Separate synthetic control: exact repeated CDF arms

Sharing a native Delta scan between identical, checked, bounded `UNION ALL` arms preserves row multiplicity while avoiding redundant opens. With the existing checked CDF UNION option enabled on generated Delta inputs, the median paired refresh-time reductions across the two independent JVM orderings were 22.5% and 26.8% on Spark 3.5.1, and 28.2% and 26.4% on Spark 4.1.0. The repeated shape halved covered native commit and data opens; the distinct-source and unequal-filter controls left those counts unchanged. These results apply to the synthetic repeated-arm shape only; SF100 performance remains unmeasured.
