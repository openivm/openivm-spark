# Running-window suffix consumers

**GAIN: NO.** N/A — not demonstrated; no Darwin candidate or paired SF100 result.

This baseline examined native running-window refresh at `899d03101d30bda09b91710bc172538a67f0553a`. A mixed batch contains both backdated rows (which require partition recomputation) and strictly later rows (which extend the stored running window). The mixed batch does not prepare a new running-state seed from the suffix.

In both feed modes, Spark eagerly caches the positive suffix rows. The target append reads them in both modes; interception also copies them to the signed cascade relation. In CDF mode, the target commit supplies the downstream changes and the separate cascade copy is skipped, leaving one suffix reader. The cached bounds and historical inputs are separate relations and are not part of this observation.

| Spark target | Mode | Eager suffix caches per refresh | Executed suffix readers | Spark jobs tagged to refresh |
|---|---|---:|---:|---:|
| 3.5 | CDF | 1 | 1 | 38 |
| 3.5 | Interception | 1 | 2 | 62 |
| 4.1 | CDF | 1 | 1 | 20 |
| 4.1 | Interception | 1 | 2 | 52 |

Each row represents two generated fixtures (4,096 and 8,192 initial rows, nullable partition keys, and duplicate suffix rows), with and without a downstream MV. Both fixture sizes had the indicated job count; the Spark 3.5 repeat matched the cache, reader, job, scan, and input-record counts. Both targets preserved bidirectional `EXCEPT ALL` parity with the ordinary query, including downstream results where present. A deliberately incorrect control that skipped target writes failed the executed-reader checks. The job counts include other refresh work; differences across modes and targets are **not** an optimization comparison.

## Reproduce the reader distinction

At the pinned product commit, run the tracked mixed-batch cascade test in the devcontainer:

```bash
npx --no-install nx run spark-ext:test --configuration=spark-3.5 -- \
  'ivmIt/testOnly org.openivm.spark.parity.WindowRunningIncrementalCdfSpec org.openivm.spark.parity.WindowRunningIncrementalSpec -- -z "downstream MV correct"'
```

The test enables native running-window refresh and query logging. For a manual run, seed two keys with two ordered values each; define an incremental MV with `MIN(v)` and `MAX(v)` over `PARTITION BY k ORDER BY t` and a downstream grouped count of the MV. Extend both keys, refresh both MVs, then insert an earlier value for one key and a later value for the other and refresh again. Use the same data in two fresh sessions: one with Delta CDF enabled on the source and `spark.openivm.changeFeed.mode=cdf`, one with `spark.openivm.changeFeed.mode=intercept`.

In `SHOW OPENIVM QUERY LOG`, isolate the mixed refresh by `refresh_id` and inspect `category = 'rewritten_stmt'`. Count the eager `CACHE TABLE` for `openivm_run_result_<mv>` and the `INSERT INTO` statements that read it; do not count the compiler's SQL log, which also shows emitted statements that runtime skips. The target append is present in both modes. Only interception executes the insert into the view-delta path. Compare both MVs to ordinary recomputation in each direction with `EXCEPT ALL`.

## Not established

No mutation candidate ran: the approved pinned Darwin wheel could not be verified. No product change, timing effect, or benchmark activation was evaluated. Removing this cache would still require proving an exact single-reader shape and preserving pinned inputs, repeat-reader determinism, fallback ordering, cascade publication, and recovery after write failure.
