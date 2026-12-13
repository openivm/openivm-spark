# Running-window suffix consumers

Native running-window refresh handles mixed batches containing both backdated rows (which require partition recomputation) and strictly later rows (which extend the stored running window). A mixed batch does not prepare a new running-state seed from the suffix.

The target append reads the positive suffix in both feed modes. Interception also reads it to persist the signed cascade, so it retains the eager suffix cache. Delta CDF supplies downstream changes from the target commit and skips the separate cascade copy. The refresh skips the eager cache only when this leaves exactly one reader in the recognized native result-view lifecycle. Unknown shapes and running-state consumers retain their existing behavior. Bounds and historical inputs are unchanged.

## Synthetic validation

Against control `31a71444abc055834db4217ac4333bf314f2bfa9`, the same mechanism engaged with 4,096 and 8,192 initial rows, nullable partition keys, duplicate suffix rows, and with and without a downstream MV.

| Spark target | Mode | Eager suffix caches (control → change) | Executed suffix readers | Spark jobs (control → change) |
|---|---|---:|---:|---:|
| 3.5 | CDF | 1 → 0 | 1 | 38 → 34 |
| 3.5 | Interception | 1 → 1 | 2 | 62 → 62 |
| 4.1 | CDF | 1 → 0 | 1 | 20 → 19 |
| 4.1 | Interception | 1 → 1 | 2 | 52 → 52 |

Both targets preserved bidirectional `EXCEPT ALL` parity, including downstream results, and recovered after a rejected suffix append. A deliberately incorrect control was rejected for missing suffix rows even though the target append still ran. These are synthetic work counts, not an SF100 throughput result.

## Reproduce the reader distinction

Run the mixed-batch cascade test in the pinned devcontainer:

```bash
npx --no-install nx run spark-ext:test --configuration=spark-3.5 -- \
  'ivmIt/testOnly org.openivm.spark.parity.WindowRunningIncrementalCdfSpec org.openivm.spark.parity.WindowRunningIncrementalSpec -- -z "downstream MV correct"'
```

The test enables native running-window refresh and query logging. For a manual run, seed two keys with two ordered values each; define an incremental MV with `MIN(v)` and `MAX(v)` over `PARTITION BY k ORDER BY t` and a downstream grouped count of the MV. Extend both keys, refresh both MVs, then insert an earlier value for one key and a later value for the other and refresh again. Use the same data in two fresh sessions: one with Delta CDF enabled on the source and `spark.openivm.changeFeed.mode=cdf`, one with `spark.openivm.changeFeed.mode=intercept`.

In `SHOW OPENIVM QUERY LOG`, isolate the mixed refresh by `refresh_id` and inspect `category = 'rewritten_stmt'`. Count the successful eager `CACHE TABLE` for `openivm_run_result_<mv>` and the `INSERT INTO` statements that read it; the compiler's SQL log also shows emitted statements the runtime skips. Both modes execute the target append; only interception executes the insert into the view-delta path. Compare both MVs to ordinary recomputation in each direction with `EXCEPT ALL`.
