# Rank-one refresh with an unchanged UNION ALL arm

At `899d03101d30bda09b91710bc172538a67f0553a`, a strict incremental CDF refresh of a rank-one view over two sources did not reuse its stored winners when one source received only inserts and the other did not change. This was observed on Spark 3.5 and Spark 4.1, alternating which source changed. The refresh profile recorded `rejected=not_insert_only`, while Spark read roughly 700,000 input records per refresh on the two-arm synthetic fixture. The resulting view and its downstream aggregate both matched recomputation. This was an incremental fallback, not a full refresh or a correctness failure.

The old multi-source rank-one guard required every source to be `InsertOnly`. The corrected route uses the existing batch check, which requires at least one append and disallows retractions. Delta registration represents an unchanged source as an empty relation with the exact source schema. For a deterministic, row-local `UNION ALL` input, the new winner must be the old winner or a row contributed by the append. The existing tie and retraction fallbacks are unchanged.

## Reproduce and verify

1. Run `WindowMultiSourceStoredWinnerCdfSpec` in `spark-ext/ivm-it/src/test/scala/org/openivm/spark/parity/WindowSinglePassReplaceCdfSpec.scala`. It checks append from either arm alone, append from both arms, and a physical winner deletion. It verifies the refresh profile, strict-incremental outcome, and parity for the winner view and its downstream view.
2. For a larger synthetic witness, generate 350,000 historical rows per arm across 256 keys. Keep partition and ordering fields visible in the view, use an explicit null order, and use a stable secondary ordering field. Measure Spark input records for the refresh itself, not for data setup or the parity oracle. Check both directions of `EXCEPT ALL` for the view and a downstream view that aggregates winner multiplicities.
3. Repeat with duplicate identical winners, distinct equal-order payloads, a null key, and a physical deletion of the current winner. Identical input duplicates must not produce duplicate rank-one output. For an ordering tie with distinct payloads, ensure exactly one of the valid winners is emitted and that the downstream view agrees with it. The delete must still expose the correct replacement winner and must not take an append-only path.

Run the existing checks from the pinned devcontainer on both Spark configurations:

```bash
npx --no-install nx run spark-ext:test --configuration=spark-3.5 -- \
  'ivmIt/testOnly org.openivm.spark.parity.WindowMultiSourceStoredWinnerCdfSpec org.openivm.spark.parity.WindowRankOneAppendSpec' \
  'ivmExtension/testOnly org.openivm.spark.commands.WindowRankOneAppendedWinnersSpec'

npx --no-install nx run spark-ext:test --configuration=spark-4.1 -- \
  'ivmIt/testOnly org.openivm.spark.parity.WindowMultiSourceStoredWinnerCdfSpec org.openivm.spark.parity.WindowRankOneAppendSpec' \
  'ivmExtension/testOnly org.openivm.spark.commands.WindowRankOneAppendedWinnersSpec'
```

Stored-winner activation on the synthetic fixture is not a measured scale-factor-100 performance result.
