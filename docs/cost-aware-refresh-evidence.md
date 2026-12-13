# GAIN: NO

**N/A - not demonstrated.** No qualified cost-aware refresh selector was produced. There are no valid paired SF100 timings, and this change does not modify the refresh engine.

## What the experiment established

On the pinned OpenIVM Spark baseline (`899d03101d30bda09b91710bc172538a67f0553a`), the cost hint records a recommendation; it does not choose the refresh path. The existing CDF group-projection repair is a separate opt-in. In a generated Spark 3.5 witness, that existing route dispatched and preserved public schemas and exact multiset results, including a strict downstream MV, in all four sparse/dense append-only and mixed-sign cases. It also did less physical work than the ordinary incremental route in those cases. This does not show that a selector would improve on the existing repair, or on a whole Batch 2 workload.

An explicitly full leaf MV was used only as a separate reference. It does not have the same incremental and downstream obligations as the strict test MV. A cost gate would need trustworthy sign mix, affected-key fraction and target-file dispersion, and would need to count branch/scan work and the cost of proving those facts. Unknown facts or undeclared modes should leave execution unchanged; a cheaper estimate does not authorize a full rewrite or the loss of downstream changes.

## Reproduce the public checks

In the pinned devcontainer on the baseline, run:

```bash
npx --no-install nx run spark-ext:test --configuration=spark-3.5 -- \
  'ivmIt/testOnly org.openivm.spark.parity.RefreshPolicySpec org.openivm.spark.parity.RefreshProfileSpec org.openivm.spark.commands.GroupProjectionAffectedKeysCdfSpec'
npx --no-install nx run spark-ext:test --configuration=spark-4.1 -- \
  'ivmIt/testOnly org.openivm.spark.parity.RefreshPolicySpec org.openivm.spark.parity.RefreshProfileSpec org.openivm.spark.commands.GroupProjectionAffectedKeysCdfSpec'
```

The repair spec exercises duplicate rows, NULL keys, mixed source/lookup mutations, verified affected-key dispatch, and exact downstream parity. The policy/profile specs exercise strict rejection, full-writer observability, and publication across policy transitions. These checks are not a workload timing test.

The resumed search stopped after two attempts without an improvement. The first produced no testable change; the second was rejected at Scala compilation before any refresh executed. No candidate was eligible for correctness or timing qualification, and no benchmark percentage is extrapolated from the baseline checks or generated witness.
