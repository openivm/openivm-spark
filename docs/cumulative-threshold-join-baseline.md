# Cumulative threshold join baseline

**GAIN: NO. SF100: N/A (not measured).** This draft documents what current
main already does and what the synthetic controls show. It ships no product
change. No optimizer finalist was selected for project measurement.

## What main already does

At [`e1aa5dc`](https://github.com/openivm/openivm-spark/commit/e1aa5dcda9b87dd8b8528063511cdad0c0acc534),
[`CumulativeGridJoin`](https://github.com/openivm/openivm-spark/blob/e1aa5dcda9b87dd8b8528063511cdad0c0acc534/spark-ext/ivm-extension/src/main/scala/org/openivm/spark/commands/CumulativeGridJoin.scala)
already handles a guarded dense integer grid left-joined on ordinary equality
keys and `bin <= threshold`, with `SUM(COALESCE(weight, 0L))` over signed
`BIGINT` weights in non-ANSI mode. It proves uniqueness of grid cells and
requires the final fact join not to depend on the threshold or cumulative sum.
It is not a general rewrite for sparse or duplicate grids, null-safe key
equality, strict inequality, or checked sums.

The rule discards null bins and bins beyond the grid, clamps negative bins to
zero, and computes a running sum in bin order. It retains only the last row in
each tied run, giving a constant-value span until the next bin. It joins those
spans to the facts before expanding the thresholds, preserving the zero prefix,
empty histograms and duplicate facts. In the eligible incremental
`window_cumulative_grid` refresh path, deterministic changed-key filters can
also be pushed into inputs when equality bindings prove it safe.

## Synthetic comparisons against the shipped sweep

These are measurements from final executed plans on Spark 3.5.1 and 4.1.0,
with `local[4]`, eight shuffle partitions and adaptive execution disabled.
The physical counters below matched on both targets. The ordinary inequality
SQL is a correctness reference, not the denominator for additional gains.
For example, the sparse inequality join emitted 3,237,120 rows; the shipped
span join emitted 7,680, with the same 184,320 result rows. On the changed-key
slice, the shipped span join emitted 64 rows for 1,536 results. Neither saving
is a change from this draft.

| Synthetic shape | Plan | Rows entering the cumulative window | Total shuffle bytes |
| --- | --- | ---: | ---: |
| Sparse tied bins | Shipped spans | 34,560 | 518,401 |
| Sparse tied bins | Consolidate bins before the shipped sweep | 7,680 | 352,934 |
| Sparse tied bins | Distribute on window keys, then consolidate | 7,680 | 533,169 |
| Sparse tied bins | Exact-bin equijoin, then dense prefix | 92,160 | 1,901,694 |
| Near-unique dense bins | Shipped spans | 92,160 | 1,234,502 |
| Near-unique dense bins | Consolidate bins before the shipped sweep | 92,160 | 2,590,341 |
| Near-unique dense bins | Distribute on window keys, then consolidate | 92,160 | 1,314,490 |
| Near-unique dense bins | Exact-bin equijoin, then dense prefix | 92,160 | 3,124,066 |

The hand-written bin consolidation first partitions by group and clipped bin,
then repartitions by group for the window. The single-exchange control shows
the second exchange is not required: explicitly distributing on the window
keys before aggregating used one histogram scan and one exchange, without
changing session settings or adding a probe. But it shuffled all raw histogram
rows and added two aggregate stages. Their combined task time was 48–57 ms
across the sparse and near-unique cases, with no measured spill. Sparse elapsed
medians moved in opposite directions between Spark versions, and the dense
case did not reduce the window input. The dense prefix control builds the full
threshold grid before the window and shuffled more than the shipped sweep.

The comparisons preserved the exact schema and output multiset against ordinary
Spark SQL. Boundary checks covered signed weights, nulls, empty and missing
prefixes, ties, extreme bins, duplicate facts and statement clocks. An
off-by-one comparator was rejected by the multiset check. The repository's
`CumulativeGridCdfSpec` separately verified actual incremental refresh
engagement and parity on both targets. None of these synthetic measurements
establishes a project-level gain.

## Historical inequality-join witness

At `899d03101d30bda09b91710bc172538a67f0553a`, both Spark targets emitted
6,902,976 join rows and wrote 2,407,094 shuffle bytes for 43,200 result rows in
each of three synthetic statements. This was an earlier count-only query shape,
not the signed weighted sweep measured above.

1. Use the pinned OpenIVM Spark devcontainer, Spark `local[4]`, eight SQL
   shuffle partitions, UTC, ANSI mode enabled, and adaptive execution disabled.
2. Generate 112,000 rows with `range` (start 0, end 112,000, step 1, eight
   partitions). For each row ID, the integer keys are `id % 32` and `id % 7`,
   and the integer histogram bin is `floor(id / 224) % 513 - 64`.
3. Group on both keys and the bin and count the events as `BIGINT`. Add the
   absent key tuple `(17, 12)` to the distinct two-key set and cross it with
   thresholds 0 through 191 inclusive. Left join to the histogram using
   ordinary key equality and `bin <= threshold`, then group on both keys and
   threshold and sum the counts, using `BIGINT` zero for an unmatched sum.
4. Collect the entire result so the aggregate cannot be pruned. Read join
   `numOutputRows` and `shuffleBytesWritten` on exchange operators after the
   action. The 224 populated tuples each contribute `t + 65` join rows at
   threshold `t`; the absent tuple contributes one unmatched row per threshold.

The earlier witness motivates the mechanism. It is not a performance baseline
for additional gains over current main.
