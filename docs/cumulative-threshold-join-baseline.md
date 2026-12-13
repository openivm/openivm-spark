# Cumulative threshold join baseline

**GAIN: NO — N/A (not demonstrated).** Two optimizer candidates were evaluated
against the synthetic witness; neither reduced physical work. No candidate
qualified for a paired scale-factor-100 run. This note changes no optimizer
behavior.

## What the baseline shows

At `899d03101d30bda09b91710bc172538a67f0553a`, a grouped cumulative count
can use equality keys to partition a left join, but still emit every histogram
bin satisfying `bin <= threshold` before aggregating. On the synthetic witness,
all three measured statements on each Spark target emitted the same counts:

| Spark target | Join output rows | Shuffle bytes written | Result rows |
| --- | ---: | ---: | ---: |
| 3.5 | 6,902,976 | 2,407,094 | 43,200 |
| 4.1 | 6,902,976 | 2,407,094 | 43,200 |

The join emitted about 160 rows per result row. This demonstrates a mechanism
worth testing; it does not show a reduction in writes, elapsed refresh time, or
whole-project Batch 2 wall time.

## Candidate outcomes

The first candidate did not compile on Spark 3.5. The second passed the Spark
3.5 schema, bag and statement-clock checks, but emitted the same join, shuffle,
and result counts as the baseline. The search stopped after two consecutive
non-improvements. These outcomes do not show that the rewrite is infeasible.

## Reproduce the witness

1. Use the pinned OpenIVM Spark devcontainer, Spark `local[4]`, eight SQL
   shuffle partitions, UTC, ANSI mode enabled, and adaptive execution disabled.
2. Generate 112,000 rows with `range` (start 0, end 112,000, step 1, eight
   partitions). For each row ID, the two integer partition keys are `id % 32`
   and `id % 7`; the integer histogram bin is `floor(id / 224) % 513 - 64`.
3. Group the rows on both keys and the bin, and count the events as `BIGINT`.
   Form the distinct two-key set, add one absent key tuple `(17, 12)`, and
   cross it with integer thresholds 0 through 191 inclusive. Left join to the
   histogram with ordinary equality on both keys and a bin-at-most-threshold
   predicate. Group the result on both grid keys and the threshold and sum the
   histogram counts, with a `BIGINT` zero for an unmatched sum.
4. Collect the entire result (a row-count action alone can prune the sum). In
   the executed Spark plan, sum `numOutputRows` on nodes whose names end in
   `Join`, and `shuffleBytesWritten` on `Exchange` nodes. Discard one warm-up
   statement and repeat three times on each target. The grid has 225 distinct
   key tuples and 192 thresholds: 43,200 result rows. For each of the 224
   populated tuples, threshold `t` joins to `t + 65` bins; the absent tuple
   contributes one unmatched row per threshold.

## Conditions for a future rewrite

Bucket each matching histogram bin at its integer threshold, assign underflow
to the first bucket, and exclude overflow and null bins. Use ordinary equality
on all partition keys, fill missing buckets with zero, then use an ascending
`ROWS` prefix sum over the full key tuple. A rewrite needs proof that each grid
partition contains every threshold exactly once, that the histogram is a
preaggregated count, and that moving work cannot introduce overflow or change
nulls, output types, downstream duplicates, or statement clock semantics.
Sparse or duplicate grids and strict or null-safe predicates are not covered
by those conditions. They must retain the original plan unless separately
proved equivalent.

The synthetic controls compared output schema and bidirectional `EXCEPT ALL`,
including empty key partitions, extreme bins, duplicate input and output rows,
null keys, sparse grids, and statement clocks. The evaluator also rejected a
committed edit outside the product allowlist and a metrics report with an
incorrect result cardinality. No optimizer behavior is changed by this note.
