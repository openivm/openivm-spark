# GAIN: NO

**SF100: N/A.** No valid paired SF100 Batch 2 measurements. This note compares two existing fixed refresh routes; it does not implement or measure a selector.

## What ran

On OpenIVM Spark `e1aa5dcda9b87dd8b8528063511cdad0c0acc534`, synthetic Delta fixtures compared ordinary signed incremental SQL with the existing opt-in CDF affected-key repair. Each comparison ran the same generated workload once per fixed route, then compared the public schema and both directions of `EXCEPT ALL` against independent SQL recomputation. The subject and its downstream aggregate MV both used `INCREMENTAL STRICT`. Refresh profiles confirmed the executing path; in the holdouts the ordinary path materialized a view delta and executed `MERGE` and `INSERT`.

| Control | Spark | Comparisons | Less physical work |
| --- | --- | ---: | --- |
| Initial: sparse/dense append-only and mixed-sign changes | 3.5 | 4 | Repair, 4/4 |
| Holdout: skewed keys, clustered/scattered changes and a 16-file partitioned target | 3.5 | 4 | Repair, 4/4 |
| Same independently fixed holdout | 4.1 | 4 | Repair, 4/4 |

The initial fixture joins generated sources and a lookup, including NULL keys and duplicates. The holdouts change the cardinality and skew, and vary how changes are spread across partitions. Every comparison passed subject and downstream parity. Ordinary incremental execution moved **10.1–27.9×** as many instrumented work bytes as repair across these cases. Work bytes sum Spark task input, shuffle read/write, and output bytes for the whole refresh; they are not scan bytes alone. Single-run elapsed times also favored repair in all 12 comparisons, but are not an SF100 result.

## What this does not establish

There was **no crossover**: always using the existing repair won these cases. This does not establish that repair wins for other query shapes, storage layouts, or change distributions. The existing cost hint is advisory; no chooser ran, so these controls do not measure decision overhead or validate a new per-view admission policy. A full refresh is not a candidate for the strict subject.

A selector would be worth testing if another workload showed a repeatable crossover between two permitted, proven incremental routes—for example, if sufficiently dispersed target writes or a high affected-key fraction made signed incremental SQL cheaper. It would still have to beat the best fixed route after accounting for proof and decision work, while preserving the strict policy and downstream results.
