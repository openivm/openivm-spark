# Delta target-file pruning baseline

**GAIN: NO.** SF100 N/A; no paired SF100 runs.
The historical candidate and diagnostic below are separate from the guarded follow-up.

## Question

Does the existing atomic `SIMPLE_PROJECTION` bag MERGE use the changed-key
predicate to eliminate target files, rather than just filter matching rows?
The pinned implementation bounds its predicate using at most four supported
integral or binary-collated string fields. A selective date field is not included.

## Setup

- Product revision: `899d03101d30bda09b91710bc172538a67f0553a`; pinned devcontainer,
  local Spark with Delta CDF, UTC, adaptive execution disabled and eight shuffle partitions.
- Generate 52,000 source rows with four constant integer fields, a date chosen from
  seven successive days plus `NULL` by row ID modulo eight, and a repeated hash of
  the row ID modulo 6,500. Project everything but the ID. Use the same data in
  four independent Delta target layouts: hash by date, hash by payload, hash by
  date with indexed-column stats disabled, and physically partition by date.
  Finish layout setup and verify it leaves the initial MV bag unchanged before
  registering a downstream date/count MV and starting the measured refresh.
- Update one source row from each of two distinct dates and one `NULL` to the
  same third date. For each layout, require the atomic bag MERGE, unchanged
  output schema, and bidirectional `EXCEPT ALL` parity against recomputation
  for both the MV and its downstream MV. Time the entire upstream refresh,
  including target-predicate derivation; do not time setup or downstream checks.
- Capture `numTargetFilesAfterSkipping` and `numTargetBytesAfterSkipping` from
  the executed Delta MERGE, and capture added/deleted rows and removed file/byte
  counts from Delta history. Post-skipping bytes are the sizes of files admitted
  to the target matching scan, not observed read bytes from the storage layer.

## Observed baseline

| Layout | Spark 3.5 / Delta 3.2: scanned / eligible files; bytes selected | Spark 4.1 / Delta 4.2: scanned / eligible files; bytes selected |
|---|---:|---:|
| Hash by date | 7 / 7; 1,557,116 | 7 / 7; 1,557,214 |
| Hash by payload | 8 / 8; 908,819 | 8 / 8; 908,939 |
| Hash by date, no indexed-column stats | 7 / 7; 1,557,116 | 7 / 7; 1,557,214 |
| Partition by date | 8 / 8; 1,771,170 | 8 / 8; 1,771,282 |

All four fixtures passed both upstream and downstream bag checks on each
runtime. Each MERGE recorded 12 inserts and 12 deletes owing to the atomic
reapplication of matching duplicate rows. Delta history recorded zero target
files removed and zero target bytes removed in each case. This does not imply
zero target writes: inserts and deletion-vector changes need not remove an
entire data file.

## Candidate result

One candidate added bounded, typed DATE predicates for sparse net retractions.
The exact null-safe bag match and the insert arm were unchanged. Three
interleaved Spark 3.5 pairs passed bag, schema, and downstream parity. In
every pair, the original unpartitioned date layout admitted 7 of 7 files in
both arms. The partitioned layout admitted 3 instead of 8 files (666,940
instead of 1,771,170 admitted bytes). Scattered and no-stat controls were
unchanged. The candidate did not meet the predeclared clustered-file gate.

The clustered relayout transaction contained no Delta `AddFile` statistics
(0 of 7 files): the test JVM disables collection by default, and setting the
indexed-column count did not enable it. Layout alone did not give Delta
metadata with which to exclude those files.

## Separate stats-present diagnostic

An unscored rerun explicitly enabled statistics collection on both arms,
retaining a separate layout with indexed-column statistics disabled.
Both revisions passed the same four-layout bag, schema, and downstream
checks on each Spark runtime. The stats-present date layout had six files
with date null counts; inspected transactions had date min/max on five
files. The partitioned layout used physical date partition values.

| Layout | Spark 3.5 files; admitted bytes, baseline → candidate | Spark 4.1 files; admitted bytes, baseline → candidate |
|---|---:|---:|
| Unpartitioned, date-local with statistics | 6 → 3; 1,556,443 → 677,776 | 6 → 3; 1,556,541 → 677,825 |
| Scattered with statistics | 8 → 8; 908,819 → 908,819 | 8 → 8; 908,939 → 908,939 |
| Date-local without date statistics | 6 → 6; 1,556,443 → 1,556,443 | 6 → 6; 1,556,541 → 1,556,541 |
| Partitioned by date | 8 → 3; 1,771,170 → 666,940 | 8 → 3; 1,771,282 → 666,982 |

This shows file elimination under those synthetic layouts, not bytes
physically read or a consistent elapsed-time gain. Whole-refresh observations
(baseline → candidate) were 17.93 → 16.94 s and 20.82 → 20.34 s on the
stats-present date layout, and 15.38 → 16.49 s and 14.55 → 12.48 s on the
partitioned layout, respectively. Both no-stat observations were slower
(15.26 → 17.11 s and 12.06 → 17.97 s); these are single observations, not
repeatable estimates of overhead. No complete data files were removed in
either arm; row effects were unchanged. Applicability to the stock benchmark
was not established, and no paired SF100 runs were completed.

## Existing test coverage

On both Spark targets, 17 of 19 existing candidate holdouts passed.
The two failures (intercept and CDF) were in the mixed insert/retraction
scenario. The output bag assertion passed, but the generated SQL changed
from `v.k IN (1)` to an equality predicate, failing the SQL-shape assertion.
The two cases passed on the pinned baseline on both runtimes. The candidate
was not promoted.

## Guarded follow-up

This manual follow-up to the earlier Darwin proposal adds a bounded DATE
predicate only for a directly analyzed, unpartitioned Delta target. It
uses old dates from net retractions, including NULL, without changing
legacy predicates, the null-safe bag match, or the insert arm. Short
DATE lists use typed equalities so Delta can skip files using date bounds.
Partitioned or unrecognized targets keep the existing predicate. The guard
reads the already resolved partition schema; it needs no discovery scan.
An unguarded comparison found that fewer files did not reliably translate
into faster partitioned refreshes, so the change leaves that path alone.

In synthetic comparisons against `e1aa5dcda9b87dd8b8528063511cdad0c0acc534`,
each of three Spark 4.1 pairs and one Spark 3.5 pair opened 3 instead of 6
target Parquet files on each selective unpartitioned layout. These are JVM
file opens and JFR-observed JVM read bytes, not admitted file sizes or
remote storage I/O.

| Selective layout | Spark 3.5 read bytes, stock → guarded | Spark 4.1 read bytes, stock → guarded |
|---|---:|---:|
| Clustered with date bounds | 6,553,268 → 4,164,912 | 1,496,424 → 1,061,520 |
| Copy-on-write with date bounds | 5,052,820 → 2,664,464 | 869,960 → 435,056 |

Partitioned (8 files) and scattered (8 files) controls had unchanged file
opens and read bytes. The no-statistics control still opened all 6 files.
Rewrite counts and bytes, signed row effects, schema, output bags, and
downstream bag parity were unchanged across all layouts.

Elapsed time includes predicate construction and the full upstream refresh.
Positive numbers mean the guarded arm was slower; these small samples do
not establish a reliable elapsed-time gain.

| Layout | Spark 3.5 single pair | Spark 4.1 median of three paired changes |
|---|---:|---:|
| Clustered with date bounds | −3.5% | +1.0% |
| Copy-on-write with date bounds | −10.0% | +0.2% |
| Partitioned | −14.2% | −6.2% |
| Scattered | +5.2% | +0.1% |
| No date statistics | +1.3% | −0.4% |
