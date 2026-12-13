# Delta target-file pruning baseline

**GAIN: NO.** N/A — not demonstrated; no Darwin finalist or paired SF100 result.
This note records a controlled baseline, not a change to the refresh engine.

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

## What remains unmeasured

The baseline did not skip target files, even with data organized by date.
An optimization would need to prove coverage of all old target rows that could
match, including `NULL`, and preserve insertion of all new rows after the move.
For a path where new rows can match existing rows, the proof must include both
images. The scattered and missing-stat layouts are controls, not evidence of
savings. No candidate was run and neither a scan reduction nor its refresh-time
benefit was measured. A separate paired whole-project result is necessary for
any benchmark gain claim.
