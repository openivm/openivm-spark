# Backing-count reads in generated DISTINCT refresh

This note records the CDF baseline at
`899d03101d30bda09b91710bc172538a67f0553a` and how to verify the direct-count merge.
The synthetic counters are not an end-to-end Batch 2 speedup.

## What the baseline does

For a supported deterministic `EXPLODE` followed by `DISTINCT`, the opt-in
`counted_distinct_projection` builds signed changes from the feed. It already keeps
one backing row per distinct tuple and stores the exact `openivm_distinct_count`.
There is no source-survivor rescan to eliminate in this path. An `OUTER POSEXPLODE`
control also retained exact backing counts: it did not activate the opt-in Spark
projection path, but the native aggregate program maintained them incrementally.

The residual work is in applying the changes. The CDF projection left-joins grouped
signed deltas to the backing table to produce absolute counts. Delta's `MERGE`
then reads that table separately to match and apply those counts. In the first
refresh below, Spark's physical plans showed three backing-table file scans,
including the scan that projects the old count. The refresh read 72,085 task input
records for a backing cardinality of about 24,000. Task input includes merge and
other refresh work; it is not a count of sources rescanned or an estimate of savings.

## Reproduce

Use the pinned devcontainer and a fresh Spark session with both the Delta and
OpenIVM extensions, a clean warehouse and a `local[2]` master. Create the
event-log directory first and set these options at Spark startup:

```text
spark.openivm.enabled=true
spark.openivm.changeFeed.mode=cdf
spark.openivm.refresh.countedDistinctWrites.enabled=true
spark.openivm.refresh.countedDistinctProjection.enabled=true
spark.openivm.profile.refresh=true
spark.openivm.refresh.runtimeEmptyDeltaSkip.enabled=true
spark.openivm.stateSync.async.enabled=false
spark.databricks.delta.history.metricsEnabled=true
spark.eventLog.enabled=true
spark.eventLog.compress=false
spark.eventLog.dir=file:/tmp/membership-witness-events
spark.sql.shuffle.partitions=4
```

```sql
CREATE TABLE membership_input (id BIGINT, items ARRAY<INT>) USING DELTA
TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true');
INSERT INTO membership_input
SELECT id, array(CAST(id % 23993 AS INT), CAST(id % 23993 AS INT),
                 CAST((id + 1) % 23993 AS INT)) FROM range(72000);
INSERT INTO membership_input VALUES
  (-1, array(51000, 51000, CAST(NULL AS INT))),
  (-2, array(51000)), (-3, array()), (-4, NULL), (-5, array(51001));

CREATE MATERIALIZED VIEW generated_members
TBLPROPERTIES ('dbt.fabricspark.materialized_view.query_hash'='1fc69b2955c9071d1fc69b2955c9071d')
REFRESH POLICY INCREMENTAL STRICT AS
SELECT DISTINCT member FROM (
  SELECT g.elem AS member
  FROM membership_input s LATERAL VIEW OUTER EXPLODE(s.items) g AS elem
) gen;

CREATE MATERIALIZED VIEW membership_size REFRESH POLICY INCREMENTAL STRICT AS
SELECT COUNT(*) AS n FROM generated_members;

DELETE FROM membership_input WHERE id IN (-2, -4, 19);
REFRESH MATERIALIZED VIEW generated_members EXPECT QUERY HASH '1fc69b2955c9071d1fc69b2955c9071d' IF EXISTS;
REFRESH MATERIALIZED VIEW membership_size;
```

Repeat the two refreshes after deleting `(-1, -3, 23)` by ID, then after setting
`items = array(51002, 51002, CAST(NULL AS INT))` on ID `-5`. The three mutations
cover a surviving duplicate, removal of a final copy and of NULL membership, and
reintroduction of NULL. Compare `SELECT member FROM generated_members` and a fresh
execution of the defining query with `EXCEPT ALL` in both directions. Check that
`membership_size` equals the fresh distinct count, and that grouping the exploded
rows with `COUNT(*)` matches the hidden backing counts. An unchanged replay must
not advance either MV's Delta data version.

Set a Spark job group around only `REFRESH MATERIALIZED VIEW generated_members`.
In `SHOW OPENIVM REFRESH PROFILE`, verify `counted_distinct_projection`; in the
Spark event log, attribute file scans and successful-task input/output counters to
that job group's executions. Use the backing table's Delta history to cross-check
rows written. Exclude the mutation, downstream refresh and oracle queries from metering.
The synthetic parity check passed on Spark 3.5 and Spark 4.1, including a separate
outer-join case where either side changed. The 4.1 run used a second fixture size
(106,000 rows and 35,003 generated keys).

The direct-count CDF merge aggregates signed changes before the merge and
applies them against the matched target row. It retains null-safe key matching,
validates count bounds before adding, and deletes the target row when its count
reaches zero. The merge commit continues to supply Delta CDF for downstream
views. Interception retains its staged counts and membership signs.

In the refresh profile, `counted_distinct_projection_direct_merge` identifies
the new path. Both it and the existing counted-projection step should be present
on the generated CDF fixture. Compare task records read and written on the same
fixture and apply the same parity checks before interpreting the counters.
